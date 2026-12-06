"""Offline regression coverage for the December current-platform review."""
from contextlib import contextmanager, nullcontext
from datetime import datetime, timedelta, timezone
import json
import math
import os
import subprocess
import sys
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from stream_sorter import analyzer, capacity, incremental, observations as obs, plugin, reliability, storage
from stream_sorter.storage_import import stable_source, verify_imported_sources
from test_observations import archive, rows, ITEM
from test_storage_backend import pg_scan
from test_postgres_workflows import workflow


def reservation_manager(releaser, resolver=lambda *a: 'http://example.invalid/live'):
    account = SimpleNamespace(get_user_agent_string=lambda: '')
    profile = SimpleNamespace(id=8, max_streams=1, m3u_account=account)
    logger = Mock()
    manager = capacity.DispatcharrCapacityManager(profiles={7: [profile]},
        streams={42: SimpleNamespace(id=42)}, redis_client=object(),
        reserve_profile_slot=Mock(return_value=(True, 1, None)),
        release_profile_slot=releaser, resolve_live_stream_url=resolver, logger=logger)
    return manager, logger


def test_native_false_release_retries_only_uncommitted_then_confirms_once():
    releaser = Mock(side_effect=[False, False, True])
    manager, _ = reservation_manager(releaser)
    item = {'id': 42, 'account_id': 7}
    _, reservation = manager.try_acquire(item)
    slot = incremental._ProviderSlot(manager, item, reservation)
    slot.release()
    slot.release()
    manager.release(reservation)
    assert not slot.held and releaser.call_count == 3


def test_exhausted_false_retains_slot_ownership_for_bounded_cleanup():
    releaser = Mock(side_effect=[False, False, False, True])
    manager, logger = reservation_manager(releaser)
    item = {'id': 42, 'account_id': 7}
    _, reservation = manager.try_acquire(item)
    slot = incremental._ProviderSlot(manager, item, reservation)
    with pytest.raises(storage.StorageError, match='remains owned'):
        slot.release()
    assert slot.held and reservation._release_state == 'held'
    slot.release()
    assert not slot.held and releaser.call_count == 4
    logger.error.assert_called_once()


def test_uncertain_release_never_retries_possible_committed_decrement():
    releaser = Mock(side_effect=OSError('synthetic lost acknowledgement'))
    manager, logger = reservation_manager(releaser)
    _, reservation = manager.try_acquire({'id': 42, 'account_id': 7})
    slot = incremental._ProviderSlot(manager, {}, reservation)
    for _ in range(2):
        with pytest.raises(storage.StorageError, match='uncertain'):
            slot.release()
    assert slot.held and releaser.call_count == 1
    logger.error.assert_called_once()


@pytest.mark.parametrize('resolver', [lambda *a: '', Mock(side_effect=ValueError('resolve failure'))])
def test_resolution_cleanup_retries_explicit_native_false(resolver):
    releaser = Mock(side_effect=[False, True])
    manager, _ = reservation_manager(releaser, resolver)
    assert manager.try_acquire({'id': 42, 'account_id': 7}) == (False, None)
    assert releaser.call_count == 2


def test_abort_release_failure_does_not_skip_other_exact_slots(monkeypatch):
    monkeypatch.setattr(incremental, 'analysis_cancel_requested', lambda: False)
    monkeypatch.setattr(storage, '_active_lease', None)
    calls = []
    failed = set()
    def release(value):
        calls.append(value)
        if value == 0 and value not in failed:
            failed.add(value)
            raise storage.StorageError('release uncommitted')
    manager = SimpleNamespace(try_acquire=lambda item: (True, item['id']),
        prepare_item=lambda item, _: item, release=release)
    with pytest.raises(storage.StorageError):
        list(incremental._fair_account_futures([{'id': i} for i in range(3)],
            lambda item: item['id'], max_workers=3, thread_name_prefix='fixture', capacity_manager=manager))
    assert set(calls) == {0, 1, 2}
    assert calls.count(0) == 2


def test_canonical_jsonb_is_finite_classified_redacted_and_idempotent():
    secret = 'unique-credential-marker'
    value = {'status': 'dead', 'error_type': 'silent_audio',
        'error': 'ffmpeg failed http://user:' + secret + '@edge.invalid/private',
        'details': {'content': {'mean_volume_db': -math.inf, 'measured': True},
                    'maximum': math.inf, 'missing': math.nan},
        'stats': {'width': 1920, 'audio_language': 'eng'},
        'throughput': {'edge_host': 'user:' + secret + '@edge.invalid:1234',
                       'bytes': 12345, 'measured_mbps': 4.5, 'error': secret},
        'headers': {'Authorization': secret},
        'health_check_history': [{'error': secret, 'error_type': 'timeout', 'checked_at': 'now'}]}
    encoded = storage._dump(value)
    data = json.loads(encoded, parse_constant=lambda token: pytest.fail(token))
    assert data['details']['content'] == {'mean_volume_db': None,
        'mean_volume_db_nonfinite': 'negative_infinity', 'mean_volume_negative_infinity': True, 'measured': True}
    assert data['error_type'] == data['error'] == 'silent_audio'
    assert data['stats'] == value['stats']
    assert data['throughput']['bytes'] == 12345 and data['throughput']['measured_mbps'] == 4.5
    assert data['throughput']['edge_host'] == obs.edge_fingerprint('edge.invalid')
    assert secret not in encoded and 'http://' not in encoded and 'Authorization' not in encoded
    assert storage._dump(data) == encoded
    assert value['details']['content']['mean_volume_db'] == -math.inf


@pytest.mark.parametrize('change', ['replace', 'inplace', 'samebytes_replace', 'deleted'])
def test_import_source_detects_inode_and_content_mutation(tmp_path, change):
    path = tmp_path / 'legacy.json'
    path.write_text('{"streams":{}}')
    with pytest.raises(storage.StorageError, match='source (changed|disappeared)'):
        with stable_source(path) as (handle, receipt):
            assert handle.read() == '{"streams":{}}'
            if change in {'replace', 'samebytes_replace'}:
                replacement = tmp_path / 'replacement'
                replacement.write_text('{"streams":{}}' if change == 'samebytes_replace' else '{"streams":{"42":{}}}')
                os.replace(replacement, path)
            elif change == 'deleted':
                path.unlink()
            else:
                path.write_text('{"streams":{"42":{}}}')


def test_final_source_check_matches_imported_db_and_receipt(tmp_path):
    path = tmp_path / 'legacy.json'
    path.write_text('{"streams":{}}')
    with stable_source(path) as (_, receipt):
        pass
    cursor = Mock()
    cursor.fetchone.return_value = (receipt['fingerprint'],)
    store = SimpleNamespace(transaction=lambda: nullcontext(cursor))
    verified = verify_imported_sources(store, {'reliability': path}, {'reliability': receipt})
    assert verified['reliability']['source_stable'] is True
    cursor.fetchone.return_value = ('stale',)
    with pytest.raises(storage.StorageError, match='fingerprint'):
        verify_imported_sources(store, {'reliability': path}, {'reliability': receipt})
    cursor.fetchone.return_value = (receipt['fingerprint'],)
    replacement = tmp_path / 'new'
    replacement.write_bytes(path.read_bytes())
    os.replace(replacement, path)
    with pytest.raises(storage.StorageError, match='identity'):
        verify_imported_sources(store, {'reliability': path}, {'reliability': receipt})


def test_worker_renewal_returns_bounded_pool_before_waits_and_probes(monkeypatch):
    # Eight simultaneous workers, seven available checkouts: a retained checkout
    # at the barrier reproduces the former pool/guard deadlock deterministically.
    pool = threading.BoundedSemaphore(7)
    state = threading.local()
    barrier = threading.Barrier(8, timeout=5)
    outstanding = set()
    lock = threading.Lock()
    def heartbeat(owner):
        assert pool.acquire(timeout=2), 'pool exhausted while renewal guard held'
        state.held = True
        with lock:
            outstanding.add(threading.get_ident())
    def close():
        if getattr(state, 'held', False):
            state.held = False
            with lock:
                outstanding.remove(threading.get_ident())
            pool.release()
    store = SimpleNamespace(alias='default', heartbeat=heartbeat, close_worker_connection=close)
    run = SimpleNamespace(owner='pool-run', store=store, ensure=Mock(), io_lock=threading.RLock(), lost=threading.Event())
    monkeypatch.setattr(storage, '_active_lease', run)
    monkeypatch.setattr(storage, 'PostgresStore', lambda *a: store)
    monkeypatch.setattr(incremental, 'analysis_cancel_requested', lambda: False)
    def worker(item):
        assert not getattr(state, 'held', False)  # before limiter/network
        barrier.wait()
        storage.ensure_provider_work()  # second renewal after limiter
        assert not state.held
        return item['id']
    result = [future.result() for _, future in incremental._fair_account_futures(
        [{'id': i} for i in range(8)], worker, max_workers=8, thread_name_prefix='pool-test')]
    assert sorted(result) == list(range(8)) and not outstanding and not run.lost.is_set()


@pytest.mark.parametrize('status', ['alive', 'dead'])
def test_native_metadata_merge_preserves_fields_signals_and_dead_clearing(monkeypatch, status):
    stream = SimpleNamespace(stream_stats={'audio_streams': [{'pid': 10}],
        'audio_language': 'eng', 'native_new_field': 123, 'height': 720},
        stream_stats_updated_at=None, save=Mock())
    models = SimpleNamespace(Stream=SimpleNamespace(objects=Mock()))
    monkeypatch.setitem(sys.modules, 'apps.channels.models', models)
    monkeypatch.setitem(sys.modules, 'django.utils', SimpleNamespace(
        timezone=SimpleNamespace(now=lambda: datetime.now(timezone.utc))))
    assert analyzer._persist_dispatcharr_result(42, {'status': status, 'stats': {'height': 1080}}, Mock(), stream=stream)
    if status == 'alive':
        assert stream.stream_stats == {'audio_streams': [{'pid': 10}], 'audio_language': 'eng',
            'native_new_field': 123, 'height': 1080}
    else:
        assert stream.stream_stats == {}
    stream.save.assert_called_once_with(update_fields=['stream_stats', 'stream_stats_updated_at'])
    models.Stream.objects.filter.assert_not_called()


def test_pg_live_timestamp_taken_after_serialization(monkeypatch):
    entered = False
    fixed = datetime.now(timezone.utc)
    @contextmanager
    def event(payload, resolver):
        nonlocal entered
        entered = True
        yield {'streams': {}, 'channels': {}, 'schema_version': 2}
    def now(value=None):
        assert entered, 'timestamp taken before playback serialization'
        return fixed
    store = SimpleNamespace(check_schema=Mock(), playback_event=event)
    monkeypatch.setattr(storage, 'selected_store', lambda s: store)
    monkeypatch.setattr(reliability, '_now_utc', now)
    result = reliability.record_runtime_event('channel_start', {'channel_id': 1, 'stream_id': 42},
        settings={'storage_backend': 'postgresql'}, resolver=lambda sid, _: {'stream_id': sid})
    assert result['recorded'] and result['counted']


def test_pg_matching_report_preserves_due_counts_subset_explicitly_unavailable(workflow):
    summary = {'reason_scope_matches': True, 'media_reason_counts': {'ttl_expired': 2},
               'throughput_reason_counts': {'missing': 1}}
    workflow.store.latest_scan.return_value = (workflow.now, summary)
    report = plugin._postgres_health_report({'storage_backend': 'postgresql'})
    assert report['reasons'] == {'media_due': {'ttl_expired': 2}, 'throughput_due': {'missing': 1}, 'availability': 'available'}
    summary['reason_scope_matches'] = False
    report = plugin._postgres_health_report({'storage_backend': 'postgresql'})
    assert report['reasons'] == {'media_due': None, 'throughput_due': None, 'availability': 'unavailable_for_selected_scope'}


@pytest.mark.parametrize('url,error', [('', 'missing_url'), ('http://youtube.com/live', 'streamlink_only')])
def test_preflight_archive_explicitly_has_no_started_operation(archive, monkeypatch, url, error):
    run = Mock(side_effect=AssertionError('preflight must not spawn a tool'))
    monkeypatch.setattr(analyzer.subprocess, 'run', run)
    with obs.worker_context(archive, ITEM, 'stream-sort-media', 1):
        result = analyzer.analyze_stream(url, stream_id=42, stream_name='', settings={}, include_content=False)
    archive.flush(force=True)
    row = rows(archive)[0]
    assert row['operation_started'] is False and row['mode'] == 'preflight'
    assert row['outcome'] == 'no_operation_started' and row['error_type'] == error
    assert result['error_type'] == error
    run.assert_not_called()


@pytest.mark.parametrize('failure', [subprocess.TimeoutExpired('ffprobe', 1), FileNotFoundError(), OSError()])
def test_real_failed_tool_launch_stays_archived_as_started(archive, monkeypatch, failure):
    monkeypatch.setattr(analyzer.subprocess, 'run', Mock(side_effect=failure))
    with obs.worker_context(archive, ITEM, 'stream-sort-media', 1):
        result = analyzer.analyze_stream('http://example.invalid/live', stream_id=42, stream_name='', settings={}, include_content=False)
    archive.flush(force=True)
    row = rows(archive)[0]
    assert row['operation_started'] is True and row['mode'] == 'direct_ffprobe'
    assert result['status'] == 'dead' and row['outcome'] == 'returned'


@pytest.mark.parametrize('maintenance', [False, True])
def test_every_core_transaction_coordinates_heartbeat_and_preserves_timestamp_guard(monkeypatch, maintenance):
    # Exercise production transaction()/persist_core()/heartbeat() with a finite
    # row-lock double. A slow core save must delay renewal before atomic opens.
    opened, renewing, renewed = threading.Event(), threading.Event(), threading.Event()
    in_tx = threading.local()
    row_lock = threading.Lock()
    main_thread = threading.get_ident()
    tx_count = 0
    class Cursor:
        def __init__(self):
            self.locked = False
        def __enter__(self): return self
        def __exit__(self, *args):
            if self.locked: row_lock.release()
        def execute(self, sql, params=None):
            if sql.startswith('SELECT owner') and not self.locked:
                assert row_lock.acquire(timeout=.2), 'same-owner database row contention'
                self.locked = True
            if sql.startswith('UPDATE stream_sort_lease'):
                renewed.set()
        def fetchone(self): return ('core-run',)
    @contextmanager
    def atomic(**kw):
        nonlocal tx_count
        tx_count += 1
        in_tx.active = True
        try: yield
        finally: in_tx.active = False
    monkeypatch.setitem(sys.modules, 'django.db', SimpleNamespace(transaction=SimpleNamespace(atomic=atomic)))
    now = datetime.now(timezone.utc)
    streams = [SimpleNamespace(id=i, stream_stats={'audio_language': 'eng'},
        stream_stats_updated_at=now + timedelta(seconds=1) if i == 100 else None, save=Mock()) for i in range(101)]
    class Query:
        def filter(self, **kw):
            self.ids = kw['id__in']
            return self
        def select_for_update(self):
            return [stream for stream in streams if stream.id in self.ids]
    monkeypatch.setitem(sys.modules, 'apps.channels.models', SimpleNamespace(Stream=SimpleNamespace(objects=Query())))
    def persist(sid, result, logger, *, stream):
        assert in_tx.active
        if sid == 0:
            opened.set()
            assert renewing.wait(2)
            assert not renewed.wait(.3), 'heartbeat entered its own locked core transaction'
        return True
    monkeypatch.setattr(analyzer, '_persist_dispatcharr_result', persist)
    store = object.__new__(storage.PostgresStore)
    store.alias, store.connection = 'default', SimpleNamespace(cursor=Cursor)
    run = SimpleNamespace(owner='core-run', ensure=Mock(), io_lock=threading.RLock())
    monkeypatch.setattr(storage, '_active_lease', None if maintenance else run)
    monkeypatch.setattr(storage, '_leases', {'core-run': run} if maintenance else {})
    failures = []
    def heartbeat():
        try:
            assert opened.wait(2)
            renewing.set()
            store.heartbeat('core-run')
        except Exception as exc:
            failures.append(exc)
    thread = threading.Thread(target=heartbeat)
    thread.start()
    persist_mock = Mock(side_effect=persist)
    monkeypatch.setattr(analyzer, '_persist_dispatcharr_result', persist_mock)
    try:
        store.persist_core({i: {'tested_at': now.isoformat(), 'status': 'alive'} for i in range(101)}, 'core-run', Mock())
    finally:
        thread.join(3)
    assert not thread.is_alive() and not failures and renewed.is_set()
    assert tx_count == 3  # two core batches and one renewal, each a separate guard
    assert persist_mock.call_count == 100  # newer playback metadata is untouched
    assert all(call.kwargs['stream'] is streams[call.args[0]] for call in persist_mock.call_args_list)


def test_failed_url_cleanup_remains_owned_and_gets_one_final_bounded_cleanup():
    releaser = Mock(side_effect=[False, False, False, True])
    manager, _ = reservation_manager(releaser, lambda *a: '')
    with pytest.raises(storage.StorageError, match='remains owned'):
        manager.try_acquire({'id': 42, 'account_id': 7})
    assert len(manager._pending_releases) == 1
    manager.release_pending()
    manager.release_pending()
    assert releaser.call_count == 4 and not manager._pending_releases


def test_import_final_verification_requires_completed_receipt(tmp_path):
    path = tmp_path / 'legacy.json'
    path.write_text('{}')
    with pytest.raises(storage.StorageError, match='Completed stable import receipt'):
        verify_imported_sources(SimpleNamespace(), {'analysis': path}, {})


def ordinary_history_reason_case(kind, now):
    """Real ordinary-history producers for offline reason/report regressions."""
    item = {'id': 42, 'account_id': 7, 'name': 'Reason fixture',
            'url': 'http://example.invalid/live'}
    if kind == 'runtime_playback':
        cache = {}
        telemetry = {'streams': {'42': {'reliability_evidence': {
            'updated_at': now.isoformat(), 'playback_seconds': 600},
            'last_clean_playback_at': now.isoformat(), 'last_clean_playback_seconds': 600}}}
        assert incremental._sync_runtime_playback_health([item], cache, telemetry,
            min_playback_seconds=300, min_clean_playback_seconds=60, ttl_hours=24, now=now) == 1
        entry, expected = cache['42'], 'runtime_playback'
    else:
        # Includes legacy content_* due categories, which the merger prefixes
        # again, as well as the current content_check_reason output family.
        result = {'status': 'alive', 'tested_at': now.isoformat(), 'stats': {'width': 1920},
                  'details': {'content': {'measured': True, 'skipped': False}}}
        incremental._attach_capture_diagnostic(result, incremental._capture_skip('reuse_disabled'))
        previous = {'stats': {'width': 1920}}
        if kind == 'placeholder_recovered':
            previous.update(status='dead', error_type='placeholder_file',
                dead_checked_at=(now - timedelta(hours=2)).isoformat(),
                health_source='stream_sort_analyzer')
        entry = incremental._merge_content_result(item, previous, result, analysis_reason=kind)
        if kind == 'placeholder_recovered':
            row = entry['health_check_history'][-1]
            assert row['previous_status'] == 'dead' and row['terminal'] is True
            assert entry['content_recovery_required'] is False
            assert 'dead_checked_at' not in entry
        expected = 'content_' + kind
    assert entry['health_check_history'][-1]['reason'] == expected
    return item, entry, expected


@pytest.mark.parametrize('kind', ['content_ttl_expired', 'content_missing', 'missing', 'ttl_expired', 'placeholder_recovered', 'runtime_playback'])
def test_ordinary_history_producers_survive_canonical_encoding_and_report(kind):
    now = datetime.now(timezone.utc)
    item, entry, expected = ordinary_history_reason_case(kind, now)
    persisted = json.loads(storage._dump(entry))
    assert persisted['health_check_history'][-1]['reason'] == expected
    assert persisted['status'] == entry['status'] == 'alive'
    assert persisted['health_daily_rollups'] == entry['health_daily_rollups']
    if kind != 'runtime_playback':
        assert persisted['details']['capture_reuse']['reason'] == 'reuse_disabled'
        assert persisted['stats']['width'] == 1920
    report = incremental._build_health_report([item], {'42': persisted}, now=now,
        media_reason_counts={}, throughput_reason_counts={}, channels_selected=1)
    assert report['status_patterns']['unstable_streams'][0]['last_reason'] == expected
    assert report['observations']['history_rows'] == 1
    assert storage._dump(persisted) == storage._dump(entry)


@pytest.mark.parametrize('reason', sorted(incremental._CAPTURE_FAILURE_CODES |
    incremental._CAPTURE_SKIP_CODES | incremental._CAPTURE_LOCAL_CODES | {'reuse_ok'}))
def test_all_finite_capture_producer_reasons_survive_regular_persistence(reason):
    diagnostic = incremental._capture_skip(reason) if reason in incremental._CAPTURE_SKIP_CODES else {'reason': reason}
    entry = incremental._attach_capture_diagnostic({'details': {}}, diagnostic)
    assert json.loads(storage._dump(entry))['details']['capture_reuse']['reason'] == reason


@pytest.mark.parametrize('reason', [
    'content_unknown', 'content_url_changed', 'content_provider_missing', 'content_provider_changed',
    'content_dead_retry_pending', 'content_dead_ttl_expired', 'content_health_revalidation',
    'content_content_recovery_required', 'content_ttl_forced',
    'buffering_timeout', 'failover', 'health_monitor', 'max_retries_exceeded', 'manual',
])
def test_finite_content_and_playback_categories_survive_regular_persistence(reason):
    assert json.loads(storage._dump({'reason': reason}))['reason'] == reason


@pytest.mark.parametrize('reason', ['unrecognized_reason', 'content_unrecognized_reason',
    'reuse_arbitrary', 'runtime_playback_extra', 'content_content_content_missing',
    'content_http://user:reason-secret@example.invalid/live', 'runtime_playback token=reason-secret',
    'reuse_disabled\nAuthorization: reason-secret'])
def test_ordinary_reason_vocabulary_still_rejects_unknown_or_credential_text(reason):
    encoded = storage._dump({'reason': reason, 'details': {'reason': reason}})
    assert json.loads(encoded) == {'reason': 'other', 'details': {'reason': 'other'}}
    assert 'reason-secret' not in encoded


def test_scanner_forced_placeholder_content_reason_survives_encoding_and_report(pg_scan, monkeypatch):
    context = pg_scan
    context.store.current['42'].update(error_type='placeholder_file',
        content_checked_at=context.now.isoformat(), content_m3u_account_id=7)
    durations = []
    def probe(*args, **kwargs):
        durations.append(kwargs['settings'].get('analysis_duration_seconds', 5))
        return {'status': 'alive', 'tested_at': context.now.isoformat(), 'stats': {}, 'details': {}}
    monkeypatch.setattr(analyzer, 'analyze_stream', probe)
    content = Mock(side_effect=lambda base, *a, **kw: {**base, 'details': {
        'content': {'measured': True, 'tested_at': context.now.isoformat()}}})
    monkeypatch.setattr(analyzer, 'apply_content_analysis', content)
    result = context.run(bounded_capture_reuse=True)
    assert durations == [1, 5]  # placeholder gate, then mandatory full probe
    assert result['content_checked'] == 1
    content.assert_called_once()
    # The scanner itself assigned placeholder_recovered after phase requery.
    entry = json.loads(storage._dump(context.store.current['42']))
    history = entry['health_check_history']
    assert len(history) == 1 and history[0]['terminal'] is True
    assert history[0]['previous_status'] == 'dead'
    assert history[0]['reason'] == 'content_placeholder_recovered'
    assert entry['status'] == 'alive'
    item = {'id': 42, 'account_id': 7}
    report = incremental._build_health_report([item], {'42': entry}, now=context.now,
        media_reason_counts={}, throughput_reason_counts={}, channels_selected=1)
    assert report['status_patterns']['unstable_streams'][0]['last_reason'] == 'content_placeholder_recovered'
    assert report['observations']['history_rows'] == 1
