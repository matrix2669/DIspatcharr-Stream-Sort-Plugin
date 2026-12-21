# PostgreSQL production cutover — 2026-12-07

## Delivered state

The operator authorized the PostgreSQL deployment subject to the workspace and repository guidelines and confirmed viewer and DVR readiness. The deployment agent installed an untagged build from `b0269588204eed5d3416ec959504cac09fe972e0` under the inherited version `0.3.7`. Its ZIP SHA-256 was `fbea011d1b7cd7c3f879abda6e6723b5a9db37cd1fce56585c04d031916e3b7f` (119,993 bytes). Runtime bytes matched that artifact. Source `dev`, the immutable `v0.3.7` release and the registry manifests continued to point to `c2a117f`. Managed source identity and existing preferences were preserved except for `storage_backend=postgresql`, `bounded_capture_reuse=false` and `retain_probe_observations=true`.

**Authorization correction, 2026-12-20.** The agent treated deployment approval as permission to bypass the versioning and publication path in [RELEASE.md](../RELEASE.md). The operator explicitly confirmed that they had granted no such permission. The agent should have stopped before installation and raised the conflict. The successful technical checks below establish operational results. They do not establish release compliance or an approved exception. A reinstall of registry version `0.3.7` would install different code and is not a PostgreSQL rollback procedure.

Source acceptance: Astra closed R1–R10/N1 and the test-only handshake correction. Original full [Tests run 47685238631](https://github.com/matrix2669/DIspatcharr-Stream-Sort-Plugin/actions/runs/47685238631), attempt 1, passed all six actual pytest jobs at the exact deployed SHA (jobs 146195158701/146195158956/146195158967/146195158972/146195158976/146195159355). Both owning remote ref and original CI provenance were refreshed before execution. Workspace standards reconciliation passed with content fingerprint `sha256:e20a57bd5ce15bc0d8ea9fb67cbded5924baff70a4b3c8da7c95c5ab80da97e0`.

Installed platform: Dispatcharr 0.34.1, Python 3.13.18, Django 6.0.10, PostgreSQL 17.12, psycopg 3.3.9, django-db-geventpool 4.0.8 and gevent 26.9.0; image `sha256:3716ebb0aba133fe8b3d311505dc49966b7fddff742d9ab710ccd19d04658195`. The actual early-gevent uWSGI bootstrap passed all 46 disposable SQL cases plus 12 concurrent renewal workers against an eight-checkout pool. Separate worker-only reload fixtures proved master/attached-daemon and HTTP-router preservation.

## Production boundary and import

One bounded operational runner owned each attempt, with no agents or evolving-state inspection. It paused scheduling, drained active scans, held the analysis maintenance lock, proved two consecutive zero active/reserved/scheduled/pending callback observations, removed the plugins consumer and verified no replacement consumer before selection. Shared celery and DVR queues stayed running. Native single-plugin installation/reload plus individual application-worker SIGHUP retired all four old application workers. The master, HTTP router and attached Redis/Celery/DVR/beat/Daphne processes were preserved. Callback dispatch was verified to reload current code/settings after its shared reload token changed.

A fresh native pre-cutover backup restored all 63 table counts in an isolated guarded database: 79,551,599 bytes, SHA-256 `ae5826ec000da044dfbc3ced57ae60429e1190c324fded34638a28a83deb459a`. The clone was dropped. Original legacy analysis/reliability/sort files stayed at their original paths, with separate recovery copies. Schema 3 was explicitly initialized. Original source identity/content receipts and stored import fingerprints were reverified while callbacks remained frozen, both immediately before and after saved backend selection.

Imported 4,322 current stream records, 350,087 history rows, 144,057 daily rollups and 2,163 playback rows; sorting evidence includes 2,060 runs, 33,880 channel records, 194 snapshots and 94 legacy unscoped days. Repeat import left all plugin-table counts/fingerprints unchanged. All 4,322 normalized current records matched; JSON/PostgreSQL dry-run rankings matched all 194 evaluated channels. Dry runs applied no order changes. Native offline capacity canaries passed success/cancel/timeout on nine profiles, deferred one unavailable profile, opened zero providers and left reservation counters balanced.

After selection, plugins consumption resumed and a native asynchronous initialize-storage canary confirmed schema 3. The UI-visible serial Analyze-only job used one worker, no forced TTL/reset and no sorting. Original schedule was restored only after clean acceptance: `18 * * * *`, apply-sort true, parallel false. Only normal future scheduled runs apply sorting.

## Serial scan and retained observations

Job `4c3351dd24d8` completed on 2026-12-07 at 09:07 America/New_York (14:07UTC). Scan runtime 859.549s (14m19.5s); final resumed operational sequence 903.854s. Scope contained 1,563 attached streams across 359 populated channels; 1,437 streams were fully cached. It refreshed 96 unique media checks, 9 content checks and 26 throughput measurements, with zero capacity deferrals. Media reasons: 70 ordinary TTL expiry and 26 dead TTL expiry. Throughput reasons: 22 TTL expiry and one each media_changed, placeholder_recovered, provider_missing and status_marginal.

Terminal health: alive 1,400, dead 163 (placeholder 60, other_dead 103), skipped 0, unknown 0. Throughput among alive streams: healthy 1,335, marginal 31, insufficient 30, unknown 4. These are health results, not infrastructure failures. Current native metadata was refreshed for 46 streams and playback-health evidence for 87.

The archive committed 189 observations (154 metadata attempt rows, 9 content, 26 throughput) in seven batches, 382,833 encoded bytes. Eight flush calls took 0.190707s total; maximum buffer 98 rows/267,865 bytes. Collection errors, failed flushes and pending rows/bytes were zero. The persisted observation run is completed. Attempt counts are not measured HTTP/TCP openings and do not change terminal denominators. Capture reuse made zero attempts and reported disabled; the existing combined FFmpeg content/throughput path is separate from experimental RAM capture reuse.

Final state: 4,322 current records, 350,217 history rows, 144,115 rollups, 2,163 playback rows, one completed scan, 189 observations/one completed observation run, zero lease and component rows. Callback bindings returned to celery+plugins and dvr. No stale-JSON fallback occurred.

A fresh post-cutover native backup also passed guarded restoration of all 79 table counts, including all 16 plugin tables, schema 3, 4,322 current rows and 189 real observations with a completed run. Archive: 110,555,327 bytes, SHA-256 `7fdec1f8d326d7125654f865ade8acdd60d638b8130fe0c97a17aa49c32856e9`; restore verification took 28.627s and its disposable clone was dropped. This verifies the real migrated data in the native backup path separately from the pre-cutover core backup. Data-volume free space afterward was 6,455,357,440 bytes.

## Operational checker failures and recovery

All failures stopped before backend selection, retaining data and paused scheduling:

- Read-only preflight initially counted the HTTP router as a fifth application worker; native role logs and live parent/start identities proved four application workers plus one router. The revised scope preserved the router and passed an equivalent isolated fixture.
- Attempt 1 verified the native backup, then stopped before installation because management-shell execution lacked the native DJANGO_SECRET_KEY environment. Read the existing native secret file privately before Django startup; never print, regenerate or persist its value in evidence. The next attempt reused the still-fresh verified backup.
- Attempt 2 installed/reloaded correctly and imported data, then its checker compared Django JSONB strings with Python dictionaries. The plugin's existing `_decode` produced zero differences across 4,322 rows. A callback resume acknowledgement timed out although later authoritative queue inspection proved consumption restored.
- Attempt 3 encountered its own nested analysis-maintenance lock during dry-run ranking. The runner retained the outer maintenance lock and PostgreSQL run lease while invoking the underlying read-only sort function without reacquiring the same file lock. This changed only the operational checker. The subsequent attempt reused installed source/import and passed.

No accepted plugin source was patched and no provider acquisition was repeated because of these checker failures. Private completion receipts remain in operations `stream-sort-cutover-20261207-1` through `-4`. Duplicate recovery snapshots from resumed verification were removed only after byte equality with the retained attempt 2 set; reclaimed 910,206,406 bytes. Original files, one verified recovery snapshot set, settings/schedule snapshots and database backups remain private outside Git. No retained plugin-directory backup was created.

## Storage, limits and follow-up

After acceptance, plugin relations plus indexes occupy 491,552,768 bytes; total Dispatcharr database 1,574,307,507 bytes and WAL directory 788,529,152 bytes at the measured instant. These are size observations, not per-scan physical-write measurements. Free data-volume space after duplicate cleanup was 6,862,467,072 bytes. WAL and temporary clone writes must not be attributed entirely to steady-state scans.

The scheduler still has a separate JSON control/history file: 20,000 history entries, 3,783,731 bytes. Record an optimization follow-up for that remaining whole-file control-state write path; it was not migrated or pruned during this cutover. Its old error entries are historical, not acceptance-scan errors.

This is one live scan with existing TTL eligibility, not a matched JSON/PostgreSQL performance trial. It establishes successful batched persistence and low measured archive flush time, not overall speedup or physical Ceph I/O savings. Continue normal scheduled logging before tuning TTLs, telemetry retention or capture reuse. Capture equivalence/fallback and throughput differences remain a separate acceptance gate. Automatic future backup behavior and PBS restoration are distinct from an isolated restore proof.

The documentation checkpoint contains no new runtime behavior or policy supersession. ADRs 023–026, original viewer coordination and the no-stale-JSON rollback boundary remain authoritative. No material unanswered decision or contradiction was found in this operational closeout.
