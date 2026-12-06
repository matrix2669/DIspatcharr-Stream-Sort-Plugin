# Storage cutover compatibility review — 2026-12-06

Historical initial review. The [accepted corrective review and validation](storage-repair-validation-20261206.md) supersedes its source-level hold; operational activation gates remain.

This is a review of the prepared implementation, not a production deployment or renewed source acceptance. No service reload, provider probe, production schema change, backend change, schedule edit or data reset was performed.

## Reviewed identities and current state

- Prepared owning branch: `feature/storage-efficiency-review` at `0fbe9ed72e00638fdfd92aaee915b3a1fe8b8e02`; runtime implementation `329ba52c15198fa16a098b0788c858fcb6f755b9`. ADR-023/024/025 and the original schema-3 review/CI remain historical evidence.
- Refreshed Stream Sort `main` and `dev`: `c2a117f4c1e734443b53ba365ee80d5cf72c0d0d`, released version `0.3.7`. Both include reliability repair `65095dde337e78df214c810f864d18c3cbb5b7ee`, absent from the prepared branch.
- Installed Dispatcharr: `0.34.1`, image `sha256:3716ebb0aba133fe8b3d311505dc49966b7fddff742d9ab710ccd19d04658195`. Installed source was copied read-only for review.
- Installed runtime: Django `6.0.10`, psycopg `3.3.9`, django-db-geventpool `4.0.8`, gevent `26.9.0`, PostgreSQL `17.12`.
- Installed Stream Sort: enabled, managed, version `0.3.7`, manifest version 0. Storage/capture/archive controls are absent and no `stream_sort_%` production tables exist. PostgreSQL has not been selected. Installed reliability.py SHA-256 `2cc301e208ad9a202caa56acea2a9ae9cb07cbd2e4ee963ef52f236babe4d3c8` exactly matches refreshed release source.
- Schedule remains `18 * * * *`. Backup task is enabled and last ran `2026-12-06T08:00:00Z`; three recent daily archives are approximately 80 MB each. This is current backup activity, not a fresh restore proof.
- Database size approximately 1.08 GB; `/data` has approximately 10.15 GB free. Analysis JSON is 356,302,572 bytes, sorting report 92,057,668 bytes, reliability JSON 5,108,532 bytes and schedule state 3,783,372 bytes. Snapshot sizes are logical bytes, not measured Ceph I/O. Migration/clone/WAL/backup headroom must be checked against current data before execution.

## Confirmed release-divergence findings

1. **High — old reliability locking returns if this archive is installed unchanged.** The prepared `reliability.py` still takes blocking exclusive flock and permits a resolver to reenter the same JSON transaction. A local nested-event fixture hangs until a two-second subprocess deadline kills/reaps it. The released repair implements bounded lock acquisition, ordered nested operations, fork safety and truthful reset failures. Preserve that repair while integrating PostgreSQL event handling; copying the release file wholesale would discard the branch's PostgreSQL integration. PostgreSQL selection alone does not justify reintroducing the bug during the JSON migration window or later JSON use.
2. **Release compatibility — candidate metadata predates current installation.** The old candidate identifies itself as `Dispatcharr Stream Sort` `0.3.7-beta.1`; the installed release is `Stream Sort` `0.3.7`. Carry forward the accepted display name, compatibility policy, reset handling, tests and release metadata before building the next candidate. Do not redeploy the historical ZIP or treat its CI as proof of a newly combined revision.
3. **Validation — one old fixture has aged beyond retention.** The full local media/unit suite produced 362 passes, one failure and one skipped PostgreSQL module. `test_provider_attributed_playback_reuses_profiles_but_not_other_providers` fails at `tests/test_incremental.py:861` because its fixed observation date is now older than the 90-day history window. Current release source already fixes it by using current UTC time. This is not evidence that production attribution is broken; carry forward that test correction.
4. **Dependency coverage — old test constraints exclude installed Django.** `requirements-dev.txt` permits Django `<6`, and the PostgreSQL workflow uses PostgreSQL 16. Installed Django 6 passes the additional checks below, but repeatable required validation should cover the supported current stack before cutover. The full installed platform remains a separate acceptance gate.

## Independent platform review

Astra xHigh completed a read-only review of the prepared source and the copied installed integration paths. Its [full findings and evidence](storage-independent-review-20261206.md) identify seven high-priority platform/storage findings and three medium-priority correctness/reporting findings. These are additional to the released reliability repair above. The coordinator inspected the reported persistence, lease, reservation, metadata and report call paths; only the review's stated in-memory reproductions and local suites were executed. Source-derived interleavings are not claimed as observed production incidents.

- P1: native reservation-release failure is ignored, and local ownership is cleared prematurely. A stranded counter can block a later viewer.
- P1: FFmpeg negative-infinity audio volume becomes invalid JSONB in regular evidence/imports. The sanitized attempt archive does not protect the separate current-state path.
- P1: final JSON import and PostgreSQL selection lack a verified drained playback-event boundary. Atomic legacy writes after the import snapshot can be missed. A proven event-free/drained interval is an alternative to implementing a callback barrier.
- P1: regular current/history/imported evidence can retain redirected URL user information or raw FFmpeg errors; attempt-archive redaction is insufficient. This is a source-reachable risk, not evidence that live credentials were found.
- P1: core/phase persistence can contend with its own heartbeat and spuriously lose an otherwise valid lease. The prior observation-batch repair does not cover every fenced transaction.
- P1: parallel workers can exhaust the current process-local database pool while retaining checkouts across waits/probes and holding the renewal guard. The proposed serial acceptance avoids this interleaving but does not fix supported parallel operation.
- P1: successful core metadata replacement can delete Dispatcharr 0.34 audio track/language fields. Preserve playback-owned fields while maintaining the accepted dead-health contract.
- P2: concurrent PostgreSQL playback callbacks can lose a state increment when timestamps precede serialization.
- P2: PostgreSQL health reports omit media/throughput due-reason counts.
- P2: preflight skips are labeled as direct FFprobe observations without an explicit operation-started distinction. These remain logical function-call rows, not measured network openings.

The installed loader supports the existing implicit manifest schema 0; no mandatory capability manifest conversion was identified. Native tracked background tasks, persistent-service leadership, capability declarations and bounded task-result broadcasts are separate improvements. Host task launch acknowledgement must not be confused with background scan completion.

The merge dry run against current release source reports content conflicts in reliability.py, CHANGELOG.md, DECISIONS.md and WORKSPACE-STANDARDS.yaml. No merge or source modification was performed. Registry dev/main both advertise immutable v0.3.7 at c2a117f; neither registry was changed.

## New local validation

Source/tests were not changed for these checks. Isolated virtual environments and disposable local PostgreSQL clusters were used; destructive integration tests were never pointed at Dispatcharr.

- Full media/unit suite with media fixtures required: **362 passed, 1 failed**, PostgreSQL module skipped because that run had no database configured. The failure is the known expired fixture above.
- All **33 PostgreSQL cases pass** using Django 6.0.10 and psycopg 3.3.9 on local PostgreSQL 16 with the standard Django adapter.
- All **33 PostgreSQL cases also pass** through the copied installed Dispatcharr pooled adapter, matching django-db-geventpool/gevent versions, with Django 6.0.10. The isolated harness supplies the `Logger.trace` extension normally initialized by Dispatcharr. Initial harness import/logging setup errors occurred before test execution and were corrected; neither was a plugin failure.
- Warning-as-error compilation, standards reconciliation and governed-project validation pass.
- These tests do not prove Linux/uWSGI/gevent-monkey-patched execution, plugin capability context propagation, PostgreSQL 17.12 migration/import/backup restoration, live cancellation/capacity handling or physical I/O/performance.

## Operational boundaries retained

Keep capture reuse disabled and detailed PostgreSQL observations enabled. After repairs and exact-revision review/CI, rehearse explicit schema-3 initialization/upgrade, fresh-data import/idempotence, ranking parity, cooperative cancellation and built-in backup/restore on the current installed platform. Keep transactions short and provider work outside locks; no silent fallback to stale JSON. Only then consider the coordinated production cutover and serial Analyze-only acceptance scan. Existing viewer/recording coordination remains required before any disruptive reload; elapsed time is not clearance.

The previous temporary local candidate directory is no longer present. Git source/provenance survives; build and byte-verify a new archive after integrating repairs and passing exact-revision acceptance. Historical archive fingerprints are not proof that an artifact is currently available.

## Disposition

**Hold cutover.** The PostgreSQL architecture remains viable on the current libraries, but the old candidate is not deployable unchanged. Integrate the current release into an isolated candidate, resolve the findings with regression coverage, obtain independent targeted verification and full exact-revision CI, then perform the current-platform rehearsal. Existing source/review/CI is preserved as historical evidence. This review records recommendations, not approval of new source behavior, policy changes, deployment or publication.
