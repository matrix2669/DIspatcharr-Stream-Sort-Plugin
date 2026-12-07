# PostgreSQL repair validation — 2026-12-06

Historical rehearsal/source-validation record. The later [2026-12-07 production acceptance](storage-cutover-20261207.md) records completed cutover gates and current production state; retain the evidence boundaries below.

The current 0.3.7 fixes are integrated into the storage work branch. The independent review closes R1–R10 and the additional N1 reason-preservation regression. No production code, backend, schedule, service or provider operation was changed by the live-host rehearsal. Only isolated databases and private validation artifacts were created. No release/tag/registry promotion or deployment was performed.

## Reviewed inputs and source acceptance

- Original owning branch checkpoint: `7254a1556d55f54f7855e3a92a0d43db1db3258c`.
- Integrated released source: `c2a117f4c1e734443b53ba365ee80d5cf72c0d0d` (Stream Sort 0.3.7), including the reliability lock/fork/reentrant-transaction repair, display name, reset truthfulness and current-clock fixture.
- Independently accepted production-code candidate at tree `733a3784b5a06ee02adb9d5358caf726ec9216a6`, code/test fingerprint `b7f90d1ada80f86e74df69f0fc8f8a2849e7c4a34e4a9ef7cae336eabd804f1c`.
- A subsequently diagnosed test-only rendezvous race was corrected and independently accepted at tree `e7b86bae4f606195f194a15b750b3ce04a2734f0`; test blob `e79b826ab82f95cf2afcebd189261791c449a3fa`, SHA-256 `366545a3e1659f94647acb8fe4ef465bf289206400b603c3562c3b593d378323`. Production package bytes are unchanged from the accepted source review.
- See [independent acceptance and diagnosis](storage-repair-review-20261206.md). Final documentation edits do not change those production/test blobs. Original full **Tests** CI for the exact checkpoint is mandatory before deployment; GitHub's commit check runs supply its run/job provenance. Prior-SHA or local passes are not a substitute.

The untagged branch retains inherited version0.3.7 metadata. It does not replace the immutable0.3.7 release. Versioning/publication and deployment remain separate authorized operations.

## Completed local validation

Final Python3.13.7/Django6.0.10 validation: **459 full media/unit tests passed**, with one PostgreSQL module skipped only in that non-database invocation. The separately configured restricted-role PostgreSQL16 runs passed **46 standard-adapter cases** and **46 copied-installed-pool cases**, using psycopg3.3.9, django-db-geventpool4.0.8 and gevent26.9.0. Warning-as-error compilation, whitespace checks, standards reconciliation and governed-project validation pass.

CI profiles require full media/unit checks on Python3.12/3.13/3.14 and restricted-role PostgreSQL16/Django4.2 baseline plus PostgreSQL17/Django6/Python3.13 and3.14. Never run the destructive integration module against production.

## Current installed-platform rehearsal

Installed Dispatcharr0.34.1/Python3.13.18/PostgreSQL17.12 was exercised through its actual management-command pooled backend. Routing closed/removed the isolated process's alias-keyed pool and asserted the database name before clone work. Native backup's connection arguments and schema-clean operation were separately guarded to the restore clone. No service-worker pool was cleared.

The full-data rehearsal used the d622 repair snapshot, immediately before the last finite placeholder-reason addition; the source change after that snapshot was that category and its tests, followed by the test-only handshake fix. All bulk import/backup conclusions below are evidence for the stated snapshot, not a claim that an untested SHA was run. Final source was subsequently exercised by all46 native SQL cases and positive schema3 backup/restore.

Private operation `stream-sort-fixes-20261206-2` passed all ten stages, with both clones removed and no cleanup warnings:

- Restored a frozen full Dispatcharr dump; no second production dump was taken for retries.
- Passed all45 SQL cases then present on the actual current server/runtime.
- Explicitly initialized schema3 and exercised actual Stream model saves. Successful media persistence retained audio_streams, audio_language and an unowned field; dead results cleared stats as required.
- Imported4315 stream current records,348575 history rows,142608 daily rollups and2157 playback records, plus2060 sort runs/33865 channel records. Fresh legacy import took357.736s. The snapshot includes93 unscoped legacy sort-day rows and194 sort snapshots.
- Repeat import took5.335s and left every plugin-table count/fingerprint unchanged. Final stable source receipts matched.
- Native built-in backup creation/restoration reproduced every plugin-table fingerprint. Archive111671611bytes, SHA-256 `351f54797bbe40b07467c4c6f0f412dccfbf301742b3b2e5946f7bb99063dd5f`.

Private final operation `stream-sort-fixes-20261206-5` used final production code and the corrected deterministic test. It restored only core schema plus the small settings fixture to limit writes, passed **all46 native SQL cases**, seeded explicitly synthetic archive/run records with zero provider requests, then restored the actual built-in backup and matched every plugin-table fingerprint including **non-empty stream_sort_observation and stream_sort_observation_run**. Both clones were removed; no cleanup warnings. The small fixture archive was34210bytes. This is deliberately a fixture-sized archive, not the projected production backup size.

All completed live-host operations verified **zero production Stream Sort tables afterward**, no provider probes and no backend selection. Private runtime files, dumps and fixture data remain outside Git under `/data/validation/stream-sort-fixes-20261206-*`.

## Failed-attempt accounting and test correction

The first harness attempt stopped before tests because its private pytest bundle omitted py.py. It cleaned up its clones. The dependency bundle was corrected before the successful full-data rehearsal.

An empty-clone final follow-up produced45 passes and one synchronization failure waiting for a background heartbeat marker. A full restored-core follow-up passed46. Those different results alone did not establish a cause. Astra then independently forced a reachable race in the test handshake: the heartbeat could check the batch marker too early and block on the lease guard, while the coordinator held that guard and waited for an unset heartbeat marker. This is consistent with the failure; the failed run had no thread trace proving its exact ordering.

The test now rendezvouses before entering the production guard and deliberately forces early background arrival. All9 original assertions and the10-second waits,2-second database lock timeout and2.3-second slow SQL remain, with2 stronger synchronization assertions added. No production lease code was changed for this issue. The corrected local standard/copied-pool and final native46-case runs pass.

## Remaining operational acceptance

The [coordinated cutover runbook](postgresql-cutover.md) and ADR-026 remain mandatory. Before activation, refresh disk/WAL/backup headroom and exact source/package/configuration, verify native capacity release/cancellation and worker lifecycle under the accepted candidate, obtain viewer/DVR coordination, and prove callback drainage/stopped executors and unchanged original-source receipts across final import/settings selection. Rehearsal snapshots cannot prove that future boundary.

Keep capture reuse disabled and detailed observations enabled for PostgreSQL. The post-cutover scan remains serial Analyze-only, without forced TTL/reset/sort. Actual scan runtime, write/WAL/backup growth and usefulness of retained telemetry remain to be measured. Successful import duration or synthetic/local tests are not evidence of scan speedup or physical Ceph I/O savings. Do not silently fall back to stale JSON after a database error.
