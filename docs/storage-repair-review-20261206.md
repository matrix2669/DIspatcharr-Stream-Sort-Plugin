# Astra accepted targeted review

**N1 is closed. Independent code review is accepted for the candidate identified below.** No new must-fix issue was found in this final targeted delta. Original R1–R10 source/design closures remain applicable. Source acceptance requires matching complete original CI for the final commit, and deployment retains its separate operational gates.

## Exact reviewed candidate

- Staged tree `733a3784b5a06ee02adb9d5358caf726ec9216a6`.
- Independently verified code fingerprint `b7f90d1ada80f86e74df69f0fc8f8a2849e7c4a34e4a9ef7cae336eabd804f1c`.
- Fingerprint algorithm is SHA-256 over sorted relative path, NUL, file bytes, NUL, using the complete repair2 code manifest. Every manifest file matches its staged blob and file hash.
- Comparison tree `0a25bdfdc8295bf5be3494ad9dee8012bfb1f04a`. The complete staged delta contains only storage.py and the two regression-test files.
- I computed the tree hash once from stage-0 index entries without writing Git objects/index, verified that the tree object already existed, then checked final staged equality against that exact tree. There were no unresolved index entries, unstaged tracked changes or staged whitespace errors.

## N1 closure evidence

[The ordinary vocabulary](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/stream_sorter/storage.py:57) now includes `placeholder_recovered` among the finite bases prefixed with `content_`. The canonical encoder therefore preserves `content_placeholder_recovered`. Attempt vocabulary, arbitrary-string rejection and credential redaction retain their earlier behavior.

I independently audited the literal outputs of `content_check_reason`, literal scanner overrides of `content_reason_by_id` and the unknown fallback. All12 current producer/fallback categories round-trip with their content prefix preserved. The only forced literal override remains `placeholder_recovered`. There are no uncovered current categories in that audited producer set. I also checked that `content_placeholder_recovered` remains outside the separate attempt vocabulary and that a credential-bearing lookalike still becomes `other`.

The new [scanner regression](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/tests/test_compatibility_repairs.py:442) starts from placeholder-dead state, runs the actual orchestration with mocked provider/media operations, observes the one-second gate followed by the mandatory full probe, completes measured content after phase requery, and checks the canonical history/report reason. It retains one terminal dead-to-alive row and alive terminal state.

The extended real-producer fixture matrices supply prior placeholder state and check cleared dead/recovery fields. The [SQL regression](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/tests/integration/test_postgres.py:991) covers phase and terminal writes, retained SQL history, reload/report, separate-stream legacy import and imported report for the placeholder category alongside the other reason cases. Unknown credential-bearing reasons remain rejected. I inspected this SQL code and the owner's completed SQL log.

This repair changes one finite category plus comments and regression coverage. It does not alter health classification, TTLs, scoring, retries, denominators, callback ordering, provider cleanup, lease/pool behavior or runtime defaults. Existing data whose reasons were previously erased is not reconstructed by this change.

## Tests actually executed by Astra

```sh
PYTHONDONTWRITEBYTECODE=1 /private/tmp/stream-sort-review-20261206/venv-django6/bin/python -B -m pytest -p no:cacheprovider -o addopts= -q --basetemp=/private/tmp/stream-sort-fixes-20261206/astra-accepted-focused-tests tests/test_compatibility_repairs.py -k 'ordinary or finite_content or finite_capture or canonical_jsonb or scanner_forced_placeholder'
```

**58 passed,25 deselected in0.10s.** This includes the new placeholder producer/report case, actual scanner orchestration regression, finite capture/content/playback categories, unknown/credential rejection and strict JSONB normalization/idempotence.

I additionally ran the independent current-caller category audit, staged whitespace check, final tree equality and manifest/worktree/staged fingerprint verification.

Owner logs inspected record178 focused local tests passed in21.16s and7 PostgreSQL16/Django6 SQL tests passed with39 deselected in0.47s. I did not rerun those database tests or a full suite. The parent's prior457 full-suite and45 standard/45 copied-pool passes belong to fingerprint `d622e874…e9a98ee`; they are prior-candidate evidence.

## Retained review conclusions and limits

R1–R10 remain closed at the source/design level recorded by the preceding review. R3's selected event-free/drained/stopped-executor procedure remains an operational boundary requiring evidence at execution. The clarified runbook imports originals at unchanged paths and keeps backup-copy identities distinct.

The original exact-commit CI run is pending and must validate the final committed candidate. The separately running native PostgreSQL17 rehearsal uses the earlier d622 snapshot and has no outcome claimed here. The planned targeted native PostgreSQL17 verification with46 cases on this final source also has no outcome claimed here. Earlier harness failures before tests provide no validation evidence.

Current installed-platform schema/import/idempotence/parity, fingerprinted backup restoration, native capacity/model/signal/lifecycle/pool checks, final callback drain and unchanged-source evidence, headroom assessment and human viewer/DVR coordination retain their documented deployment gates. Capture reuse remains disabled, detailed PostgreSQL observations enabled, and the post-cutover acceptance scan remains serial Analyze only.

No new optional framework work is required by this targeted repair. Review performed no source/Git mutation, live operation, SSH, provider request or agent delegation. Writes were limited to this report and private focused-test fixtures.



---

# Astra acceptance of heartbeat test correction

**Accepted for the scoped test correction. No must-fix issue was found.** The change removes the diagnosed marker/guard race and forces early background entry. All original assertions and timing parameters are preserved. Prior R1–R10 and N1 production-code review acceptance remains applicable.

## Exact reviewed state

- New staged tree `e7b86bae4f606195f194a15b750b3ce04a2734f0`.
- Comparison tree `733a3784b5a06ee02adb9d5358caf726ec9216a6`.
- Changed file is only `tests/integration/test_postgres.py`.
- Staged test Git blob `e79b826ab82f95cf2afcebd189261791c449a3fa`.
- Test file SHA-256 `366545a3e1659f94647acb8fe4ef465bf289206400b603c3562c3b593d378323`.

I computed the tree hash once from stage-0 index entries without writing Git objects/index and verified the existing tree object. The complete staged delta from the accepted tree is8 insertions and1 deletion in this existing test. No unresolved index entries, unstaged tracked changes or staged whitespace errors were found. Production code is unchanged from the accepted b7f candidate. The earlier full code/test fingerprint includes the older test bytes and therefore does not identify the whole amended candidate; use the new tree and test hashes above.

## Test delta and diagnostic proof

The [background heartbeat wrapper](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/tests/integration/test_postgres.py:739) now sets `background_entered`, waits for `batch_started` with a10-second deadline, sets `background_renewing`, then invokes the original heartbeat. The wait occurs before the original decorated heartbeat and its production `lease_io` guard.

The coordinator asserts `background_entered.wait(10)` before launching provider futures. Consequently, the test deliberately creates the early background invocation that made the previous check-once marker logic unreliable. An early call now waits outside the guard until the coordinator begins the batch. The coordinator can then receive the marker while it holds the batch guard, and the original heartbeat waits for that guard before opening its transaction.

I independently executed the exact amended wrapper extracted from the actual test AST, using the real decorated `PostgresStore.heartbeat` and `storage.lease_io` with a registered in-memory run and a transaction/cursor double. The controlled sequence verified:

1. Background entry occurs while `batch_started` is still false.
2. The original heartbeat has not been called at that point.
3. The coordinator acquires the real owner guard and sets the batch event.
4. The background marker arrives and the original heartbeat is invoked.
5. The heartbeat transaction double remains unentered while the coordinator holds the guard.
6. After guard release, the heartbeat completes and its thread joins without failure.

This is a deterministic handshake check with zero database/provider access. It corroborates the prior diagnosis, which separately forced the old wrapper to miss its marker for10 seconds. It does not add retrospective thread-trace evidence for the historical native failure.

## Assertion preservation

I compared assertion ASTs before and after the patch. All9 original assertions remain, with their conditions and multiplicities unchanged. Two assertions are added for background entry and waiting for the batch. All integration-test ASTs outside this one function are unchanged.

The worker marker wait remains10 seconds, background-renewal marker wait remains10 seconds, worker batch-start wait remains15 seconds, and the slow SQL remains `SELECT pg_sleep(2.3)`. The production two-second lock timeout is unchanged. Existing assertions still verify all101 results, no lost lease, matching lease owner,101 observation rows, zero terminal history/current rows and no provider-operation transaction.

There is no assertion deletion, weaker timeout or production synchronization change in this delta.

## Actual independent checks and limits

Executed by Astra for this consultation:

- Complete one-test staged diff inspection.
- Original/new assertion and surrounding test AST comparison.
- Deterministic in-memory execution of the exact amended wrapper and real production owner guard/decorated heartbeat.
- Test SHA-256, staged blob and exact tree verification.
- Staged whitespace and unresolved/unstaged-file checks.

All completed successfully. I did not run PostgreSQL, the whole integration suite, provider fixtures or host operations for this consultation. Parent final native PostgreSQL46-case validation and the positive archive/backup-restore schema fixture will supply database evidence. No outcome for those runs is claimed here.

The test correction is independently accepted. Source acceptance still requires complete original CI for the final exact committed candidate. Deployment retains the previously documented installed-platform, callback drain/source, capacity/model/lifecycle, backup and human viewer/DVR coordination gates. No R1–R10 or N1 production-code finding is reopened by this test change.

Review completed and stopped. The only file written is this private report. No repository file, Git state, live system or database was modified, and no agents were used.



---

# Astra bounded heartbeat-test diagnosis

**Confirmed a race in the test handshake.** The proposed interleaving can produce the exact `background_renewing.wait(10)` failure while the production same-owner guard behaves correctly. A deterministic private reproduction forced that ordering and timed out on the original handshake. The proposed test-only handshake eliminated that circular wait under controlled scheduling. Attribution of the particular failed PostgreSQL17 run remains consistent with this mechanism but lacks the thread trace needed for certainty.

## Scope and inspected bytes

Inspected only the failing integration test, its archive/heartbeat/transaction callers and supplied validation artifacts. The current [test](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/tests/integration/test_postgres.py:732) and [storage implementation](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/stream_sorter/storage.py:156) match their repair2 manifest bytes from accepted code fingerprint `b7f90d1ada80f86e74df69f0fc8f8a2849e7c4a34e4a9ef7cae336eabd804f1c`.

- storage.py SHA-256 `05bba4c84e6edfb0b6a5da9436f4f5f722fd73ee50d46b34ac9662b084943c2b`.
- tests/integration/test_postgres.py SHA-256 `56e98e5da1ddc3d7ee0c9b03558bac111707d0dead03f5a091eae7c8338e8766`.

This consultation retains the prior R1–R10 and N1 closures. It identifies a test synchronization correction.

## Exact failure mechanism

The [test heartbeat wrapper](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/tests/integration/test_postgres.py:738) checks `batch_started.is_set()` once, before calling the original decorated heartbeat. It sets `background_renewing` only if that check sees the batch flag.

The original [heartbeat decorator](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/stream_sorter/storage.py:148) acquires `lease_io(owner)` before entering heartbeat work. [lease_io](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/stream_sorter/storage.py:163) acquires the run's RAM lock. The original [heartbeat transaction](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/stream_sorter/storage.py:377) opens only after this coordination. Observation batches acquire the same guard before their transaction and fence.

A valid thread ordering is therefore:

1. The background lease thread enters the test wrapper while `batch_started` is false and skips the marker.
2. It is descheduled before acquiring the production RAM guard.
3. The coordinator acquires that guard for the archive batch, completes its initial fence and reaches the [test-injected fence hook](/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin/tests/integration/test_postgres.py:749).
4. The hook sets `batch_started`. The provider worker sets `worker_renewing` and waits for the same guard through `ensure_provider_work`.
5. The background thread resumes and waits for the guard, still without setting `background_renewing`.
6. The coordinator holds the guard while waiting up to10 seconds for that marker. The sole background loop cannot make another heartbeat call until the blocked call returns.

The coordinator now waits for a marker that can only be set by a later invocation, while the current invocation waits for the coordinator. The test's timeout breaks this circular wait by raising and unwinding the batch.

In this ordering the background heartbeat never reaches a database lock or SQL statement during the batch. The main thread fails before executing `SELECT pg_sleep(2.3)`. PostgreSQL's two-second lock timeout cannot diagnose this RAM/marker cycle. It is not evidence of a production heartbeat SQL timeout.

## Deterministic private reproduction

[Private fixture](/private/tmp/stream-sort-fixes-20261206/astra-heartbeat-repro.py) extracted and executed the original nested heartbeat wrapper directly from the actual test AST. It used the real decorated `PostgresStore.heartbeat` and `storage.lease_io`, with a registered in-memory run and an instrumented reentrant guard. Database transaction/cursor work was replaced by a double. An event-controlled pause at the legal boundary between the wrapper's check and the original decorated call forced the coordinator to win the guard.

Actual command:

```sh
PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=/Users/jarred/.codex/.chatgpt-projects/g-p-6a7c756fa9d08191aa57f7a36ba51886/Dispatcharr-Stream-Sort-Plugin /private/tmp/stream-sort-review-20261206/venv-django6/bin/python -B /private/tmp/stream-sort-fixes-20261206/astra-heartbeat-repro.py
```

| Controlled scenario | Background marker | Marker wait | Background transaction while batch guard held | Completion after guard release |
|---|---|---|---|---|
| Actual original wrapper | absent |10.010 seconds | false | succeeded |
| Proposed corrected handshake | present |0.000 seconds | false | succeeded |

Both scenarios completed with zero thread failures and all threads joined. The original scenario deliberately observed the false timeout result instead of aborting the fixture. The corrected scenario retained the10-second event waits and a2.3-second slow section while holding the guard. The slow section was an in-memory sleep. No SQL or database timeout behavior was simulated or independently validated.

The reproduction demonstrates a reachable test failure with healthy guard serialization. It does not depend on obtaining a lucky pass on a rerun.

## Smallest recommended test-only patch

Replace only the wrapper's marker logic:

```python
def heartbeat(instance, owner, *args, **kwargs):
    if threading.current_thread().name == "stream-sort-db-lease":
        assert batch_started.wait(10)
        background_renewing.set()
    return original_heartbeat(instance, owner, *args, **kwargs)
```

This waits for the batch before calling the decorated original and before acquiring any production guard. The marker is then emitted unconditionally for that background attempt. If the call arrives early, it waits outside the guard until the coordinator starts the batch. If it arrives after the batch starts, it marks arrival immediately.

Preserve all existing result, transaction, lease and row-count assertions. Preserve the two-second SQL lock timeout, `SELECT pg_sleep(2.3)`, the10-second marker deadlines and the existing15-second worker batch wait. Leave production heartbeat/storage code unchanged. A focused execution of this corrected integration test and the normal final validation profiles should establish the corrected test's database behavior.

## Supplied platform evidence and uncertainty

The local empty-clone failure summary records PostgreSQL17.12, an AssertionError and zero production plugin tables. It omits a thread trace and detailed failing-test traceback. The supplied consultation identifies the failed assertion as `background_renewing.wait(10)`.

The local final native summary records a restored full-core clone, full native PostgreSQL suite exit0 using Dispatcharr's custom adapter, PostgreSQL17.12 and zero production plugin tables after cleanup. The user reports46 cases passed there, final local459 unit plus46 standard/46 copied-pool passes, and earlier bulk import/schema/model/backup fingerprints passed on d622. Those are independent platform-validation results, and the later pass does not establish the earlier failure's cause.

The observed timing difference between empty and restored clones could affect whether the race is reached. I have no evidence that clone contents themselves are a correctness prerequisite. I also cannot exclude another environment failure in the historical run without its trace. The confirmed handshake defect is sufficient to explain the reported assertion under a valid schedule. The proposed correction addresses that defect without changing production synchronization.

## Completion

Diagnostic status is completed and stopped. No production source/test file, Git state, service, host, database or provider was changed or accessed for this consultation. No agents were used. The only writes are the private reproduction, this diagnosis and the stopped receipt.
