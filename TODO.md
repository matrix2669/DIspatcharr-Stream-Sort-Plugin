# Stream Sort TODO

- [ ] Complete approved beta.2 exact-commit CI, dev publication and installation verification for the independently reviewed reliability-lock fix. Local validation: 177 tests pass.

- [ ] Add a Dispatcharr-supported playback exclusion mechanism if core exposes one; keep current dead-stream handling report-only and non-destructive.
- [ ] Simplify the settings UI and scoring, possibly using select boxes with values from -5 to +5.
- [ ] Add multi-line input boxes for prefix rules.
- [ ] Consider an optional scheduler pause while streams are actively playing.
- [ ] Evaluate provider-aware TTL spreading only if stream-level concentration reports show specific accounts are being hammered.

## Storage/capture adoption follow-up after the 2026-10-30 rehearsal

- [x] Add bounded, credential-free acquisition/local-validation rejection telemetry, available bytes/time/rate and required/FFprobe sample duration with explicit unknowns. Diagnostics do not enable reuse.
- [ ] Measure actual decoded playable duration and peak memory separately; FFprobe sample-duration diagnostics are not those measurements.
- [ ] Validate raw-capture vs existing remux/direct metadata, video bitrate and content/throughput results with controlled repeated fixtures, separating PostgreSQL-only performance from capture reuse. Instrument actual provider openings: the completed sequential trial counted 23 logical helper attempts in each arm and two throughput statuses differed. Capture reuse remains off pending acceptance.
- [x] Verify operational cooperative cancellation, the installed automatic-backup path and a deliberate recovery plan preserving PostgreSQL-only observations in an archive. Native create/restore and table fingerprints pass in clones; PBS coverage is operator-confirmed.
- [ ] Separately authorize and execute production installation/cutover with capture reuse off, then verify the next scheduled archive. Keep the explicit no-lossless-JSON-export limitation and deliberate recovery boundary; the clone rehearsal is not an older-plugin downgrade.

## Richer PostgreSQL observation archive — ADR-025 implementation

- [x] Retain immutable normalized metadata/details per actual FFprobe attempt beyond the seven-observation smoothing window, including declared/calculated bitrate provenance, rational FPS and allowlisted track/color/interlace metadata. Do not alter the smoothing/scoring window.
- [x] Retain numeric content observations and available black/freeze markers/decoder-progress duration per actual attempt, including retries. Preserve terminal-health semantics and distinguish unavailable from measured values.
- [x] Copy throughput bytes, `elapsed_seconds`, measurement source and sanitized edge attribution into historical observations; reconcile the current `duration_seconds`/`elapsed_seconds` history gap.
- [x] Link attempts to run/stream/provider/profile identities and numeric selected-channel attachments; retain effective numeric configuration/tool/package provenance once per run.
- [ ] Add queue/capacity-wait timing only through explicit instrumentation if evidence warrants it; no extra probes.
- [x] Define bounded payload/buffer and batched insert behavior independently from report/scoring eligibility, with no automatic age pruning during evaluation.
- [ ] After coordinated schema3 cutover, compare collection volume/flush costs, scan runtime, actual PG/WAL/backup size and field usefulness. Choose reduced collection/pruning only after this evaluation; no raw media/full packet/unredacted output retention.
- [ ] Rehearse schema2->3 on the installed platform and validate a fresh built-in backup containing archived attempts before production acceptance.

## Event Channel Stream Monitor supplement

Status: Event-only probe policy accepted in ADR-027. The monitor, event-window gate, override, and scoped request API are pending.

- [ ] Prototype a read-only event eligibility view using Dispatcharr program data and optional configured stream-name rules. Treat an actual event interval as evidence and reject generic numbered slots and placeholder or preview entries. Teamarr is optional.
- [ ] Replay the EPlusTV Events workload and the three observed mixed-source channels. Record missed or correctly suppressed probes, the time of the first eligible check, and recoveries around event start. Preserve normal eligibility for linear backups, and tag off-window skips separately from completed probe results.
- [ ] Settle the first-probe lead time, late-start follow-up, and refresh eligibility for a new event under ADR-027. Close the queue defaults and lifecycle parameters listed in ADR-016. The contract needs explicit stream eligibility within a validated channel scope as well as an expiring request and durable status. Admit requests behind active work with a finite maximum depth, return a clear queue-full result at that limit, and reserve provider capacity only at execution.
- [ ] Implement ordinary manual and scheduled event gating plus a separate scoped troubleshooting Analyze override. Keep event interpretation in the supplement. The supplement submits requests through the supported API without changing saved UI settings, probing feeds, or editing channels, attachments, or EPG. Start with serial checks. For channels ordered by Teamarr or another external owner, request Analyze Only. For channels Stream Sort owns, the request may also ask it to sort. Stream Sort applies its normal lease, probe, capacity, cancellation, and retry rules.
- [ ] Verify that health reports list every current channel attachment for each stream so operators can correlate results with event channels. Record event identity, affected streams and channels, signal source, intended and actual trigger times, request identity, and queue/completion outcomes. Use archived attachments when attributing historical probes.
- [ ] Validate event start and end, preview and generic titles, name matching, missing or stale guide data, duplicate attachments, mixed channels, queued work that expires, and the manual override before enabling the policy on any installation.

## Reopened PostgreSQL cutover review — 2026-12-06

- [x] Preserve current 0.3.7 release fixes/name/compatibility and resolve reliability integration against the prepared storage branch.
- [x] Resolve the seven P1 and three P2 items in [the independent review](docs/storage-independent-review-20261206.md), with regression tests and independent verification; the event-cutover gap may be satisfied by a proven event-free/drained boundary.
- [x] Carry forward the already released current-clock fixture correction and add repeatable current-stack coverage (Django 6 / current pooled adapter; installed PostgreSQL 17.12 acceptance remains separate).
- [x] Refresh data/clone/WAL/backup headroom; rehearse schema 3, fresh import/idempotence, callback boundary, metadata preservation, lease contention, reservation cleanup and fingerprinted native backup/restore on the current platform. Completed in current-platform repair validation and the 2026-12-07 coordinated cutover.
- [x] Verify accepted exact source/artifact and original complete CI, coordinate viewers/recordings, execute PostgreSQL schema3 cutover and serial Analyze-only acceptance (capture reuse off, detailed observations on). See [2026-12-07 production record](docs/storage-cutover-20261207.md); one scan is not a matched performance comparison.

Historical 2026-12-06 review-only checkpoint (superseded by the completed operational items above and the production record): no implementation or production change had occurred at that review boundary. Earlier acceptance is historical. [Current findings and test outcomes](docs/storage-compatibility-review-20261206.md).

### Repair handoff

The 0.3.7 integration and R1-R10 source/regression work are implemented under ADR-026.402 full media/unit and40+40 standard/copied-pool database cases pass locally. Check off final repair acceptance only after the finished Astra verification and original exact-head CI; current-platform rehearsal, callback-drain evidence and viewer coordination remain open operational gates. No deployment or registry/source promotion was performed.

### Accepted repair and validation checkpoint

Astra closes R1–R10 and N1; the separately confirmed test-handshake race is corrected without changing production lease behavior. Final local459+46+46 and native46 SQL cases pass. Isolated full-data import/idempotence, actual metadata saves and fingerprinted native backup restoration pass; positive schema3 archive rows also restore. [Exact evidence, failed attempts and remaining operational gates](docs/storage-repair-validation-20261206.md). Original complete exact-checkpoint CI is required before deployment; do not substitute a previous run. No provider scan, backend activation, service reload, registry change or release has occurred.

### Post-cutover evaluation

- [ ] Compare normal scheduled PostgreSQL runs by due-work count/phase duration, archive flush cost, relation/WAL growth and storage latency before claiming runtime or physical Ceph I/O improvement. Keep current TTL/retention/capture controls until evidence supports a separately approved change.
- [ ] Evaluate reducing or migrating scheduler control/history JSON rewrites: cutover observed 20,000 entries / 3,783,731 bytes. Keep necessary ownership/generation/status semantics; do not silently discard history or change retention in this completed deployment.
- [ ] Verify the next automatic daily backup contains schema3 current/history and non-empty observation/run records; retain the distinction between native restored-clone proof and an untested PBS/LXC restoration.
- [ ] Complete the separate bounded-capture fallback/throughput-equivalence gate before enabling reuse.
