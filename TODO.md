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

## Draft: Event Channel Stream Monitor supplement

Status: Draft and deferred until Stream Sort's base analysis, retry, TTL, reporting, scheduling, and sorting behavior has accumulated clean operational evidence.

### Goal

- Determine whether streams that are expected to be offline between scheduled events materially distort Stream Sort's dead-stream reports and TTL recommendations.
- If the evidence supports it, create a separate supplemental plugin that monitors event channels and asks Stream Sort to analyze those channels before their events, requesting sorting only when Teamarr or another owner is not already responsible for channel order.
- Keep EPG interpretation, event-name matching, and event scheduling outside Stream Sort so Stream Sort remains responsible only for standard scoped analysis and sorting.

### Proposed ownership boundary

- The Event Channel Stream Monitor owns event-channel configuration, EPG lookup and interpretation, optional stream/channel-name matching, pre-event timing, duplicate-event handling, and trigger history.
- Stream Sort owns FFprobe and FFmpeg checks, retries, provider capacity, TTL evidence, health and throughput history, scoring, and `ChannelStream.order` changes.
- The supplemental plugin does not perform media probes, mutate Stream Sort settings, import private Stream Sort implementation functions, or create, delete, match, rename, regroup, or reassign channels, streams, or EPG data.
- Teamarr-managed event channels may remain in Stream Sort's Analyze Only scope so Teamarr can consume current probe evidence without Stream Sort changing their order. A future monitor may replace hourly checks with event-aware requests when the retained evidence justifies that change.

### Proposed workflow

- Allow operators to define event-channel scope through explicit channels or groups; use EPG scheduling as the primary timing signal and optional name patterns only as a configurable fallback or discovery aid.
- Monitor upcoming events and submit a scoped Stream Sort analysis request early enough to complete initial probes and immediate retries before the broadcast starts; request sorting only for channels whose ordering is not externally owned.
- Submit channel IDs through Stream Sort's supported external contract without changing Stream Sort's saved UI filters or schedule.
- Default supplemental scheduled work to serial checks unless later evidence supports parallel execution.
- Leave the latest Stream Sort result cached between events; the next pre-event request establishes fresh health and order without teaching Stream Sort an event-specific health state.
- Record the event identity, affected channels, schedule source, planned and actual trigger times, Stream Sort request identity, queue outcome, completion outcome, and any missed-event reason.

### Stream Sort prerequisites

- Preserve a supported external entry point for scoped analysis with optional sorting, as defined by ADR-016.
- Record every current channel attachment for each stream in health reporting so current dead-stream results can be correlated with event channels and a stream attached to multiple channels is represented accurately.
- Return durable request state that lets the supplemental plugin distinguish queued, running, completed, rejected, expired, canceled, and failed work.

### Queue and safety expectations

- Queue an external request behind an active Stream Sort scan instead of returning busy solely because the execution lease is held.
- Enforce a configurable finite maximum queue depth; return a clear queue-full/busy result only after that limit is reached.
- Execute every queued request through Stream Sort's existing execution lease, cancellation, provider-capacity, viewer-protection, retry, checkpoint, and sorting safeguards.
- Do not let queue admission reserve provider capacity before the request starts.
- Define request deduplication, ordering, expiration/deadline behavior, restart persistence, cancellation ownership, and the exact default queue depth before implementation.

### Evidence and open decisions

- After the current clean scan, join terminal-dead stream IDs to current Dispatcharr channel assignments and inspect channel names, groups, and current or upcoming EPG data to estimate the event-channel share.
- Add passive channel attribution before relying on historical event-channel conclusions; a post-scan database join describes current assignments but cannot reconstruct past attachment changes.
- Determine the event lead time, post-event window, missing/stale EPG behavior, name-pattern precedence, rescheduled/canceled event behavior, and retry cadence from observed scan duration and event data.
- Determine whether one pre-event request is sufficient or whether evidence supports an earlier preparation pass plus a near-event confirmation pass without undermining the fewer-provider-checks goal.
- Revisit implementation only after Stream Sort's base functionality is operating cleanly and event-channel correlation shows enough impact to justify the supplemental plugin.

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
