# Stream Sort Plugin

Stream Sort analyzes the streams already attached to Dispatcharr channels, scores them, and updates only `ChannelStream.order` when sorting is explicitly requested. It does not match/create/delete streams or channels, rename channels, or change EPG/group assignments.

**Compatibility:** This release supports Dispatcharr 0.33 and 0.34. Future changes target Dispatcharr 0.34 and later. The package identity and saved settings are unchanged by the display-name update.

## Built-in incremental checker

Stream Sort no longer requires IPTV Checker for sorting data. `Analyze Streams` owns direct health/content and delivery measurements while reusing newer media metadata and successful reachability evidence already learned during Dispatcharr playback.

- reachability and Alive / Dead / Skipped classification
- resolution, FPS, codecs, pixel format, audio details, and measured video bitrate
- fixed-duration placeholder detection with terminal one-second confirmation for known placeholders; confirmed placeholders skip retries, content, and throughput until a full recovery probe succeeds, while aggregate health remains dead and reports expose a separate placeholder classification
- a retryable 500 Kbps minimum video-bitrate floor
- black-video, frozen-video, and silent-audio detection
- measured delivery throughput and throughput health
- rate-limit-aware retry behavior
- account-aware parallel scheduling that distributes active tests evenly across M3U sources
- atomic Dispatcharr connection-pool reservations that preserve capacity for active viewers

The analyzer tracks five independent freshness components:

- **FFprobe statistics TTL:** 12 hours by default. Only a completed direct FFprobe resets it; playback and imported Dispatcharr metadata never move this clock.
- **Dead stream TTL:** one hour by default and exact rather than jittered. Non-placeholder failures use the base TTL for the first two consecutive terminal-dead results, `4x` for results three through five, and `12x` thereafter. Placeholders keep the exact base TTL and use a one-second FFprobe gate before any full recovery analysis. A confirmed known placeholder is terminal without immediate retries and does not run content or throughput; an inconclusive gate falls through to the normal full FFprobe and retry policy.
- **Content validation TTL:** 7 days by default. Direct black/frozen/silent analysis or at least 60 seconds of clean attributable Dispatcharr playback resets it; playback evidence is explicitly labeled as assumed rather than direct detection. If no enabled detector applies, Stream Sort records a completed skipped decision without reserving provider capacity.
- **Throughput TTLs:** healthy evidence defaults to 24 hours, marginal/insufficient evidence to 12 hours, and unknown measurements to 4 hours. Each uses stable per-stream jitter. Direct probes and at least 300 seconds of clean provider-attributed playback at `1.10x` nominal or higher can reset healthy evidence.

Confirmed-dead streams are deferred by the exact adaptive Dead stream TTL between Analyze runs. The unified cache retains current component timestamps, aggregate health, dead streak, provider identity, and rolling FFprobe evidence; eligibility is calculated from `checked_at` and current settings rather than a stored expiration. Skipped and unknown health states remain eligible for revalidation.

Sorting uses the same current status-specific throughput TTL and stable per-stream jitter calculation as analysis. Historical logs remain analytical evidence; they are not replayed to reconstruct active eligibility state.

Each analyze run writes a compact health trend report for all selected streams to:

`/data/dispatcharr_stream_sort_health_report.json`

and the **Recommend TTLs** action writes a companion recommendation file to:

`/data/dispatcharr_stream_sort_ttl_recommendations.json`

Use the **Health Report** action, or inspect that file directly, to find:
- streams that are repeatedly dead,
- streams with frequent health transitions,
- and whether dead checks are concentrated at specific hours.

If you want to reduce scan waves when many streams are discovered at the same time, set **TTL jitter percent** (0-100) to spread expiry windows per stream.

When newer Dispatcharr stream data is imported, the cache records `metadata_source: "dispatcharr_stream_stats"`. Qualifying runtime playback is matched by stream ID and M3U provider account. Profiles under that provider are equivalent because credential-only URL differences do not change the underlying stream. Sessions containing a channel error or failover do not qualify as clean. Runtime evidence never clears a confirmed-dead result; only a completed analyzer scan can do that. Imported resolution changes can trigger `media_changed`; imported FPS and bitrate values do not replace the completed direct-FFprobe history used for change decisions.

Dispatcharr's `Stream.is_stale` field belongs to provider refresh and is not a playback exclusion flag. Stream Sort therefore does not write it. Confirmed-dead state is reported and used for sorting, but current Dispatcharr releases require a core-supported exclusion mechanism before a plugin can guarantee that playback skips a dead stream.

Media-change detection uses the last seven completed direct-FFprobe observations. Resolution changes trigger immediately. FPS family and bitrate changes must persist for two consecutive completed observations; bitrate must also move beyond both the `30%` relative threshold and the rolling robust MAD envelope. A measured video bitrate below `500 Kbps` is instead treated as a provisional dead result and enters the normal immediate retry queue. Missing bitrate does not classify a stream as dead.

Analysis uses three independent scan-start decisions: FFprobe statistics/reachability, grouped content validation, and throughput. FFprobe runs only when its direct TTL is due. Streams due only for content use the configured 6-second FFmpeg sample. Streams due for both content and throughput use one 8-second wall-clock-bounded stream-copy capture; capture bytes are divided by provider capture time before FFmpeg shutdown, and unexpectedly short captures are retried rather than scored. Stream Sort releases the provider reservation before decoding that local sample. Streams due only for throughput keep the raw byte-delivery probe. Clean Dispatcharr playback can independently satisfy content and sustained-throughput decisions.

Combined captures use a bounded two-stage pipeline and are deleted by the local-analysis worker immediately after use. When `/dev/shm` has conservative worker-scaled headroom and `/dev/shm/stream-sorter` passes an actual create/write/delete test as the Dispatcharr runtime user, samples are written there; otherwise Stream Sort logs the reason and falls back to the system temporary directory. A host `/dev/shm` passthrough can avoid overlay or persistent-volume writes, but it is optional, must have enough real memory for the configured worker count, and must expose a capture directory writable by the container's runtime UID/GID. Backpressure limits retained samples to active capture and local-analysis workers instead of the total number of due streams.

```text
/data/dispatcharr_stream_sort_analysis.json
```

The previous `/data/dispatcharr_stream_sort_throughput.json` file is read as a migration fallback but is no longer the primary cache.

## Runtime reliability telemetry

Stream Sort also subscribes to Dispatcharr's runtime channel events and keeps a separate per-stream reliability history in:

```text
/data/dispatcharr_stream_sort_reliability.json
```

The collector tracks playback starts/stops, estimated active playback seconds, reconnects, errors, failovers, buffering-triggered failovers, stream switches, and `channel_buffering` events when the installed Dispatcharr version exposes that event through Connect/plugin hooks.

When Dispatcharr switches streams before emitting a failover event, Stream Sort remembers the stream being left so a `buffering_timeout` failover can still be attributed to the failing stream. It also resolves missing stream IDs from Dispatcharr stream metadata when possible.

Dispatcharr can emit a `channel_reconnect` immediately after a normal stream switch while the event payload still identifies the stream being left. Stream Sort recognizes that narrow pattern when it occurs within two seconds of the switch, keeps the event in `recent_events` as `classification: "switch_internal"` with `counted: false`, and increments `reconnects_suppressed` instead of the reliability `reconnects` counter. A reconnect that identifies the new stream, or a reconnect outside that suppression window, is still counted normally.

Version 0.3 introduces a bounded reliability contribution of **-20 to +20 points** inside the existing viability and resolution tiers. Legacy v0.2 counters remain visible but are excluded because older `channel_error` events could be attributed from stale channel state. New evidence uses a 14-day half-life and remains neutral until a stream has at least 30 minutes of playback or three starts.

`channel_error` events now resolve Dispatcharr's failing `url` back to the stream before falling back to cached channel state. The collector preserves `error_type`, attempts, and exception details and classifies failures occurring inside the first 60 seconds as startup failures.

## Health ordering

Viability is the first hard ordering gate:

1. usable streams
2. content-starved streams
3. unusable streams such as known-dead, stale, inactive-source, or missing-URL streams

That means a known-dead 2160p/1080p stream is placed below **all usable streams in the same channel**, not merely below usable streams of its own resolution.

Among streams with the same viability, resolution remains a hard tier:

```text
2160 > 1440 > 1080 > 720 > 576 > 480 > 360 > 240/unknown
```

Inside the same viability/resolution tier, the additive score uses bitrate adequacy, FPS, M3U source preference, stream-name rules, and current delivery-throughput health. Existing `ChannelStream.order` is the final stable tie-breaker.

## Settings reference

The settings page is ordered by workflow. Inline help is intentionally brief; this section is the detailed contract.

| Setting | Default | Purpose and interaction |
|---|---:|---|
| Filter type | Channel profiles | Applies to both scope filters; groups use effective overrides and profiles use enabled memberships. |
| Analyze & Sort filter | empty | Names/IDs Stream Sort may analyze and reorder. Empty means all channels except Analyze Only matches. |
| Analyze Only filter | empty | Adds analysis coverage and always wins overlap so another owner retains ordering. |
| M3U source scores | 0 | One integer selector per operator-managed source from -5 through +5. Source preference is additive only inside the same viability/resolution tier. |
| Stream name scoring rules | `US=20, GO=10, TUBI=0, PRIME=-10, ROKU=-20` | Comma or newline separated `PREFIX=score` and `score::regex`; matching is case-insensitive and additive. |
| FFprobe path / FFmpeg path | `/usr/local/bin/ffprobe` / `/usr/local/bin/ffmpeg` | Executables used by direct media and content/throughput checks. |
| FFprobe sample / connection timeout / probe timeout | 5 / 10 / 20 seconds | Packet window, provider connection timeout, and total direct-probe allowance. |
| Media bitrate tolerance / minimum bitrate | 30% / 500 Kbps | Confirms variable media changes while treating video below the floor as retryable dead health. |
| Placeholder / black / frozen / silent detection | enabled | Content-health detectors; silent detection applies only when audio exists. |
| Content sample / FFmpeg timeout | 6 / 20 seconds | One decode sample shared by enabled black, frozen, and silent detectors. |
| Black / frozen / silent thresholds | 3 seconds / 4 seconds / -70 dBFS | Minimum continuous detector evidence. |
| Throughput sample / timeout | 6 / 10 seconds | Wall-clock stream-copy measurement and process timeout. Combined checks reuse this capture for content. |
| Retries | 3 | Immediate in-scan confirmation after the initial provisional failure. |
| Analysis / throughput source delays | 1 / 1 seconds | Minimum spacing between starts against the same M3U provider. |
| FFprobe / content TTL | 18 / 168 hours | Independent freshness clocks; only direct FFprobe resets FFprobe TTL, while qualified playback can satisfy content. |
| Healthy / degraded / unknown throughput TTL | 48 / 24 / 4 hours | Status-specific delivery evidence reuse. |
| TTL jitter | 30% | Stable per-stream spread for non-dead TTLs; dead TTL is exact. |
| Dead stream TTL | 1 hour | Exact base recovery interval after retries confirm dead health; adaptive multipliers apply to repeated non-placeholder failures. |
| Reuse playback / content minimum / throughput minimum | enabled / 60 / 300 seconds | Reuses attributable clean Dispatcharr playback without resetting direct FFprobe. |
| Runtime reliability scoring | enabled | Mature runtime evidence contributes a bounded -20 through +20 soft score inside hard tiers. |
| Parallel tests | 2 | Maximum concurrent checks, capped at 16 and constrained by active-viewer provider capacity. |
| Scheduled analyze cron | `18 * * * *` | Runs hourly at 18 minutes past the hour using standard five-field UTC cron. |
| Apply sort after scheduled analysis | enabled | Runs sorting after the scheduled analysis scope. |
| Allow parallel scheduled checks | disabled | Disabled uses one worker; enabled uses Parallel tests. |

Saved per-account dynamic M3U values are rounded to the nearest integer and clamped to `-5` through `+5` when consumed. M3U source discovery is required; Stream Sort does not expose a manual source-score fallback when discovery fails.

## Operational tuning for scan load and TTL staggering

- Use **Dead stream TTL** to defer repeated dead-stream rechecks between scans.
- The default **TTL jitter percent** is `30`, assigning each stream a stable media/throughput TTL between 70% and 130% of the configured value so streams do not expire together. Dead TTL is exact and receives no jitter.
- Choose Channel groups or Channel profiles, then use separate Analyze & Sort and Analyze Only filters when a scan must preserve externally managed ordering. Removed group/profile scope settings and legacy saved `analysis_max_streams` values are ignored; empty new filters select all channels.
- Use the single scheduled Analyze job and choose whether **Apply sort after scheduled analysis** is enabled.
- Click **Recommend TTLs** after analyzing to get data-driven reachability/dead-TTL and jitter recommendations before changing settings.

The 90-day health trend report (`/data/dispatcharr_stream_sort_health_report.json`) includes:

- hourly dead-check concentration,
- streams with unstable status histories,
- explicit alive-to-dead and dead-to-alive transition counts,
- completed dead-recovery and alive-episode durations,
- censored currently-dead episodes, and
- actual check concentration used to tune jitter.
- retained direct throughput outcomes, status transitions, and exact `media_changed` causes (`resolution`, `fps`, or `bitrate_relative`).

Suggested process:

1. Start with conservative TTLs for a day or two.
2. Watch dead ratio, unstable stream count, and status-change interval trends.
3. Raise TTLs only while dead spikes remain acceptable, then re-evaluate.

## Throughput scoring

Throughput is delivery capacity, not the stream's encoded video bitrate.

- Healthy: >= 1.50x nominal delivery requirement: **+15**
- Marginal: >= 1.10x nominal: **+5**
- Insufficient: < 1.10x nominal: **-30**
- Unknown: **0**

Healthy, degraded, and unknown throughput results use independent jittered TTLs of 48, 24, and 4 hours by default, preventing hourly schedules from repeatedly probing the same degraded stream.

The **Parallel tests** setting controls both media checks and integrated throughput probes (maximum 16). When the worker count is less than or equal to the number of M3U sources with pending work, every active worker uses a different source. Additional workers are distributed round-robin across sources, and capacity is reassigned when a source runs out of pending streams. The per-source start delay still applies, but different M3U sources can start throughput probes at the same time.

Before a worker opens an M3U source, it selects from all active profiles using Dispatcharr's atomic profile and shared-credential connection pool. Connections already held by viewers therefore reduce analyzer capacity, while two one-stream profiles provide two analyzer slots when both are free. The selected profile's native Dispatcharr URL resolver applies its regex or Xtream credential rewrite before the probe connects. A profile with `max_streams = 0` remains unlimited. If every remaining profile is at capacity, those checks are deferred without replacing their cached health or throughput data and are eligible again on the next Analyze run.

Analysis runs in the background. Use **Check Status** to see the active media, retry, throughput, or sorting phase and its latest progress, or to review the outcome of the last run.

Retry passes run at most one recheck per M3U source at a time, while different sources may retry in parallel. FFprobe retries finish before downstream content and throughput phases begin. Network errors and provisional media/content failures (`0x0`, bitrate below `500 Kbps`, newly detected or inconclusive placeholder, black, frozen, or silent) all enter confirmation queues. A one-second gate that confirms a previously known placeholder is already terminal and consumes no immediate retry budget. A combined capture that never completes retries the same 8-second combined operation because neither content nor throughput was measured; it does not increment throughput-checked totals or satisfy the throughput TTL. After a valid combined capture, its throughput result is retained while content-only failures use the shorter 6-second retry path, and a content success with an incomplete throughput calculation uses a throughput-only retry. Every retry logs an individual stream result using the same health, resolution, FPS, bitrate, progress, totals, and ETA fields as the initial check.

## Channel scope

Choose one filter type for both scope lists: **Channel groups** or **Channel profiles**. Group matching uses the channel's effective group, including overrides; profile matching uses enabled memberships.

- **Analyze & Sort** identifies the ordinary Stream Sort scope.
- **Analyze Only** adds channels to analysis while always excluding them from Dry Run, Sort, and the sorting phase of Analyze + Sort.
- If Analyze & Sort is empty, analysis still covers all channels and sorting covers all channels except Analyze Only matches.
- If a channel matches both lists, Analyze Only wins so another owner such as Teamarr can retain channel ordering while consuming current Stream Sort probe evidence.

Values are separated by commas, semicolons, or new lines. Numeric values and `id:<ID>` match exact IDs; `name:<NAME>` forces name interpretation. Names are case-insensitive and support `*` and `?` wildcards, such as `Event*` or `* PPV ?`.

## M3U source scores

When enabled, the plugin dynamically lists every operator-managed M3U account with an integer selector from `-5` through `+5`. Locked Dispatcharr system accounts such as the internal `custom` account are excluded. `0` is neutral, positive values promote, and negative values demote. These scores do not cross viability or resolution tiers.

## Name rules

Prefix shorthand:

```text
US=20, GO=10, TUBI=0, PRIME=-10, ROKU=-20
```

Advanced regex:

```text
15::^USA?\s*[|:_-], -50::\bBACKUP\b
```

Comma and newline separators are accepted. Commas inside escaped regex, character classes, groups, and quantifiers remain part of the regex. All matching name rules are additive.

## Actions

- **Analyze Streams** — incrementally refresh only health/content, metadata, or throughput components that require checking. Completion status separates unique streams with an attempted throughput operation from streams that produced a usable numeric throughput measurement.
- **Stop Current Scan** — stop launching new probes and safely drain already-running probes so Stream Sort releases only its own provider reservations. It does not clear Dispatcharr provider counters or reclaim viewer capacity.
- **Apply Schedule** — save a standard five-field UTC cron schedule. Each run loads current saved UI settings and is atomically claimed once across workers.
- **Check Schedule** — show current schedule configuration and final status of the latest scheduled job.
- **Disable Schedule** — stop automatic scheduled analysis and clear any in-memory due-minute state.
- **Health Report** — show problematic streams with provider and current channel associations, completed scan-to-scan directional health transitions, dead recovery, and time concentration in the UI. Initial `unknown` observations and intermediate FFprobe/content/retry states do not count as transitions.
- **Sort History** — show 90 days of applied-sort channel movements, stream position changes, and score-component deltas, plus 365 days of daily totals. Dry runs do not count as actual shifts.
- **Recommend TTLs** — compute read-only health/dead TTL and jitter recommendations from recent directional evidence, with confidence and sparse-data warnings.
- **Reset Scan Statistics** — clear unified and legacy scan caches, scan status, health and sort reports, and TTL recommendations while preserving runtime reliability and playback history.
- **Reset All Statistics** — clear the same scan evidence plus all runtime reliability and playback history.

Both reset actions use the same cross-process lease as analysis and are refused while any scan is active. Schedules, settings, channel order, and provider configuration are preserved.
- **Dry Run** — write `/data/dispatcharr_stream_sort_report.json` without changing order.
- **Sort Streams** — apply the calculated `ChannelStream.order` only.
- **Analyze + Sort** — incrementally analyze, then apply the refreshed ordering.
- **Runtime Reliability (automatic)** — required manifest subscription for Dispatcharr runtime telemetry. Current Dispatcharr versions expose every subscribed action in the Actions UI and provide no hidden/event-only schema flag, so the row remains visible as **Automatic only**; clicking it is an informational no-op and never synthesizes telemetry.

Separate `Probe Throughput` actions are no longer shown because throughput is part of Analyze Streams.

## Runtime files

Analysis working results accumulate in RAM. Startup playback, legacy-throughput, and Dispatcharr metadata imports are included in the final cache save instead of immediately rewriting the complete analysis history. Completion and cooperative cancellation persist finished work. An abrupt process or machine failure can lose the current scan's uncommitted observations; the previous completed snapshot remains available.

System logs retain individual stream progress. UI progress is persisted at most once every ten seconds within a phase, with immediate phase changes and final job status. Combined content/throughput captures continue to use writable shared memory when available.

### Experimental PostgreSQL and capture reuse

The storage-efficiency development branch adds explicitly selected PostgreSQL storage and bounded capture reuse. These are not enabled by upgrading, and this development checkpoint is not production migration approval. `storage_backend` defaults to `json`; `bounded_capture_reuse` defaults to `false`. Do not activate the experimental backend until its database, migration, concurrent-playback, cancellation and report/sort checks have passed and the deployment's backup/restore coverage has been verified.

The PostgreSQL design uses Dispatcharr's existing database connection, with separate current component state, scan observations, playback evidence and run ownership. Completed phase results are batched, then affected stream IDs are queried for newly due work and fresh playback evidence. Historical observations are inserted incrementally. Other readers retain the last terminal health while a run works with its own completed components. Database failures after selecting PostgreSQL are reported rather than falling back to older JSON data.

Development controls are **Initialize / Upgrade PostgreSQL Storage**, **Import legacy statistics to PostgreSQL**, and **Prune PostgreSQL History**. Initialization installs or upgrades schema version 3 but does not select the backend or import data. Import includes analysis, playback/reliability and retained sorting history, preserving source files and checkpoints for retry. After operational validation, choose **PostgreSQL** in **Storage backend** to use the new state. Normal Analyze, Analyze + Sort, scheduled sorting, Dry Run, Health Report, Sort History and Recommend TTLs use that backend; legacy throughput-only compatibility entry points are unsupported with PostgreSQL. PostgreSQL reports return their data through the actions rather than rewriting the legacy report files.

Pruning is explicit and removes at most 1,000 expired rows from each of seven tables per invocation. Detailed evidence remains 90 days and daily rollups 365 days; repeat pruning when needed. Imported sort totals that lack channel attribution are labeled `legacy_unscoped_daily_rollups` and `legacy_unscoped_runs`, separate from scoped totals. Scan reset preserves playback evidence, while all-statistics reset clears it too.

Schema initialization, legacy import and retention are explicit actions. Schema operations never run during plugin import, and removing the plugin does not automatically delete its tables. Original JSON files remain available during migration verification; older plugin versions cannot read the new database state. Do not downgrade or switch back to an older file snapshot without a deliberate recovery plan.

For an approved migration rehearsal, disable the schedule and ensure no scan is active, verify backups, initialize/upgrade storage, import legacy statistics and compare the reported counts before selecting PostgreSQL. Production selection additionally requires the [coordinated callback-drain and final source verification procedure](docs/postgresql-cutover.md); a stable import alone cannot prove that queued playback events were drained. Start with a controlled scope and capture reuse disabled. Validate the provider's reusable-capture path separately before enabling it, then restore the schedule after the results and cancellation behavior are accepted. This source checkpoint does not perform those operational steps automatically.

Capture reuse uses bounded RAM samples for streams needing multiple checks. `capture_max_mib` starts at 32 MiB per worker and accepts 1–64 MiB. Metadata-only and known-placeholder checks retain their lightweight direct probes. Live bytes and acquisition time measure throughput; local sample reads do not. Unsupported or incomplete reusable samples require a normal capacity-reserved fallback, and incomplete checks never refresh their TTLs. Controlled-fixture results do not establish compatibility with every provider or protocol.

Shared-capture diagnostics use fixed reason codes in `[Analyze Capture]` system-log entries and the existing result details. Acquisition reasons distinguish setup/open/read/write failures, finite files, byte limits, early EOF, insufficient data, deadline and cancellation. Local validation distinguishes rejected metadata, short playable samples and unmeasured content. Available byte counts, elapsed time, rate and required/observed sample duration accompany the reason; unavailable measurements stay unknown. Duration is labeled as FFprobe sample duration, not exact decoded duration. URLs, headers, local paths and raw provider/tool exception messages are excluded. Each scan returns bounded `capture_reuse` counters (`enabled`, `attempts`, `no_attempts`, outcome/reason/validation-error counts), including an explicit disabled/no-attempt state. These diagnostics add no provider checks or separate telemetry files. They do not enable capture reuse.

#### PostgreSQL cutover and recovery

The 2026-10-30 isolated rehearsal verified migration, repeat import, ranking parity, cooperative cancellation and restoration through Dispatcharr's built-in backup code on Dispatcharr 0.33.0/PostgreSQL 17.11. The operator-coordinated 2026-12-07 production cutover subsequently passed on Dispatcharr 0.34.1/PostgreSQL 17.12 using exact branch source `b0269588204eed5d3416ec959504cac09fe972e0`; PostgreSQL is selected on that instance with detailed observations on and capture reuse off. See the [production acceptance record](docs/storage-cutover-20261207.md). This controlled installation is not a new release or automatic migration for other installations. The paired capture trial did not establish equivalence or fewer provider openings; keep **Bounded capture reuse** disabled during PostgreSQL cutover and until separately accepted.

Before a separately authorized production cutover:

1. Pause Stream Sort's schedule and let active scans finish or stop cooperatively. Preserve native viewer reservations and active playback.
2. Retain a current full database backup, legacy analysis/reliability/sort JSON snapshots, saved settings and the exact plugin source/archive. Verify the backup in a disposable database; a successful restore message alone is insufficient.
3. Install only the accepted exact plugin archive and explicitly initialize/upgrade schema version 3. Establish the [event-free/drained executor boundary](docs/postgresql-cutover.md), import final immutable legacy records, and verify current-state identity/counts, repeatability, sorting parity and the final stored/source fingerprints before selecting PostgreSQL. Keep callback executors stopped through selection. Initialization/import do not select the backend automatically.
4. Select PostgreSQL with capture reuse disabled, run a bounded serial check, verify saved results, lease release, reports and pending-retry behavior, then restore the intended schedule. Confirm the next scheduled database backup includes the plugin tables. Keep original JSON files through acceptance.

The installed built-in backup task is enabled daily at **03:00 America/New_York**, retaining three archives under `/data/backups`. It uses an unfiltered custom-format PostgreSQL dump, so plugin-owned tables are included. The rehearsal restored all plugin table fingerprints, including newly completed content/throughput and an unfinished dead retry. The operator also reports daily Proxmox LXC backups to PBS. `/data/db` and built-in backup archives are on the LXC's persistent root RBD volume; the PBS restore itself has not been tested here. Built-in archives on the same volume are not an independent storage-failure recovery layer.

For recovery, pause scheduling, cooperatively drain work and preserve the latest PostgreSQL database plus source/settings before changing versions. Prefer a known-good PostgreSQL-capable revision that supports the current schema. Schema-2 checkpoints reject schema 3 and are not an automatic rollback target. Older JSON-only plugins cannot read PostgreSQL-only observations, and there is **no tested lossless PostgreSQL-to-JSON export**. An archived database preserves those observations for later recovery; it does not make a stale JSON file current. Do not automatically switch back to JSON, downgrade the schema or delete tables.

Returning to a pre-cutover database/JSON pair is a deliberate wider recovery: it can discard later Dispatcharr changes and requires separate approval, instance-wide quiescence and verified restoration. If no safe recovery is selected, leave scheduling disabled and retain the PostgreSQL data for repair. The clone-only backend-switch check proves archive recoverability, not a transparent older-plugin downgrade.


PostgreSQL imports return stable source receipts and final source verification. A changed/replaced/deleted legacy source is an error, including a replacement with identical bytes. Regular database evidence normalizes nonfinite measurements and sanitizes raw diagnostics/credential-bearing fields; silence remains classified as measured. Native playback audio-track metadata is preserved by successful probes. Health Report labels due-reason counts unavailable when its scope cannot be attributed to the selected completed scan. Metadata archive rows explicitly distinguish preflight from an attempted FFprobe launch.

#### Detailed PostgreSQL probe observations

**Retain detailed probe observations** defaults enabled for PostgreSQL scans. Explicitly initialize/upgrade database schema **3** before using this build with PostgreSQL. The upgrade preserves schema-1/2 evidence and adds separate run-provenance and immutable-attempt tables. JSON mode creates no archive, and switching this control off preserves already collected rows. Capture reuse remains separately disabled.

The archive records actual FFprobe, content and throughput calls, including retries, placeholder one-second gates/full follow-up probes and local sample validation. Each attempt carries immutable run/sequence identity, component, mode, phase/retry wave, UTC start/finish times, safe outcome/error category, stream/provider/profile IDs and numeric selected-channel attachments. It does not manufacture probes from cached/playback imports or count retry rows as completed health results.

Captured evidence includes allowlisted tracks and rational frame rates, declared/calculated bitrate provenance, media-packet count/byte/duration/timestamp summaries, black/freeze intervals/markers, mean audio volume (including an explicit negative-infinity marker), available FFmpeg progress duration and throughput bytes/acquisition timing/method. Edge attribution hashes the hostname after removing userinfo/port. Available partial timeout measurements are retained as incomplete evidence; they do not satisfy a completed check. Missing or unsupported values remain unknown; payload truncation is explicit. Metadata/tool strings are value-allowlisted; raw URLs, headers, paths, commands, exceptions, arbitrary tags, full packet dumps and captured video are excluded. Packet timestamps describe media timing, not network arrival or packet-loss proof.

Run provenance stores effective numeric/boolean probe settings and their fingerprint, local tool versions when available, package Python/manifest fingerprint and bounded selected-scope IDs once per run. Exact Git SHA is unknown inside a plain installed package; source fingerprint and operator deployment provenance supply the link. No provider request is added for provenance.

Workers collect in RAM. The scan coordinator inserts batches of at most **100** observations at phase boundaries, completion/cooperative cancellation and the **100-row or 2 MiB** readiness threshold. Owner-token fencing and stable identities protect writes and uncertain-commit retries. Archive transactions and same-owner lease renewals coordinate through a per-run RAM guard before database work; the guard is not held during probes. Storage failures remain infrastructure errors. Abort cleanup waits for provider operations to end, releases all reservations and removes unclaimed combined-capture samples; samples already handed to the decoder remain decoder-owned. Observations are limited to **32 KiB**, **64 tracks** and **128 combined content markers**; run provenance is limited to **256 KiB**. In-flight results add to the encoded buffer threshold; encoded bytes do not measure Python heap or physical database storage.

Scan results expose `probe_observations`: collected/committed rows and encoded bytes, batches, flush calls/failures/time, collection errors, peak buffered rows/bytes and pending rows/bytes. Flush time excludes successful metrics-update persistence; WAL, indexes, backup growth and actual scan overhead need separate measurement. A collection error is not a dead-stream result. Database failures remain visible and do not trigger stale JSON fallback.

During evaluation no automatic age-based pruning removes this archive. Existing report/scoring windows stay unchanged, and ordinary history pruning leaves it intact. Both deliberate scan/all-statistics resets clear scan observations/run provenance; playback is preserved or cleared according to the existing reset scope. Collection can later be disabled or its fields revised after measuring usefulness and cost.

#### Telemetry coverage and evaluation backlog

PostgreSQL stores what Stream Sort explicitly emits; it does not automatically archive every probe output or every previous value. Current component records are updated in place, and the historical rows contain selected fields. The following audit describes the accepted `222141a` runtime; this historical audit motivated the schema-3 archive above. New instrumentation now fills the metadata/content/throughput attempt-history gaps; queue/capacity timing and further fields remain separate evaluation work.

| Evidence | Currently retained | Useful evidence not retained as a complete history |
|---|---|---|
| FFprobe metadata | Latest normalized codecs, resolution, FPS, bitrates and details; rolling seven metadata observations | Older metadata/details, original rational frame rates, declared vs packet-calculated bitrate provenance, additional tracks/programs and color/interlace/time-base metadata |
| Content checks | Latest black/frozen/silence result and mean audio level; terminal health/error history | Numeric content results for every check, exact black intervals/freeze markers and local decoder progress duration; parser currently reduces intervals/markers to booleans |
| Throughput | Latest complete measurement; historical status, Mbps, nominal rate, reason and media-change cause | Per-observation bytes, acquisition elapsed time, measurement source and sanitized edge attribution. History reads `duration_seconds`, while direct probes emit `elapsed_seconds`, so direct acquisition duration is not copied into that historical field |
| Retries and scheduling | Terminal health/retry summaries, per-stream system logs, component state and full-scan summaries | Immutable result/timing per initial attempt and retry; queue/capacity-wait timeline and the full effective numeric settings/tool/source versions used for each run |
| Capture reuse diagnostics | Latest result detail, per-attempt system logs and bounded scan counters | A dedicated immutable per-attempt diagnostic history; exact decoded playable duration and peak memory are not presently measured/retained |
| Channel/provider context | Current stream/provider identity, scoped report associations and applied-sort movement history | Channel/profile attachment snapshots at every observation, rather than reconstructing past membership from current assignments |

Prefer immutable structured observations linked to run, stream and provider identities, with effective numeric settings/provenance once per run and packet/timing summaries where useful. Keep the existing scoring/TTL windows separate from that evaluation archive. Extra tracks/metadata can be allowlisted without storing provider URLs, credentials or arbitrary tags. New instrumentation would be needed for measurements not currently exposed, such as time to first byte or exact phase timing; do not infer them from media timestamps.

Saving more data also creates WAL, index/TOAST work, larger backups and potentially more expensive queries on the Ceph-backed database. Preserve phase-boundary batching, targeted reads and short transactions. Raw captured media, complete packet dumps and unredacted subprocess output are not part of the proposed default archive. Existing detailed 90-day/daily 365-day reporting windows and explicit pruning remain unchanged until the archive/retention design is settled; no additional automatic pruning was enabled.

- `/data/dispatcharr_stream_sort_analysis.json`: unified current analysis and throughput state.
- `/data/dispatcharr_stream_sort_status.json`: current or latest analysis status.
- `/data/dispatcharr_stream_sort_schedule_state.json`: schedule claim state.
- `/data/dispatcharr_stream_sort_health_report.json`: retained health trends.
- `/data/dispatcharr_stream_sort_ttl_recommendations.json`: latest read-only recommendation output.
- `/data/dispatcharr_stream_sort_reliability.json`: runtime playback reliability evidence.
- `/data/dispatcharr_stream_sort_report.json`: latest dry-run or applied sort report, 90-day applied-sort movement history, and 365-day daily rollups.

Health and direct-throughput history use the documented 90-day retention window. Reset actions do not clear the schedule or plugin settings. The old standalone throughput cache is read only as a migration fallback.

Stopping a scan checkpoints every media and throughput probe that has already completed, then skips remaining probes and post-analysis sorting. A dead media result that has not completed its configured retry sequence is saved as retry-pending with an effective dead TTL of zero, so the next scan immediately resumes confirmation instead of treating it as confirmed dead. Once retries confirm the terminal result as dead, FFprobe, content, and throughput all wait behind the adaptive exact Dead stream TTL recovery gate; placeholders use the base Dead stream TTL without streak expansion. Retry-pending observations remain visible as provisional evidence but are excluded from terminal dead percentages. Stopping a scan does not disable its recurring schedule.

## Logging

The plugin owns the `plugins.stream_sorter` logger and prefixes its messages with `[Stream Sort]`. Incremental runs report FFprobe, content, combined, retry, and throughput work with per-stream progress. Direct FFprobe result lines include `health_class=placeholder|dead|alive` and `probe_mode=placeholder_confirm_1s|full_ffprobe_5s`; unrelated phases use `probe_mode=n/a`. Final analysis health uses the invariant format `health alive=1320 dead=77 (placeholder=28 other_dead=49)`, where the parenthesized values always sum to the aggregate dead count. Analysis, analyze-and-sort, dry-run, and sort completion entries append human-readable total wall-clock `runtime`. Runtime telemetry retains clean playback duration, bytes, measured Mbps, nominal ratio, threshold classification, buffering failures, and attribution. Health reports include sustained-throughput percentiles and buckets around `1.03x`, `1.05x`, `1.07x`, and `1.10x` for evidence-based tuning.

## Development

```bash
python -m pytest
python -m compileall -q stream_sorter tests
```
