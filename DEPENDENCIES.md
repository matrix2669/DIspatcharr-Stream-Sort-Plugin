# Dependencies

## Runtime platform

- Dispatcharr `v0.29.0` or newer is the supported baseline.
- Python and Django are supplied by the Dispatcharr plugin runtime; this repository does not vendor them.
- FFprobe and FFmpeg paths are configurable in the plugin UI and default to `/usr/local/bin/ffprobe` and `/usr/local/bin/ffmpeg`.

## Dispatcharr contracts used

- `apps.channels.models.ChannelStream` supplies existing channel assignments and the only field Stream Sort mutates during sorting: `ChannelStream.order`.
- `apps.channels.models.Stream` supplies URL, M3U ownership, `stream_stats`, and `stream_stats_updated_at`. Stream Sort does not write provider-owned `is_stale`.
- `apps.m3u.models.M3UAccount` and active profiles supply provider identity, capacity, user agent, and native URL rewriting.
- `apps.m3u.connection_pool` supplies atomic profile reservations so analysis respects active viewers and shared credentials.
- `apps.plugins.models.PluginConfig` supplies current enabled state and saved settings for every scheduled run.
- Django's shared cache supplies atomic per-minute schedule claims across uWSGI workers.
- Dispatcharr plugin events supply runtime reliability evidence. Only fresh URL-attributed schema-2 evidence is scoreable.

## Compatibility review

### Storage evaluation, 2026-10-30

Inspected installed Dispatcharr 0.33.0 plugin loader, app startup, plugin models, install/delete API, and application registration from image `sha256:96bc548978c68e684677da7895692eeeefb7f0b2edfa38311dac2b702c61d236` (`ghcr.io/dispatcharr/dispatcharr:latest`); version confirmed in `/app/version.py`. Evidence is installed code, not a claim about newer upstream releases. The loader dynamically imports a Python plugin and constructs its Plugin instance; plugin packages are not added to Django INSTALLED_APPS and no plugin-owned migration runner was found in these lifecycle paths. The core plugins application's post_migrate hook discovers/synchronizes plugin metadata; it does not apply migrations inside plugin archives.

ADR-024 authorizes implementation through Django's existing PostgreSQL connection after this lifecycle review. Plugin table DDL permission, backup coverage, operational schema initialization, and upgrade/rollback/uninstall policy need verification before production adoption. No production schema or role privileges were modified. The backend must not require changes to Dispatcharr-owned tables or global migration/app registration. Core Stream metadata batch updates must preserve update-field semantics and be reviewed for signal-dependent behavior before replacing individual saves.

The disposable PostgreSQL16 CI service validates table ownership under a restricted non-superuser role explicitly granted CONNECT and schema USAGE/CREATE. This is separate from production-role permission and backup proof. The original 19 database tests passed at `bb4cd51`; final review repairs expand the suite to 22 and require their own exact-revision execution. RAM acquisition uses a supervised Python stdlib child, not curl or additional runtime packages. Keep `capture_worker.py` in every distributable plugin archive and validate child startup/cleanup under the Dispatcharr runtime identity before deployment.

- Re-review these contracts against the exact Dispatcharr revision before raising the minimum supported version or changing scheduling, capacity, event, or playback-health behavior.
- Validate background ORM connection cleanup, multi-worker claims, profile reservations, retries, URL rewriting, and plugin lifecycle in a controlled Dispatcharr instance before release.

### Installed-platform rehearsal, 2026-10-30

Accepted source `db1834501c912a083737537d3e7d2a51766b5cb2` passed the controlled schema-v2 legacy import, idempotence, full custom-dump/restore fingerprints, 188-channel ranking parity, normal analysis/sort/report checks in restored databases on Dispatcharr 0.33.0 with PostgreSQL 17.11. The live `dispatch` role has superuser/CREATEDB privileges, so this proves available permissions, not least privilege; restricted-role coverage remains the PostgreSQL16 CI job. Production has no plugin-owned PostgreSQL tables and remains JSON-backed. Explicit dumps were validated; the subsequent cutover checks below verify the installed built-in backup path. See the owning branch ledger for measurements and capture-equivalence limitations.

The installed custom `dispatcharr.db.backends.postgresql_psycopg3` backend uses django-db-geventpool's alias-keyed class-level connection pools. Merely replacing Django's default database NAME/wrapper can reuse the old database connection. A rehearsal that changes database routing must first close and remove the default alias pool in its own isolated process, replace the wrapper/configuration, then assert `SELECT current_database()` before any DDL/import. Never clear service-worker pools or route a production worker to a rehearsal database. The routing guard stopped the first attempt before migration or probes; corrected isolation passed. This is a rehearsal-harness dependency constraint, not a plugin requirement to switch production databases.

### Cutover-check continuation, 2026-10-30

Accepted source `9eb9b749fc34f30f9d89f7154614fbf04f6115e3` (same runtime as `db18345`) passed native cooperative-cancellation and built-in backup/restore checks in restored databases with capture reuse explicitly disabled. Dispatcharr's installed `apps/backups/services.py` creates an unfiltered `pg_dump -Fc` archive; its persisted Celery task is enabled daily at 03:00 America/New_York, retaining three archives in `/data/backups`. Recent archives and task execution were verified (latest run 2026-10-30 07:00 UTC, 123 executions). The actual built-in create/restore path reproduced every plugin table fingerprint after new canceled-scan observations. Because installed restore code tolerates some nonzero pg_restore exits as warnings, compare data fingerprints/counts instead of accepting its success message alone.

`SHOW data_directory` returns `/data/db`; this and the archive directory are in `/opt/dispatcharr/data` on the LXC root `/dev/rbd2` ext4 volume. The operator confirms daily Proxmox LXC backups to PBS. That external schedule/restore was not independently exercised. Same-volume built-in archives and the operator-reported PBS layer have different failure coverage. Preserve both; no backup or retention setting was changed.

There is no supported lossless PostgreSQL-to-JSON exporter or automatic schema downgrade. A final PostgreSQL archive must precede older-plugin recovery; it preserves newer observations for later restoration but cannot silently refresh old JSON. Prefer a schema-compatible PostgreSQL revision. Whole-instance point-in-time restoration requires a separate deliberate recovery, not an ordinary plugin version rollback. Production cutover/installation remains separately authorized.

### Production-cutover readiness and recording dependency, 2026-10-30

Fresh installed-code review confirms `apps/plugins/loader.py` force reload removes modules and rebuilds plugin instances but does not call each old instance's stop hook. Stream Sort's prior scheduler thread retains its bound `_loop` and is not retired merely by unloading its module; an old JSON-backed scheduler could remain after a hot-only PostgreSQL cutover. A clean coordinated web-worker reload is therefore part of this deployment's cutover procedure. This is an installed-lifecycle limitation, not a claim that every future Dispatcharr version behaves the same. No loader or plugin lifecycle source was modified in this phase.

The active DVR FFmpeg process was independently identified as reading a loopback HTTP `/proxy/` input. Its parent is a Celery worker, but the input still depends on the web proxy: preserving the FFmpeg/Celery process alone does not guarantee uninterrupted recording through a web-worker restart. The operator deferred restart until recordings finish shortly after 18:00 America/New_York and will coordinate live viewing. Explicit viewer readiness is required; clock time or a readiness follow-up is not restart permission. Deployment/backend selection/acceptance scan have not run yet. Native provider reservations remain required for the later serial scan.

### ADR-025 observation archive implementation

The pending build explicitly upgrades plugin schema1/2 to schema3, retaining existing evidence and adding `stream_sort_observation_run` / `stream_sort_observation`. Old schema2 checkpoints reject schema3; recovery must use compatible source or the separately approved full recovery procedure. Versioned plugin JSON/cache/playback formats are separate from the database schema number. Default collection is PostgreSQL-only; static local `-version` tool queries run once per archive run, with no provider request. Package-byte fingerprints identify installed source when Git metadata is unavailable.

The integration module contains33 PostgreSQL cases after completed-review repairs (11 additions over the accepted schema2 module). Local execution was unavailable; original full CI run `41135518859` at `329ba52c15198fa16a098b0788c858fcb6f755b9` passes all33 cases in8.96s under the restricted disposable PostgreSQL16 role, including upgrade/rollback/fencing/idempotence/reset/bounds and same-owner archive/heartbeat coordination. Prior 22-test schema2 runs and live rehearsals remain historical evidence, not schema3 acceptance. A real installed-platform schema3 migration/backup check is still required at the coordinated cutover. Production remains untouched during implementation.

### Current-platform review, 2026-12-06

Installed Dispatcharr is now 0.34.1 (image 3716ebb0aba133fe8b3d311505dc49966b7fddff742d9ab710ccd19d04658195), Django 6.0.10, psycopg 3.3.9, django-db-geventpool 4.0.8, gevent 26.9.0 and PostgreSQL 17.12. Installed Stream Sort 0.3.7 remains JSON-backed with no plugin tables. **Dependency check required; hold the prepared PostgreSQL cutover.** The old branch omits the released reliability repair. Independent Astra review also identifies provider-release, JSONB encoding/redaction, event-cutover, lease/pool and native audio-metadata issues, plus playback/report/archive correctness gaps. See the [current compatibility review](docs/storage-compatibility-review-20261206.md) and [independent findings](docs/storage-independent-review-20261206.md).

All 33 database cases pass locally with Django 6 / psycopg 3.3.9 using both standard Django and copied installed pooled backends on disposable PostgreSQL 16. This does not replace current-platform lifecycle, pool-saturation, PostgreSQL 17.12 schema 3 / import/backup-restore acceptance. Legacy manifest schema 0 remains loadable; native task/service/capability adoption is not a prerequisite established by this review. Current backup activity was verified, not restored. No production changes were made.

### Repaired current-platform candidate

ADR-026 implements the 2026-12-06 findings without changing the schema3 activation or capture acceptance boundary. Current local validation passes402 full media/unit tests and all40 PostgreSQL cases on standard and copied installed pooled adapters using Django6.0.10, psycopg3.3.9, django-db-geventpool 4.0.8 and gevent26.9.0 on disposablePG16. The installed Python is3.13.18; local Python is3.13.7. Required CI adds PG17/Django6/Python3.13 plus Python3.14, retaining the restricted-role PG16/Django4.2 baseline. These passes do not establish the complete Linux/uWSGI runtime, current-model signals/native reservation counters or production backup/restore. Current-platform operational dependency checks remain required before activation.

### Completed repair validation, 2026-12-06

The prior source-level hold is resolved by the independently accepted repairs and test correction; exact-checkpoint CI remains mandatory. [Current evidence and remaining gates](docs/storage-repair-validation-20261206.md) distinguishes the d622 full-data rehearsal from final-source46-case native SQL/positive archive backup verification. Current actual model-save, schema3/import/idempotence and built-in restore checks passed in isolated databases; production remains JSON-backed. Native capacity/cancellation, full uWSGI lifecycle/pool behavior, refreshed headroom and the final operator-coordinated callback/source boundary remain operational requirements. No fork-only capability or mandatory legacy-manifest conversion was identified.

### PostgreSQL production activation — 2026-12-07

[Current cutover evidence](docs/storage-cutover-20261207.md) supersedes earlier JSON-only production-status statements for the operator's instance. Exact b026958 is byte-verified on Dispatcharr 0.34.1/Python3.13.18/Django6.0.10/PG17.12. Current native backup restore, source/import/ranking parity, actual early-gevent pool saturation and scoped application-worker lifecycle/reservation checks passed. Plugin schema3 is explicitly initialized/selected; callbacks consume current settings. Preserve the HTTP router and attached services when identifying application workers; kernel executable/parent alone is insufficient. Load the existing native signing-key environment privately before importing management-side DRF APIs. JSONB parity must use the adapter decoder. Do not nest an existing maintenance lock inside the decorated PostgreSQL sort entry point. Capture reuse remains disabled and its provider-equivalence gate remains open. Managed source identity and all existing settings except the three explicit storage/archive controls are preserved.


### Event-only probe signals

The ADR-027 supplement must work with Dispatcharr's own guide and stream metadata. On installed Dispatcharr 0.34.1, `Channel.epg_data` connects channels to `epg.ProgramData` rows with title and start/end times. `ChannelStream` associates channels with `Stream.name` and source identity. These are available without Teamarr, but an association or nonempty title alone does not prove that an event feed is live. Scope by stream within its valid channel attachments to preserve eligible linear backups. Recheck the installed interface before implementation. ADR-016's external request queue and the normal manual/scheduled eligibility hook are pending contracts.
