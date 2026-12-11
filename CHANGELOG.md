<!--
SPDX-FileCopyrightText: © 2026 BaseLabs Holdings LLC

SPDX-License-Identifier: MIT
-->

# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Read tables in parallel from one exported point-in-time snapshot with
  `snapshot: [readers: n]`. See [snapshot coverage and resume](documentation/topics/delivery/snapshot-coverage.md).
- Expose `Replicant.Telemetry.metrics/0` with default counters, summaries and
  last values for pipeline events. See [reporter setup](documentation/how-to/report-metrics.md).

### Changed

- Halt on the first replication query error with a recognized permanent
  PostgreSQL SQLSTATE. The command halt event reports a fixed reason atom.
  Other pre-frame failures still use `max_command_retries`. On exhaustion,
  the event includes the last counted failure’s `error_class`. See the
  [recovery guide](documentation/how-to/recover.md#understand-the-retry-budgets).
- Quick and qualification run the same source and declaration checks before
  compiling Replicant or starting PostgreSQL. The covering parity check verifies
  their order. Qualification verifies live test receipts after the PostgreSQL
  matrix.
- Check covering parity with Python's standard library. Qualification scopes
  Mix settings to covering steps and the pinned Hex installer.

### Fixed

- Retire the point-in-time snapshot coordinator on replication disconnect and
  ignore results from earlier snapshot attempts.
- Disable the Mix build lock in CI to prevent intermittent hangs
  with the pinned Elixir version.
- Set the Quick, static and reference-example job timeouts to twice their
  measured green durations. The earlier ceilings left Quick about 16 seconds of margin.
- Incremental snapshots suppress stale rows deleted or moved to a new primary
  key during a chunk read, including tables with a separate replica-identity index.

## [4.0.0] - 2026-12-02

### Changed

- **Breaking:** `Replicant.start_link/1` rejects unknown and duplicate option
  keys, including in Replicant-owned nested settings. `go_forward_only:` accepts
  only booleans, connection settings must be keyword lists, and explicit
  checkpoint table names must be valid identifiers. See the
  [upgrade guide](documentation/how-to/upgrade.md#correct-start-options).

## [3.1.0] - 2026-12-02

### Added

- Add `origin: :any | :none` to select all origins or only locally originated
  changes in pgoutput and pglogical streams. Omitting `origin:` preserves the
  existing decoder defaults. Pgoutput requires PostgreSQL 16 or later for
  `origin: :none`.

## [3.0.0] - 2026-12-02

### Added

- Opt-in recovery for silent replication connections with `receive_timeout`.
  Reports idle probes, receive timeouts, and waits for an active slot before
  resuming from the durable checkpoint. Credit [Oliver Severin
  Mulelid-Tynes](https://github.com/olivermt) for
  [PR #15](https://github.com/baselabs/replicant/pull/15).

### Changed

- `max_inflight_lag` now budgets queued replication payload and separately
  bounds retained transaction and batch payload. Intake pauses without releasing
  the slot and resumes as the assembler drains. Credit [Oliver Severin
  Mulelid-Tynes](https://github.com/olivermt) for
  [PR #14](https://github.com/baselabs/replicant/pull/14).
- Replace `:sink_too_slow` alerts with `[:replicant, :connection, :stalled]`.
  Configure PostgreSQL's `max_slot_wal_keep_size` and monitor slot retention and
  source disk usage. See the [upgrade guide](documentation/how-to/upgrade.md).
- Retained payload exhaustion halts with `:buffer_limit_exceeded` and emits
  `[:replicant, :buffer, :exhausted]`. A pending batch can flush on
  `:max_buffer_bytes`.
- **Breaking:** `Replicant.Spill.rm/1`, `Replicant.Spill.discard/1`, and
  `Replicant.Spill.sweep_slot/2` can return `{:error, %Replicant.Error{}}`
  alongside `:ok`. Handle cleanup failures before treating spill space as free.
- **Breaking:** The SQL from `Replicant.QueryBuilder.recovery_and_version/0`
  returns a third column, the session's effective `wal_sender_timeout` in
  milliseconds. Update callers that match the previous two-column result.

### Removed

- **Breaking:** `[:replicant, :connection, :disconnected]` no longer carries
  the `lag` measurement or `reason` metadata. Use the
  [backpressure alert migration](documentation/how-to/upgrade.md#migrate-backpressure-alerts)
  to update event handlers.

### Fixed

- Keep append-log slot acknowledgments at the delivered checkpoint when a batch
  is followed by a filtered transaction.
- Cancel batch timers and release spill files on disconnect and delivery failure.
- Enforce the spill disk limit before writing each frame and count files held by
  unflushed batches.

## [2.1.1] - 2026-12-01

### Changed

- Organize the guides by task, make the README the HexDocs home, and move
  options and telemetry into the generated module reference.
- Run formatting, compilation, linting, and documentation checks through `mix check`
  in Quick and qualification.
- Add REUSE licensing metadata and include the SPDX MIT license text in the Hex package.

## [2.1.0] - 2026-11-29

### Added

- Run quick checks on work branches, including selected tests against the pinned PostgreSQL engine.
- Add `Replicant.supported_server_version?/1`, the public form of the PostgreSQL 15 through 19 check that connection startup applies, so a consumer can refuse an unsupported source when admitting it, before any slot exists. Snapshot discovery applies the same check.

## [2.0.0] - 2026-11-27

### Removed

- **Breaking:** Remove support for PostgreSQL below 15. Replicant supports PostgreSQL 15 through 19 and halts on other majors before creating a replication slot.
- **Breaking:** Remove `decoder: :wal2json` and the `tables:`, `allow_keyless_tables:`, and `schema_check_interval:` options. See the [migration procedure](documentation/how-to/upgrade.md) for switching slots with a verified checkpoint handoff.

## [1.7.0] - 2026-11-26

### Added

- Adopt the PGDG support calendar with one real CI lane per supported major.
  Add PostgreSQL 19 and qualify pglogical 2.4.8 across PostgreSQL 15 through 19.
  See [ADR-0010](docs/adr/0010-postgresql-server-support.md).

### Deprecated

- PostgreSQL below 15 and `decoder: :wal2json` are deprecated in 1.x and will
  be removed in 2.0, including wal2json's `tables:`, `allow_keyless_tables:`,
  and `schema_check_interval:` options. pglogical keeps `replication_sets:`.
  Plan a new pgoutput slot and [checkpoint handoff](docs/adr/0010-postgresql-server-support.md#wal2json-migration)
  before migration.

### Changed

- Qualify the Hex package and docs with the shared publication action. Release
  dispatches use the qualified archives, check the stamped changelog and
  public/private version collisions before upload, and verify both served
  archives and their source commit on read-back.

## [1.6.1] - 2026-11-24

### Security

- Require db_connection `>= 2.10.3 and < 3.0.0-0` for EEF-CVE-2026-133555
  (GHSA-gmmq-fw75-wq46: code execution via the `:log` option of forged
  `DBConnection.Stream` structs, affecting 1.1.0 up to 2.10.3). Postgrex's own
  requirement admits 2.10.2, so a consumer whose lock already held it would keep
  it; the declared floor refuses to resolve a vulnerable release. The library and
  reference-example locks move from 2.10.2 to 2.10.3.

### Fixed

- Set the replication lag baseline from the first XLogData frame with a valid WAL
  position. A pglogical startup frame with position `0/0` could trigger a
  false `:sink_too_slow` halt before an incremental snapshot completed.
- Publication refuses a missing, duplicated or empty version section before
  building. Keyless read-back retains `RELEASE-NOTES.md` from the served package's
  changelog in `release-assets`, naming the published commit and both archive digests.
- CI and publication take runtime versions only from the shared toolchain reader,
  with strict installation and its installed-runtime refusal replacing the local parser.
- The shared toolchain reader is updated to a copy that adds installed-version
  probes for more tools; its version outputs are unchanged.
- Lib-mode incremental snapshot tests wait for the store's durable completion
  token, which is written after delivery, instead of reading it as soon as the
  sink records the completion chunk.

## [1.6.0] - 2026-11-22

### Added

- Owner-dispatched **Publish to Hex** workflow, restricted to `main` and the
  `publish` environment. An anonymous package lookup refuses first publication
  of a missing name and fails closed on lookup errors.
- Mutation checks for credential isolation, the standalone archive upload,
  forbidden qualification lookups, package-existence refusal, fresh consumer
  resolution, runtime pins, action pins, audits, and timeout measurements.
- Qualification runs the uploader's registry reads against live Hex without a
  key: package existence, release identity, and the served package and docs
  bytes of a published version, including the absent-docs response that permits
  an upload. The uploader reads served archives from Hex's repository, because
  the docs API returns no body for the served docs archive.

### Changed

- Raise the Postgrex requirement to `~> 0.23` in the library and reference example,
  with both locks at 0.23.0. The new floor clears password and SSL options after
  connect and fixes async messages during replication startup. Replicant retains
  its halt-at-bound backpressure policy; it does not use the new pause/resume API.
- CI uses the checked BaseLabs PostgreSQL engine for its current-major lane and
  reference example, with declared compatibility roles for older servers. One
  action owns password-authenticated startup and unconditional cleanup; decoder
  images use declared bases and full source pins. No library API changes.
- Docs render once. Under infra's release rule, this path never replaces or
  compares served docs: it keeps them and reads them back by presence and
  `release.json` provenance. Hex itself allows docs republishing, but replacing
  docs on resume could rebind their provenance away from the commit infra tags.
  Comparing a rebuild would refuse a held release whose package bytes match.
  Planning uploads only when `has_docs: false` and the repository returns 404;
  `has_docs: true` with a 404, other statuses, or malformed bodies refuse. Every built docs archive carries exact
  `release.json` package/version/CI-commit provenance. Read-back requires it and
  `index.html`, then proves the docs commit equals or precedes the dispatched
  commit on fetched default-branch history; missing history or provenance refuses.
  A keyless step retains only served archives, computes their checksums, and
  exposes and retains `published_commit` for infra's tag. The producer lock is
  not packaged, so package equality alone does not identify the docs commit.
  Package byte comparisons, retirement refusals, and all archive inspections stay.

- Every workflow runs its steps in bash with `pipefail` by default, so a failure
  behind a pipe fails its step. Release scripts assign a listing before checking
  it, so a failing `git`, `find` or `comm` fails the check instead of reading as
  "none found". Tests reject `|| true`, process substitution and
  `-z/-n "$(...)"` checks in workflows and scripts.
- ExDoc moves to 0.40.4 for deterministic highlighting, with its required Earmark
  Parser 1.4.46. Docs use HTML and Markdown without EPUB. The Hex archive builder
  fixes entry order, ownership, timestamps, and the gzip header. Qualification
  and publication inspect every rendered file without comparing docs builds.
- Package and docs archives are built and inspected without the publish key.
  Docs build with warnings as errors before anything uploads. One isolated
  `mix run --no-mix-exs` step uploads those exact file paths through Hex's APIs,
  rechecking package existence and release identity immediately before upload.
  Untagged held releases resume only with the same package checksum and no
  retirement, uploading only missing archives. Tags and GitHub releases refuse
  publication. Package checksums must match the inspected bytes before upload and
  on read-back. Served docs are kept by presence and never compared with a rebuild.
  Temporary archives are always removed.
- Successful read-back retains versioned served package and docs archives plus
  `SHA256SUMS` in one `release-assets` artifact. Infra tags, compares the package
  with Hex's bytes, and creates the GitHub release from it. Consumer verification
  downloads the GitHub release assets.
- Publication relies on the default-branch ruleset for qualification, with only
  `contents: read` permission. It performs no qualification lookup or download.
- Job timeouts follow infra's CI rule using the slowest durations across green
  runs 44200086214, 44220063612, 44222373059, and 44265557928. Publish uses
  the unmeasured limit until it has its own green run.
- Projects with committed locks fetch with `--check-locked`. The generated
  external consumer has no borrowed lock, resolves fresh, and runs both audits.
  The reference example's committed lock receives both audits as well.
- Every workflow uses GitHub-hosted Ubuntu 24.04 and the exact `.tool-versions`
  runtime, refusing Elixir, full OTP patch, and Elixir OTP build-suffix drift.
  Erlang/OTP moves to 29.0.5 to match the reference example's immutable image.
  Package builds pin Hex 2.7.0 and compare two isolated builds byte for byte.
- Checkout actions pin v7.0.1 and setup-beam pins v1.24.1 by full commit SHA.

### Fixed

- Test sink Agents belong to each test's ExUnit supervisor, preventing a later
  test from reusing an Agent still linked to the previous test's exiting process.
- In-flight-lag integration tests assert halts from telemetry and size their
  shared bound from the measured WAL span.
- Incremental snapshot contention tests synchronize a delivered write inside every
  keyed and keyless attempt and assert exactly two retries before the bounded halt.
  A continuously running writer can leave a quiescent read window; waiting longer
  for a halt after successful completion did not establish contention.
- Integration test pipelines explicitly select Bash with `pipefail`, so a
  failing test run cannot be hidden by a successful output capture or receipt grep.
- Plugin snapshot tests bind table names as text before PostgreSQL resolves their
  relation OIDs. Idle snapshot assertions allow the documented first keepalive;
  skipped targets and the standalone Hex script compile without test warnings.
- The mixed-INSERT pglogical snapshot test matches the plugin's all-set predicates,
  and resume fault injection runs synchronously after ten chunks so a fast backfill
  cannot finish before the test arms its fault.
- GitHub release identity reads use `gh api` with the keyless calling step's
  read-only job token. Only a definitive HTTP 404 proves absence; other errors
  fail closed without printing response values.

### Removed

- Qualification authorization artifacts, candidate receipts and Git witnesses,
  and the former package and docs upload scripts.
- Workstation publishing and credential-file loading. Publication belongs to
  infra through the owner-dispatched workflow.
- Pull request CI and Actions caches. Fork changes qualify through a maintainer's
  `kci/` landing candidate; no repository code runs on a pull request trigger.

## [1.5.1] - 2026-10-10

### Fixed

- Restore `Replicant.QueryBuilder.table_columns/0` and the six-column row shape of
  `table_columns_for/1`, byte for byte as in 1.4.2. 1.5.0 removed the first and
  widened the second, which broke callers that rely on them, including
  `AshReplicant.Coverage` 1.6.2 (`UndefinedFunctionError` at slot activation). Both
  are census queries over every non-dropped column and are now documented as
  deprecated; no snapshot path uses them. Snapshots keep the 1.5.0 guarantee
  through `table_columns/1` and `table_columns_for/3`.

### Documentation

- October 10, 2026 correction: package records extend through 1.5.0, and 1.5.1
  follows it. The 1.3.0 entry records that release's changes.
- The README is rewritten as the HexDocs front page: what Replicant guarantees, a
  quick start with an idempotent sink, the guarantee for each delivery mode,
  snapshot and stream parity, a decoder and capability compatibility matrix, the
  configuration reference and the telemetry to alert on. Release history lives
  here in the CHANGELOG.
- The getting-started Livebook gains a snapshot-equals-stream section: a
  publication with a column list and a row filter, proven identical by the
  snapshot and by the stream. CI runs the notebook on every PostgreSQL 15+ row.
- HexDocs groups the snapshot modules and every decoder, and the README extras
  get stable page names.

## [1.5.0] - 2026-10-10

### Security

- **Snapshot reads respect publication column lists.** Initial and incremental
  snapshots no longer read columns outside the publication column list. PostgreSQL
  15+ pgoutput discovery uses `pg_publication_tables.attnames` in physical column
  order; PG12–15 explicitly excludes generated columns, and pre-12 queries never
  reference `attgenerated`. pglogical
  discovery honors `pglogical.replication_set_table.set_att_list`; wal2json retains
  all configured-table columns because it has no publication column-list facility.
  Conflicting multi-publication or replication-set column lists halt with the
  value-free `:snapshot_column_list_conflict` error before any snapshot row is read
  or delivered. Identical lists are accepted, never combined into a broader list.
  Unpublished key columns are never added to the projection: incremental snapshots
  use the whole-table path when the complete primary key is unavailable. PostgreSQL
  refuses UPDATE/DELETE when a publication omits required replica-identity columns.

- **Snapshot reads respect server row filters.** Initial snapshots in both
  checkpoint modes, incremental keyset chunks, and whole-table windows select the
  same rows as INSERT changes. PG15+ publication predicates combine with OR only
  among publications with `pubinsert`; an unfiltered INSERT publication removes
  the predicate. With no INSERT publication, no snapshot rows are delivered. pglogical 2.4.8 non-NULL
  `set_row_filter` predicates combine with AND, even beside an unfiltered set.
  Predicate text comes only from server catalogs (`pg_get_expr`), parenthesized
  before composition. wal2json has table filters, not a server row-filter facility.

### Changed

- **Public discovery API changes require 1.5.0.** `QueryBuilder.table_columns/0`
  is removed; callers supply the probed version to `table_columns/1`. Discovery
  rows grow from six to seven elements with `row_filter`. `keyset_chunk/5` and
  `keyless_scan/3` accept that predicate; their shorter forms remain available.
  pglogical callers of `table_columns_for/3` must supply the probed version.
- **Generated columns on PostgreSQL 12+: snapshot records now match stream
  records.** A no-list publication omits generated columns from snapshots just as
  pgoutput does. On PG18, `publish_generated_columns = stored` includes stored
  generated columns in both. Users who previously consumed these columns only
  from snapshots must account for their omission or opt into PG18's stored mode.

### Fixed

- A table with columns but no publishable projection halts with the typed
  `:snapshot_no_publishable_columns` error naming the table before snapshot
  delivery. Zero-column and all-dropped tables retain 1.4.2's empty reset.
- Invalid explicit table identifiers preserve `:invalid_identifier`; snapshot
  discovery reuses the already-probed server version and refuses an unprobed
  version. `[:replicant, :pipeline, :halted]` exposes the structural reason,
  including incremental snapshot column-list refusals.
- Progress tokens contain PK bounds (row data) and `row_filter` text (publication
  configuration). Persist them without logging either.
- Verification for this repair: live PostgreSQL 18.6 column/row parity; offline
  PG12–15 generated-column selection. PG12–15 and pglogical live regressions
  remain version/plugin-gated.

### Known limitations

- **PG15 dropped columns:** identical effective `attnames` may pass snapshot
  discovery while pgoutput rejects an explicit full live-column list combined
  with an implicit list. PG15 counts dropped attribute slots when collapsing a
  full list. This is documented only in ADR-0002: `attnames` plus `pg_attribute`
  cannot recover whether each list was explicit. The stream fails closed; no
  additional column is exposed.

## [1.4.2] - 2026-10-03

### Fixed

- **A plugin-decoder snapshot on PostgreSQL 9.6 can adopt its exported snapshot.**
  `Replicant.QueryBuilder.set_transaction_snapshot/1` admitted only the three-part name
  PostgreSQL 10 and later export (`%08X-%08X-%d`), but 9.6 exports a two-part name
  (`%08X-%d`, for example `00004E57-1`). A `decoder: :wal2json` (or `:pglogical`)
  pipeline with `snapshot: true` on 9.6 therefore failed its back-fill with
  `:snapshot_failed` and then held at `:snapshot_incomplete`, fail-closed, never
  delivering a row. The allowlist now admits both forms with the same character class
  (no quote or whitespace can reach the string literal). A new connected leg
  (`test/integration/plugin_snapshot_pg96_test.exs`, run on a 9.6 row or with
  `REPLICANT_PG96_URL`, skipped by ExUnit elsewhere) back-fills under the 9.6 name while
  a writer commits continuously from before the slot exists until after the snapshot
  completes, and asserts every row in the table arrives exactly once across snapshot
  and stream, with rows on both sides of the handoff and every streamed commit above
  the snapshot watermark. A back-fill that ignores the exported snapshot fails it
  (observed three of three).

## [1.4.1] - 2026-10-02

### Fixed

- **The decoder-parity marquee now actually executes the comparison 1.4.0 claimed.**
  As shipped in 1.4.0, CI could never run it: the marquee was tagged `:pg_old_decoders`
  (excluded on the 9.6 row), the pgoutput reference leg gated at PG ≥ 15 (no plugin row
  ever satisfied it), and `REPLICANT_PG96_URL` was empty on the 12 row — so the 9.6 legs
  self-skipped and the "byte-identical across decoders" claim rested on a silently
  narrowed, plugin-vs-plugin-only comparison. The geometry is fixed end to end: the 12
  CI row now starts a real 9.6 secondary beside the 12 primary and exports
  `REPLICANT_PG96_URL`; the pgoutput reference runs on the SAME primary (core variant on
  10-14; the truncate + transactional-message variant needs PG14+ messages and runs on a
  15+ plugin-bearing server, which no CI lane wires — local-run coverage, stated
  honestly); and an unavailable expected leg now FAILS LOUD (flunk) instead of shrinking
  the comparison. The fixture also grew a row of NULL scalars and extreme-magnitude
  floats (`1e20` float8, `-2.5e-7` float4 — text verified identical on the 9.6 and 12
  float-output vintages), and the keyless `parity_nothing` table rides its own
  insert-only publication for the pgoutput leg (a default publication makes the server
  refuse the fixture's keyless UPDATE outright, which would abort the whole fixture
  transaction; the refusal itself stays proven by the halt test).
- **wal2json JSON-number normalization is fail-closed, not silently re-rendered.**
  Under `numeric-data-types-as-string` (mandatory, pre-flighted at connect) wal2json
  string-wraps every int/oid/float/numeric value in the server's own output text, so a
  JSON number in a column value is structurally impossible on the wire; the decoder's
  old lenient fallback (`Integer/Float.to_string/1`) was unreachable for real plugin
  output but WRONG where it sat — Elixir renders `1.0e20` where PostgreSQL's float8out
  says `1e+20` — so it would have silently delivered divergent bytes had any path ever
  reached it. It now halts `:decode_failure` (value-free) instead. The value-text
  boundary (floats needing more than 15 significant digits print differently on pre-PG12
  servers than on PG12+ — a server fact, not a decoder divergence) is documented in the
  moduledoc and ADR-0009.
- **The wal2json periodic schema guard no longer stacks timers across reconnects.**
  Every entry to streaming re-armed `:erlang.send_after/3` without canceling the
  previous timer, so fast reconnect cycles (paced store retries, walsender
  terminations) multiplied the guard's tick rate. The armed timer is now tracked and
  canceled on re-arm (red proof: with the cancel removed, the new integration test
  observes the stale timer still live after a reconnect).
- **Fresh-review repair round (cross-family post-commit review, 11 confirmed findings
  fixed):** the four SHIPPED records that still carried the original overclaim are
  corrected — `README.md`, the released-1.4.0 CHANGELOG sentence (struck through with
  a pointer here, history preserved), `docs/ROADMAP.md` A7, and the reference example's
  README — none of which the first repair round had touched. The pglogical decoder now
  synthesizes REPLICA IDENTITY FULL key flags like pgoutput (its wire flags come only
  from the identity-index bitmap, which is empty under FULL — the same metadata defect
  the strengthened parity projection found in wal2json; red-proven by unit test). The
  parity marquee's version probe now FAILS CLOSED (a probe error previously read as
  version 0, which could silently drop the 15+ legs), its plugin probes stop leaking
  connections and use unique slot names, every compared table carries an exact
  change-count assert on every leg (an emptied table can no longer hide behind
  `[] == []`), the pgoutput-vs-wal2json core legs compare the WHOLE normalized
  delivery (transaction boundaries and ordering included), and parity_full's INSERT —
  the one change all three decoders deliver — is compared across all of them. ADR
  receipts now carry the binding CI run identifier inside the repo (not only in the
  untracked development record).
- **The 15 plugin lane is committed and CI-wired (the last disclosed residual,
  closed).** `pg_old.dockerfile` now pins wal2json per major — the `wal2json_2_6`
  tag on pre-15 bases (byte-identical to the shipped 9.6/12 substrate; re-verified
  879/16 on rebuilt images) and master `75a4b494` on 15+, where 2.6 does not compile.
  CI gains a 15 plugin row (same digest-pinned base; `output_plugin_libraries`
  listing wal2json, `pglogical_output` and — a PG15+ subtlety this lane proved —
  pgoutput itself), and the `:pg_old_decoders` exclusion is now decided by a plugin
  probe on the primary rather than its version, so the parity marquee's
  truncate+message full variant executes IN CI against the repo's own pinned bytes
  (893/893 locally on the committed image). The `wal2json2_4` option-halt leg is
  lane-aware: fail-loud if the lever is absent on a pre-15 plugin row, explicit
  logged skip on 15+ where the 2.4 build cannot exist.
- **A spurious `publish_candidate` error annotation no longer appears on green CI
  runs.** The credential-loader rejection tests exercised the loader's
  `::error::` banner with inherited stderr, so Actions rendered the expected
  rejection as a failure annotation on every passing run; the tests now capture the
  output (and assert the banner), keeping the annotation for real release failures
  only.
- **Records corrected to match shipped behavior:** ADR-0009's Consequences no longer
  say a wal2json column DROP is invisible until reconnect (the two wire rules catch it
  in stream; the bounded residual and the DROP-batched-with-ADD deferral window are now
  documented), the wal2json moduledoc no longer says the destructive-drop
  classification "never fires" under that decoder, and `pg_old.dockerfile`'s wal2json
  comment names the commit actually checked out (`75629c2`, the `wal2json_2_6` tag —
  it previously cited `75a4b494`, a commit the build never used).

## [1.4.0] - 2026-09-30

### Fixed

- **The two documented wal2json divergences are now fail-closed, not silent.**
  (1) *Keyless tables:* wal2json drops an update/delete on a table with no
  replica-identity index and `REPLICA IDENTITY ≠ FULL` with only a server-side warning —
  no wire signal exists. A configured keyless table now **halts at start**
  (`{:decoder, :table_keyless}`); a genuinely insert-only table opts in with
  `allow_keyless_tables: true`. (pgoutput already refuses such writes at the server and
  pglogical delivers them keyless to a runtime halt — both unchanged.)
  (2) *Dropped columns:* wal2json format 2 cannot re-emit relation metadata after DDL, so
  a dropped column was invisible until reconnect. Two wire rules now detect it
  immediately (a cached column missing from an INSERT — inserts carry every live
  column — or missing from an UPDATE when its type is fixed-width and can never be
  TOAST-omitted), and a periodic catalog re-read (`schema_check_interval`, default
  `30_000` ms, wal2json-only) bounds the residual TOASTable-on-update-only case to one
  interval. Both route through the shipped `:destructive` schema-change halt, matching
  pgoutput/pglogical semantics.
- **Empty transactions from a pre-PG15 server are suppressed (never delivered to the sink).**
  PostgreSQL 15 added the skip-empty-transactions optimization to `pgoutput`; on older
  majors the walsender still streams `BEGIN`/`COMMIT` pairs for transactions with zero
  published changes (every DDL/catalog-touching transaction — OBSERVED live on 12.22).
  Those empty transactions now take the same suppression route the streamed (proto-v2)
  path already had: no `handle_transaction/1` call, and the empty WAL acks forward for a
  state-mirror sink while an `:append_log` sink does NOT ack past its durable frontier
  (Critical Rule 3's append clause — its slot stays at the durable delivered frontier so
  an out-of-band advance stays detectable). A transaction carrying a logical-decoding
  message is never treated as empty. On PG15+ servers nothing changes — they already
  skip empty transactions server-side.

### Added

- **Plugin decoders for PostgreSQL 9.6 to 14 ([ADR-0009](docs/adr/0009-pglogical-wal2json-decoders.md)).**
  A new top-level `decoder:` option selects the logical-decoding output plugin:
  `:pgoutput` (the default — byte-identical to 1.3.0), `:pglogical` (the
  `pglogical_output` binary protocol, pglogical 2.x) or `:wal2json` (JSON format
  version 2, wal2json ≥ 2.6). The table set is named per decoder (`publication:` /
  `replication_sets:` / `tables:`); the sink contract, the `commit_lsn` watermark,
  both checkpoint modes and every existing halt keep their semantics. The supported
  matrix grows to 9.6, 12, 15, 16, 17, 18; the 9.6/12 images are built from the
  committed `test/support/pg_old.dockerfile`. New fail-closed halts:
  `:decoder_protocol_unsupported`, `:decoder_option_unsupported` (pre-flight-probed
  at connect — a rejected `START_REPLICATION` would otherwise only loop),
  `:decoder_lsn_missing`, `:decoder_capability_unsupported`,
  `{:config, :decoder_unsupported_on_server}` (pgoutput before PG 10) and
  `:decoder_table_missing`. Two plugin behaviors are documented, not hidden: a
  `REPLICA IDENTITY NOTHING` table's keyless writes never reach the stream (the
  server refuses them for pgoutput publications; wal2json drops them plugin-side),
  and a wal2json replica-identity change is detected at the next reconnect.
  Byte-identical cross-decoder delivery ~~(pgoutput on 15 vs both plugins on 9.6/12)~~
  *(corrected 2026-10-02: as shipped in 1.4.0 that exact comparison never executed in
  CI — see the [Unreleased] section above for what was wrong and what now runs.)*
  is proven live by `test/integration/decoder_parity_test.exs`; real captured bytes
  from both plugins joined the conformance suite with tamper tests.

## [1.3.0] - 2026-09-28

### Fixed

- **Multidimensional arrays of every casted type now deliver nested terms instead of halting.**
  Only the `int[]`/`float[]` array clauses recursed into nested lists; a `numeric[][]`,
  `timestamptz[][]`, `jsonb[][]`, `date[][]`, `time[][]`, `money[][]`, `bytea[][]` or 2-D
  `bool[][]` column fed a nested list straight into its scalar parser, raised, and halted the
  pipeline fail-closed on ordinary Postgres data (`:decode_failure`, value-free but a halt).
  Every array clause now recurses element-wise with the same per-element semantics as its
  scalar clause (raise-sites stay raise-sites, lenient fallbacks stay lenient; 2-D `bool`
  leaves no uncast `"t"`/`"f"` strings). Verified against real server array output.

- **`interval[]` is no longer silently corrupted to integers.** The integer-array
  clause matched an `"_int"` PREFIX, so an `interval[]` column (OID 1187) fell into it
  and `Integer.parse` truncated each interval to its leading integer ("2 mons 3 days"
  → `2`) — silently wrong values on ordinary data (live-confirmed). Int arrays now
  match their exact names (`_int2`/`_int4`/`_int8`), `_interval` and `_timetz` arrays
  deliver raw-string elements (mirroring their scalar clauses, ADR-0008), and
  `_int2vector` falls to the raw-literal catch-all.

- **The array-literal parser is quote-aware and strict where Postgres is strict.** Braces
  inside *quoted* elements were treated as structural, so canonical `array_out` output
  whose elements contain unbalanced braces mis-framed the nested slice and silently
  degraded the whole literal to a raw string; consecutive/leading/trailing commas were
  silently skipped, delivering a wrong-length list. Both now produce a value-free parse
  error (the cast boundary delivers the raw string), never a silent mis-parse. An
  unquoted element merely *starting* with `NULL` (`{NULLABLE,NULLs,…}` — a live
  `array_out` form) is ordinary text: the null marker only fires when a separator or
  the closing brace follows. Scale pins duration-assert that a 2 MB element parses in
  well under a second (a broken append chain needs seconds and reds).

- **`money` is locale-honest.** Money output follows the server's `lc_monetary`; the old
  regex strip turned a `de_DE` `"1.234,56"` into `Decimal 1.23456` — a silent 100x value
  error. The strict C/en-US shapes (`$1,234.56`, `-$5.00`, `$1234567.89`) still deliver a
  `Decimal`; anything else delivers the **original string** — never a silently-wrong
  Decimal, never a raise (scalar and array, at any depth).

- **`timetz` delivers the raw server string** (fractional seconds and offset preserved).
  The old `String.slice(0..7)` silently dropped both. Same precedent as `interval`:
  there is no Elixir type for time-with-offset.

- **Relation `type_modifier` decodes as signed int32.** Postgres `atttypmod` is signed and
  `-1` is the ubiquitous "no modifier" marker; it previously surfaced as `4294967295`
  (`Replicant.Decoder.Messages.Relation.Column` / `Replicant.Change.Column`, both now
  typed `integer() | nil`).

- **Malformed-frame decoding is strict instead of silently lossy.** A `TRUNCATE` whose
  relation-id bytes are not exactly `number_of_relations × 4`, and a `TYPE` message whose
  name lacks its trailing NUL, previously produced a short relation list / a
  one-character-short name; both now raise into the value-free decode boundary
  (`:decode_failure`), never leaking the offending bytes.

- **A connection fault during a PK-less (whole-read) backfill is no longer mislabeled as
  table contention.** Genuine contention travels as a throw (the discard path) and the
  transaction body only ever returns `{:ok, _}` — so EVERY `{:error, _}` from
  `Postgrex.transaction` is a connection/I-O fault and now propagates to the reader's
  value-free boundary as `:snapshot_failed`, instead of consuming a contention attempt
  and halting `:snapshot_table_contended` — which sent operators hunting write
  contention when the fault was I/O.

- **Reader calls with no seated incremental window halt cleanly instead of crashing —
  or spinning.** A sink reporting in-flight backfill state after the window dropped at
  completion could crash the AssemblerServer with a `FunctionClauseError` and restart
  live streaming state. The window is only ever seated at init (nothing re-seats it),
  so the clauses reply a DISTINCT `{:error, :snapshot_window_missing}` the reader does
  not recognize — which raises into its value-free boundary and halts
  `:snapshot_failed`: terminating and observable, never a budget-free retry loop.

- **A `{:sink_committed, lsn}` racing a reconnect no longer hands Postgrex a
  standby-status buffer outside `:streaming`.** The in-memory checkpoint advance (and
  telemetry) stay unconditional; the wire buffer waits for streaming, where the next
  keepalive reports it.

### Changed

- **⚠ `Replicant.lsn_from_string/1` returns `{:ok, lsn} | {:error, :invalid_lsn}`** instead
  of raising `ArgumentError`/`MatchError` (and, on older runtimes, embedding the caller's
  input in the message). A public function of a published package must never put a
  caller's input bytes into a crash report — Critical Rule 1. **Upgrade note:** unwrap the
  tuple (`{:ok, lsn} = Replicant.lsn_from_string(s)`); each half must fit 32 bits. This is
  a deliberate public return-shape change shipped in a minor by owner decision (young
  ecosystem, narrow affected surface, the old shape could embed input on raise) — recorded
  in [ADR-0008](docs/adr/0008-casting-lenient-value-preserving-fallback.md).

- **`Replicant.QueryBuilder.start_replication/3` rejects an invalid `start_lsn` with
  `{:error, :invalid_start_lsn}`** instead of a `FunctionClauseError` — a tagged error
  like every other builder failure.

### Added

- **A complete telemetry reference** (all 30 events with their observed
  measurements/metadata), **a halt-reason operator table** (every fail-closed halt signal,
  its cause, and the operator action — including the trap that the sink-lag halt rides
  `[:replicant, :connection, :disconnected]` with `reason: :sink_too_slow`), and **a value
  casting contract section**, all in [`usage-rules.md`](usage-rules.md); a "What your sink
  receives (casting)" section in the README; and
  [ADR-0008](docs/adr/0008-casting-lenient-value-preserving-fallback.md) recording the
  casting contract decision.

- **Documentation for the previously undiscoverable public surface**: the `sink_kind/0`
  callback (state mirror vs `:append_log` ack behavior), the `handle_schema_change/2`
  migration-window hook, and `checkpoint_store: [progress_table: …]` (the second table
  lib mode owns under `snapshot: [mode: :incremental]`) — now on README + usage-rules +
  the getting-started Livebook.

- **The getting-started Livebook is a full tour with a live casting section**: it now
  demonstrates multidimensional arrays, locale-honest money, and raw `timetz` against the
  real server, lists all eleven sink callbacks, and its CI test asserts the observed
  values on every push.

### Performance

- **`Replicant.Decoder.OidDatabase.name_for_type_id/1` is an O(1) compile-time map
  lookup** (behavior-identical, same public contract) instead of a ~140-clause sequential
  `case` that every unmapped OID (each enum / user-defined type) walked in full on each
  Relation message.

## [1.2.4] - 2026-08-24

### Added

- **`examples/replication_pipeline` — a runnable docker-compose reference stack** (source
  Postgres 18, digest-pinned → replicant as an OTP release in one container → destination
  Postgres 18): an idempotent upsert-by-PK replica with unchanged-TOAST-aware updates, a
  value-free receipts ledger, session-identity bind/compare, a durable commit-LSN
  checkpoint, and a release-rpc liveness healthcheck — started go-forward-only. A new
  `reference-example` CI job runs the example's static gates (format, compile-warnings,
  credo --strict, dialyzer) then builds the stack each push and proves delivery,
  TOAST-sentinel survival, and restart-resume with zero duplicate effects — the public
  sink API's end-to-end canary. The repo root gained a whitelist `.dockerignore` so the
  example's repo-root build context cannot carry secrets, crash dumps, or untracked
  artifacts.

## [1.2.3] - 2026-08-21

### Fixed

- **Append-log sinks no longer acknowledge filtered WAL beyond their durable checkpoint.**
  The generic idle keepalive advance made a reused slot's legitimate filtered-WAL advance
  indistinguishable from an out-of-band `pg_replication_slot_advance`, so an audit append sink
  could not detect a silent gap on reconnect. `sink_kind: :append_log` now always acknowledges
  only the durable checkpoint; state-mirror sinks retain the existing idle advance. A quiet append
  publication on a busy cluster must publish a normal heartbeat transaction to advance its
  checkpoint and release retained WAL.

## [1.2.2] - 2026-08-20

### Fixed

- **Incremental backfills no longer disappear after a crash before the first chunk commits.**
  Sink-owned adapters may return `{:ok, :backfill_pending}` from `snapshot_progress/0` after
  durably arming a backfill and before any opaque chunk token exists. Lib mode persists an
  equivalent private marker immediately after slot creation and before starting either the
  reader or stream. When a restarted pipeline finds that state with a live slot, Replicant reads
  the slot's `confirmed_flush_lsn`, chooses the greater of it and the durable checkpoint as the
  new floor, re-discovers the publication, and resumes the reader instead of incorrectly selecting
  stream-only mode. The same pending-state classification now covers reader-local contention
  reloads before the first chunk. Live PostgreSQL crash tests kill the connection synchronously
  after slot creation but before reader startup in both sink-owned and lib modes, then prove the
  backfill resumes and converges row-for-row.

## [1.2.1] - 2026-08-20

### Fixed

- **Release authorization tests no longer touch retained package evidence.** The wrong-token
  tripwire now runs a copied publisher inside a unique temporary release layout with a sentinel
  credential loader, so an interrupted test cannot leave a forged receipt behind or race a real
  candidate mint. A structural regression test prevents the fixture from returning to the
  repository's retained-artifact directory.

- **Incremental keyed snapshots now halt after bounded contention instead of retrying forever.**
  A keyed drop-set-cap breach previously emitted `:chunk_retried`, reloaded durable progress, and
  repeated without an attempt counter; a continuously contended table could therefore keep a
  pipeline alive forever without durable progress or a terminal signal. Keyed and PK-less tables
  now share the same three-contention-attempt contract and halt value-free as
  `:snapshot_table_contended` after exhaustion. Reconnect-driven window resets do not consume the
  reader-local budget. Covered by a red-first retry-state tripwire and a live PostgreSQL keyed
  drop-cap exhaustion test.

- **Post-release package CI now accepts only a coherent published identity.** The throwaway
  package workflow previously required the current version's tag, GitHub release, and Hex release
  to be absent, so the first documentation commit after a successful publication made `main` CI
  fail. Check mode now admits either a wholly free namespace or a fully published local/remote
  tag plus GitHub and Hex release, with the published tag required to be an ancestor of the
  checked source. The GitHub target and release state and Hex version, tracked package checksum,
  and documentation availability must all match. Candidate minting still requires complete
  absence; partial publication and an unrelated tag remain fail-closed.

## [1.2.0] - 2026-08-19

### Added

- **Proven support for PostgreSQL 15, 16, 17, and 18, with version-gated capabilities.** The CI
  matrix now runs the full suite (Docker-only, `wal_level=logical`) against all four majors on the
  operator-approved port mappings (`5615`/`5599`/`5617`/`5618`; `localhost:5432` is never used),
  each matrix row asserting its live `server_version_num` matches the expected major and grepping
  for an `R05-SUBSTRATE-RECEIPT pg=<major>` line emitted by a live integration test — so a skipped
  or mis-wired row reds rather than passing vacuously. A new
  `test/integration/version_behavior_test.exs` runs against whatever major the substrate is and
  branches on the live version: failover slots are proved created on PG17/18 and structurally
  rejected on PG15/16 (`{:config, :failover_unsupported}` — those majors reject the `FAILOVER`
  slot option).

- **Typed logical-slot consistent-point callback for go-forward append consumers.** The optional
  `Replicant.Sink` callback `handle_slot_origin/2` receives the LSN a go-forward
  stream begins at, on every connect and reconnect, before `START_REPLICATION`, for BOTH a
  freshly-created and a reused slot (distinguished by `context.reused?`). For a new slot the origin
  is the `CREATE_REPLICATION_SLOT` `consistent_point` (previously parsed internally and discarded on
  the plain go-forward path); for a reused slot it is the greater of the durable checkpoint and the
  slot's live `pg_replication_slots.confirmed_flush_lsn` — PostgreSQL's effective
  `START_REPLICATION` origin. `context` is value-free (`%{slot_name, reused?}`), carrying no row
  bytes. Returning `:ok`
  accepts; any other return, raise, throw, or exit halts the pipeline fail-closed
  (`:slot_origin_rejected`) — an append consumer that detects a gap past its last appended LSN gets
  a veto instead of silently skipping WAL. Missing, NULL, or malformed logical-slot state halts
  before callback/streaming as `:slot_origin_unavailable`; origin `0` is never fabricated. A sink
  that does not implement the callback is completely unaffected: no extra query, byte-identical
  streaming. Covered by red-first unit tripwires (the
  fail-closed veto proven RED by a `start_streaming` mutation) plus a live-PostgreSQL suite that
  proves the new-slot origin falls in the source-WAL creation window and the reused origin advances
  and is bracketed by the live slot state across a forced reconnect.

### Fixed

- **The slot-invalidation query no longer errors on PostgreSQL 15.**
  `pg_replication_slots.conflicting` was added in PG16; the previous PG<17 query selected
  `wal_status, conflicting`, so on PG15 it errored `column "conflicting" does not exist` — crashing
  a PG15 pipeline at the invalidation check into a reconnect storm. The query is now gated in three
  tiers by `server_version_num` (PG15 → `wal_status`; PG16 → `+ conflicting`; PG17+ → `+
  invalidation_reason, synced`), and `classify_slot_status/1` handles the PG15 single-column row
  (`wal_status = 'lost'` is PG15's sole invalidation signal). Proven red-first at the unit level and
  verified against live PostgreSQL 15/16/17/18.

- **An unknown checkpoint with an absent replication slot now halts fail-closed instead of
  silently creating a fresh slot (data-integrity, fail-closed).** In sink-owned mode a
  checkpoint read fault (`sink.checkpoint/0` raising or erroring) reads as `checkpoint_lsn 0`
  with `checkpoint_state: :fault`. The §14.15 streaming fail-open (resume-from-0, the
  idempotent sink dedups the re-stream) is safe only when the slot is **present** — a resume
  clamps to the slot's server-side `confirmed_flush_lsn`, so nothing is skipped. With the slot
  **absent** there is nothing to resume: the connect path previously treated the fault-as-0 as
  a genuine empty first run and created a fresh `CREATE_REPLICATION_SLOT`, which begins
  streaming at its own creation LSN and silently skips every transaction between the (unknown)
  real checkpoint and now — an unrecoverable data gap. That path now halts fail-closed in the
  `:data_gap` family with a distinct, value-free telemetry reason
  (`[:replicant, :connection, :slot_invalidated]`, `reason: :checkpoint_unknown`) and never
  emits `CREATE_REPLICATION_SLOT`, including in incremental-snapshot mode when its separate
  progress token is empty. A genuinely **empty** checkpoint (`checkpoint_state: :empty` — a real
  first activation / go-forward) still creates the slot as before. Covered by red-first
  connect-decision unit tests across plain and incremental modes and a live PostgreSQL fault probe
  (raising-checkpoint sink, absent slot → structural halt, zero slots created on the server).

### Security

- **Telemetry metadata and measurements are now validated by a closed key set AND a per-key
  value-shape contract, not key-closure alone (value-free hardening, Critical Rule 1).**
  `Replicant.Telemetry` previously checked only that metadata keys were on the value-free
  allowlist; a row/column value smuggled into an allowlisted key with the wrong shape (a
  string where an LSN/count/duration belongs) would still ship downstream, and measurements
  (the `:telemetry` event's 2nd argument) were not validated at all. Every permitted key now
  carries a type contract — LSNs are a non-negative integer or nil, counts and durations are
  non-negative integers, `transactional` is a boolean, `table`/`slot_name` are strings or
  value-free nil absent markers,
  `reason`/`error_class`/`kind` are atoms; measurement `duration`/`byte_size`/`change_count`
  are non-negative integers and `lag` is a signed integer (WAL-byte arithmetic). An off-list
  key or a wrong-shape value raises rather than emitting. Shape errors render only an allowed
  atom key and the value's TYPE; off-list errors elide arbitrary rejected keys as well as values,
  so the guard cannot leak attacker-controlled bytes. No emission site changed: all current
  events pass.
  Covered by red-first mutation tripwires (a string in each numeric/boolean field, a non-atom
  reason, an off-list measurement key, and a value-free-error assertion) plus the full live
  PostgreSQL suite.

- **Logical-decoding message `prefix`/`content` bytes are now guarded against leaking into any
  failure surface by an adversarial regression suite (value-free hardening, Critical Rule 1).**
  A message's `prefix` and `content` are user-controlled bytes (a `pg_logical_emit_message`
  caller chooses them), so they can carry a secret or a row value. `test/replicant/message_value_safety_test.exs`
  drives a hostile prefix/content — including a NUL and an invalid-UTF-8 byte — through every
  replicant-owned failure surface (a malformed `'M'` frame decode, a sink `raise`/`throw`/`exit`/
  non-`:ok` return, the transactional-message-before-`Begin` halt, and the `[:message, :received]`
  / `[:sink, :failed]` telemetry events) and asserts the bytes never appear in the resulting
  `%Replicant.Error{}`, its `Exception.message/1`, or the telemetry event — in either the printable
  or the raw byte-list rendering. Replicant remains prefix-blind: an unknown/hostile prefix yields
  only the structural reason atom. No production behavior changed (the boundary already held); each
  assertion is proven non-vacuous by a documented mutation of the exact scrub it guards.

- **Release publication preserves the exact reviewed package bytes and minimizes credential
  exposure.** The guarded R07 path rejects artifact/receipt/witness overrides in publish mode,
  validates the exact version-and-digest authorization before reading `HEX_API_KEY`, uploads the
  immutable candidate without rebuilding, verifies Hex's checksum through the unauthenticated
  public release endpoint, and requires the refetched tarball to match the witnessed SHA-256
  before its fresh-consumer smoke. Shipped source guidance names the exact-tag push and guarded
  uploader rather than the rebuilding `mix hex.publish` task.

### Changed

- **Retry-guidance for retryable non-transactional messages is reconciled to idempotency, not a
  one-time nonce.** `docs/INVARIANTS.md` §3 previously suggested `strategy :one_time_nonce` keyed
  on a message's `{lsn, ordinal}` to make its effect once. Because non-transactional delivery is
  at-least-once, a lawful reconnect re-delivers the same message, and a one-time-nonce admission
  would *reject* that replay and fail the retry — dropping the effect. The guidance now recommends
  `strategy :idempotency` keyed on the message's **LSN** (the `handle_message/2` context is
  `%{lsn: lsn}`, unique per non-transactional WAL record; `ordinal` is a transactional-message
  field and is absent here) so the replay is a durable no-op, agreeing with `README.md` and
  ADR-0001; the `handle_message/2` docstring states the same.

## [1.1.0] - 2026-08-13

### Fixed

- **Float-array casting no longer halts the pipeline on valid Postgres output (Critical-Rule-1
  path, fail-closed).** The `_float4`/`_float8` array clauses called `String.to_float/1`, which
  raises on the exact text Postgres `float4out`/`float8out` emits for whole numbers (`"1"`),
  scientific notation (`"1e+20"`), and the special values `NaN`/`Infinity`/`-Infinity`. So a
  `double precision[]` / `real[]` column holding an ordinary whole-valued element raised inside
  `Casting.Types.cast_record/2`; the decode boundary caught it and halted the pipeline
  fail-closed (no data loss, no value leak), but a schema with a whole-number float-array element
  permanently stalled the consumer. The array clauses now mirror the scalar `float*` clause
  (`Float.parse` fallback + the `:nan`/`:infinity`/`:neg_infinity` atoms) and never raise. For
  symmetry the `_int*` array clause is likewise lenient (`Integer.parse` fallback) instead of
  `String.to_integer/1`. The `Casting.Types` moduledoc's raise-site list is now accurate (the
  array bangs it omitted are gone). Covered by a new red-first float-array unit test (whole
  numbers, scientific notation, special values, NULL, multidimensional nesting).

### Changed

- **Post-halt incremental-window calls are rejected with `{:error, :window_reset}`.** After a
  fail-closed halt, the `{:message, ...}` cast was already dropped, but the three incremental
  snapshot-window `handle_call` clauses (`open_snapshot_window`, `deliver_snapshot_chunk`,
  `finish_snapshot_table`) still ran — so `apply_ready_chunks` could call `sink.handle_snapshot`
  once during the async teardown window. Idempotent sinks bound the impact, but this contradicted
  the halt contract the module states. All three now carry a `halted: true` guard returning
  `{:error, :window_reset}` (the reload/stop signal the reader already handles). Covered by a
  red-first halted-guard unit test.
- **Snapshotter / incremental-reader connection opts use `Keyword.merge` (library wins).** Both
  reader call sites used `conn_opts ++ [pool_size: 1]`, so a caller-supplied `pool_size` won over
  the library's and duplicate keys reached Postgrex. Now `Keyword.merge(conn_opts, pool_size: 1)`
  — parity with the checkpoint-store and connection merges, which document the library-wins rule
  as load-bearing.

## [1.0.0] - 2026-08-13

### Fixed

- **Incremental-reader "exactly-one" made structural (was comment-defended).** The
  incremental-backfill reader is `spawn_link`'d to the Connection, and the "exactly one reader
  per slot" invariant was previously defended only by comments (`reader_pid` carried across
  reconnect + `retire_reader/1` on every reconnect path). A future reconnect path that forgot
  `retire_reader` would spawn a second reader → double delivery of snapshot chunks. The reader
  now registers under `{:incremental_reader, slot}` in `Replicant.Registry` (`:unique`) at start;
  a live prior registration halts fail-closed (`:duplicate_reader`) instead of double-delivering.
  Registry auto-frees the key on the owner's death, so the normal retire+restart flow is unchanged.
- **v1 snapshot value-type convergence.** `snapshot: true` shipped Postgrex's native row
  decode (`SELECT *`), so a typed column delivered a different runtime type from the snapshot
  than from the stream — e.g. a `timestamp` column arrived as `%NaiveDateTime{}` from the v1
  snapshot and `%DateTime{}` from the stream (which casts through `Casting.Types.cast_record/2`).
  The incremental snapshot was fixed; v1 was not. v1 now projects `<col>::text` and casts each
  value through the SAME path the stream uses, so the v1 snapshot and the stream deliver
  byte-identical `%Change{}.record` values for every type. Also extends `cast_record` to
  recognize bool's full-word `::text` form (`"true"`/`"false"`) — PG `bool::text` emits the word
  form while pgoutput emits `"t"`/`"f"`, so both `::text` snapshot paths (v1 AND incremental)
  previously delivered the string `"true"` for a bool column where the stream delivers boolean
  `true`; both now converge to boolean. (Critical Rule 1 boundary preserved; the stream never
  sends the word form, so the new clauses fire only on snapshot paths.)
- **postgrex CVE bump (0.22.2 → 0.22.4).** `mix hex.audit` reported two advisories on
  postgrex 0.22.2: CVE-2026-58225 (LOW, dollar-quote in `Postgrex.Notifications` reconnect
  replay, fixed 0.22.3) and CVE-2026-66838 (MEDIUM, SQLi via the `:comment` option in
  `Postgrex.stream/4`, fixed 0.22.4). Replicant's call sites use neither vector (the snapshotter's
  `Postgrex.stream` passes no `:comment`; there is no `Postgrex.Notifications` usage), but the floor
  moves to `~> 0.22.4` so the audit is clean and transitive consumers are not exposed. No
  `ReplicationConnection` API change across 0.22.2 → 0.22.4 (security patches only).
- **Integration suite was silently masked.** Every integration module started a NAMED Postgres
  pool in `setup` and never stopped it; ExUnit's `async: false` one-process model then made test 2+
  fail with `{:error, {:already_started, _}}`, cascading to setup failure. The full integration
  suite was 66 tests / 31 failures — roughly half the live-PG16 crash-injection marquees (the
  project's primary correctness evidence) were not running. `PG16.named_conn/2` now centralizes
  per-test isolation (start the pool unlinked + register an `on_exit` that stops it); all 23
  named-pool sites route through it. The full suite is now 66/0.
- **Bound the lib-mode incremental-snapshot concurrency marquee's writer** and
  assert real chunk/stream overlap before quiescing it, so constrained CI
  runners prove convergence instead of being starved by an unbounded WAL source.

### Added

- **Actual replication-session identity.** Every connect and reconnect now runs
  `IDENTIFY_SYSTEM` on the exact `Postgrex.ReplicationConnection` before reading
  any sink-owned or library-owned checkpoint. The public
  `%Replicant.SessionIdentity{}` and optional `handle_session_identity/2`
  callback let a source-aware sink reject drift synchronously; malformed identity
  or any callback failure halts with a fixed value-free reason.

- **Foundational ADRs + published Critical Rules.** Four ADRs record the load-bearing 1.0
  posture decisions a bare-clone maintainer cannot recover from code alone: [0003](docs/adr/0003-value-free-error-boundary.md)
  the value-free error/log/telemetry boundary, [0004](docs/adr/0004-commit-lsn-transaction-watermark.md)
  the commit-LSN transaction-granularity watermark, [0005](docs/adr/0005-spill-is-ephemeral-scratch.md)
  spill as ephemeral non-fsync'd scratch, [0006](docs/adr/0006-fail-closed-supervision.md) the
  `:one_for_all` + `:temporary` fail-closed supervision. The 5 Critical Rules are published as
  [sink invariants](documentation/topics/delivery/invariants.md) (sink-author-facing; `AGENTS.md` was removed from the
  tarball in 0.2.1 as an agent contract, so this is the published home for the binding invariants).
  Both ship in the Hex tarball (`docs` added to package `files`) and render on HexDocs.

### Changed

- **`Replicant.Assembler` split into three modules.** The assembler was a 1633-LOC god module;
  it is now `Replicant.Assembler` (Core: v1 router + sink-dispatch/scrub cluster + change-building +
  watermark, 1072 LOC), its streaming helper (proto-v2 reassembly + spill,
  398 LOC), and its batch helper (batched-checkpoint buffering + flush, 230 LOC). The
  `%Assembler{}` struct is UNCHANGED; every moved function is a pure function on that struct, and
  the 545-unit + 613-integration suites are the preservation net (green at every commit, no
  behavior change). The cross-cutting Rule-1 scrub cluster stays intact (every sink-call site keeps
  its value-free `rescue`/`catch`); the moved batch-flush scrub travels as one tamper-tested unit.
  The Core↔Streaming/Core↔Batch call cycles are runtime-resolved in Elixir; the 8 widened `defp`→`def`
  internal seams carry `@doc false`. Closeout: fresh-context diff-review CLEAN; cross-vendor
  codex+claude CLEAN; crash-injection marquees loss=0 / effect-dup=0 green against live PG16.
- **Batch spill-IO fault now labeled `:spill_io_failed` (was `:sink_failed`).** A spill-IO fault
  (a lazy Reader raising `Spill.Error` while the sink forced its enumeration during sink-owned batch
  delivery) is now distinguished from a sink fault — parity with the per-transaction `deliver_now`
  path, which already labeled it `:spill_io_failed`. Still fail-closed and value-free (Critical Rule
  1); only the surfaced error reason / telemetry `:reason` becomes more specific for triage.
- **Batch flush-trigger deduplicated.** The lib-batch and sink-owned-batch flush triggers were
  two identical `cond` blocks (count cap OR LSN-span cap OR buffer); extracted to a shared
  `Assembler.maybe_trip_batch/3` so the two modes cannot drift (a drift would silently change the
  dup bound in one mode). Pure refactor, behavior unchanged.
- **Conformance suite tamper-evidence is now machine-checked.** A parametric byte-flip test
  (type byte + sampled payload, per message class) proves each real-captured fixture goes red on
  mutation — previously tamper-red by construction (strict pattern-matches), not by test.
- **Install constraint corrected.** The README and getting-started Livebook shipped
  `{:replicant, "~> 0.2"}` (= `< 0.3.0`), locking users out of every 0.3 feature; the
  prepared 1.0 source release now shows `~> 1.0`. The coordinated AshReplicant 1.0
  release will require Replicant 1.x; that consumer dependency change lands separately.
- **Release hygiene.** A `.tool-versions` pins Elixir 1.20.3-otp-29 / Erlang 29.0.3; CI's `setup-beam`
  is aligned to it (it was otp-27 / elixir-1.17, and the formatter's list-wrap heuristic is
  version-sensitive — `mix format --check-formatted` was red on the dev toolchain). `mix audit`
  (the declared-but-unenforced `deps.unlock --check-unused` + `hex.audit` + `deps.audit` alias) is
  now a CI gate before build, and the cache key binds the pinned toolchain + `mix.lock` + `.tool-versions`.
- **Hex package boundary.** Package files now enumerate the published docs and
  ADR directories instead of including all of `docs/`, so ignored local
  specs, plans, reviews, and handoffs cannot leak into release bytes.
- **`Replicant.Config.t` no longer advertises a `:batch` key.** It is derived from
  `checkpoint_store[:batch]`; a top-level `batch:` option is rejected with `:config_invalid`, so the
  public type advertising it was a trapdoor.
- **`%Transaction.changes` typed as the union it is.** Was `Enumerable.t()` (broad enough to hide
  that a spilled streamed txn delivers a single-pass `Replicant.Spill.Reader`, not a re-iterable
  List); now `[Change.t()] | Spill.Reader.t()` with a strengthened moduledoc naming the forbidden
  calls (`length/1`, `Enum.to_list/1`, re-iteration) that force a spilled txn back into RAM.
- **Hex description states the delivery guarantee honestly.** Was an unqualified "exactly-once
  delivery"; now "zero-loss delivery — exactly-once for transactional sinks, at-least-once
  (duplicate-bounded) for non-transactional sinks" (Critical Rule 3).
- **The three vendored public functions are specced.** `Casting.Types.cast_record/2`,
  `Casting.ArrayParser.parse/1`, `Decoder.OidDatabase.name_for_type_id/1` now carry `@spec`; the
  frozen public surface is fully specced.

## [0.3.1] - 2026-07-14

### Changed

- **Docs.** Documented the A6 command-error watchdog on every surface it was missing:
  a "Resilience knobs" reference section in the getting-started Livebook (grouping
  `max_inflight_lag`, checkpoint-store retry, `max_command_retries`, and `failover`), and
  the `max_command_retries` option + `[:connection, :command_error_halt]` event in
  `usage-rules.md`. No library API change (the watchdog itself shipped in 0.3.0).

## [0.3.0] - 2026-07-14

### Added

- **Replication-command-error watchdog (`max_command_retries`, default 5).** A persistent
  pre-frame replication-command error (e.g. `CREATE_REPLICATION_SLOT` failing because the
  server's replication slots are exhausted, or a slot already active for another consumer)
  previously reconnected forever via `auto_reconnect`. The pipeline now halts fail-closed and
  stays idle after `max_command_retries` failed connect cycles without the stream establishing,
  emitting `[:replicant, :connection, :command_error_halt]` (value-free metadata:
  `attempt`/`max_retries`/`slot_name`). `max_command_retries: 0` halts on the first fault.
  Transient outages that occur once the stream is flowing still self-heal (the counter resets
  on the first replication frame), and a down server keeps retrying untouched. The bound is a
  cycle count, not a wall-clock time. (Behavior change: persistent pre-frame command errors
  now halt instead of livelocking.)

## [0.2.2] - 2026-07-14

### Added

- **Getting-started Livebook.** `notebooks/getting_started.livemd` — a runnable, self-verifying
  interactive tour: it starts a live pipeline, streams `INSERT`/`UPDATE`/`DELETE` through a small
  in-notebook sink, then demonstrates the unchanged-TOAST sentinel, transaction-granularity
  exactly-once, snapshot/backfill, and logical-decoding messages. Rendered on HexDocs (with a
  "Run in Livebook" badge) and shipped in the Hex package. Its code is executed against a live
  PG16/PG17 on every CI run (`test/integration/livebook_getting_started_test.exs`), so it can
  never drift from the library. No library API change.

## [0.2.1] - 2026-07-14

### Changed

- Packaging: `AGENTS.md` is no longer included in the published Hex tarball — it is an
  agent-contract/meta file, not part of the library's public documentation. No code change.

## [0.2.0] - 2026-07-14

### Added

- **Idle-slot heartbeat / ack-advance.** On a keepalive with zero transactions in flight, the
  confirmed-flush LSN advances to `wal_end`, so a quiet-but-filtered publication no longer pins
  WAL indefinitely (the #1 real-world logical-replication incident class). Always on, no knob; the
  advance is gated on a transaction-boundary predicate (no open transaction, no in-flight streamed
  txn, checkpoint ≥ last commit) so it can never ack past an undelivered transaction or message.
- **Incremental (resumable) initial snapshot.** `snapshot: [mode: :incremental]` chunks the
  backfill and persists a resume token, so a large snapshot survives a restart without re-copying
  from scratch. The streaming window drops any snapshot chunk row a concurrent change already
  superseded (convergence-safe, effect-once); PK-update, delete, and truncate all taint the
  drop-set correctly.
- PostgreSQL 17+ forward-compatibility: reads the authoritative `invalidation_reason` slot
  column (plus `wal_status`/`conflicting`) on PG17+ for complete invalidation detection.
- Opt-in `failover: true` for PG17 failover slots (HA resume on a promoted standby). Halts
  fail-closed `{:config, :failover_unsupported}` on PG16.
- Fail-closed halt `{:slot_synced_unpromoted}` when pointed at an unpromoted standby's synced slot.
- GitHub Actions CI matrix testing PG16 and PG17.
- **Multi-publication per pipeline.** `publication:` accepts a single validated name **or a list**
  (`publication: ["p1", "p2"]`) to stream the union of several publications through one slot. Every
  name is identifier-validated; `start_replication/3` and the four discovery queries bind
  `DISTINCT ... pubname = ANY($1)`, and `publication_exists/1` interpolates a validated `IN (...)`
  list (the connect-chain simple-query protocol can't bind `$1`). A new connect-chain
  `:publication_check` step **halts fail-closed if the found-pubnames set ≠ the requested set** — a
  `START_REPLICATION` that names a missing publication would otherwise silently stream the subset.
  pgoutput de-dupes overlapping tables across publications on the wire.
- **Logical-decoding messages** (`pg_logical_emit_message`). Opt-in via `messages: true` (the sink
  must implement `handle_message/2`, else the pipeline is rejected at start as `:messages_unsupported`
  rather than silently dropping messages later). The guarantee is stated honestly per message kind:
  a **transactional** message (`transactional => true`) rides `%Transaction{messages: [...]}` and is
  **effect-once** (inherits the txn `commit_lsn` dedup); a **non-transactional** message routes to
  `handle_message/2` and is **at-least-once — duplicates possible on reconnect** (no dedup key). Two
  durability seams prevent silent loss: the idle-ack `track_txn` bump (§8.1 — a non-txn message in
  flight blocks the idle slot advance, so a keepalive cannot advance `confirmed_flush` past an
  undelivered message) and the batch-boundary `{:flush_before_message}` seam (§8.4 — a non-txn
  message flushes an open sink-owned batch in delivery order). New `%Message{}` struct
  (`transactional?`, `lsn`, `prefix`, `content`, `xid`, `ordinal`) decoded by v1 + streamed clauses;
  the `messages` flag threads through to `start_replication`. A message's `content` and `prefix` are
  user bytes (Critical Rule 1: never logged or surfaced in telemetry).

## [0.1.0] - 2026-07-08

First public release: the complete v1 zero-loss streaming CDC core plus every
delivery slice — initial snapshot/backfill, the lib-owned checkpoint store for
non-transactional sinks, batched checkpointing, sink-owned atomic batch
delivery, `pgoutput` proto-v2 in-progress-transaction streaming, and
consumer-side disk spill for oversized transactions — each closeout-reviewed
against a real-PG16 crash-injection suite (loss = 0, effect-dup = 0).

### Added — Consumer-side disk spill for oversized transactions (`replicant-streaming-spill`)

- **Consumer-side disk spill** (opt-in `streaming: [spill: [dir: …, max_spill_bytes: …]]`): a single
  in-progress streamed transaction **larger than `max_inflight_lag`** reassembles partly on disk and
  delivers effect-once as a lazy, single-pass, disk-backed `%Transaction{changes: …}` (an
  `Enumerable.t()`, `Replicant.Spill.Reader`) — instead of hitting the §4 fail-closed halt. Two
  ceilings: resident RAM `max_inflight_lag` (the spill trigger) and disk `max_spill_bytes`
  (`:spill_exhausted` halt; default `16 × max_inflight_lag`, `dir` default a `0700` subdir of
  `System.tmp_dir!()`). The §4 in-flight-lag numerator is `received − floor − spilled` (spilled bytes
  are on disk, not RAM, so a legitimately-spilling txn is not counted toward the RAM halt) compared
  to `max_inflight_lag + max_spill_bytes` (RAM + disk); resident RAM is bounded by the spill trigger.
  A new
  `Replicant.Spill` module is the sole `File.*` + at-rest boundary (`0700` dir / `0600` per-txn files,
  length-prefixed frames, per-slot startup sweep, value-free `:spill_io_failed`); spill files are
  ephemeral non-fsync'd scratch, deleted on commit/abort/reset/halt. **Delivery obligation:** a spilled
  txn's `changes` is single-pass and valid only during the `handle_transaction/1`/`handle_batch/1` call —
  iterate it with `Enum`/`Stream` (never `length`/`Enum.to_list`, which would force the whole txn into
  RAM); do not retain it past the call. Composes with the batch modes (a spilled txn buffered into a
  sink-owned batch migrates its file to the batch, delivered/deleted at flush). Emits
  `[:replicant, :stream, :spilled]` and `[:replicant, :stream, :spill_exhausted]` (both value-free).
  No in-lib encryption — a persistent `dir` is the operator's to
  place on a secure/encrypted volume and to clean on decommission.

### Added — Sink-owned atomic batch delivery (`replicant-batch-delivery`)

- **Sink-owned atomic batch delivery** (`batch_delivery:`): an optional `handle_batch/1` sink
  callback delivering N committed transactions as one atomic unit, amortizing a transactional
  sink's per-commit cost. Preserves effect-once (dup=0, loss=0). Opt-in via a top-level
  `batch_delivery: [max_transactions: 100, max_delay_ms: 1000]` (sink-owned only; mutually
  exclusive with `checkpoint_store`). Emits `[:replicant, :sink, :batch_committed]`.

### Added — Batched checkpointing (lib mode) (`replicant-batching`)

- **Batched checkpointing (lib mode).** Opt-in `checkpoint_store: [batch: [max_transactions: 100, max_delay_ms: 1000]]` defers the lib-owned checkpoint write + slot ack to once per batch, amortizing the per-transaction store round-trip. Sink delivery stays per-transaction; the sink contract is unchanged. loss=0 is unconditional; the crash/stop dup bound widens to one batch. An auto LSN-span cap (`max_inflight_lag/4`) keeps a batch from self-tripping the §4 in-flight-lag halt.

### Added — Bounded-retry-then-halt on checkpoint-store faults (`replicant-store-fault-retry`)

- `:checkpoint_store` gains two retry-policy keys: `max_retries` (default 5, non-negative
  integer; `0` = halt-now) and `retry_backoff_ms` (default 1000, positive integer). A
  **transient** connect-read store fault now paces `max_retries` FRESH reconnects (each
  re-runs the full connect chain, so slot invalidation is re-checked every attempt) instead
  of retrying UNPACED forever; a **transient** mid-stream checkpoint write fault retries
  `max_retries` times — blocking the serial applier, so **duplicate-bounded-to-one is
  preserved** — instead of halting on the first fault. A **permanent** fault
  (`:checkpoint_store_schema_mismatch` / `:config_invalid`) halts immediately, 0 retries. On
  exhaustion the pipeline halts fail-closed via `Supervisor.halt` (**loss = 0 preserved**).
  The default policy tolerates ~5s of store outage before halting. Sink-owned mode is
  untouched. Resolves the checkpoint-store closeout design-decision **F3**.
- New value-free telemetry `[:replicant, :checkpoint_store, :retrying]` (`slot_name`,
  `attempt`, `max_retries`) fires on each retry; `attempt` + `max_retries` added to the
  value-free telemetry allowlist.

### Added — Lib-owned checkpoint store (non-transactional sinks) (`replicant-checkpoint-store`)

- A second checkpoint **mode**, selected once in `Replicant.Config` by the presence of a
  `:checkpoint_store` option. **Absent** → today's sink-owned path, unchanged. **Present**
  → the library owns the checkpoint for a **non-transactional** sink (files, S3, Kafka,
  external APIs) by writing it to a durable Postgres table **after** the sink confirms
  persist. Guarantee: **at-least-once, duplicate bounded to one transaction, never loss —
  NOT effect-once** (a non-transactional sink cannot dedup).
- `Replicant.CheckpointStore` — a supervised GenServer over a normal Postgrex connection
  owning one `replicant_checkpoints` row per slot (`commit_lsn bigint`; validated table
  identifier, values bound `$n`). Lazy `CREATE TABLE IF NOT EXISTS` + `information_schema`
  shape-probe (a wrong pre-existing `commit_lsn` type halts `:checkpoint_store_schema_mismatch`),
  non-sync connect for boot resilience, all behind the value-free error boundary (Critical Rule 1).
- The checkpoint **write** lives in the `Assembler`'s `apply_sink`, after the sink returns
  `{:ok, _}` and **before** the `[:replicant, :sink, :committed]` telemetry / ack
  (checkpoint-after-persist); a write fault halts `:checkpoint_store_failed`, never announcing
  commit. The three checkpoint **reads** redirect to the store: the connect-time authority
  (a store read fault fail-closes to a retryable disconnect, never streaming past an unknown
  checkpoint), the go-forward guard (deferred from config to connect), and the watermark
  pre-skip (an in-memory watermark seeded once from the connect read).
- `snapshot: true` composes with lib mode: the snapshot handoff LSN is written to the store
  (the sink's `handle_snapshot_complete/1` is not called in lib mode), ordered before streaming;
  a handoff write fault halts `:snapshot_handoff_failed` (whole-snapshot redo on operator restart).
- `Replicant.Sink`: `checkpoint/0` is now an `@optional_callbacks` entry — a lib-mode sink
  implements only `handle_transaction/1` (persisting data; its returned LSN is ignored).
  `Config` enforces `checkpoint/0` presence at start for sink-owned mode only.
- New telemetry `[:replicant, :checkpoint_store, :written | :read | :failed]`; new `Replicant.Error`
  reasons `:checkpoint_store_failed` and `:checkpoint_store_schema_mismatch`; `slot_name` added to
  the value-free telemetry allowlist.

### Added — Initial snapshot / backfill (`replicant-snapshot`)

- `snapshot: true` start mode: `Replicant.start_link/1` bootstraps a `:state_mirror`
  (or any snapshot-capable) sink from an already-populated source and hands off to
  streaming at the snapshot LSN — **gap-free and dup-free** by the existing transaction
  watermark. Composes with `go_forward_only` and resume (both `true` → `:conflicting_start_mode`).
- `Replicant.Sink` gains two `@optional_callbacks`: `handle_snapshot/2` (batch upsert;
  `first_for_table?` triggers the per-table reset — a hard redo-safety obligation) and
  `handle_snapshot_complete/1` (the durable checkpoint handoff). `%Change{op: :snapshot}`
  carries backfill rows.
- `Replicant.Snapshotter` reads the publication's tables at the exported
  `consistent_point` via a `REPEATABLE READ` cursor on a separate connection, behind a
  value-free error boundary (Critical Rule 1). `EXPORT_SNAPSHOT` slot creation +
  `SET TRANSACTION SNAPSHOT` (snapshot-name-literal validated, not the identifier
  allowlist) + server-side `format('%I.%I')` table quoting.
- Fail-closed crash recovery: a mid-COPY crash halts `:snapshot_incomplete` (never
  auto-drops a slot); a checkpoint read fault in snapshot mode halts
  `:checkpoint_unreadable`. The operator drops the slot to retry.
- `Replicant.lsn_from_string/1`; `Replicant.Error` reason `:snapshot_failed`.

### Added — Plan 1: offline CDC core (decode / assemble / validate / redact)

- Vendored `pgoutput` byte parser behind a **value-free-error decode boundary**
  (`Replicant.Decoder.decode/1`) — catches every raise and scrubs raw bytes so no
  row value ever reaches an error, log, or telemetry event (Critical Rule 1).
- Type-aware value casting (`Replicant.Casting.Types` / `Replicant.Casting.ArrayParser`)
  and the OID→type database (`Replicant.Decoder.OidDatabase`), vendored from walex
  (MIT; credited in `NOTICE`).
- `Replicant.Assembler` — pgoutput message stream → `%Replicant.Transaction{}`:
  transaction-granularity commit LSN, unchanged-TOAST extraction (the sentinel is a
  first-class `unchanged` list, never in `record`), watermark skip
  (`commit_lsn <= checkpoint`), additive/destructive schema-change classification
  with fail-closed halt, and synchronous per-transaction sink apply.
- Data contract structs: `Replicant.Transaction`, `Replicant.Change` (+ `Change.Column`),
  `Replicant.SchemaChange`; the LSN facade (`t:Replicant.lsn/0` uint64, `lsn_to_string/1`).
- `Replicant.Sink` behaviour with `@optional_callbacks` (a minimal sink compiles clean).
- Identifier allowlist (`Replicant.Identifier`) + validated slot/publication SQL builder
  (`Replicant.QueryBuilder`), hardening walex's raw interpolation against injection
  (Critical Rule 2).
- Structure-only telemetry allowlist (`Replicant.Telemetry`) — LSNs/counts/table
  names/durations/error classes only, never row values (Critical Rule 1).
- Typed, value-free `Replicant.Error`.
- Real-`pgoutput` byte conformance suite (walex-captured fixtures) covering every
  message type including the unchanged-TOAST sentinel and all replica-identity modes —
  runs with no live database.

### Fixed — Plan 1 closeout review (2026-07-04)

- The assembler's value-free boundary now catches sink `throw`/`exit` (not only
  raises), scrubbing them value-free — a sink exit reason (e.g. a `GenServer.call`
  timeout) can embed the transaction's row values (Critical Rule 1).
- A row or truncate for a relation never seen in the stream halts fail-closed
  instead of emitting a table-less empty change checkpointed as success.
- A replica-identity change expressed via the `:key`-flagged column set (a
  `REPLICA IDENTITY USING INDEX` / primary-key swap with the enum unchanged) now
  classifies `:destructive` (spec §7/§9), not silently unhandled.
- `old_record` is key-only under non-FULL replica identity — the NULL placeholders
  a key tuple carries for non-key columns are dropped (spec §7).
- A multi-relation `Truncate` assigns each relation a unique, monotonic `ordinal`
  (previously all shared one, colliding with a following change's ordinal).
- Sink raise/throw/exit failures are labeled `:sink_failed` (distinguishable from a
  casting `:decode_failure`).

### Added — Plan 2: live streaming + exactly-once

- `Replicant.Connection` (`Postgrex.ReplicationConnection`) — owns the replication
  slot and advances it only after the sink durably commits: keepalive replies and
  the async ack report the **last durably-checkpointed LSN** as the flush position
  (never the received `wal_end` — fixes walex's fire-and-forget `wal_end+1`
  at-most-once ack). Decodes each WAL message behind the value-free boundary and
  forwards decoded messages to the assembler; never blocks on the sink.
- **Slot-invalidation fail-closed halt** (spec §8 R-ISO) — detects `wal_status = 'lost'`
  or `conflicting` on PG16 (not `invalidation_reason`, which is PG17+) and halts the
  pipeline permanently rather than silently recreating the slot.
- `Replicant.AssemblerServer` — a serial process that applies the sink synchronously
  off the keepalive path; halts fail-closed on a destructive schema change or a sink
  write fault. `Replicant.Pipeline` (`:one_for_all`) + `Replicant.Supervisor`
  (`DynamicSupervisor`) + the OTP `Application` callback + a named `Registry`.
- **Go-forward-only start guard** (`Replicant.Config`) — refuses a `:state_mirror`
  sink resuming from an empty checkpoint without `go_forward_only: true`.
- **Bounded in-flight window + fail-closed "sink cannot keep up" lag-halt** (spec §4) —
  the Connection tracks un-checkpointed WAL lag and halts fail-closed past a
  configurable `:max_inflight_lag` (default 64 MiB backlog ceiling) rather than
  growing the assembler mailbox unboundedly; keepalive-safe (never blocks the
  Connection).
- `byte_size` + `lag_ms` on `[:replicant, :transaction, :assembled]`; the
  `[:replicant, :connection, *]` and `[:replicant, :checkpoint, :advanced]` events.
- Gated crash-injection integration suite (real PG16, `wal_level=logical`): baseline
  exactly-once, crash-and-resume (loss = 0), re-delivery dedup (effect-dup = 0),
  mid-transaction + during-keepalive kills, the §4 backpressure spike, and an
  independent PG16 `pgoutput`-conformance capture.
- `postgrex ~> 0.22.2` dependency (co-resolves with `decimal ~> 3.1`; floor is
  0.22.2 for CVE-2026-32687).

### Fixed — Plan 2 closeout review (2026-07-05)

- **Data loss on a missing slot with a live checkpoint** — an absent
  `pg_replication_slots` row was unconditionally recreated; with a non-empty sink
  checkpoint the fresh slot streamed from its creation LSN, silently skipping the
  WAL between the checkpoint and now. Now halts fail-closed with a `:data_gap`
  signal when the checkpoint is non-empty; an empty checkpoint (first run /
  go-forward) still creates the slot (spec §8 / §14.19).
- **Over-advance on a sink-returned LSN** — the ack advanced to whatever LSN
  `handle_transaction/1` returned; a value higher than the transaction's own
  commit LSN would advance the slot past un-persisted WAL. The ack now uses the
  known `txn.commit_lsn` (spec §2 / §14.20).
- **Go-forward guard fail-open on an invalid `sink_kind`** — an unrecognized
  `sink_kind/0` return was treated as the laxer `:append_log`; a typo could let an
  empty `:state_mirror` sink start and partial-deliver. Unknown kinds now coerce to
  the strict `:state_mirror` default.
- **Caller `:connection` opts could override library control opts** — a caller
  `sync_connect`/`name`/`auto_reconnect` in `:connection` won over the library's,
  breaking the non-blocking facade or Registry wiring. The library's control opts
  now take precedence.
- **Sink write-fault recovery contract clarified** — a sink write fault is a
  **permanent** fail-closed halt (operator restart required), not auto-retry
  (spec §6 / §14.18).

[Unreleased]: https://github.com/baselabs/replicant/compare/baselabs_replicant-v4.0.0...HEAD
[4.0.0]: https://github.com/baselabs/replicant/compare/baselabs_replicant-v3.1.0...baselabs_replicant-v4.0.0
[3.1.0]: https://github.com/baselabs/replicant/compare/baselabs_replicant-v3.0.0...baselabs_replicant-v3.1.0
[3.0.0]: https://github.com/baselabs/replicant/compare/baselabs_replicant-v2.1.1...baselabs_replicant-v3.0.0
[2.1.1]: https://github.com/baselabs/replicant/compare/baselabs_replicant-v2.1.0...baselabs_replicant-v2.1.1
[2.1.0]: https://github.com/baselabs/replicant/compare/baselabs_replicant-v2.0.0...baselabs_replicant-v2.1.0
[2.0.0]: https://github.com/baselabs/replicant/compare/baselabs_replicant-v1.7.0...baselabs_replicant-v2.0.0
[1.7.0]: https://github.com/baselabs/replicant/compare/v1.6.1...baselabs_replicant-v1.7.0
[1.6.1]: https://github.com/baselabs/replicant/compare/v1.6.0...v1.6.1
[1.6.0]: https://github.com/baselabs/replicant/compare/v1.5.1...v1.6.0
[1.5.1]: https://github.com/baselabs/replicant/compare/v1.5.0...v1.5.1
[1.5.0]: https://github.com/baselabs/replicant/compare/v1.4.2...v1.5.0
[1.4.2]: https://github.com/baselabs/replicant/compare/v1.4.1...v1.4.2
[1.4.1]: https://github.com/baselabs/replicant/compare/v1.4.0...v1.4.1
[1.4.0]: https://github.com/baselabs/replicant/compare/v1.3.0...v1.4.0
[1.3.0]: https://github.com/baselabs/replicant/compare/v1.2.4...v1.3.0
[1.2.4]: https://github.com/baselabs/replicant/compare/v1.2.3...v1.2.4
[1.2.3]: https://github.com/baselabs/replicant/compare/v1.2.2...v1.2.3
[1.2.2]: https://github.com/baselabs/replicant/compare/v1.2.1...v1.2.2
[1.2.1]: https://github.com/baselabs/replicant/compare/v1.2.0...v1.2.1
[1.2.0]: https://github.com/baselabs/replicant/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/baselabs/replicant/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/baselabs/replicant/compare/v0.3.1...v1.0.0
[0.3.1]: https://github.com/baselabs/replicant/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/baselabs/replicant/compare/v0.2.2...v0.3.0
[0.2.2]: https://github.com/baselabs/replicant/compare/v0.2.1...v0.2.2
[0.2.1]: https://github.com/baselabs/replicant/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/baselabs/replicant/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/baselabs/replicant/releases/tag/v0.1.0
