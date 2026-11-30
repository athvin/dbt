# The DuckFleet fork

`athvin/dbt` is dbt-labs/dbt (the Rust dbt v2) plus a first-class DuckFleet
adapter. dbt v2 has no out-of-tree adapter plugins (the adapter set is a closed
`AdapterType` enum), so DuckFleet ships as this fork. The default branch,
`duckfleet-adapter`, is upstream `main` plus the DuckFleet commits. Releases are
`duckfleet-v*` tags, built by `.github/workflows/duckfleet-release.yml`.

## What the fork adds

Keep this diff small and in as few places as possible; every line here is a line
that can conflict on the next sync.

- `crates/dbt-adapter/src/engine/duckfleet.rs`: the DuckFleet engine (HTTP to the
  DuckFleet gateway through the sidecar client).
- `dbt_macro_assets/dbt-duckfleet/`: the macro package (DuckDB macros are
  inherited; the seed override binds INSERTs).
- Registration of `AdapterType::DuckFleet` and its dispatch to DuckDB's macros:
  small edits in `dbt-adapter`, `dbt-adapter-core`, `dbt-adapter-engine`,
  `dbt-adapter-sql`, `dbt-schemas`, `dbt-profile-schemas`, `dbt-jinja`
  (`dispatch_object.rs`), `dbt-loader`, `dbt-compilation` and `dbt-tasks-sa`.
- `.github/workflows/duckfleet-release.yml` and
  `.github/workflows/duckfleet-upstream-check.yml`.

The exact list, from any checkout:

```sh
git fetch https://github.com/dbt-labs/dbt.git main:refs/remotes/upstream/main
git diff --stat "$(git merge-base duckfleet-adapter upstream/main)" duckfleet-adapter
```

## Select a persistent pool for a model

Use the pool name configured by your operator. The model and its hooks share a
gateway session pinned to that pool.

```yaml
models:
  my_project:
    marts:
      +meta:
        platform:
          pool: finance-west
          memory: 4Gi
```

On a named pool, optional CPU, memory and disk settings are minimum requirements.
With only resource settings, the gateway provisions an isolated pod. Omitting
all four settings selects the default persistent pool. An unknown or undersized
pool returns an invalid request, an unauthorized pool returns a policy refusal,
and a known pool without eligible workers returns a temporary placement failure.
The adapter retries temporary placement failures on the selected pool.

### Tags on dbt nodes

Set string tags on `meta.platform.tags` in the project, on a folder, or on
individual models, seeds, snapshots and tests. Each key inherits independently.
For example, a model in the following folder inherits both `team` and
`cost_center`. An inline `config(meta={'platform': {'tags': {'team': 'risk'}}})`
on one model overrides its team and preserves the cost center.

```yaml
models:
  my_project:
    +meta: {platform: {tags: {cost_center: analytics}}}
    marts:
      +meta: {platform: {tags: {team: finance}}}
```

The adapter sends the resolved map when opening the node's session. The
gateway applies its tag limits and records that map on the node's statements.

Set `session_tags: {team: demo}` on a DuckFleet output in `profiles.yml` to
label every session, including catalog discovery with no current dbt node.
Node tags take precedence over a profile default for the same key.

### Share isolated compute across tests

With a gateway that supports compute groups, declare the pod size once and put
the group name on the folder of tests that should share it.

```yaml
vars:
  duckfleet_compute_groups:
    mart_checks: {cpu: 2, memory: 2Gi, disk: 4Gi}
data_tests:
  my_project:
    marts:
      +meta: {platform: {group: mart_checks}}
```

During a dbt invocation, each member opens a fresh session on that pod.
The gateway runs one member at a time and meters the physical pod once.
A member inherits its folder's group when it declares a minimum CPU, memory or disk requirement. An explicit `group: null` opts that member out. The gateway
rejects a minimum that exceeds the group's declared size before executing SQL.

The adapter renews each live group lease every 20 seconds and releases it on
shutdown. If dbt exits unexpectedly, the lease expires after 60 seconds.
A group also retires after 60 idle seconds between members.

### Inspect the selected execution plan

Add `--show schedule taskgraph --otel-file-name plan.jsonl` to a dbt build.
The schedule lists selected nodes and any unselected frontier dependencies.
The `task_graph` event in `logs/plan.jsonl` records each task’s graph index,
operation, phase, dbt node IDs and prerequisite indices before execution.
Follow the prerequisite indices to see which blocking tests must finish
before a model can run. Use `run_results.json` for the final outcomes.

For ordinary SQL models, data tests and unit tests on the standalone remote execution
path, add `taskdispatch` to the `--show` list. A `task_dispatch` record is
emitted as the blocking worker begins executing the node. Its `content`
contains the node's unique ID. Its trace ID and `time_unix_nano` place it
within the invocation. A matching `task_worker_complete` record is emitted
inside the same blocking operation after remote work and transaction cleanup
return, including an ordinary error. The enclosing run span may end later,
after the thread is available to other work. The run result gives the final
verdict. An interrupted operation can have an unmatched dispatch. A skipped node has no execution dispatch. Microbatch, cache-reuse
and sidecar execution use separate paths.

## DuckLake table layout

With DuckDB 2.0.1 and DuckLake, table and incremental SQL models can declare an
ordered list of partition columns and an ordered list of sort columns. Use the
column names produced by the model. The adapter quotes each name as an identifier.

```sql
{{ config(materialized='incremental', incremental_strategy='append',
          partitioned_by=['event_date'], sorted_by=['customer_id', 'event_ts']) }}
select event_date, customer_id, event_ts, event_id
from {{ ref('staged_events') }}
{% if is_incremental() %}
where event_id > (select coalesce(max(event_id), -1) from {{ this }})
{% endif %}
```

A full refresh creates the layout before loading the first row. An incremental
append keeps the existing table and applies the declared keys to subsequent
files. Omitting a setting preserves that dimension of the current layout.
Passing an empty list clears it for future writes. Changing the keys leaves old
files readable under their original partition specification. To rewrite all
existing data under the new specification, run
`dbt build --full-refresh --select <model>` with a replayable full source.

DuckLake compaction merges compatible small files within a partition. It can
reduce file count while files belonging to an older partition specification
remain. Use physical columns for keys. Expressions, sort directions and other
SQL clauses are outside this configuration. Views have no physical layout.

The [layout benchmark](docs/benchmarks/duckfleet-layout.md) compares selective reads, broad scans, file sizes, writes and compaction across five layouts.

## Keeping up with upstream

**How often.** Sync on every upstream v2 release, and at least weekly. The
`duckfleet-upstream-check` workflow runs every Monday (and on demand). Its job
summary says how far behind `duckfleet-adapter` is and whether the merge is clean.
It fails, so GitHub notifies the owner, when an upstream v2 release is missing or
the merge would conflict. The target: never more than one upstream minor release
behind.

**Merge, never rebase.** Published `duckfleet-v*` tags point at commits on this
branch. A rebase would orphan them and rewrite what every release was built from.

**The procedure:**

```sh
git fetch https://github.com/dbt-labs/dbt.git main:refs/remotes/upstream/main --tags
git switch -c chore/upstream-sync-$(date +%Y%m%d) duckfleet-adapter
git merge upstream/main            # resolve conflicts in favour of upstream,
                                   # then re-apply the DuckFleet lines above
cargo build --release --bin dbt
cargo test --release -p dbt-adapter --lib engine::duckfleet
# The fixture gate: dbt build against a real DuckFleet (the local Compose stack
# from athvin/duck-fleet, `make up`), using a project such as
# athvin/duck-fleet-demo-dbt with its local profile.
./target/release/dbt build --project-dir <project> --target local
```

Then open a pull request into `duckfleet-adapter`. After it merges, tag the next
`duckfleet-v*` release, and bump the pinned release in athvin/duck-fleet
(`docker/dbt.Dockerfile`, `ARG DBT_RELEASE`). The Homebrew formula updates itself
(see below).

## Releases and install paths

Pushing a `duckfleet-v*` tag runs `duckfleet-release.yml`, which publishes, with no
manual step:

- `dbt-{linux,darwin}-{x86_64,aarch64}.tar.gz`, with build-provenance attestations
  (`gh attestation verify <tarball> -R athvin/dbt`), per-file `.sha256`, and a
  combined `SHA256SUMS`;
- `dbt-installer.sh`:
  `curl -LsSf https://github.com/athvin/dbt/releases/latest/download/dbt-installer.sh | sh`
  installs into `~/.local/bin` (`DBT_INSTALL_DIR`, and `DBT_VERSION` for a specific tag),
  after verifying the tarball against `SHA256SUMS`;
- `Formula/dbt-duckfleet.rb` in athvin/homebrew-duckfleet, regenerated by
  `scripts/duckfleet/formula.sh` and pushed with the `HOMEBREW_TAP_DEPLOY_KEY` deploy
  key: `brew install athvin/duckfleet/dbt-duckfleet`;
- `cargo binstall --git https://github.com/athvin/dbt dbt-sa-cli`, through the
  metadata in `crates/dbt-sa-cli/Cargo.toml`, which points at the latest release's
  tarballs.

There is no Windows build. The asset names are part of the contract, because
athvin/duck-fleet's `docker/dbt.Dockerfile` downloads them by name.

Push branches that touch `.github/workflows/` over SSH
(`git@github.com:athvin/dbt.git`): the HTTPS token used here lacks the `workflow`
scope.

## Ending the fork

The fork exists because dbt v2 cannot load an adapter from outside the binary.
It ends if `AdapterType::DuckFleet` is accepted upstream, or if upstream gains an
adapter plugin mechanism. Neither has been proposed yet. Until then the diff above is
kept minimal, so a proposal stays reviewable.
