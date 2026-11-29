//! SidecarClient trait for subprocess-based adapter execution.
//!
//! See [`SidecarClient`] for the design rationale.

use std::fmt::Debug;

use arrow::record_batch::RecordBatch;
use minijinja::State;

use dbt_adapter_sql::ident::duckdb::Ident;
use dbt_adapter_sql::join_dotted;
use dbt_adbc::{Connection, QueryCtx};
use dbt_schemas::{dbt_types::RelationType, schemas::common::ResolvedQuoting};

use crate::errors::AdapterResult;

/// Column information returned by sidecar introspection.
#[derive(Debug, Clone)]
pub struct ColumnInfo {
    /// Column name
    pub name: String,
    /// Column data type (backend-specific, e.g., DuckDB types)
    pub data_type: String,
}

/// Builds the `database.schema.identifier` name that sidecar introspection
/// ([`SidecarClient::get_columns`]) passes to the local DuckDB. A part that is
/// not a plain identifier (for example a hyphenated BigQuery project id) is
/// double-quoted, with an embedded `"` escaped. Plain parts do not change, so
/// their case-folding stays the same.
pub fn sidecar_relation_name(database: &str, schema: &str, identifier: &str) -> String {
    join_dotted([database, schema, identifier].into_iter().map(Ident::new)).to_string()
}

/// Delegation interface for adapters that route execution to a sidecar subprocess or
/// HTTP service (e.g. dbt-db-runner), letting Snowflake (and others) run against DuckDB
/// or other engines without pulling proprietary implementation details into SA crates.
/// SA defines the trait only; closed-source implements it, typically by wrapping a
/// subprocess manager or HTTP client, translating calls into its task message protocol,
/// and owning subprocess lifecycle, error recovery, and session/state-directory isolation.
/// Each method call is self-contained (no hidden state), though a client may pool
/// connections internally.
pub trait SidecarClient: Debug + Send + Sync {
    /// `fetch = false` returns `None` without reading rows, which is the fast path for
    /// DDL/DML that has no result set.
    fn execute(&self, ctx: &QueryCtx, sql: &str, fetch: bool)
    -> AdapterResult<Option<RecordBatch>>;

    /// Connections from the same client may share session state but have independent
    /// transaction scope.
    fn new_connection(
        &self,
        state: Option<&State>,
        node_id: Option<String>,
    ) -> AdapterResult<Box<dyn Connection>>;

    /// Records, for `node_id`, the per-node compute the next session opened for it
    /// should carry — read from the model's resolved config in `state`. Called before
    /// each statement executes, which is the only point the running model's config is
    /// populated in the Jinja `state` (it is not at `new_connection` time). The default
    /// is a no-op; a routing sidecar (DuckFleet) overrides it to size a per-model pod.
    fn note_compute(&self, _node_id: Option<&str>, _state: Option<&State>) {}

    /// Receive finalized node verdicts after execution, including when JSON artifact output is disabled.
    fn report_run_results(
        &self,
        _invocation: &str,
        _nodes: &[dbt_schemas::schemas::RunResultOutput],
    ) -> AdapterResult<()> {
        Ok(())
    }

    /// A routing sidecar can identify a transaction by its physical session even
    /// when a node's compilation and execution are scheduled on different threads.
    fn session_transaction_open(&self, _node_id: Option<&str>) -> Option<bool> {
        None
    }

    /// Should be called when the adapter is dropped or the dbt run completes.
    fn shutdown(&self) -> AdapterResult<()>;

    /// `database`/`schema`/`table` are case-sensitive for DuckDB.
    fn get_relation_type(
        &self,
        quoting: &ResolvedQuoting,
        database: &str,
        schema: &str,
        table: &str,
    ) -> AdapterResult<Option<RelationType>>;

    fn get_columns(&self, relation_name: &str) -> AdapterResult<Vec<ColumnInfo>>;

    fn list_relations(
        &self,
        quoting: &ResolvedQuoting,
        database: &str,
        schema: &str,
    ) -> AdapterResult<Vec<(String, String, String, RelationType)>>;
}
