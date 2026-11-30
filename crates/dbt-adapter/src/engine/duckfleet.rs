//! DuckFleet execution engine.
//!
//! DuckFleet is a DuckDB-flavored adapter whose statements do NOT run against a
//! local ADBC driver; they are routed over HTTP to a remote DuckFleet gateway,
//! which pins each session to a DuckDB worker sharing one DuckLake. A model's
//! `meta.platform.pool` selects an existing persistent pool. Resource fields
//! (`cpu`/`memory`/`disk`) size an isolated pod when the pool is omitted.
//!
//! This module provides [`DuckFleetSidecarClient`], a blocking HTTP client that
//! implements [`SidecarClient`]. `AdapterType::DuckFleet` is wired (in
//! `dbt-compilation`) to a [`crate::engine::SidecarEngine`] holding this client,
//! so the engine's `execute`/introspection calls become gateway calls.
//!
//! Anonymous dbt work, including model and audit schema creation, opens a
//! separate persistent connection on each blocking worker. Catalog reads use
//! their own session. Both appear as `dbt` in the gateway history.
//!
//! ## Session-lifecycle design (approach "a": session-per-node registry)
//!
//! We considered two ways to keep per-model compute correct while keeping a
//! model's whole multi-statement materialization inside ONE gateway
//! session/transaction:
//!
//!   (a) Keep a registry inside the client keyed by `ctx.node_id()`, opening a
//!       gateway session lazily and sizing it from the node's `meta.platform`.
//!   (b) Fold `meta.platform` into the engine connection fingerprint so a
//!       compute change invalidates the thread-local cached connection (the way
//!       the old Python adapter closed-and-reopened on a model/compute change).
//!
//! We chose (a). The sidecar engine's `execute_with_options` ignores the passed
//! `&dyn Connection` and calls `client.execute(ctx, sql, fetch)` — so the engine
//! layer has no per-node connection object to hang a session off of; the client
//! is the only place that sees every `ctx`. Approach (b) would require the
//! sidecar engine to participate in `resolve_connection_config`/`fingerprint`,
//! which it does not. The registry routes execution and transaction control to
//! the same node session. Compile and execution threads can both hold a handle
//! for that node. Rebinding or dropping the last handle releases its worker.
//!
//! The compute for a node is captured in [`SidecarClient::new_connection`], which
//! receives the minijinja `State` (and thus the model's `config.meta.platform`);
//! it is stashed by `node_id` and consumed when the session is first opened.
//!
//! NOTE (to validate against a live gateway): if dbt ever acquires the execution
//! connection for a node WITHOUT a populated `State` (e.g. the parallel
//! `AdapterConnectionFactory` path, which passes `state = None`), no compute is
//! captured and that node falls back to the persistent tier. The materialization
//! macro path does carry `State`, so sized models work; this fallback only ever
//! degrades toward persistent, never mis-sizes.

//!
//! Set `DBT_ENGINE_EXPERIMENTAL_DUCKFLEET_CLIENT_TIMING=1` to emit
//! `duckfleet_transport` show results. With `--otel-file-name run.jsonl`
//! their JSON content is available in the dbt trace. Open records carry the
//! invocation, node, session and retry count. Query records carry the gateway
//! request and session IDs, local elapsed microseconds to headers, first
//! nonempty body read, first decoded batch when fetched and completion after
//! consumption. Open time belongs to the session once. Gateway queue and
//! engine intervals lie inside the client's request interval. A session close records
//! its reason and, when a thread rebinds its handle, the incoming node.

mod groups;
mod results;
mod timing;

use std::collections::HashMap;
use std::io::Read;
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use arrow_array::{Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use minijinja::State;
use serde_json::{Map as JsonMap, Value as JsonValue, json};
use ureq::{Agent, Body, Error as UreqError, http};
use uuid::Uuid;

use adbc_core::PartitionedResult;
use adbc_core::options::{OptionStatement, OptionValue};
use dbt_adapter_engine::sidecar_client::{ColumnInfo, SidecarClient};
use dbt_adbc::{Connection, QueryCtx, Statement};
use dbt_common::error::{AdapterError, AdapterErrorKind, AdapterResult};
use dbt_schemas::dbt_types::RelationType;
use dbt_schemas::schemas::common::ResolvedQuoting;

/// How long we retry a "placing"/transport refusal on open before giving up.
/// Isolated pods provision on demand, so an open may legitimately wait this long.
const OPEN_RETRY_SECS: u64 = 90;
/// Global per-request timeout for the shared agent. The upper bound is set by the
/// open path (a pod may take several minutes to become ready), matching the
/// Python client's 450s open ceiling with headroom.
const AGENT_TIMEOUT_SECS: u64 = 600;

#[derive(Clone)]
struct DuckFleetSession {
    id: String,
    // Held across execution. The flag follows the actual gateway session.
    execution: Arc<Mutex<bool>>,
}

/// dbt executes anonymous schema-creation transactions concurrently on distinct
/// blocking workers. Each worker needs its own SQL session across BEGIN/COMMIT.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
enum SessionKey {
    Node(String),
    Worker(std::thread::ThreadId),
    Catalog,
}

impl SessionKey {
    fn connection_name(&self) -> &str {
        match self {
            Self::Node(node) => node,
            Self::Catalog | Self::Worker(_) => "dbt",
        }
    }

    fn for_connection(node: Option<String>) -> Self {
        match node.filter(|name| !name.is_empty()) {
            Some(name) => Self::Node(name),
            None => Self::Worker(std::thread::current().id()),
        }
    }
}

/// A blocking HTTP client that routes dbt execution to a DuckFleet gateway.
pub struct DuckFleetSidecarClient {
    /// Base URL of the gateway, trailing slash trimmed (e.g. `http://duckfleet:8080`).
    endpoint: String,
    /// Bearer credential; never logged or surfaced by `dbt debug`.
    auth_header: String,
    agent: Agent,
    /// A dbt node, an anonymous worker connection, or the catalog reader.
    /// Each physical session accepts one outstanding statement.
    sessions: Mutex<HashMap<SessionKey, DuckFleetSession>>,
    // A parked compile handle can outlive execution on another thread (athvin/duck-fleet#327).
    handle_counts: Mutex<HashMap<SessionKey, usize>>,
    session_tags: JsonMap<String, JsonValue>,
    client_timing: bool,
    // Only send verdicts for executions opened by this authenticated gateway client.
    result_runs: Mutex<HashMap<(String, String), results::NodeExecution>>,
    /// Resolved per-node `meta.platform` for the first open and any reconnect.
    pending_platform: Mutex<HashMap<String, JsonValue>>,
    groups: Mutex<HashMap<String, String>>,
    /// The dbt `invocation_id`, learned from the first `State`/`QueryCtx` that
    /// carries one. Until then (or if dbt never supplies one) sessions use
    /// `fallback_invocation_id`, a UUID minted for this client (one per process).
    invocation_id: Mutex<Option<String>>,
    fallback_invocation_id: String,
    /// A weak handle to self, so `new_connection` can hand an owned `Arc` to the
    /// returned [`DuckFleetConnection`] (which needs to call back for
    /// commit/rollback/cancel/close).
    me: Weak<DuckFleetSidecarClient>,
}

impl std::fmt::Debug for DuckFleetSidecarClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Deliberately omits the bearer token.
        f.debug_struct("DuckFleetSidecarClient")
            .field("endpoint", &self.endpoint)
            .finish()
    }
}

impl DuckFleetSidecarClient {
    /// Build the client from an `endpoint` + bearer `token`.
    pub fn new(endpoint: impl Into<String>, token: impl Into<String>) -> Arc<Self> {
        Self::with_session_tags(endpoint, token, None)
    }

    /// The typed profile validates tag names and values as strings.
    pub fn with_session_tags(
        endpoint: impl Into<String>,
        token: impl Into<String>,
        tags: Option<&dbt_yaml::Value>,
    ) -> Arc<Self> {
        let session_tags = tags
            .and_then(dbt_yaml::Value::as_mapping)
            .into_iter()
            .flatten()
            .filter_map(|(name, value)| {
                Some((
                    name.as_str()?.to_owned(),
                    JsonValue::String(value.as_str()?.to_owned()),
                ))
            })
            .collect();
        let endpoint = endpoint.into().trim_end_matches('/').to_string();
        let auth_header = format!("Bearer {}", token.into());
        // Release builds carry the DuckFleet adapter tag (independent of dbt-core's version).
        let version = option_env!("DUCKFLEET_ADAPTER_VERSION").unwrap_or("unknown");
        let agent: Agent = Agent::config_builder()
            .user_agent(format!("dbt-duckfleet/{version}"))
            .tls_config(dbt_adbc::install::build_tls_config())
            // We read status codes ourselves to recover the gateway's JSON error body.
            .http_status_as_error(false)
            .timeout_global(Some(Duration::from_secs(AGENT_TIMEOUT_SECS)))
            .build()
            .into();
        Arc::new_cyclic(|me| Self {
            endpoint,
            auth_header,
            agent,
            sessions: Mutex::new(HashMap::new()),
            handle_counts: Mutex::new(HashMap::new()),
            session_tags,
            client_timing: dbt_flags::DUCKFLEET_CLIENT_TIMING.enabled(),
            result_runs: Mutex::new(HashMap::new()),
            pending_platform: Mutex::new(HashMap::new()),
            groups: Mutex::new(HashMap::new()),
            invocation_id: Mutex::new(None),
            fallback_invocation_id: uuid::Uuid::new_v4().to_string(),
            me: me.clone(),
        })
    }

    /// Remember dbt's invocation id the first time one is seen.
    fn learn_invocation_id(&self, invocation_id: Option<&str>) {
        let Some(id) = invocation_id.filter(|id| !id.is_empty()) else {
            return;
        };
        let mut slot = self.invocation_id.lock().unwrap();
        if slot.is_none() {
            *slot = Some(id.to_string());
        }
    }

    fn current_invocation_id(&self) -> String {
        self.invocation_id
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| self.fallback_invocation_id.clone())
    }

    fn url(&self, suffix: &str) -> String {
        format!("{}{}", self.endpoint, suffix)
    }

    /// Open a gateway session with the given `compute` (empty object = persistent)
    /// and return its `session_id`, retrying transient placement/transport
    /// refusals until [`OPEN_RETRY_SECS`] elapses.
    fn open_session(
        &self,
        connection_name: &str,
        platform: JsonValue,
        invocation: &str,
        run: Option<&str>,
    ) -> AdapterResult<String> {
        let observation = self.client_timing.then(timing::Clock::new);
        let mut attempts = 0_u32;
        let mut attempt_intervals = Vec::new();
        let mut first_attempt_us = None;
        let result = (|| {
            let mut body = session_open_body(connection_name, platform.clone(), invocation, run);
            merge_session_tags(&mut body, &self.session_tags);
            self.bind_group(&platform, &mut body)?;
            first_attempt_us = observation.as_ref().map(timing::Clock::elapsed_us);
            self.try_open_session(
                body,
                &mut attempts,
                observation.as_ref(),
                &mut attempt_intervals,
            )
        })();
        if let Some(clock) = observation {
            let last_observed = if result.is_ok() {
                "session_ready"
            } else if attempts > 0 {
                "open_attempt"
            } else {
                "setup"
            };
            clock.emit(clock.elapsed_us(), json!({
                "operation": "session_open", "node": connection_name, "invocation": invocation,
                "session": result.as_ref().ok(), "ok": result.is_ok(), "complete": result.is_ok(),
                "last_observed": last_observed, "attempts": attempts, "first_attempt_us": first_attempt_us,
                "attempt_intervals": attempt_intervals
            }));
        }
        result
    }

    fn try_open_session(
        &self,
        body: JsonValue,
        attempts: &mut u32,
        clock: Option<&timing::Clock>,
        intervals: &mut Vec<JsonValue>,
    ) -> AdapterResult<String> {
        let started = Instant::now();
        loop {
            *attempts += 1;
            let begin_us = clock.map(timing::Clock::elapsed_us);
            let result = self
                .agent
                .post(self.url("/v1/sessions"))
                .header("Authorization", &self.auth_header)
                .header("Content-Type", "application/json")
                .send_json(body.clone());
            // The end marks receipt of headers or return of a transport error.
            // A gap before the next interval includes the adapter's retry delay.
            let end_us = clock.map(timing::Clock::elapsed_us);
            let mut record = |status: Option<u16>, outcome: &str, will_retry: bool| {
                if let (Some(begin_us), Some(end_us)) = (begin_us, end_us) {
                    intervals.push(
                        json!({"begin_us": begin_us, "end_us": end_us, "http_status": status,
                                          "outcome": outcome, "will_retry": will_retry}),
                    );
                }
            };
            match result {
                Ok(mut resp) => {
                    let status = resp.status().as_u16();
                    if (200..300).contains(&status) {
                        record(Some(status), "response_headers", false);
                        let parsed = resp.body_mut().read_json::<JsonValue>().map_err(|e| {
                            AdapterError::new(
                                AdapterErrorKind::Driver,
                                format!("DuckFleet: unreadable open response: {e}"),
                            )
                        })?;
                        let session_id = parsed
                            .get("session_id")
                            .and_then(JsonValue::as_str)
                            .ok_or_else(|| {
                                AdapterError::new(
                                    AdapterErrorKind::UnexpectedResult,
                                    "DuckFleet: open response had no session_id",
                                )
                            })?;
                        return Ok(session_id.to_string());
                    }
                    let failure = read_failure(status, resp);
                    let retry =
                        failure.waitable_on_open() && started.elapsed().as_secs() < OPEN_RETRY_SECS;
                    // Only report recognized protocol values. Error text and unknown
                    // codes may contain data supplied by a server or intermediary.
                    let outcome = match failure.kind.as_deref() {
                        Some("capacity") => "capacity",
                        Some("draining") => "draining",
                        Some("starting") => "starting",
                        Some("not_placeable") => "not_placeable",
                        Some("unauthorized") => "unauthorized",
                        Some("forbidden") => "forbidden",
                        _ => "http_error",
                    };
                    record(Some(status), outcome, retry);
                    if retry {
                        std::thread::sleep(Duration::from_secs(1));
                        continue;
                    }
                    return Err(failure.into_adapter_error());
                }
                Err(err) => {
                    // Transport failure: unknown outcome. Keep waiting out a placing
                    // session (the pod may still be coming up) until the budget is spent.
                    let retry = started.elapsed().as_secs() < OPEN_RETRY_SECS;
                    record(None, "transport_error", retry);
                    if retry {
                        std::thread::sleep(Duration::from_secs(1));
                        continue;
                    }
                    return Err(transport_error(err));
                }
            }
        }
    }

    fn close_session_id(&self, session_id: &str, reason: &str, incoming: Option<&SessionKey>) {
        // Closing remains best-effort. The observation records whether the gateway acknowledged it.
        let observation = self.client_timing.then(timing::Clock::new);
        let mut result = self
            .agent
            .delete(self.url(&format!("/v1/sessions/{session_id}")))
            .header("Authorization", &self.auth_header)
            .call();
        if let Some(clock) = observation {
            let status = result.as_ref().ok().map(|r| r.status());
            let closed = result
                .as_mut()
                .ok()
                .filter(|r| r.status().is_success())
                .and_then(|r| {
                    let body: JsonValue =
                        serde_json::from_reader(r.body_mut().as_reader().take(4096)).ok()?;
                    body.get("closed")?.as_bool()
                });
            let ok = closed == Some(true);
            clock.emit(clock.elapsed_us(), json!({
                "operation": "session_close", "session": session_id, "invocation": self.current_invocation_id(),
                "reason": reason, "incoming_node": incoming.map(SessionKey::connection_name),
                "http_status": status.map(|s| s.as_u16()), "closed": closed, "complete": ok, "ok": ok,
                "last_observed": if status.is_some() { "close_response" } else { "close_attempt" }
            }));
        }
    }

    /// Get the open session for `key`, opening one (sized from any pending
    /// compute, else persistent) if absent.
    fn session_for(&self, key: &SessionKey) -> AdapterResult<DuckFleetSession> {
        if let Some(session) = self.sessions.lock().unwrap().get(key) {
            return Ok(session.clone());
        }
        let (name, platform) = match key {
            SessionKey::Node(name) => (
                name.as_str(),
                self.pending_platform
                    .lock()
                    .unwrap()
                    .get(name)
                    .cloned()
                    .unwrap_or_else(|| json!({})),
            ),
            SessionKey::Worker(_) | SessionKey::Catalog => ("dbt", json!({})),
        };
        let invocation = self.current_invocation_id();
        let run_key =
            matches!(key, SessionKey::Node(_)).then(|| (invocation.clone(), name.to_owned()));
        let run = run_key.as_ref().map(|key| self.node_run_id(key));
        let session_id = self.open_session(name, platform, &invocation, run.as_deref())?;
        let mut sessions = self.sessions.lock().unwrap();
        // Concurrent catalog readers can race to open their first session.
        // Retain the winner and close the unused session outside the map lock.
        if let Some(existing) = sessions.get(key) {
            let existing = existing.clone();
            drop(sessions);
            self.close_session_id(&session_id, "duplicate_open", None);
            return Ok(existing);
        }
        let session = DuckFleetSession {
            id: session_id,
            execution: Arc::new(Mutex::new(false)),
        };
        // Only a session retained by this client can have executed this node's SQL.
        if let Some(run_key) = run_key
            && let Some(execution) = self.result_runs.lock().unwrap().get_mut(&run_key)
        {
            execution.opened = true;
        }
        sessions.insert(key.clone(), session.clone());
        Ok(session)
    }

    fn with_session<T>(
        &self,
        session: &DuckFleetSession,
        operation: impl FnOnce(&str, &mut bool) -> T,
    ) -> T {
        let mut transaction_open = session.execution.lock().unwrap();
        operation(&session.id, &mut transaction_open)
    }

    fn run_session(
        &self,
        session: &DuckFleetSession,
        sql: &str,
        fetch: bool,
    ) -> AdapterResult<Option<RecordBatch>> {
        self.with_session(session, |session_id, transaction_open| {
            let result = self.run_query(session_id, sql, fetch)?;
            if let Some(boundary) = crate::adapter::adapter_impl::transaction_boundary(sql) {
                *transaction_open = matches!(
                    boundary,
                    crate::adapter::adapter_impl::TransactionBoundary::Begin
                );
            }
            Ok(result)
        })
    }

    /// Run one statement on `session_id`. `fetch = false` still executes the
    /// statement (DDL/DML) but discards the result stream.
    fn run_query(
        &self,
        session_id: &str,
        sql: &str,
        fetch: bool,
    ) -> AdapterResult<Option<RecordBatch>> {
        let observation = self.client_timing.then(timing::Clock::new);
        let request = Uuid::new_v4().to_string();
        let result = self.read_query(session_id, &request, sql, fetch, observation.as_ref());
        if let Some(clock) = observation {
            let complete = result.is_ok() && !clock.read_error.get();
            let last_observed = if complete {
                "consumed"
            } else {
                clock.last_received()
            };
            clock.emit(clock.elapsed_us(), json!({
                "operation": "query", "session": session_id, "request": request,
                "fetch": fetch, "ok": result.is_ok(), "complete": complete, "last_observed": last_observed,
                "headers_us": clock.headers_us, "first_body_us": clock.first_body_us,
                "first_batch_us": clock.first_batch_us, "bytes": clock.bytes, "read_error": clock.read_error
            }));
        }
        result
    }

    fn read_query(
        &self,
        session_id: &str,
        request: &str,
        sql: &str,
        fetch: bool,
        observation: Option<&timing::Clock>,
    ) -> AdapterResult<Option<RecordBatch>> {
        let body = json!({
            "request_id": request,
            "sql": sql,
            "parameters": [],
            "context": {},
        });
        let resp = self
            .agent
            .post(self.url(&format!("/v1/sessions/{session_id}/queries")))
            .header("Authorization", &self.auth_header)
            .header("Content-Type", "application/json")
            .send_json(body)
            .map_err(transport_error)?;
        if let Some(clock) = observation {
            clock.headers_us.set(Some(clock.elapsed_us()));
        }
        let status = resp.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(read_failure(status, resp).into_adapter_error());
        }
        let reader = resp.into_body().into_reader();
        match observation {
            Some(clock) => {
                Self::consume_query(timing::BodyReader { reader, clock }, fetch, Some(clock))
            }
            None => Self::consume_query(reader, fetch, None),
        }
    }

    fn consume_query(
        mut reader: impl Read,
        fetch: bool,
        clock: Option<&timing::Clock>,
    ) -> AdapterResult<Option<RecordBatch>> {
        if !fetch {
            // Drain and drop the body so the connection is reusable.
            let mut sink = Vec::new();
            let _ = reader.read_to_end(&mut sink);
            return Ok(None);
        }
        let stream = arrow_ipc::reader::StreamReader::try_new(reader, None).map_err(|e| {
            AdapterError::new(
                AdapterErrorKind::Arrow,
                format!("DuckFleet: bad Arrow stream: {e}"),
            )
        })?;
        let schema: SchemaRef = stream.schema();
        let mut batches = Vec::new();
        for batch in stream {
            let batch = batch.map_err(|e| {
                AdapterError::new(
                    AdapterErrorKind::Arrow,
                    format!("DuckFleet: Arrow decode error: {e}"),
                )
            })?;
            if batches.is_empty()
                && let Some(clock) = clock
            {
                clock.first_batch_us.set(Some(clock.elapsed_us()));
            }
            batches.push(batch);
        }
        let combined = arrow::compute::concat_batches(&schema, &batches).map_err(|e| {
            AdapterError::new(
                AdapterErrorKind::Arrow,
                format!("DuckFleet: could not concatenate result batches: {e}"),
            )
        })?;
        Ok(Some(combined))
    }

    /// Run a statement on the persistent metadata session (used by introspection).
    fn run_metadata(&self, sql: &str) -> AdapterResult<RecordBatch> {
        let session = self.session_for(&SessionKey::Catalog)?;
        match self.run_session(&session, sql, true) {
            Ok(Some(batch)) => Ok(batch),
            Ok(None) => Err(AdapterError::new(
                AdapterErrorKind::UnexpectedResult,
                "DuckFleet: metadata query returned no result set",
            )),
            Err(err) => {
                // A dead session (gateway restart / idle expiry) should not stick.
                if err.sqlstate().starts_with("08") {
                    self.sessions.lock().unwrap().remove(&SessionKey::Catalog);
                }
                Err(err)
            }
        }
    }

    /// Route `COMMIT`/`ROLLBACK` (or a cancel/close) for a node's session, if open.
    fn control(&self, key: &SessionKey, statement: &str) -> AdapterResult<()> {
        let session = { self.sessions.lock().unwrap().get(key).cloned() };
        if let Some(session) = session {
            self.run_session(&session, statement, false)?;
        }
        Ok(())
    }

    fn cancel_node(&self, key: &SessionKey) {
        let session_id = { self.sessions.lock().unwrap().get(key).cloned() };
        if let Some(session) = session_id {
            let _ = self
                .agent
                .post(self.url(&format!("/v1/sessions/{}/cancel", session.id)))
                .header("Authorization", &self.auth_header)
                .send_empty();
        }
    }

    fn retain(&self, key: &SessionKey) {
        *self
            .handle_counts
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default() += 1;
    }

    fn bind(self: &Arc<Self>, key: SessionKey) -> DuckFleetConnection {
        self.retain(&key);
        DuckFleetConnection {
            client: Arc::clone(self),
            key,
        }
    }

    fn release(&self, key: &SessionKey, incoming: Option<&SessionKey>) {
        let session = {
            let mut handles = self.handle_counts.lock().unwrap();
            let count = handles
                .get_mut(key)
                .expect("releasing a registered DuckFleet handle");
            *count -= 1;
            if *count > 0 {
                return;
            }
            handles.remove(key);
            // Detach under the same lock as the count. A new borrower can then
            // open a fresh session while the previous one closes over HTTP.
            self.sessions.lock().unwrap().remove(key)
        };
        if let Some(session) = session {
            let _execution = session.execution.lock().unwrap();
            self.close_session_id(
                &session.id,
                if incoming.is_some() {
                    "rebind"
                } else {
                    "last_handle"
                },
                incoming,
            );
        }
    }
}

impl SidecarClient for DuckFleetSidecarClient {
    fn execute(
        &self,
        ctx: &QueryCtx,
        sql: &str,
        fetch: bool,
    ) -> AdapterResult<Option<RecordBatch>> {
        self.learn_invocation_id(ctx.run_id().map(String::as_str));
        let key = SessionKey::for_connection(ctx.node_id().cloned());
        let session = self.session_for(&key)?;
        match self.run_session(&session, sql, fetch) {
            Ok(result) => Ok(result),
            Err(err) => {
                if err.sqlstate().starts_with("08") {
                    // Session is gone; drop it so a retry reopens a fresh one.
                    self.sessions.lock().unwrap().remove(&key);
                }
                Err(err)
            }
        }
    }

    fn new_connection(
        &self,
        state: Option<&State>,
        node_id: Option<String>,
    ) -> AdapterResult<Box<dyn Connection>> {
        self.note_compute(node_id.as_deref(), state);
        let client = self.me.upgrade().ok_or_else(|| {
            AdapterError::new(
                AdapterErrorKind::Internal,
                "DuckFleet client was dropped before a connection could be made",
            )
        })?;
        Ok(Box::new(client.bind(SessionKey::for_connection(node_id))))
    }

    fn note_compute(&self, node_id: Option<&str>, state: Option<&State>) {
        self.learn_invocation_id(invocation_id_from_state(state).as_deref());
        let Some(key) = node_id.filter(|s| !s.is_empty()) else {
            return;
        };
        if self
            .sessions
            .lock()
            .unwrap()
            .contains_key(&SessionKey::Node(key.to_owned()))
        {
            return;
        }
        if let Some(platform) = platform_from_state(state) {
            self.pending_platform
                .lock()
                .unwrap()
                .insert(key.to_string(), platform);
        }
    }

    fn report_run_results(
        &self,
        invocation: &str,
        nodes: &[dbt_schemas::schemas::RunResultOutput],
    ) -> AdapterResult<()> {
        self.send_node_results(invocation, nodes)
    }

    fn session_transaction_open(&self, node_id: Option<&str>) -> Option<bool> {
        let key = SessionKey::for_connection(node_id.map(str::to_owned));
        let session = self.sessions.lock().unwrap().get(&key).cloned();
        Some(session.is_some_and(|s| *s.execution.lock().unwrap()))
    }

    fn shutdown(&self) -> AdapterResult<()> {
        let sessions: Vec<DuckFleetSession> = {
            let mut map = self.sessions.lock().unwrap();
            map.drain().map(|(_, v)| v).collect()
        };
        for session in sessions {
            let _execution = session.execution.lock().unwrap();
            self.close_session_id(&session.id, "shutdown", None);
        }
        self.release_groups();
        Ok(())
    }

    fn get_relation_type(
        &self,
        _quoting: &ResolvedQuoting,
        database: &str,
        schema: &str,
        table: &str,
    ) -> AdapterResult<Option<RelationType>> {
        let sql = format!(
            "SELECT table_type FROM information_schema.tables \
             WHERE table_catalog = '{}' AND table_schema = '{}' AND table_name = '{}' LIMIT 1",
            sql_lit(database),
            sql_lit(schema),
            sql_lit(table),
        );
        let batch = self.run_metadata(&sql)?;
        Ok(utf8_col(&batch, 0)
            .into_iter()
            .flatten()
            .next()
            .map(|t| relation_type_of(&t)))
    }

    fn get_columns(&self, relation_name: &str) -> AdapterResult<Vec<ColumnInfo>> {
        // `relation_name` is the already-quoted `db.schema.identifier`.
        let batch = self.run_metadata(&format!("DESCRIBE {relation_name}"))?;
        let names = utf8_col(&batch, 0);
        let types = utf8_col(&batch, 1);
        Ok(names
            .into_iter()
            .zip(types)
            .filter_map(|(name, data_type)| {
                name.map(|name| ColumnInfo {
                    name,
                    data_type: data_type.unwrap_or_default(),
                })
            })
            .collect())
    }

    fn list_relations(
        &self,
        _quoting: &ResolvedQuoting,
        database: &str,
        schema: &str,
    ) -> AdapterResult<Vec<(String, String, String, RelationType)>> {
        let sql = format!(
            "SELECT table_name, table_type FROM information_schema.tables \
             WHERE table_catalog = '{}' AND table_schema = '{}'",
            sql_lit(database),
            sql_lit(schema),
        );
        let batch = self.run_metadata(&sql)?;
        let names = utf8_col(&batch, 0);
        let types = utf8_col(&batch, 1);
        Ok(names
            .into_iter()
            .zip(types)
            .filter_map(|(name, table_type)| {
                name.map(|name| {
                    (
                        database.to_string(),
                        schema.to_string(),
                        name,
                        relation_type_of(table_type.as_deref().unwrap_or("")),
                    )
                })
            })
            .collect())
    }
}

/// The thread-local connection routes transaction control and cancellation to
/// its node. Statements retain a handle until they are dropped.
struct DuckFleetConnection {
    client: Arc<DuckFleetSidecarClient>,
    key: SessionKey,
}

impl std::fmt::Debug for DuckFleetConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckFleetConnection")
            .field("session_key", &self.key)
            .finish()
    }
}

impl Connection for DuckFleetConnection {
    fn new_statement(&mut self) -> adbc_core::error::Result<Box<dyn Statement>> {
        // A gateway-backed statement bound to this connection's node session, so
        // the `conn.new_statement()` paths dbt uses (notably `dbt show` and
        // ad-hoc queries) run on the same gateway session as the node's work.
        Ok(Box::new(DuckFleetStatement {
            connection: self.client.bind(self.key.clone()),
            sql: None,
        }))
    }

    fn update_node_id(&mut self, node_id: Option<String>) {
        let key = SessionKey::for_connection(node_id);
        if key != self.key {
            // Transfer the handle exactly as bind followed by dropping the previous handle.
            self.client.retain(&key);
            let previous = std::mem::replace(&mut self.key, key);
            self.client.release(&previous, Some(&self.key));
        }
    }

    fn cancel(&mut self) -> adbc_core::error::Result<()> {
        self.client.cancel_node(&self.key);
        Ok(())
    }

    fn commit(&mut self) -> adbc_core::error::Result<()> {
        self.client
            .control(&self.key, "COMMIT")
            .map_err(adapter_to_adbc)
    }

    fn rollback(&mut self) -> adbc_core::error::Result<()> {
        self.client
            .control(&self.key, "ROLLBACK")
            .map_err(adapter_to_adbc)
    }

    fn get_table_schema(
        &self,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: &str,
    ) -> adbc_core::error::Result<Schema> {
        // Resolve the relation's Arrow schema by asking the gateway for a
        // zero-row result set. Seed loading uses this to learn column types.
        let quote = |ident: &str| format!("\"{}\"", ident.replace('"', "\"\""));
        let mut parts: Vec<String> = Vec::new();
        if let Some(catalog) = catalog {
            parts.push(quote(catalog));
        }
        if let Some(db_schema) = db_schema {
            parts.push(quote(db_schema));
        }
        parts.push(quote(table_name));
        let sql = format!("SELECT * FROM {} LIMIT 0", parts.join("."));
        let batch = self.client.run_metadata(&sql).map_err(adapter_to_adbc)?;
        Ok(batch.schema().as_ref().clone())
    }

    fn get_objects<'a>(
        &'a self,
        _depth: adbc_core::options::ObjectDepth,
        _catalog: Option<&'a str>,
        _db_schema: Option<&'a str>,
        _table_name: Option<&'a str>,
        _table_type: Option<Vec<&'a str>>,
        _column_name: Option<&'a str>,
    ) -> adbc_core::error::Result<Box<dyn RecordBatchReader + Send + 'a>> {
        Err(adbc_core::error::Error::with_message_and_status(
            "DuckFleet: use the sidecar client's introspection, not get_objects",
            adbc_core::error::Status::NotImplemented,
        ))
    }
}

fn not_supported(what: &str) -> adbc_core::error::Error {
    adbc_core::error::Error::with_message_and_status(
        format!("DuckFleet: {what} on ADBC statements is not supported"),
        adbc_core::error::Status::NotImplemented,
    )
}

/// A gateway-backed ADBC statement. dbt's DuckDB-family `conn.new_statement()`
/// paths set SQL on it and execute; we route that to the node's gateway session
/// via the shared client, so it shares the session (and transaction) with the
/// node's materialization. Parameter binding is not wired to the gateway (the
/// paths that reach here do not bind; seeds load via the adapter's bound-INSERT
/// path, not this).
struct DuckFleetStatement {
    connection: DuckFleetConnection,
    sql: Option<String>,
}

impl DuckFleetStatement {
    fn run(&self, fetch: bool) -> adbc_core::error::Result<Option<RecordBatch>> {
        let sql = self.sql.clone().ok_or_else(|| {
            adbc_core::error::Error::with_message_and_status(
                "DuckFleet: no SQL set on statement",
                adbc_core::error::Status::InvalidState,
            )
        })?;
        let session = self
            .connection
            .client
            .session_for(&self.connection.key)
            .map_err(adapter_to_adbc)?;
        self.connection
            .client
            .run_session(&session, &sql, fetch)
            .map_err(adapter_to_adbc)
    }
}

impl Statement for DuckFleetStatement {
    fn set_sql_query(&mut self, sql: &str) -> adbc_core::error::Result<()> {
        self.sql = Some(sql.to_string());
        Ok(())
    }

    fn prepare(&mut self) -> adbc_core::error::Result<()> {
        Ok(())
    }

    fn execute<'a>(
        &'a mut self,
    ) -> adbc_core::error::Result<Box<dyn RecordBatchReader + Send + 'a>> {
        let (schema, batches): (SchemaRef, Vec<Result<RecordBatch, ArrowError>>) =
            match self.run(true)? {
                Some(batch) => (batch.schema(), vec![Ok(batch)]),
                None => (Arc::new(Schema::empty()), Vec::new()),
            };
        Ok(Box::new(RecordBatchIterator::new(batches, schema)))
    }

    fn execute_update(&mut self) -> adbc_core::error::Result<Option<i64>> {
        self.run(false)?;
        // The gateway does not report an affected-row count.
        Ok(None)
    }

    fn execute_schema(&mut self) -> adbc_core::error::Result<Schema> {
        Ok(self
            .run(true)?
            .map(|batch| batch.schema().as_ref().clone())
            .unwrap_or_else(Schema::empty))
    }

    fn execute_partitions(&mut self) -> adbc_core::error::Result<PartitionedResult> {
        Err(not_supported("execute_partitions"))
    }

    fn bind(&mut self, _batch: RecordBatch) -> adbc_core::error::Result<()> {
        Err(not_supported("parameter binding"))
    }

    fn bind_stream(
        &mut self,
        _reader: Box<dyn RecordBatchReader + Send>,
    ) -> adbc_core::error::Result<()> {
        Err(not_supported("parameter binding"))
    }

    fn set_substrait_plan(&mut self, _plan: &[u8]) -> adbc_core::error::Result<()> {
        Err(not_supported("Substrait plans"))
    }

    fn get_parameter_schema(&self) -> adbc_core::error::Result<Schema> {
        Ok(Schema::empty())
    }

    fn cancel(&mut self) -> adbc_core::error::Result<()> {
        self.connection.cancel()
    }

    // dbt sets context options (node id, phase, metadata, fetch, telemetry) on the
    // statement and occasionally reads options back. The gateway path needs none of
    // them (the session is keyed by node already), so these are benign rather than
    // the trait defaults, which `unimplemented!()`-panic.
    fn set_option(
        &mut self,
        _key: OptionStatement,
        _value: OptionValue,
    ) -> adbc_core::error::Result<()> {
        Ok(())
    }

    fn get_option_string(&self, _key: OptionStatement) -> adbc_core::error::Result<String> {
        Ok(String::new())
    }

    fn get_option_int(&self, _key: OptionStatement) -> adbc_core::error::Result<i64> {
        Ok(0)
    }

    fn get_option_bytes(&self, _key: OptionStatement) -> adbc_core::error::Result<Vec<u8>> {
        Ok(Vec::new())
    }

    fn get_option_double(&self, _key: OptionStatement) -> adbc_core::error::Result<f64> {
        Ok(0.0)
    }
}

impl Drop for DuckFleetConnection {
    fn drop(&mut self) {
        self.client.release(&self.key, None);
    }
}

/// The `POST /v1/sessions` body. The gateway records `context` on every
/// statement of the session in `query_history`: `dbt.node_id` becomes
/// `model_id`, `dbt.invocation_id` groups one `dbt build`, and the top-level
/// `model_run_id` identifies this one execution of the node.
fn session_open_body(
    connection_name: &str,
    platform: JsonValue,
    invocation_id: &str,
    model_run_id: Option<&str>,
) -> JsonValue {
    let mut context = json!({
        "connection_name": connection_name,
        "dbt": { "node_id": connection_name, "invocation_id": invocation_id },
    });
    if let Some(run) = model_run_id {
        context["model_run_id"] = json!(run);
    }
    let mut body = json!({ "compute": compute_from_platform(&platform), "context": context });
    if let Some(tags) = platform.get("tags").filter(|tags| !tags.is_null()) {
        body["tags"] = tags.clone();
    }
    body
}

fn merge_session_tags(body: &mut JsonValue, defaults: &JsonMap<String, JsonValue>) {
    if defaults.is_empty() {
        return;
    }
    let tags = body
        .as_object_mut()
        .expect("session_open_body always returns an object")
        .entry("tags")
        .or_insert_with(|| JsonValue::Object(JsonMap::new()));
    if let Some(node_tags) = tags.as_object_mut() {
        for (key, value) in defaults {
            node_tags
                .entry(key.clone())
                .or_insert_with(|| value.clone());
        }
    }
}

fn invocation_id_from_state(state: Option<&State>) -> Option<String> {
    state?
        .lookup("invocation_id", &[])
        .and_then(|value| value.as_str().map(str::to_string))
}

fn platform_from_state(state: Option<&State>) -> Option<JsonValue> {
    let state = state?;
    let platform = state
        .lookup("model", &[])?
        .get_attr("config")
        .ok()?
        .get_attr("meta")
        .ok()?
        .get_attr("platform")
        .ok()?;
    if platform.is_none() || platform.is_undefined() {
        return None;
    }
    let mut value = serde_json::to_value(&platform).ok()?;
    groups::resolve_declaration(state, &mut value);
    Some(value)
}

fn compute_from_platform(platform_json: &JsonValue) -> JsonValue {
    let mut compute = JsonMap::new();
    for key in ["pool", "cpu", "memory", "disk"] {
        if let Some(value) = platform_json.get(key)
            && !value.is_null()
        {
            compute.insert(key.to_string(), value.clone());
        }
    }
    JsonValue::Object(compute)
}

/// A single `VARCHAR` column read out as `Option<String>`s. Returns empty if the
/// column is not a UTF-8 array (information_schema/DESCRIBE always yield VARCHAR).
fn utf8_col(batch: &RecordBatch, idx: usize) -> Vec<Option<String>> {
    if idx >= batch.num_columns() {
        return Vec::new();
    }
    batch
        .column(idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .map(|array| {
            (0..array.len())
                .map(|i| {
                    if array.is_null(i) {
                        None
                    } else {
                        Some(array.value(i).to_string())
                    }
                })
                .collect()
        })
        .unwrap_or_default()
}

fn relation_type_of(table_type: &str) -> RelationType {
    if table_type.to_ascii_uppercase().contains("VIEW") {
        RelationType::View
    } else {
        RelationType::Table
    }
}

/// Escape a value for embedding in a single-quoted SQL literal.
fn sql_lit(value: &str) -> String {
    value.replace('\'', "''")
}

/// The DuckFleet gateway's JSON error envelope: `{error, failure_kind, retry_safe}`.
struct GatewayFailure {
    status: u16,
    kind: Option<String>,
    message: String,
}

impl GatewayFailure {
    /// Whether an open should keep waiting rather than fail: the gateway is
    /// draining/starting or a proxy returned 502/503/504.
    /// Refusals of a session open that executed nothing and clear on their own:
    /// a draining or starting gateway, a gateway at capacity, or a proxy error.
    fn waitable_on_open(&self) -> bool {
        matches!(
            self.kind.as_deref(),
            Some("draining") | Some("starting") | Some("capacity")
        ) || matches!(self.status, 502..=504)
    }

    fn into_adapter_error(self) -> AdapterError {
        let (kind, sqlstate) = match self.kind.as_deref() {
            Some("sql_error") | Some("transaction_conflict") | Some("duplicate_request") => {
                (AdapterErrorKind::SqlExecution, None)
            }
            Some("timeout") => (AdapterErrorKind::SqlExecution, None),
            Some("canceled") | Some("interrupted") => (AdapterErrorKind::Cancelled, None),
            Some("unauthorized") | Some("forbidden") => (AdapterErrorKind::Authentication, None),
            Some("not_found") | Some("unknown_session") => {
                // A gone session is a dead connection (SQLSTATE class 08) so the
                // engine's thread-local cache discards it.
                (AdapterErrorKind::Driver, Some(*b"08003"))
            }
            Some("compute_unavailable")
            | Some("budget_exhausted")
            | Some("budget_job_cost")
            | Some("budget_exceeded")
            | Some("invalid_request") => (AdapterErrorKind::Configuration, None),
            Some("capacity")
            | Some("draining")
            | Some("starting")
            | Some("unavailable")
            | Some("not_placeable") => (AdapterErrorKind::Driver, Some(*b"08006")),
            _ => (AdapterErrorKind::Driver, None),
        };
        let message = format!(
            "DuckFleet gateway: {} (HTTP {}{})",
            self.message,
            self.status,
            self.kind
                .as_deref()
                .map(|k| format!(", {k}"))
                .unwrap_or_default(),
        );
        match sqlstate {
            Some(state) => {
                AdapterError::new_with_sqlstate_and_vendor_code(kind, message, state, None)
            }
            None => AdapterError::new(kind, message),
        }
    }
}

/// Read the gateway's JSON error envelope from a non-2xx response.
fn read_failure(status: u16, resp: http::Response<Body>) -> GatewayFailure {
    let mut reader = resp.into_body().into_reader();
    let mut buffer = Vec::new();
    let _ = reader.read_to_end(&mut buffer);
    let body = String::from_utf8_lossy(&buffer).to_string();
    match serde_json::from_str::<JsonValue>(&body) {
        Ok(json) => GatewayFailure {
            status,
            kind: json
                .get("failure_kind")
                .and_then(JsonValue::as_str)
                .map(str::to_string),
            message: json
                .get("error")
                .and_then(JsonValue::as_str)
                .unwrap_or(&body)
                .to_string(),
        },
        Err(_) => GatewayFailure {
            status,
            kind: None,
            message: if body.is_empty() {
                format!("HTTP {status}")
            } else {
                body
            },
        },
    }
}

/// A transport failure (no HTTP response): the outcome is unknown, so the engine
/// must treat the connection as dead (SQLSTATE class 08) and never silently replay.
fn transport_error(err: UreqError) -> AdapterError {
    AdapterError::new_with_sqlstate_and_vendor_code(
        AdapterErrorKind::Driver,
        format!("DuckFleet gateway transport failure: {err}"),
        *b"08000",
        None,
    )
}

fn adapter_to_adbc(err: AdapterError) -> adbc_core::error::Error {
    adbc_core::error::Error::with_message_and_status(
        err.to_string(),
        adbc_core::error::Status::Internal,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    fn session(id: &str) -> DuckFleetSession {
        DuckFleetSession {
            id: id.to_string(),
            execution: Arc::new(Mutex::new(false)),
        }
    }

    #[test]
    fn compile_handle_reuse_keeps_the_execution_transaction_alive() {
        let client = DuckFleetSidecarClient::new("http://127.0.0.1:0", "fixture");
        let node = "model.fixture.pivot";
        let mut compile = client.new_connection(None, Some(node.into())).unwrap();
        let mut execute = client.new_connection(None, Some(node.into())).unwrap();
        let statement = execute.new_statement().unwrap();
        let physical = session("execution");
        *physical.execution.lock().unwrap() = true;
        client
            .sessions
            .lock()
            .unwrap()
            .insert(SessionKey::Node(node.into()), physical);

        compile.update_node_id(Some("model.fixture.other".into()));
        assert_eq!(client.session_transaction_open(Some(node)), Some(true));
        drop(execute);
        assert_eq!(client.session_transaction_open(Some(node)), Some(true));
        drop(statement);
        assert!(
            !client
                .sessions
                .lock()
                .unwrap()
                .contains_key(&SessionKey::Node(node.into()))
        );
    }

    #[test]
    fn model_run_id_spans_sessions_and_separates_invocations_and_nodes() {
        let client = DuckFleetSidecarClient::new("http://localhost", "unused");
        let first = ("build-one".to_string(), "unit_test.demo.sales".to_string());
        let id = client.node_run_id(&first);
        assert_eq!(id, client.node_run_id(&first));
        assert!(!client.result_runs.lock().unwrap()[&first].opened);
        assert_ne!(
            id,
            client.node_run_id(&("build-two".into(), first.1.clone()))
        );
        assert_ne!(
            id,
            client.node_run_id(&(first.0.clone(), "unit_test.demo.cost".into()))
        );
    }

    #[test]
    fn named_transaction_state_follows_the_session_across_blocking_threads() {
        let client = DuckFleetSidecarClient::new("http://localhost", "fixture");
        let calendar = session("calendar-session");
        client
            .sessions
            .lock()
            .unwrap()
            .insert(SessionKey::Node("calendar".into()), calendar.clone());
        client
            .sessions
            .lock()
            .unwrap()
            .insert(SessionKey::Node("orders".into()), session("orders-session"));
        client.with_session(&calendar, |_, open| *open = true);
        let other = Arc::clone(&client);
        thread::spawn(move || {
            assert_eq!(other.session_transaction_open(Some("calendar")), Some(true));
            assert_eq!(other.session_transaction_open(Some("orders")), Some(false));
            assert_eq!(other.session_transaction_open(None), Some(false));
        })
        .join()
        .unwrap();
        client
            .sessions
            .lock()
            .unwrap()
            .remove(&SessionKey::Node("calendar".into()));
        assert_eq!(
            client.session_transaction_open(Some("calendar")),
            Some(false)
        );
        client.sessions.lock().unwrap().clear();
    }

    #[test]
    fn session_tags_apply_to_catalog_queries_and_yield_to_node_overrides() {
        let defaults = json!({"team":"demo","region":"west"})
            .as_object()
            .unwrap()
            .clone();
        let mut metadata = session_open_body("dbt", json!({}), "inv", None);
        merge_session_tags(&mut metadata, &defaults);
        assert_eq!(metadata["tags"], JsonValue::Object(defaults.clone()));
        let mut node = session_open_body("m", json!({"tags":{"team":"risk"}}), "inv", Some("run"));
        merge_session_tags(&mut node, &defaults);
        assert_eq!(node["tags"], json!({"team":"risk","region":"west"}));
    }

    #[test]
    fn open_body_carries_invocation_and_model_run_ids() {
        let body = session_open_body(
            "model.p.m",
            json!({"cpu": 2, "tags":{"team":"finance","tier":"production"}}),
            "inv-1",
            Some("run-1"),
        );
        assert_eq!(body["tags"], json!({"team":"finance","tier":"production"}));
        assert!(body["compute"].get("tags").is_none());
        assert_eq!(body["context"]["dbt"]["invocation_id"], "inv-1");
        assert_eq!(body["context"]["dbt"]["node_id"], "model.p.m");
        assert_eq!(body["context"]["model_run_id"], "run-1");
        assert_eq!(body["compute"]["cpu"], 2);
        let metadata = session_open_body("dbt", json!({}), "inv-1", None);
        assert!(metadata["context"].get("model_run_id").is_none());
        assert!(metadata.get("tags").is_none());
    }

    #[test]
    fn compute_keeps_explicit_pool_names_and_resource_minima() {
        let pool = json!({"pool":"finance-west", "cpu":2, "memory":"4Gi"});
        assert_eq!(compute_from_platform(&pool), pool);
        assert_eq!(
            compute_from_platform(&json!({"pool":"nightly"})),
            json!({"pool":"nightly"})
        );
        assert_eq!(
            compute_from_platform(&json!({"cpu":1,"tags":{"team":"a"}})),
            json!({"cpu":1})
        );
        assert_eq!(compute_from_platform(&json!({"pool":null})), json!({}));
    }

    #[test]
    fn dbt_invocation_id_wins_once_learned_and_sticks() {
        let client = DuckFleetSidecarClient::new("http://unused", "token");
        let fallback = client.current_invocation_id();
        assert!(!fallback.is_empty());
        client.learn_invocation_id(Some(""));
        assert_eq!(client.current_invocation_id(), fallback);
        client.learn_invocation_id(Some("dbt-inv"));
        client.learn_invocation_id(Some("other"));
        assert_eq!(client.current_invocation_id(), "dbt-inv");
    }

    #[test]
    fn parallel_schema_workers_keep_separate_transactions() {
        let on_worker = || {
            (
                SessionKey::for_connection(None),
                SessionKey::for_connection(None),
            )
        };
        let first = on_worker();
        let second = thread::spawn(on_worker).join().unwrap();
        assert_eq!(first.0, first.1);
        assert_eq!(second.0, second.1);
        assert_ne!(first.0, second.0);
        assert_ne!(first.0, SessionKey::Catalog);
    }

    #[test]
    fn one_session_executes_one_statement_at_a_time() {
        let client = DuckFleetSidecarClient::new("http://unused", "token");
        let session = session("shared");
        let start = Barrier::new(2);
        let active = AtomicUsize::new(0);
        let maximum = AtomicUsize::new(0);
        thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    start.wait();
                    client.with_session(&session, |_, _| {
                        let current = active.fetch_add(1, Ordering::Relaxed) + 1;
                        maximum.fetch_max(current, Ordering::Relaxed);
                        thread::sleep(Duration::from_millis(25));
                        active.fetch_sub(1, Ordering::Relaxed);
                    });
                });
            }
        });
        assert_eq!(maximum.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn separate_sessions_execute_concurrently() {
        let client = DuckFleetSidecarClient::new("http://unused", "token");
        let sessions = [session("first"), session("second")];
        let start = Barrier::new(2);
        let active = AtomicUsize::new(0);
        let maximum = AtomicUsize::new(0);
        thread::scope(|scope| {
            for session in &sessions {
                scope.spawn(|| {
                    start.wait();
                    client.with_session(session, |_, _| {
                        let current = active.fetch_add(1, Ordering::Relaxed) + 1;
                        maximum.fetch_max(current, Ordering::Relaxed);
                        thread::sleep(Duration::from_millis(25));
                        active.fetch_sub(1, Ordering::Relaxed);
                    });
                });
            }
        });
        assert_eq!(maximum.load(Ordering::Relaxed), 2);
    }
}
