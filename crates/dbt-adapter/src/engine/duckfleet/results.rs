//! Send only typed final verdicts for nodes that used this client's credential.
use super::*;
use dbt_schemas::schemas::RunResultOutput;

pub(super) struct NodeExecution {
    id: String,
    pub(super) opened: bool,
}

impl DuckFleetSidecarClient {
    /// Compilation, execution and adapter reconnects can open separate SQL
    /// sessions for the one node result that dbt records in this invocation.
    pub(super) fn node_run_id(&self, key: &(String, String)) -> String {
        self.result_runs
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_insert_with(|| NodeExecution {
                id: Uuid::new_v4().to_string(),
                opened: false,
            })
            .id
            .clone()
    }

    pub(super) fn send_node_results(
        &self,
        invocation: &str,
        nodes: &[RunResultOutput],
    ) -> AdapterResult<()> {
        let mut pending = self.result_runs.lock().unwrap();
        let results: Vec<_> = nodes
            .iter()
            .filter_map(|node| {
                let execution = pending.remove(&(invocation.to_owned(), node.unique_id.clone()))?;
                if !execution.opened {
                    return None;
                }
                let run = execution.id;
                Some(json!({"model_id": node.unique_id, "model_run_id": run,
                        "status": node.status, "failures": node.failures}))
            })
            .collect();
        drop(pending);
        let started = Instant::now();
        for batch in results.chunks(100) {
            let remaining = Duration::from_secs(5).saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(AdapterError::new(
                    AdapterErrorKind::Driver,
                    "DuckFleet result reporting timed out",
                ));
            }
            let response = self
                .agent
                .post(self.url("/v1/dbt/results"))
                .header("Authorization", &self.auth_header)
                .config()
                .timeout_global(Some(remaining))
                .build()
                .send_json(json!({"invocation_id":invocation,"results":batch}))
                .map_err(transport_error)?;
            let status = response.status().as_u16();
            if status == 404 || status == 405 {
                // A gateway predating result reporting can still run this client.
                return Ok(());
            }
            if !(200..300).contains(&status) {
                return Err(read_failure(status, response).into_adapter_error());
            }
        }
        Ok(())
    }
}
