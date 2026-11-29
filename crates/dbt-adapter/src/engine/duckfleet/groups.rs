use super::*;

fn configuration_error(message: impl Into<String>) -> AdapterError {
    AdapterError::new(AdapterErrorKind::Driver, message.into())
}

pub(super) fn resolve_declaration(state: &State, platform: &mut JsonValue) {
    let Some(name) = platform.get("group").and_then(JsonValue::as_str) else {
        return;
    };
    let groups = state.lookup("var", &[]).and_then(|f| {
        f.call(
            state,
            &[minijinja::Value::from("duckfleet_compute_groups")],
            &[],
        )
        .ok()
    });
    let declared = groups
        .and_then(|vars| vars.get_attr(name).ok())
        .filter(|value| !value.is_undefined() && !value.is_none())
        .and_then(|value| serde_json::to_value(value).ok());
    platform["group_declaration"] = declared.unwrap_or(JsonValue::Null);
}

impl DuckFleetSidecarClient {
    pub(super) fn bind_group(
        &self,
        platform: &JsonValue,
        body: &mut JsonValue,
    ) -> AdapterResult<()> {
        let Some(group) = platform.get("group").filter(|g| !g.is_null()) else {
            return Ok(());
        };
        let name = group.as_str().ok_or_else(|| {
            configuration_error("DuckFleet: meta.platform.group must be a group name")
        })?;
        if body["compute"].get("pool").is_some() {
            return Err(configuration_error(
                "DuckFleet: a group member cannot also select a persistent pool",
            ));
        }
        let declaration = platform["group_declaration"].as_object().filter(|resources| {
            !resources.is_empty()
                && resources.keys().all(|key| matches!(key.as_str(), "cpu" | "memory" | "disk"))
        }).ok_or_else(|| configuration_error(format!(
            "DuckFleet: declare CPU, memory or disk for group {name:?} under vars.duckfleet_compute_groups"
        )))?;
        let request = json!({"invocation_id": self.current_invocation_id(), "name":name, "compute":declaration, "minimum":body["compute"]});
        let mut response = self
            .agent
            .post(self.url("/v1/compute-groups"))
            .header("Authorization", &self.auth_header)
            .send_json(&request)
            .map_err(transport_error)?;
        let status = response.status().as_u16();
        if !(200..300).contains(&status) {
            return Err(read_failure(status, response).into_adapter_error());
        }
        let value = response.body_mut().read_json::<JsonValue>().map_err(|e| {
            configuration_error(format!(
                "DuckFleet: unreadable group declaration response: {e}"
            ))
        })?;
        let generation = value["generation"]
            .as_str()
            .and_then(|s| Uuid::parse_str(s).ok())
            .ok_or_else(|| {
                configuration_error("DuckFleet: group declaration did not return a generation")
            })?
            .to_string();
        self.renew_group_while_running(name, &generation)?;
        body["compute"] = JsonValue::Object(declaration.clone());
        body["context"]["dbt"]["compute_group"] = json!({"name":name,"generation":generation});
        Ok(())
    }

    fn renew_group_while_running(&self, name: &str, generation: &str) -> AdapterResult<()> {
        let mut groups = self.groups.lock().unwrap();
        if groups.get(name).is_some_and(|saved| saved == generation) {
            return Ok(());
        }
        let weak = self.me.clone();
        let group_name = name.to_owned();
        let group_generation = generation.to_owned();
        // Each lease has its own renewal deadline even when another group's gateway call stalls.
        std::thread::Builder::new()
            .name("duckfleet-group-renewal".into())
            .spawn(move || {
                loop {
                    std::thread::sleep(Duration::from_secs(20));
                    let Some(client) = weak.upgrade() else { break };
                    if client.groups.lock().unwrap().get(&group_name) != Some(&group_generation) {
                        break;
                    }
                    let result = client
                        .agent
                        .post(client.url(&format!("/v1/compute-groups/{group_generation}")))
                        .header("Authorization", &client.auth_header)
                        .config()
                        .timeout_global(Some(Duration::from_secs(5)))
                        .build()
                        .send_empty();
                    if result.is_ok_and(|response| {
                        matches!(response.status().as_u16(), 401 | 403 | 404 | 410)
                    }) {
                        break;
                    }
                }
            })
            .map_err(|e| {
                configuration_error(format!("DuckFleet: failed to start lease renewal: {e}"))
            })?;
        groups.insert(name.to_owned(), generation.to_owned());
        Ok(())
    }

    pub(super) fn release_groups(&self) {
        let groups = std::mem::take(&mut *self.groups.lock().unwrap());
        for generation in groups.into_values() {
            let _ = self
                .agent
                .delete(self.url(&format!("/v1/compute-groups/{generation}")))
                .header("Authorization", &self.auth_header)
                .config()
                .timeout_global(Some(Duration::from_secs(5)))
                .build()
                .call();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_resolves_from_project_vars_and_requires_a_declared_size() {
        let mut env = minijinja::Environment::new();
        env.add_function("var", |key: String| {
            assert_eq!(key, "duckfleet_compute_groups");
            minijinja::Value::from_serialize(json!({"checks":{"cpu":2,"memory":"2Gi"}}))
        });
        let state = env.empty_state();
        let mut platform = json!({"group":"checks","cpu":1});
        resolve_declaration(&state, &mut platform);
        assert_eq!(
            platform["group_declaration"],
            json!({"cpu":2,"memory":"2Gi"})
        );
        let client = DuckFleetSidecarClient::new("http://127.0.0.1:1", "test");
        let mut missing = json!({"group":"unknown"});
        resolve_declaration(&state, &mut missing);
        assert!(missing["group_declaration"].is_null());
        let mut body = session_open_body("model.p.a", missing.clone(), "inv", Some("run"));
        assert!(
            client
                .bind_group(&missing, &mut body)
                .unwrap_err()
                .to_string()
                .contains("vars.duckfleet_compute_groups")
        );
        body["compute"]["pool"] = json!("analytics");
        assert!(
            client
                .bind_group(&platform, &mut body)
                .unwrap_err()
                .to_string()
                .contains("persistent pool")
        );
        let mut ordinary = session_open_body("model.p.a", json!({"cpu":1}), "inv", Some("run"));
        let initial = ordinary.clone();
        client.bind_group(&json!({"cpu":1}), &mut ordinary).unwrap();
        assert_eq!(ordinary, initial);
    }
}
