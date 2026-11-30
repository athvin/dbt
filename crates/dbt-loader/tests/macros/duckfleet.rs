use std::sync::Arc;

use dbt_adapter_core::AdapterType;
use dbt_jinja_utils::mock_object::MockJinjaObject;
use minijinja::Value;

use crate::macro_test_harness::MacroTestHarness;

fn layout(partitions: Value, sort: Value) -> Result<String, String> {
    let harness = MacroTestHarness::for_adapter(AdapterType::DuckFleet)
        .load_all_macros()
        .with_stub_functions()
        .build()
        .expect("build DuckFleet macro harness");
    harness.mock().on("quote", |args| {
        let identifier = args.first().and_then(Value::as_str).expect("identifier");
        Ok(Value::from(
            dbt_adapter::adapter::adapter_impl::quote_ident(AdapterType::DuckFleet, identifier),
        ))
    });
    let config = Arc::new(MockJinjaObject::new());
    config.on("get", move |args| {
        Ok(match args.first().and_then(Value::as_str) {
            Some("partitioned_by") => partitions.clone(),
            Some("sorted_by") => sort.clone(),
            _ => Value::from(()),
        })
    });
    let ctx = harness
        .materialization_context("events", "")
        .config(Value::from_dyn_object(config))
        .build();
    harness
        .render("{{ duckfleet_incremental_layout('events') }}", ctx)
        .map(|sql| sql.split_whitespace().collect::<Vec<_>>().join(" "))
        .map_err(|error| error.to_string())
}

#[test]
fn incremental_layout_keeps_composite_order_and_resets_an_empty_dimension() {
    let sql = layout(
        Value::from_serialize(["event day", "region", r#"team"code"#]),
        Value::from_serialize(Vec::<String>::new()),
    )
    .unwrap();
    assert!(
        sql.contains(r#"set partitioned by ("event day", "region", "team""code")"#),
        "{sql}"
    );
    assert!(sql.contains("reset sorted by"), "{sql}");
    assert!(layout(Value::from(()), Value::from(())).unwrap().is_empty());
}

#[test]
fn incremental_layout_rejects_duplicate_or_empty_column_names() {
    assert!(layout(Value::from_serialize(["Region", "region"]), Value::from(())).is_err());
    assert!(layout(Value::from(()), Value::from("   ")).is_err());
}
