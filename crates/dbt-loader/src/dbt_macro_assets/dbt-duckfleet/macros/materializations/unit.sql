{# DuckFleet's unit-test materialization (athvin/duck-fleet#251).

   The default one creates a temporary table from the model's empty subquery and
   reads its columns back. On DuckFleet that resolves to duckdb__make_temp_relation,
   which strips the schema, so get_columns_in_relation fails with
   "expect schema as string". A temporary table is also session state the gateway
   does not promise to keep between statements.

   This one asks the gateway for the empty subquery's result schema instead
   (adapter.get_column_schema_from_query), so a unit test creates nothing, in the
   lake or anywhere else. The rest is the default materialization verbatim. #}
{%- materialization unit, adapter='duckfleet' -%}

  {% set relations = [] %}
  {% set sql_header = config.get('sql_header') if flags.REQUIRE_SQL_HEADER_IN_TEST_CONFIGS else none %}

  {% set expected_rows = config.get('expected_rows') %}
  {% set expected_sql = config.get('expected_sql') %}
  {% set tested_expected_column_names = expected_rows[0].keys() if (expected_rows | length ) > 0 else get_columns_in_query(sql) %} -- noqa: operations may fail as expected_rows may be none

  {%- set columns_in_relation = get_column_schema_from_query(sql) -%}
  {%- set column_name_to_data_types = {} -%}
  {%- set column_name_to_quoted = {} -%}
  {%- for column in columns_in_relation -%}
  {%-   do column_name_to_data_types.update({column.name|lower: column.data_type}) -%}
  {%-   do column_name_to_quoted.update({column.name|lower: column.quoted}) -%}
  {%- endfor -%}

  {%- set expected_column_names_quoted = [] -%}
  {%- for column_name in tested_expected_column_names -%}
  {%-   do expected_column_names_quoted.append(column_name_to_quoted[column_name|lower]) -%}
  {%- endfor -%}

  {% if not expected_sql %}
  {%   set expected_sql = get_expected_sql(expected_rows, column_name_to_data_types, column_name_to_quoted) %}
  {% endif %}
  {% set unit_test_sql = get_unit_test_sql(sql, expected_sql, expected_column_names_quoted) %}

  {% call statement('main', fetch_result=True) -%}

    {% if sql_header %}{{ sql_header }}{% endif %}
    {{ unit_test_sql }}

  {%- endcall %}

  {{ return({'relations': relations}) }}

{%- endmaterialization -%}
