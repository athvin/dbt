{# DuckFleet's snapshot staging table (athvin/duck-fleet#252).

   dbt-duckdb builds the staging relation from make_temp_relation, which strips
   the schema and database. A snapshot's second run then reads the staging
   table's columns, and DuckFleet resolves columns by qualified name through its
   catalog session, so that failed with "expect schema as string".

   DuckFleet keeps the target's database and schema, so the staging table is an
   ordinary lake table next to the snapshot. It is built exactly as dbt-duckdb
   builds it (a non-temporary create_table_as), committed so the catalog session
   can read its columns, and dropped by duckdb__post_snapshot after the merge. #}
{% macro build_snapshot_staging_table(strategy, sql, target_relation) %}
    {% set temp_relation = make_temp_relation(target_relation) %}
    {% set staging_relation = temp_relation.incorporate(path={
        "database": target_relation.database,
        "schema": target_relation.schema,
    }) %}

    {% set select = snapshot_staging_table(strategy, sql, target_relation) %}

    {% call statement('build_snapshot_staging_relation') %}
        {{ create_table_as(False, staging_relation, select) }}
    {% endcall %}
    {#- Commit the staging table before the materialization reads its columns.
        DuckFleet answers column metadata from its catalog session, which cannot
        see a table still uncommitted in this node's session, so the columns
        came back empty and the merge's insert listed none. The staging table
        is scratch: post_snapshot drops it, and the target is untouched until
        the merge below. -#}
    {% do adapter.commit() %}

    {% do return(staging_relation) %}
{% endmacro %}
