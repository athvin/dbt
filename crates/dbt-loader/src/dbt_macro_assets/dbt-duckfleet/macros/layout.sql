{# A key is a column name. DuckFleet's quote() escapes embedded double quotes.
   Keep the declared order for both composite partitions and sort keys. #}
{% macro duckfleet_layout_keys(setting) %}
    {% set keys = config.get(setting, none) %}
    {% if keys is none %}{{ return(none) }}{% endif %}
    {% if keys is string %}{% set keys = [keys] %}{% endif %}
    {% set quoted = [] %}
    {% set seen = [] %}
    {% for key in keys %}
        {% if key is not string or (key | trim | length) == 0 %}
            {% do exceptions.raise_compiler_error(setting ~ ' requires nonempty column names. Pass [] to remove the layout.') %}
        {% endif %}
        {% if (key | lower) in seen %}
            {% do exceptions.raise_compiler_error(setting ~ ' repeats column ' ~ key) %}
        {% endif %}
        {% do seen.append(key | lower) %}
        {% do quoted.append(adapter.quote(key)) %}
    {% endfor %}
    {{ return(quoted | join(', ')) }}
{% endmacro %}

{% macro duckfleet__create_table_as(temporary, relation, compiled_code, language='sql') %}
    {% if temporary %}
        {{ return(duckdb__create_table_as(temporary, relation, compiled_code, language)) }}
    {% endif %}
    {% set partitions = duckfleet_layout_keys('partitioned_by') %}
    {% set ordering = duckfleet_layout_keys('sorted_by') %}
    {% if not partitions and not ordering %}
        {{ return(duckdb__create_table_as(temporary, relation, compiled_code, language)) }}
    {% endif %}
    {% if language != 'sql' %}
        {% do exceptions.raise_compiler_error('DuckLake layout requires a SQL table or incremental model') %}
    {% endif %}
    {% set contracted = config.get('contract').enforced %}
    {% if contracted %}{{ get_assert_columns_equivalent(compiled_code) }}{% endif %}
    {{ config.get('sql_header', none) or '' }}
    create table {{ relation }}
    {% if contracted %}{{ get_table_columns_and_constraints() }}{% endif %}
    {% if partitions %}partitioned by ({{ partitions }}){% endif %}
    {% if ordering %}sorted by ({{ ordering }}){% endif %}
    {% if contracted %}
        ;
        insert into {{ relation }} {{ get_column_names() }} ({{ get_select_subquery(compiled_code) }});
    {% else %}
        as ({{ compiled_code }});
    {% endif %}
{% endmacro %}

{% macro duckfleet_incremental_layout(relation) %}
    {% for setting, clause in [('partitioned_by', 'partitioned by'), ('sorted_by', 'sorted by')] %}
        {% set keys = duckfleet_layout_keys(setting) %}
        {% if keys is not none %}
            alter table {{ relation }} {% if keys %}set {{ clause }} ({{ keys }}){% else %}reset {{ clause }}{% endif %};
        {% endif %}
    {% endfor %}
{% endmacro %}

{% macro duckfleet__create_view_as(relation, sql) %}
    {% if config.get('partitioned_by', none) is not none or config.get('sorted_by', none) is not none %}
        {% do exceptions.raise_compiler_error('DuckLake partitioned_by and sorted_by require a table or incremental model. A view has no data files.') %}
    {% endif %}
    {{ return(duckdb__create_view_as(relation, sql)) }}
{% endmacro %}
