{# SPDX-License-Identifier: Apache-2.0 #}
{# What is not here comes from dbt-spark's `spark__` macros, the plugin's dependency. #}

{% macro krishiv__create_table_as(temporary, relation, compiled_code, language='sql') -%}
  {%- if language == 'python' -%}
    {{ krishiv__py_write_table(compiled_code, relation) }}
  {%- else -%}
    {{ spark__create_table_as(temporary, relation, compiled_code, language) }}
  {%- endif -%}
{%- endmacro %}

{# `_krishiv_write_table` is put there by dbt.adapters.krishiv.python_models. The line break before the model's code
   stays: the macro that calls this one indents its first line. #}
{% macro krishiv__py_write_table(compiled_code, relation) %}
{{ compiled_code }}
{%- set partition_by = config.get('partition_by') or [] %}

_krishiv_write_table(
    spark,
    model(dbtObj(spark.table), spark),
    {{ relation | string | tojson }},
    {{ config.get('file_format', 'delta') | tojson }},
    {{ partition_by | tojson }},
)
{%- endmacro %}

{# The server takes 1 MB of text in a statement (`krishiv.flightSql.maxStatementBytes`): 1,000 rows of up to about
   1,000 bytes each. dbt's own batch of 10,000 rows would leave about 100 bytes a row. #}
{% macro krishiv__get_batch_size() %}
  {{ return(1000) }}
{% endmacro %}

{# dbt-spark's, with the type of a column worked out once: it does so for every cell, each time over the whole column. #}
{% macro krishiv__load_csv_rows(model, agate_table) %}
  {%- set column_types = model['config'].get('column_types', {}) -%}
  {%- set casts = [] -%}
  {%- for column in agate_table.column_names -%}
    {%- set type = column_types.get(column, adapter.convert_type(agate_table, loop.index0)) -%}
    {%- do casts.append('cast(' ~ get_binding_char() ~ ' as ' ~ type ~ ')') -%}
  {%- endfor -%}
  {%- set row_sql = '(' ~ casts | join(',') ~ ')' -%}
  {%- set statements = [] -%}
  {%- for chunk in agate_table.rows | batch(get_batch_size()) -%}
    {%- set bindings = [] -%}
    {%- for row in chunk -%}
      {%- do bindings.extend(row) -%}
    {%- endfor -%}
    {%- set sql = 'insert into ' ~ this.render() ~ ' values ' ~ ([row_sql] * (chunk | length)) | join(',') -%}
    {%- do adapter.add_query(sql, bindings=bindings, abridge_sql_log=True) -%}
    {%- if loop.first -%}
      {%- do statements.append(sql) -%}
    {%- endif -%}
  {%- endfor -%}
  {{ return(statements[0]) }}
{% endmacro %}

{# The views of a declared catalog's schema: its `SHOW TABLES` lists none. #}
{% macro list_views_without_caching(schema) %}
  {% call statement('list_views_without_caching', fetch_result=True) -%}
    show views in {{ schema }}
  {%- endcall %}
  {% do return(load_result('list_views_without_caching').table) %}
{% endmacro %}
