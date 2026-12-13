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
