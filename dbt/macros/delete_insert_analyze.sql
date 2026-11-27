{#-
    delete+insert for PostgreSQL with statistics on the new rows.

    dbt stages the new rows of an incremental model in a temporary table that has no statistics; PostgreSQL
    then plans the delete as a hash join over the whole target table (80 M rows for the hourly listings, minutes
    per run). ANALYZE on the staged rows lets it use the unique index instead (seconds).
    Activated through `dispatch` in dbt_project.yml.
-#}
{% macro postgres__get_delete_insert_merge_sql(target, source, unique_key, dest_columns, incremental_predicates) -%}
    analyze {{ source }};
    {{ default__get_delete_insert_merge_sql(target, source, unique_key, dest_columns, incremental_predicates) }}
{%- endmacro %}
