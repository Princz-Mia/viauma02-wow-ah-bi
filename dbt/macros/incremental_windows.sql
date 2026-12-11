{#-
    Late data handling for incremental models.

    Archive pulls regularly deliver hours that are OLDER than live hours already processed (the laptop was
    off). Every incremental model therefore stores `loaded_through` = the newest raw load id it has seen, and
    each run also recomputes whatever arrived in later loads, however old its snapshot time.

    The boundaries are computed before the model's query runs (run_query) and inlined as literals, so that
    PostgreSQL can use indexes and prune partitions; a sub-select would be planned without knowing its value.

    window_start_literal(...)  for models built on snapshots: start of the recompute window =
        least(newest processed time − window, oldest snapshot of unseen loads − lookback)
    changed_start_literal(...) for models built on other incremental models: the oldest `time_expr` among
        upstream rows whose `loaded_through` is newer than this model's ('infinity' when nothing changed).
-#}
{% macro current_loaded_through() -%}
    (select max(load_id) from {{ ref('stg_blizzard__snapshots') }})
{%- endmacro %}

{% macro _scalar(sql) -%}
    {%- if execute -%}
        {%- set result = run_query(sql) -%}
        {{- return(result.columns[0].values()[0]) -}}
    {%- endif -%}
    {{- return(none) -}}
{%- endmacro %}

{% macro window_start_literal(time_column, window_hours, lookback_hours=0, snapshot_filter='true') -%}
    {%- if is_incremental() -%}
        {%- set sql -%}
            select least(
                coalesce((select max({{ time_column }}) from {{ this }}), timestamptz '1970-01-01')
                    - interval '{{ window_hours }} hours',
                coalesce(
                    (select min(snapshot_ts) from {{ ref('stg_blizzard__snapshots') }}
                     where {{ snapshot_filter }}
                       and load_id > (select coalesce(max(loaded_through), 0) from {{ this }})),
                    timestamptz 'infinity'
                ) - interval '{{ lookback_hours }} hours'
            )::text
        {%- endset -%}
        {%- set value = _scalar(sql) -%}
        timestamptz '{{ value if value else "1970-01-01" }}'
    {%- else -%}
        timestamptz '{{ var("history_start", "1970-01-01") }}'
    {%- endif -%}
{%- endmacro %}

{% macro changed_start_literal(upstream, time_expr, cast='timestamptz') -%}
    {%- if is_incremental() -%}
        {%- set sql -%}
            -- loaded_through is indexed in every incremental model, so finding the unprocessed rows is cheap
            select min(({{ time_expr }})::{{ cast }})::text
            from {{ upstream }} u
            where u.loaded_through > (select coalesce(max(loaded_through), 0) from {{ this }})
        {%- endset -%}
        {%- set value = _scalar(sql) -%}
        {{ cast }} '{{ value if value else "infinity" }}'
    {%- else -%}
        {{ cast }} '1970-01-01'
    {%- endif -%}
{%- endmacro %}

{% macro changed_since_last_run(upstream_alias) -%}
    {{ upstream_alias }}.loaded_through > (select coalesce(max(loaded_through), 0) from {{ this }})
{%- endmacro %}
