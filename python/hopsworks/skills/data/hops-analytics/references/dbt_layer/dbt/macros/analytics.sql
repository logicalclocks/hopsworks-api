{# What a layer's models share, for Trino and for DuckDB, which the tests run them on.
   Where the two differ, add a macro here that dispatches, as `matches` does. #}

{# `where` the source's arrival column is in the time to read; nothing without a window.
   Give `date_column` when bronze is partitioned by a 'YYYY-MM-DD' column, so Trino prunes on it. #}
{% macro window_filter(arrival, date_column=none) %}
  {%- if var('start_time', none) is not none -%}
  where {{ arrival }} >= timestamp '{{ var("start_time") }}'
    and {{ arrival }} < timestamp '{{ var("end_time") }}'
    {%- if date_column %}
    and {{ date_column }} >= '{{ var("start_time")[:10] }}'
    and {{ date_column }} <= '{{ var("end_time")[:10] }}'
    {%- endif %}
  {%- endif -%}
{% endmacro %}

{# Trimmed, with an empty string as null. #}
{% macro clean(column) -%}
  nullif(trim({{ column }}), '')
{%- endmacro %}

{# Whether a string matches a regular expression anywhere. #}
{% macro matches(column, pattern) -%}
  {{ return(adapter.dispatch('matches')(column, pattern)) }}
{%- endmacro %}
{% macro default__matches(column, pattern) -%} regexp_like({{ column }}, '{{ pattern }}') {%- endmacro %}
{% macro duckdb__matches(column, pattern) -%} regexp_matches({{ column }}, '{{ pattern }}') {%- endmacro %}

{# The columns of a row as a JSON object of strings: the `record` of a rejects table. #}
{% macro record_json(columns) -%}
  {{ return(adapter.dispatch('record_json')(columns)) }}
{%- endmacro %}
{% macro default__record_json(columns) -%}
  json_format(cast(map(
    array[{% for c in columns %}'{{ c }}'{{ ", " if not loop.last }}{% endfor %}],
    array[{% for c in columns %}cast({{ c }} as varchar){{ ", " if not loop.last }}{% endfor %}]
  ) as json))
{%- endmacro %}
{% macro duckdb__record_json(columns) -%}
  cast(to_json(map(
    [{% for c in columns %}'{{ c }}'{{ ", " if not loop.last }}{% endfor %}],
    [{% for c in columns %}cast({{ c }} as varchar){{ ", " if not loop.last }}{% endfor %}]
  )) as varchar)
{%- endmacro %}

{# The `reject_key` of a rejected row: its key, or a hash of its record when it has none. #}
{% macro reject_key(key, record) -%}
  coalesce(cast({{ key }} as varchar), 'nokey-' || {{ adapter.dispatch('md5_hex')(record) }})
{%- endmacro %}
{% macro default__md5_hex(text) -%} lower(to_hex(md5(to_utf8({{ text }})))) {%- endmacro %}
{% macro duckdb__md5_hex(text) -%} md5({{ text }}) {%- endmacro %}

{# Data test: the columns together are unique, for a key of more than one column. #}
{% test unique_combination(model, columns) %}
  select {{ columns | join(', ') }}, count(*) as n
  from {{ model }}
  group by {{ columns | join(', ') }}
  having count(*) > 1
{% endtest %}

{# One row per day from `start` through `end` ('YYYY-MM-DD'), as `date_day`: a date dimension's days.
   Never name a macro date_spine: dbt ships one, which takes its place. #}
{% macro calendar_days(start, end) -%}
  {{ return(adapter.dispatch('calendar_days')(start, end)) }}
{%- endmacro %}
{% macro default__calendar_days(start, end) -%}
  select d as date_day from unnest(sequence(date '{{ start }}', date '{{ end }}', interval '1' day)) as t(d)
{%- endmacro %}
{% macro duckdb__calendar_days(start, end) -%}
  select cast(d as date) as date_day from generate_series(date '{{ start }}', date '{{ end }}', interval 1 day) as t(d)
{%- endmacro %}
