{#- A calendar of dates (one row per day or per month), returned as a column called date_<grain>. -#}
{% macro date_spine(grain, start_date, end_date) -%}
    select cast(range as date) as date_{{ grain }}
    from range(cast({{ start_date }} as date), cast({{ end_date }} as date) + interval 1 {{ grain }}, interval 1 {{ grain }})
{%- endmacro %}
