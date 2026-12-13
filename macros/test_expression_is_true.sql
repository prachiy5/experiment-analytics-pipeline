{#- Custom generic test: a SQL condition that must hold for every row. -#}
{% test expression_is_true(model, expression) %}
select * from {{ model }} where not ({{ expression }})
{% endtest %}
