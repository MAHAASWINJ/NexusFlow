{# Generic test: column is null or >= 0 (kept local instead of pulling in a package). #}
{% test dbt_utils_free_non_negative(model, column_name) %}
select * from {{ model }} where {{ column_name }} < 0
{% endtest %}
