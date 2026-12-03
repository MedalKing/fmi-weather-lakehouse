{#- Fails for every row whose value lies outside [min_value, max_value]. Nulls pass:
    test them with not_null where they aren't allowed. Either bound may be left out. -#}
{% test within_range(model, column_name, min_value=none, max_value=none) %}
{%- if min_value is none and max_value is none -%}
  {{ exceptions.raise_compiler_error("within_range on " ~ column_name ~ ": give min_value, max_value or both") }}
{%- endif %}

select {{ column_name }}
from {{ model }}
where {{ column_name }} is not null
  and (
    false
    {%- if min_value is not none %} or {{ column_name }} < {{ min_value }}{% endif %}
    {%- if max_value is not none %} or {{ column_name }} > {{ max_value }}{% endif %}
  )

{% endtest %}
