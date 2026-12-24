{% macro external_location(relation, config) %}
  {% set tags = config.get('tags', []) %}
  {% set output_prefix = 'nyc311_manhattan/source_ingested_on=' ~ var('source_ingested_on') %}
  {% if 'staging' in tags %}
    {% set bucket = 'staging' %}
  {% elif 'mart' in tags %}
    {% set bucket = 'mart' %}
  {% else %}
    {{ exceptions.raise_compiler_error('External model must have a staging or mart tag.') }}
  {% endif %}
  {% set output_root = var('output_root', none) %}
  {% set bucket_path = output_root ~ '/' ~ bucket if output_root else 's3://' ~ bucket %}
  {{ return(bucket_path ~ '/' ~ output_prefix ~ '/' ~ relation.identifier ~ '.parquet') }}
{% endmacro %}
