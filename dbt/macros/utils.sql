{#
    Produce exact schema names for Unity Catalog.

    By default dbt concatenates a custom schema onto the target schema
    (``<target_schema>_<custom_schema>``). PROCUREX targets fixed Unity Catalog
    schemas (``silver``, ``gold``, ``quality``), so a custom schema is used
    verbatim and no suffix is appended.
#}
{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- if custom_schema_name is none -%}
        {{ target.schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}


{#
    Normalize an award identifier for cross-source comparison.

    Mirrors ``procurex.lakehouse.contracts.normalize_identifier`` semantics:
    trim surrounding whitespace, uppercase, then remove internal spaces so that
    SAM ``award.number`` and USAspending ``Award ID`` compare on equal footing.
#}
{% macro normalize_award_id(column) -%}
    upper(replace(trim({{ column }}), ' ', ''))
{%- endmacro %}


{#
    Derive a stable supplier key from a UEI/name pair.

    Uses the UEI when it matches the 12-character alphanumeric format; otherwise
    falls back to a SHA-256 hash of the upper-cased, trimmed name. This mirrors
    ``procurex.lakehouse.contracts.supplier_key_for`` and keeps identity stable
    across runs.
#}
{% macro supplier_key(uei_column, name_column) -%}
    case
        when {{ uei_column }} is not null
             and trim({{ uei_column }}) <> ''
             and upper(trim({{ uei_column }})) rlike '^[A-Z0-9]{12}$'
            then concat('uei:', upper(trim({{ uei_column }})))
        else concat('name:', sha2(upper(trim(coalesce({{ name_column }}, 'UNKNOWN'))), 256))
    end
{%- endmacro %}
