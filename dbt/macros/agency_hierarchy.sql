{#
    Canonical top-tier key for cross-source agency matching.

    Normalizes case/whitespace, expands ``DEPT`` -> ``DEPARTMENT``, and
    reorders ``X, DEPARTMENT OF (THE)`` to ``DEPARTMENT OF (THE) X`` so
    SAM and USAspending variants resolve to the same key.
#}
{% macro top_tier_agency_key(column) -%}
regexp_replace(
    regexp_replace(
        regexp_replace(
            upper(trim(regexp_replace({{ column }}, '[[:space:]]+', ' '))),
            '^(.+),\\s*(DEPARTMENT|DEPT) OF THE$',
            'DEPARTMENT OF THE $1'
        ),
        '^(.+),\\s*(DEPARTMENT|DEPT) OF$',
        'DEPARTMENT OF $1'
    ),
    '\\bDEPT\\b\\.?',
    'DEPARTMENT'
)
{%- endmacro %}


{#
    Display name for a top-tier agency (Title Case, robust).

    Applies canonicalization first (handles ``X, DEPARTMENT OF`` reorder and
    ``DEPT`` expansion), then Title Cases with small-word and ``U.S.``
    restoration.
#}
{% macro agency_display_name(column) -%}
trim(
    regexp_replace(
        regexp_replace(
            regexp_replace(
                regexp_replace(
                    regexp_replace(
                        regexp_replace(
                            initcap(lower({{ top_tier_agency_key(column) }})),
                            '\\bOf\\b', 'of'
                        ),
                        '\\bThe\\b', 'the'
                    ),
                    '\\bAnd\\b', 'and'
                ),
                '\\bFor\\b', 'for'
            ),
            '\\bUs\\b', 'US'
        ),
        'U\\.s\\.', 'U.S.'
    )
)
{%- endmacro %}


{#
    Split an agency path string into hierarchy levels.

    SAM ``fullParentPathName`` is dot-delimited with no dots inside segment
    text; USAspending names are flat and may legitimately contain periods
    (e.g. ``U.S. Coast Guard``). Only SAM paths are split; USAspending names
    remain a single level.
#}
{% macro agency_path_parts(column, source_column) -%}
case
    when {{ source_column }} = 'sam_gov' and {{ column }} is not null
        then split(trim({{ column }}), '\\.')
    else array(trim({{ column }}))
end
{%- endmacro %}


{#
    Extract a DoDAAC-style contracting office code from a hierarchy leaf.

    A leading token is treated as a code only when it has 4-6 uppercase
    alphanumeric characters and contains at least one digit. This avoids
    mistaking ordinary words (e.g. ``NAVAL``, ``DEPT``) for codes.
#}
{% macro contracting_office_code(column) -%}
case
    when regexp_extract({{ column }}, '^([A-Z0-9]{4,6})\\s+', 1) rlike '[0-9]'
        then regexp_extract({{ column }}, '^([A-Z0-9]{4,6})\\s+', 1)
    else null
end
{%- endmacro %}


{#
    Extract an office symbol such as ``AFLCMC/HBBK`` from a hierarchy leaf.
#}
{% macro office_symbol(column) -%}
nullif(regexp_extract({{ column }}, '([A-Z][A-Z0-9]*/[A-Z0-9]+)', 1), '')
{%- endmacro %}
