{#
    US state/territory helpers used by Silver models.

    Both directions are supported so source abbreviations and full names
    normalize to the same canonical value.
#}

{% macro us_state_name(column) -%}
case
    when {{ column }} is null or trim({{ column }}) = '' then null
    when length(trim({{ column }})) = 2 then
        case upper(trim({{ column }}))
            when 'AL' then 'Alabama' when 'AK' then 'Alaska' when 'AZ' then 'Arizona'
            when 'AR' then 'Arkansas' when 'CA' then 'California' when 'CO' then 'Colorado'
            when 'CT' then 'Connecticut' when 'DE' then 'Delaware' when 'DC' then 'District of Columbia'
            when 'FL' then 'Florida' when 'GA' then 'Georgia' when 'HI' then 'Hawaii'
            when 'ID' then 'Idaho' when 'IL' then 'Illinois' when 'IN' then 'Indiana'
            when 'IA' then 'Iowa' when 'KS' then 'Kansas' when 'KY' then 'Kentucky'
            when 'LA' then 'Louisiana' when 'ME' then 'Maine' when 'MD' then 'Maryland'
            when 'MA' then 'Massachusetts' when 'MI' then 'Michigan' when 'MN' then 'Minnesota'
            when 'MS' then 'Mississippi' when 'MO' then 'Missouri' when 'MT' then 'Montana'
            when 'NE' then 'Nebraska' when 'NV' then 'Nevada' when 'NH' then 'New Hampshire'
            when 'NJ' then 'New Jersey' when 'NM' then 'New Mexico' when 'NY' then 'New York'
            when 'NC' then 'North Carolina' when 'ND' then 'North Dakota' when 'OH' then 'Ohio'
            when 'OK' then 'Oklahoma' when 'OR' then 'Oregon' when 'PA' then 'Pennsylvania'
            when 'RI' then 'Rhode Island' when 'SC' then 'South Carolina' when 'SD' then 'South Dakota'
            when 'TN' then 'Tennessee' when 'TX' then 'Texas' when 'UT' then 'Utah'
            when 'VT' then 'Vermont' when 'VA' then 'Virginia' when 'WA' then 'Washington'
            when 'WV' then 'West Virginia' when 'WI' then 'Wisconsin' when 'WY' then 'Wyoming'
            when 'PR' then 'Puerto Rico' when 'GU' then 'Guam' when 'VI' then 'U.S. Virgin Islands'
            when 'AS' then 'American Samoa' when 'MP' then 'Northern Mariana Islands'
            else initcap(trim({{ column }}))
        end
    else initcap(trim({{ column }}))
end
{%- endmacro %}


{% macro us_state_code(column) -%}
case upper(trim({{ column }}))
    when 'ALABAMA' then 'AL' when 'ALASKA' then 'AK' when 'ARIZONA' then 'AZ'
    when 'ARKANSAS' then 'AR' when 'CALIFORNIA' then 'CA' when 'COLORADO' then 'CO'
    when 'CONNECTICUT' then 'CT' when 'DELAWARE' then 'DE' when 'DISTRICT OF COLUMBIA' then 'DC'
    when 'FLORIDA' then 'FL' when 'GEORGIA' then 'GA' when 'HAWAII' then 'HI'
    when 'IDAHO' then 'ID' when 'ILLINOIS' then 'IL' when 'INDIANA' then 'IN'
    when 'IOWA' then 'IA' when 'KANSAS' then 'KS' when 'KENTUCKY' then 'KY'
    when 'LOUISIANA' then 'LA' when 'MAINE' then 'ME' when 'MARYLAND' then 'MD'
    when 'MASSACHUSETTS' then 'MA' when 'MICHIGAN' then 'MI' when 'MINNESOTA' then 'MN'
    when 'MISSISSIPPI' then 'MS' when 'MISSOURI' then 'MO' when 'MONTANA' then 'MT'
    when 'NEBRASKA' then 'NE' when 'NEVADA' then 'NV' when 'NEW HAMPSHIRE' then 'NH'
    when 'NEW JERSEY' then 'NJ' when 'NEW MEXICO' then 'NM' when 'NEW YORK' then 'NY'
    when 'NORTH CAROLINA' then 'NC' when 'NORTH DAKOTA' then 'ND' when 'OHIO' then 'OH'
    when 'OKLAHOMA' then 'OK' when 'OREGON' then 'OR' when 'PENNSYLVANIA' then 'PA'
    when 'RHODE ISLAND' then 'RI' when 'SOUTH CAROLINA' then 'SC' when 'SOUTH DAKOTA' then 'SD'
    when 'TENNESSEE' then 'TN' when 'TEXAS' then 'TX' when 'UTAH' then 'UT'
    when 'VERMONT' then 'VT' when 'VIRGINIA' then 'VA' when 'WASHINGTON' then 'WA'
    when 'WEST VIRGINIA' then 'WV' when 'WISCONSIN' then 'WI' when 'WYOMING' then 'WY'
    when 'PUERTO RICO' then 'PR' when 'GUAM' then 'GU' when 'U.S. VIRGIN ISLANDS' then 'VI'
    when 'AMERICAN SAMOA' then 'AS' when 'NORTHERN MARIANA ISLANDS' then 'MP'
    when 'AL' then 'AL' when 'AK' then 'AK' when 'AZ' then 'AZ' when 'AR' then 'AR'
    when 'CA' then 'CA' when 'CO' then 'CO' when 'CT' then 'CT' when 'DE' then 'DE'
    when 'DC' then 'DC' when 'FL' then 'FL' when 'GA' then 'GA' when 'HI' then 'HI'
    when 'ID' then 'ID' when 'IL' then 'IL' when 'IN' then 'IN' when 'IA' then 'IA'
    when 'KS' then 'KS' when 'KY' then 'KY' when 'LA' then 'LA' when 'ME' then 'ME'
    when 'MD' then 'MD' when 'MA' then 'MA' when 'MI' then 'MI' when 'MN' then 'MN'
    when 'MS' then 'MS' when 'MO' then 'MO' when 'MT' then 'MT' when 'NE' then 'NE'
    when 'NV' then 'NV' when 'NH' then 'NH' when 'NJ' then 'NJ' when 'NM' then 'NM'
    when 'NY' then 'NY' when 'NC' then 'NC' when 'ND' then 'ND' when 'OH' then 'OH'
    when 'OK' then 'OK' when 'OR' then 'OR' when 'PA' then 'PA' when 'RI' then 'RI'
    when 'SC' then 'SC' when 'SD' then 'SD' when 'TN' then 'TN' when 'TX' then 'TX'
    when 'UT' then 'UT' when 'VT' then 'VT' when 'VA' then 'VA' when 'WA' then 'WA'
    when 'WV' then 'WV' when 'WI' then 'WI' when 'WY' then 'WY' when 'PR' then 'PR'
    when 'GU' then 'GU' when 'VI' then 'VI' when 'AS' then 'AS' when 'MP' then 'MP'
    else null
end
{%- endmacro %}
