{% macro parse_salary(part) -%}
    {% if part == 'min' -%}
        TRY_CAST(REPLACE(REGEXP_SUBSTR(SPLIT_PART(job_salary, '–', 1), '[0-9][0-9,.]*'), ',', '') AS DECIMAL(15, 2))
            * CASE UPPER(REGEXP_SUBSTR(SPLIT_PART(job_salary, '–', 1), '[0-9][0-9,.]*([KkMm])', 1, 1, 'e', 1))
                WHEN 'K' THEN 1000
                WHEN 'M' THEN 1000000
                ELSE 1
            END
    {% else -%} 
        TRY_CAST(REPLACE(REGEXP_SUBSTR(SPLIT_PART(job_salary, '–', -1), '[0-9][0-9,.]*'), ',', '') AS DECIMAL(15, 2))
            * CASE UPPER(REGEXP_SUBSTR(SPLIT_PART(job_salary, '–', -1), '[0-9][0-9,.]*([KkMm])', 1, 1, 'e', 1))
                WHEN 'K' THEN 1000
                WHEN 'M' THEN 1000000
                ELSE 1
            END 
    {% endif %}         
{%- endmacro %}      