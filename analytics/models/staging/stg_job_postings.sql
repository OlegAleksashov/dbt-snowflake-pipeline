{% set extension_keywords = [
	"No degree mentioned",
	"Health insurance",
	"Dental insurance",
	"Paid time off"
] %}

WITH source AS (
	SELECT *
	FROM {{ source('raw', 'raw_job_postings') }}
	WHERE ERROR IS DISTINCT FROM TRUE
	  AND JOB_ID IS NOT NULL
),

parsed AS (
	SELECT
	  *,
	  TRY_PARSE_JSON(JOB_EXTENSIONS_RAW)::ARRAY AS JOB_EXTENSIONS
	FROM source
)

SELECT
  JOB_ID,
  JOB_TITLE,
  TRIM(COMPANY_NAME) AS COMPANY_NAME,
  JOB_LOCATION,
  TRIM(REGEXP_REPLACE(JOB_VIA, '^via\\s*', '', 1, 1, 'i')) AS SOURCE_PLATFORM,
  JOB_POSTED_AT,
  JOB_SALARY,
  JOB_SCHEDULE_TYPE,
  JOB_WORK_FROM_HOME,
  JOB_EXTENSIONS_RAW,
  {% for keyword in extension_keywords -%}
  ARRAY_CONTAINS('{{ keyword }}'::VARIANT, JOB_EXTENSIONS) AS HAS_{{ slugify(keyword) }},
  {% endfor -%}
  SEARCH_TIME AS SEARCHED_AT,
  SEARCH_DATE,
  SEARCH_TERM,
  SEARCH_LOCATION,
  -- lower bound: first segment of a range like '$90K–$120K a year'
  {{ parse_salary('min') }} AS SALARY_MIN,
  -- upper bound: same parse on the LAST segment, so a single value is its own range
  {{ parse_salary('max') }} AS SALARY_MAX,
  -- midpoint of the range; equals both bounds for a single-value salary
  ({{ parse_salary('min') }} + {{ parse_salary('max') }} )/2 AS SALARY_AVG,
  -- pay period, read off the end of the text: 'a year', 'an hour'
  REGEXP_SUBSTR(job_salary, 'an? (year|hour|month|day|week)$', 1, 1, 'e', 1) AS SALARY_PERIOD,
  -- currency marker; a salaried row with no marker is stamped USD on purpose
  CASE
    WHEN job_salary IS NOT NULL
    THEN COALESCE(NULLIF(TRIM(REGEXP_SUBSTR(job_salary, '^[^0-9]+')), ''), 'USD')
  END AS SALARY_CURRENCY
FROM parsed
