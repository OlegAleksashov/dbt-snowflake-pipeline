WITH JOB_POSTINGS AS (
    SELECT JOB_ID
    FROM {{ ref('stg_job_postings') }}
    {% if var('job_title', none) %}
    WHERE SEARCH_TERM = '{{ var('job_title') }}'
    {% endif%}
),

bridge AS (
    SELECT * FROM {{ ref('bridge_job_skills') }}
),

skills AS (
    SELECT * FROM {{ ref('dim_skill') }}
)

SELECT
    DISPLAY_NAME,
    CATEGORY,
    COUNT(DISTINCT JOB_ID) AS DEMAND_COUNT,
    ROUND(COUNT(DISTINCT JOB_ID) / (SELECT COUNT(DISTINCT JOB_ID) FROM JOB_POSTINGS) * 100, 1) AS DEMAND_PCT
FROM bridge 
INNER JOIN skills USING (skill_id)
INNER JOIN job_postings USING (job_id) 
GROUP BY DISPLAY_NAME, CATEGORY  
ORDER BY DEMAND_COUNT DESC

