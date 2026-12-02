-- Job 1: clean up bronze attempts (types + fixes). PRIVATE: used inside the pipeline only,
-- not registered in Unity Catalog, so analysts can't query it by mistake.
CREATE OR REFRESH PRIVATE MATERIALIZED VIEW staging_lesson_attempts AS
SELECT
  CAST(attempt_id AS BIGINT) AS attempt_id,
  CAST(learner_id AS INT) AS learner_id,
  course_id,
  CAST(lesson_number AS INT) AS lesson_number,
  CAST(attempted_at AS TIMESTAMP) AS attempted_at,
  CAST(attempted_at AS DATE) AS attempt_date,
  CAST(score AS INT) AS score,
  CASE
    WHEN minutes_spent >= 0 THEN CAST(minutes_spent AS INT)
  END AS minutes_spent, -- negatives WARNed in bronze; NULL = unknown
  CAST(completed AS BOOLEAN) AS completed,
  device
FROM
  ${catalog}.bronze.raw_lesson_attempts;

-- Job 2: join clean attempts to the learner (point-in-time) and course dimensions.
-- No casting here: staging_lesson_attempts already did it.
CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.silver.lesson_attempts_enriched
REFRESH POLICY AUTO  -- let Enzyme pick incremental vs full per refresh
-- no TRIGGER ON UPDATE: the pipeline DAG refreshes this after its sources
AS
SELECT
    -- -------------------------------------------------------------------------
    -- Attempt columns (already typed and cleaned in staging_lesson_attempts)
    -- -------------------------------------------------------------------------
      s.attempt_id
    , s.learner_id                                                           -- from the attempt (not dl) so unknown IDs stay visible
    , s.course_id
    , s.lesson_number
    , s.attempted_at
    , s.attempt_date
    , s.score
    , s.minutes_spent
    , s.completed
    , s.device

    -- -------------------------------------------------------------------------
    -- Learner columns (from silver.dim_learners, SCD Type 2, point-in-time)
    -- Each attempt gets the learner version that was valid WHEN it happened,
    -- e.g. an October attempt shows the tier the learner had in October.
    -- Unmatched attempts get NULLs here; apply the NULL-handling rule.
    -- -------------------------------------------------------------------------
    , dl.learner_id IS NOT NULL                         AS learner_found     -- false = no learner version valid at attempt time
                                                                             -- (unknown learner ID, or attempt made after account deletion)
    , COALESCE(dl.first_name || ' ' || dl.last_name,
               'Unknown')                               AS learner_name      -- text dimension -> 'Unknown'
    , COALESCE(dl.country, 'Unknown')                   AS learner_country   -- text dimension -> 'Unknown'
    , COALESCE(dl.native_language, 'Unknown')           AS native_language   -- text dimension -> 'Unknown'
    , COALESCE(dl.subscription_tier, 'Unknown')         AS subscription_tier -- text dimension -> 'Unknown'
    , CAST(dl.signup_date AS DATE)                      AS signup_date       -- date -> stays NULL (a fake date would break date maths)

    -- -------------------------------------------------------------------------
    -- Course columns (from bronze.raw_courses)
    -- All course_ids match today; the rule still applies in case of
    -- late-arriving courses or bad keys in future batches.
    -- -------------------------------------------------------------------------
    , COALESCE(rc.language, 'Unknown')                  AS course_language   -- text dimension -> 'Unknown'
    , COALESCE(rc.level, 'Unknown')                     AS course_level      -- text dimension -> 'Unknown'
    , COALESCE(rc.course_name, 'Unknown')               AS course_name       -- text dimension -> 'Unknown'
    , CAST(rc.total_lessons AS INT)                     AS course_total_lessons -- number -> stays NULL (0 would cause divide-by-zero)

FROM staging_lesson_attempts s                                               -- PRIVATE: referenced by plain name

-- LEFT JOINs throughout: silver flags problems rather than silently dropping rows.
-- An INNER JOIN would quietly lose attempts with unknown learners/courses.

-- Point-in-time join to the SCD Type 2 learner dimension.
-- Half-open interval [__START_AT, __END_AT): versions never overlap, so each
-- attempt matches at most one version (no duplicated attempts).
-- __END_AT IS NULL = current version, still valid.
LEFT JOIN ${catalog}.silver.dim_learners dl
    ON  s.learner_id = dl.learner_id
    AND s.attempted_at >= dl.__START_AT
    AND (s.attempted_at < dl.__END_AT OR dl.__END_AT IS NULL)
LEFT JOIN ${catalog}.bronze.raw_courses rc
    ON s.course_id = rc.course_id
;