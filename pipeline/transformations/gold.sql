CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.language_popularity
  REFRESH POLICY AUTO
  AS
SELECT
  course_language,
  course_level,
  SUM(minutes_spent) AS total_minutes,
  AVG(score) AS avg_score,
  COUNT(attempt_id) AS num_attempts
FROM
  ${catalog}.silver.lesson_attempts_enriched
WHERE
  learner_found = TRUE -- exclude attempts with no matching learner (flagged in silver)
GROUP BY
  course_language,
  course_level;

CREATE OR REFRESH MATERIALIZED VIEW ${catalog}.gold.daily_active_learners
  REFRESH POLICY AUTO
  AS
SELECT
  attempt_date,
  COUNT(DISTINCT learner_id) AS active_learners,
  COUNT(attempt_id) AS num_attempts -- context: how busy each day was
FROM
  ${catalog}.silver.lesson_attempts_enriched
WHERE
  learner_found = TRUE -- exclude attempts with no matching learner (consistent with language_popularity)
GROUP BY
  attempt_date;