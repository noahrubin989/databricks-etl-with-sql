CREATE OR REFRESH STREAMING TABLE ${catalog}.bronze.raw_learner_updates (
    -- DROP: AUTO CDC can't process a change without its key (KEYS), its order (SEQUENCE BY)
    -- or a valid delete signal (APPLY AS DELETE WHEN), so these rows are removed before silver
    CONSTRAINT valid_learner_id EXPECT(learner_id IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT valid_updated_at EXPECT(updated_at IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT valid_operation EXPECT(
      operation IN (
        'INSERT',
        'UPDATE',
        'DELETE'
      )
    ) ON VIOLATION DROP ROW,
    CONSTRAINT valid_tier EXPECT(
      subscription_tier IN (
        'free',
        'premium'
      )
    )
  )
  TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.enableRowTracking' = 'true',
    'delta.enableDeletionVectors' = 'true'
  ) AS
SELECT
  learner_id,
  first_name,
  last_name,
  country,
  native_language,
  signup_date,
  subscription_tier,
  operation,
  updated_at,
  _rescued_data
FROM
  STREAM read_files(
    '/Volumes/${catalog}/source/raw_files/learner_updates/',
    format => 'csv',
    header => true
  );

CREATE OR REFRESH STREAMING TABLE ${catalog}.bronze.raw_courses (
    CONSTRAINT valid_course_id EXPECT(course_id IS NOT NULL),
    CONSTRAINT valid_level EXPECT(
      level IN (
        'A1',
        'A2',
        'B1',
        'B2',
        'C1',
        'C2'
      )
    ),
    CONSTRAINT valid_total_lessons EXPECT(total_lessons > 0)
  )
  TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.enableRowTracking' = 'true',
    'delta.enableDeletionVectors' = 'true'
  ) AS
(
  SELECT
    course_id,
    language,
    level,
    course_name,
    total_lessons,
    _rescued_data
  FROM
    STREAM read_files(
      "/Volumes/${catalog}/source/raw_files/courses/",
      format => "csv",
      header => true
    )
);

CREATE OR REFRESH STREAMING TABLE ${catalog}.bronze.raw_lesson_attempts (
    -- fail: a missing ID means the feed is broken, so stop the update
    CONSTRAINT valid_attempt_id EXPECT(attempt_id IS NOT NULL) ON VIOLATION FAIL UPDATE,
    -- drop: can't attribute the attempt to anyone
    CONSTRAINT valid_learner_id EXPECT(learner_id IS NOT NULL) ON VIOLATION DROP ROW,
    CONSTRAINT valid_score EXPECT(
      score BETWEEN
        0
      AND
        100
    ) ON VIOLATION DROP ROW,
    CONSTRAINT valid_attempted_at EXPECT(attempted_at <= current_timestamp()) ON VIOLATION DROP ROW,
    CONSTRAINT valid_minutes EXPECT(minutes_spent >= 0),
    CONSTRAINT valid_device EXPECT(
      device IN (
        'ios',
        'android',
        'web'
      )
    )
  )
  TBLPROPERTIES (
    'delta.enableChangeDataFeed' = 'true',
    'delta.enableRowTracking' = 'true',
    'delta.enableDeletionVectors' = 'true'
  ) AS
(
  SELECT
    attempt_id,
    learner_id,
    course_id,
    lesson_number,
    attempted_at,
    score,
    minutes_spent,
    completed,
    device,
    _rescued_data
  FROM
    STREAM read_files(
      "/Volumes/${catalog}/source/raw_files/lesson_attempts/",
      format => "csv",
      header => true
    )
);