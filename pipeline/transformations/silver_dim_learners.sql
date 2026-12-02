-- No casting step: AUTO CDC copies columns as-is from bronze, and CSV inference typed them
-- correctly (learner_id INT, signup_date DATE, updated_at TIMESTAMP), checked with DESCRIBE.
-- If the source format changes, add a PRIVATE staging table that casts, like staging_lesson_attempts.

CREATE OR REFRESH STREAMING TABLE ${catalog}.silver.dim_learners
COMMENT 'Learner dimension, SCD Type 2: one row per version, current row has __END_AT IS NULL';

-- Declarative CDC: engine handles ordering, versioning, deletes
CREATE FLOW dim_learners_cdc AS AUTO CDC INTO ${catalog}.silver.dim_learners
FROM STREAM(${catalog}.bronze.raw_learner_updates)
KEYS (learner_id)                                   -- business key: matches each event to a learner
APPLY AS DELETE WHEN operation = 'DELETE'           -- closes the current version (__END_AT set); history is kept
SEQUENCE BY updated_at                              -- orders events into the version timeline, regardless of arrival order
                                                    -- no IGNORE NULL UPDATES: feed sends full rows, so NULL is a real value
COLUMNS learner_id, first_name, last_name, country, native_language, signup_date, subscription_tier, updated_at  -- which columns end up in the table (explicit, no SELECT *)
STORED AS SCD TYPE 2                                -- adds __START_AT / __END_AT
TRACK HISTORY ON first_name, last_name, country, native_language, signup_date, subscription_tier  -- which columns create a new version when they change: all learner attributes; excludes learner_id (the key) and updated_at (the SEQUENCE BY column, changes on every event)
;