-- Migration: add forecasted_conversion_rate to app.segment_position
-- Branch: nimbus-dev (off production)
-- Author: Claude Code (AI agent) / Aravinth Kalaiselvan
-- Co-authored-by: Aravinth Kalaiselvan <aravinth.kalaiselvan@databricks.com>
--
-- Purpose: expose the projected conversion rate after shipping the
-- recommended feature action so the Growth Desk what-if panel can
-- display "conversion_rate → forecasted_conversion_rate" for each
-- sliding cohort without a second model call.

ALTER TABLE app.segment_position
  ADD COLUMN IF NOT EXISTS forecasted_conversion_rate DOUBLE PRECISION;

COMMENT ON COLUMN app.segment_position.forecasted_conversion_rate
  IS 'Projected conversion rate after shipping the recommended feature action (for what-if display).';

-- Validation query (run after applying migration):
-- SELECT segment_id, conversion_rate, forecasted_conversion_rate
-- FROM app.segment_position WHERE forecasted_conversion_rate IS NOT NULL LIMIT 5;
