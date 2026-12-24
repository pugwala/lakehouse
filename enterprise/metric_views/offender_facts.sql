-- offender_facts, version 1.0 (2026-12-23): what the numbers in offender_metrics are made from.
-- One row per offender record, with the columns the home lab's gold.fct_offender_record serves. 03b_metric_views runs
-- this with CATALOG.SCHEMA replaced by yours.
--
-- Personal columns (names, aliases, birth dates, conduct notes) are left out, not masked: no number needs them.
-- Restricted columns go through mask_restricted, the function 03_governance made. The mask sits here because Databricks
-- takes no masking policy on a metric view itself, only on what the metric view reads.
CREATE OR REPLACE VIEW CATALOG.SCHEMA.offender_facts
COMMENT 'One row per mock offender record, for offender_metrics. No personal columns; race, religion and STG masked.'
AS SELECT
  offender_number, sid_number,
  unit_code, unit_name, custody_level, threat_level, gender,
  offense_code_std AS offense_code, offense_against, violence_code_std AS violence_code,
  sentence_date, projected_release_date, age_at_sentencing,
  disciplinary_points, restitution_owed, escape_risk, protective_custody, dampener_required,
  CATALOG.SCHEMA.mask_restricted(race_code) AS race_code,
  CATALOG.SCHEMA.mask_restricted(race_omb) AS race_omb,
  CATALOG.SCHEMA.mask_restricted(religion_group) AS religion_group,
  CATALOG.SCHEMA.mask_restricted(religion_family) AS religion_family,
  CATALOG.SCHEMA.mask_restricted(stg_group) AS stg_group,
  CATALOG.SCHEMA.mask_restricted(stg_status) AS stg_status,
  has_exception
FROM (
  -- Flagged, never dropped, by the rules the pipeline warns on: a coded value no crosswalk knows, a value that didn't
  -- convert to its type, a doubtful birth date, or an offense code and a violence code that disagree
  SELECT *,
    (race IS NOT NULL AND race_code IS NULL)
    OR (religion IS NOT NULL AND religion_group IS NULL)
    OR (stg_affiliation IS NOT NULL AND stg_group IS NULL)
    OR (offense_code IS NOT NULL AND offense_code_std IS NULL)
    OR (violence_code IS NOT NULL AND violence_code_std IS NULL)
    OR (unit_location IS NOT NULL AND unit_name IS NULL)
    OR (as_written.disciplinary_points IS NOT NULL AND disciplinary_points IS NULL)
    OR (as_written.restitution_owed IS NOT NULL AND restitution_owed IS NULL)
    OR (as_written.intake_time IS NOT NULL AND intake_time IS NULL)
    OR (as_written.escape_risk IS NOT NULL AND escape_risk IS NULL)
    OR (as_written.protective_custody IS NOT NULL AND protective_custody IS NULL)
    OR (as_written.dampener_required IS NOT NULL AND dampener_required IS NULL)
    OR dob_flag IS NOT NULL
    OR coalesce((violence_code_std IN ('V2', 'V3')) <> (offense_against = 'Person'), false) AS has_exception
  FROM CATALOG.SCHEMA.silver_offenders)
