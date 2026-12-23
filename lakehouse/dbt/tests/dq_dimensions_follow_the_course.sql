-- Every value course 1 flagged is scored under the dimension the course's handout puts it in ("Seven dimensions of
-- data quality"): conformity asks "is it in the right shape?", validity asks "is it an allowed value?". The fixes
-- differ (a standardization rule, or the data owner), so a value counted under the wrong one goes to the wrong desk.
--   validity    a code that isn't in the reference data (V4, IN TRANSIT), a time that can't exist (25:10), a birth
--               date that can't be right
--   conformity  a value that couldn't be read as its type (TBD, noon, $1,2O0.00)
-- Returns a row per dimension whose failures don't add up to the flagged values it should hold.
with flagged as (
    select case when rule in ('domain_unmapped', 'dob_check') then 'validity'
                when rule = 'conversion_failed' and column_name = 'intake_time'
                     and regexp_full_match(trim(value_as_written), '\d{1,2}:\d{2}') then 'validity'
                when rule = 'conversion_failed' then 'conformity' end as dimension
    from {{ source('silver', 'hero_offenders_exceptions') }}
),

expected as (
    select dimension, count(*) as flagged from flagged where dimension is not null group by dimension
),

scored as (
    select dimension, sum(failed) as failed
    from {{ ref('dq_scorecard') }}
    where rule <> 'parses as a date'   -- unreadable dates aren't in the exceptions table
    group by dimension
)

select e.dimension, e.flagged, s.failed
from expected e
left join scored s using (dimension)
where s.failed is distinct from e.flagged
