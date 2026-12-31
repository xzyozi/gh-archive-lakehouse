-- Range check ensuring CHAOSS percentiles stay within [0.0, 1.0] (BD-001 / Issue #59)
select
    target_date,
    repo_name,
    attention_velocity,
    engagement_depth
from {{ ref('mart_oss_quadrant') }}
where {{ incremental_window('target_date') }}
  and (
      attention_velocity < 0.0
      or attention_velocity > 1.0
      or engagement_depth < 0.0
      or engagement_depth > 1.0
  )
