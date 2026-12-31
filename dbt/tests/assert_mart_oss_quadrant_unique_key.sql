-- Composite uniqueness check for mart_oss_quadrant (target_date, repo_name) (Issue #59)
select
    target_date,
    repo_name,
    count(*) as row_count
from {{ ref('mart_oss_quadrant') }}
where {{ incremental_window('target_date') }}
group by target_date, repo_name
having count(*) > 1
