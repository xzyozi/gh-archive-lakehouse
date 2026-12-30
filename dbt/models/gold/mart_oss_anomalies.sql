{{
    config(
        materialized='incremental',
        unique_key=['target_date', 'repo_name'],
        partition_by={
            "field": "target_date",
            "data_type": "date",
            "granularity": "day"
        },
        cluster_by=["is_bot_generated_prs", "is_suspicious_star_surge"],
        description='Pre-screening anomaly candidates evaluated before CHAOSS population filtering (DS-001 2.6⑤)'
    )
}}

with daily_events as (
    select
        event_date as target_date,
        repo_name,
        event_id,
        event_type
    from {{ ref('fct_github_events') }}
    {% if is_incremental() %}
    where {{ incremental_window('event_date') }}
    {% endif %}
),

daily_aggregates as (
    select
        target_date,
        repo_name,
        count(distinct if(event_type = 'WatchEvent', event_id, null)) as daily_stars,
        count(distinct if(event_type = 'ForkEvent', event_id, null)) as daily_forks,
        count(distinct if(event_type = 'IssuesEvent', event_id, null)) as daily_issues,
        count(distinct if(event_type = 'PullRequestEvent', event_id, null)) as daily_prs
    from daily_events
    group by target_date, repo_name
),

flagged_candidates as (
    select
        a.target_date,
        a.repo_name,
        d.primary_language,
        if(d.repo_created_at is not null, date_diff(a.target_date, date(d.repo_created_at), day), null) as repo_age_days,
        a.daily_stars,
        a.daily_forks,
        a.daily_issues,
        a.daily_prs,
        -- 異常値検知フラグ (DS-001 2.6⑤: 母集団スクリーニング前の全リポジトリで評価)
        (a.daily_stars >= 10 and (a.daily_forks + a.daily_prs) = 0) as is_suspicious_star_surge,
        (a.daily_prs >= 50 and a.daily_stars = 0) as is_bot_generated_prs,
        (d.repo_created_at is not null
            and date_diff(a.target_date, date(d.repo_created_at), day) <= 7
            and a.daily_stars >= 10) as is_newborn_buzz
    from daily_aggregates a
    left join {{ ref('dim_repositories') }} d on a.repo_name = d.repo_name
)

select
    target_date,
    repo_name,
    primary_language,
    repo_age_days,
    daily_stars,
    daily_forks,
    daily_issues,
    daily_prs,
    is_suspicious_star_surge,
    is_bot_generated_prs,
    is_newborn_buzz
from flagged_candidates
where is_suspicious_star_surge
   or is_bot_generated_prs
   or is_newborn_buzz
