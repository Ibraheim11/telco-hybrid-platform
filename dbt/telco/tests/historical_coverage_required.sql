-- No historical date means no defensible snapshot; fail rather than use today.
select 1 as missing_historical_coverage
where not exists (select 1 from {{ ref('stg_daily_activity') }})
