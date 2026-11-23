with anchor as (
    select max(activity_date) as snapshot_date from {{ source('raw', 'daily_activity') }}
), activity as (
    select d.* from {{ source('raw', 'daily_activity') }} d cross join anchor a
    where d.activity_date between a.snapshot_date - 29 and a.snapshot_date
), raw_totals as (
    select count(distinct activity_date) as days,
        coalesce(sum(usage_minutes), 0) as minutes,
        coalesce(sum(data_gb), 0) as data_gb,
        coalesce(sum(support_call), 0) as support,
        coalesce(sum(late_payment), 0) as late
    from activity
), gold_totals as (
    select count(*) as customers,
        coalesce(sum(avg_daily_minutes), 0) as minutes,
        coalesce(sum(avg_daily_data_gb), 0) as data_gb,
        coalesce(sum(support_calls_30d), 0) as support,
        coalesce(sum(late_payments_30d), 0) as late
    from {{ ref('customer_churn_features') }}
)
select 1 as reconciliation_failure from raw_totals r cross join gold_totals g
where g.customers <> (select count(*) from {{ source('raw', 'customers') }})
    or abs(g.minutes * r.days - r.minutes) > greatest(1e-7, abs(r.minutes)*1e-10)
    or abs(g.data_gb * r.days - r.data_gb) > greatest(1e-7, abs(r.data_gb)*1e-10)
    or g.support <> r.support or g.late <> r.late
