with snapshot as (
    select max(activity_date) as snapshot_date
    from {{ ref('stg_daily_activity') }}
), windowed as (
    select d.*
    from {{ ref('stg_daily_activity') }} d
    cross join snapshot s
    where d.activity_date between s.snapshot_date - 29 and s.snapshot_date
), coverage as (
    select count(distinct activity_date) as observed_days from windowed
), totals as (
    select
        customer_id,
        sum(usage_minutes) as minutes,
        sum(data_gb) as data_gb,
        sum(support_call) as support_calls,
        sum(late_payment) as late_payments
    from windowed
    group by customer_id
), last_activity as (
    -- Recency uses all historical activity, including dates before the window.
    select customer_id, max(activity_date) as last_activity_date
    from {{ ref('stg_daily_activity') }}
    group by customer_id
)
select
    c.customer_id,
    s.snapshot_date,
    c.region,
    c.plan_type,
    c.contract_type,
    c.age,
    c.tenure_months,
    c.monthly_fee,
    c.autopay,
    coalesce(t.minutes / nullif(v.observed_days, 0), 0.0)::double precision
        as avg_daily_minutes,
    coalesce(t.data_gb / nullif(v.observed_days, 0), 0.0)::double precision
        as avg_daily_data_gb,
    coalesce(t.support_calls, 0)::bigint as support_calls_30d,
    coalesce(t.late_payments, 0)::bigint as late_payments_30d,
    coalesce(s.snapshot_date - a.last_activity_date, 30)::integer
        as days_since_last_activity,
    c.churned
from {{ ref('stg_customers') }} c
cross join snapshot s
cross join coverage v
left join totals t on c.customer_id = t.customer_id
left join last_activity a on c.customer_id = a.customer_id
