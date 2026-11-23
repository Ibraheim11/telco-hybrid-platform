select g.customer_id
from {{ ref('customer_churn_features') }} g
full join {{ source('raw', 'customers') }} c using (customer_id)
where c.customer_id is null or g.customer_id is null
    or row(g.region, g.plan_type, g.contract_type, g.age, g.tenure_months,
           g.monthly_fee, g.autopay, g.churned)
       is distinct from
       row(c.region, c.plan_type, c.contract_type, c.age, c.tenure_months,
           c.monthly_fee, c.autopay, c.churned)
    or g.snapshot_date is distinct from
       (select max(activity_date) from {{ source('raw', 'daily_activity') }})
    or g.days_since_last_activity is distinct from coalesce(
       g.snapshot_date - (select max(d.activity_date)
           from {{ source('raw', 'daily_activity') }} d
           where d.customer_id = g.customer_id), 30)
    or g.avg_daily_minutes < 0 or g.avg_daily_minutes >= 'Infinity'::float8
    or g.avg_daily_data_gb < 0 or g.avg_daily_data_gb >= 'Infinity'::float8
    or g.support_calls_30d < 0 or g.late_payments_30d < 0
    or g.days_since_last_activity < 0
    or g.support_calls_30d is distinct from (
       select coalesce(sum(d.support_call), 0)
       from {{ source('raw', 'daily_activity') }} d
       where d.customer_id = g.customer_id
         and d.activity_date between g.snapshot_date - 29 and g.snapshot_date)
    or g.late_payments_30d is distinct from (
       select coalesce(sum(d.late_payment), 0)
       from {{ source('raw', 'daily_activity') }} d
       where d.customer_id = g.customer_id
         and d.activity_date between g.snapshot_date - 29 and g.snapshot_date)
    or abs(g.avg_daily_minutes - coalesce((
       select sum(d.usage_minutes)
       from {{ source('raw', 'daily_activity') }} d
       where d.customer_id = g.customer_id
         and d.activity_date between g.snapshot_date - 29 and g.snapshot_date
       ) / nullif((select count(distinct activity_date)
           from {{ source('raw', 'daily_activity') }}
           where activity_date between g.snapshot_date - 29 and g.snapshot_date), 0),
       0)) > greatest(1e-9, abs(g.avg_daily_minutes)*1e-10)
    or abs(g.avg_daily_data_gb - coalesce((
       select sum(d.data_gb)
       from {{ source('raw', 'daily_activity') }} d
       where d.customer_id = g.customer_id
         and d.activity_date between g.snapshot_date - 29 and g.snapshot_date
       ) / nullif((select count(distinct activity_date)
           from {{ source('raw', 'daily_activity') }}
           where activity_date between g.snapshot_date - 29 and g.snapshot_date), 0),
       0)) > greatest(1e-9, abs(g.avg_daily_data_gb)*1e-10)
