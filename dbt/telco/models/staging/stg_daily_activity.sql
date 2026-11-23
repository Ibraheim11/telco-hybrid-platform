-- Already aggregated customer-day totals: do not regroup/deduplicate silently.
select
    customer_id, activity_date, usage_minutes, data_gb,
    support_call, late_payment, event_count
from {{ source('raw', 'daily_activity') }}
