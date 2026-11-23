select customer_id, activity_date
from {{ ref('stg_daily_activity') }}
group by customer_id, activity_date
having count(*) <> 1
