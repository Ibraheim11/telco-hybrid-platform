with expected(column_name, data_type) as (
    values
        ('customer_id', 'bigint'),
        ('snapshot_date', 'date'),
        ('region', 'text'),
        ('plan_type', 'text'),
        ('contract_type', 'text'),
        ('age', 'smallint'),
        ('tenure_months', 'integer'),
        ('monthly_fee', 'numeric'),
        ('autopay', 'smallint'),
        ('avg_daily_minutes', 'double precision'),
        ('avg_daily_data_gb', 'double precision'),
        ('support_calls_30d', 'bigint'),
        ('late_payments_30d', 'bigint'),
        ('days_since_last_activity', 'integer'),
        ('churned', 'smallint')
), actual as (
    select column_name, data_type
    from information_schema.columns
    where table_schema = '{{ ref('customer_churn_features').schema }}'
      and table_name = '{{ ref('customer_churn_features').identifier }}'
)
select coalesce(e.column_name, a.column_name) as invalid_column
from expected e full join actual a using (column_name)
where e.data_type is distinct from a.data_type
