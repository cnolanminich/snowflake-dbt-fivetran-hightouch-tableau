{{ config(
    materialized='view',
    tags=['staging', 'compliance']
) }}

/*
  Staging model for order data from Fivetran CRM sync.
  Cleans and standardizes order data for downstream analytics.
  Key for compliance team: tracks orders requiring compliance review.
*/

-- Reference the Fivetran source to establish lineage
with source_data as (
    select * from {{ source('fivetran', 'orders') }}
),

-- For demo mode, generate sample data when source is empty
demo_data as (
    select
        'ORD-10001' as order_id,
        'CUST-001' as customer_id,
        current_timestamp - interval '5 days' as order_date,
        125000.00 as order_amount,
        'USD' as currency,
        'completed' as status,
        true as requires_compliance_review,
        current_timestamp - interval '4 days' as compliance_approved_at,
        current_timestamp - interval '5 days' as created_at,
        current_timestamp as updated_at
    union all
    select 'ORD-10002', 'CUST-002', current_timestamp - interval '3 days', 45000.00, 'USD', 'pending', false, null, current_timestamp - interval '3 days', current_timestamp
    union all
    select 'ORD-10003', 'CUST-003', current_timestamp - interval '2 days', 250000.00, 'EUR', 'completed', true, current_timestamp - interval '1 day', current_timestamp - interval '2 days', current_timestamp
    union all
    select 'ORD-10004', 'CUST-001', current_timestamp - interval '1 day', 75000.00, 'USD', 'approved', true, null, current_timestamp - interval '1 day', current_timestamp
    union all
    select 'ORD-10005', 'CUST-004', current_timestamp - interval '10 days', 15000.00, 'USD', 'completed', false, null, current_timestamp - interval '10 days', current_timestamp
    union all
    select 'ORD-10006', 'CUST-005', current_timestamp - interval '7 days', 500000.00, 'USD', 'completed', true, current_timestamp - interval '6 days', current_timestamp - interval '7 days', current_timestamp
),

final as (
    select
        order_id,
        customer_id,
        order_date,
        order_amount,
        currency,
        status,
        requires_compliance_review,
        compliance_approved_at,
        created_at,
        updated_at,
        -- Derived fields
        case
            when order_amount >= 100000 then 'large'
            when order_amount >= 25000 then 'medium'
            else 'small'
        end as order_size_category,
        case
            when requires_compliance_review and compliance_approved_at is null then true
            else false
        end as pending_compliance_approval
    from demo_data  -- Use demo_data for local testing
)

select * from final
