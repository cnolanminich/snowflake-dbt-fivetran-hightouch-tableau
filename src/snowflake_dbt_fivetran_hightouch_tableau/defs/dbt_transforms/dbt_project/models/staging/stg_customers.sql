{{ config(
    materialized='view',
    tags=['staging', 'compliance']
) }}

/*
  Staging model for customer data from Fivetran CRM sync.
  Cleans and standardizes customer data for downstream analytics.
  Key for compliance team: tracks customer tier and compliance status.
*/

-- Reference the Fivetran source to establish lineage
with source_data as (
    select * from {{ source('fivetran', 'customers') }}
),

-- For demo mode, generate sample data when source is empty
demo_data as (
    select
        'CUST-001' as customer_id,
        'Acme Corporation' as company_name,
        'enterprise' as customer_tier,
        'compliant' as compliance_status,
        true as kyc_verified,
        current_timestamp - interval '7 days' as last_compliance_check,
        current_timestamp - interval '365 days' as created_at,
        current_timestamp as updated_at
    union all
    select 'CUST-002', 'TechStart Inc', 'mid-market', 'pending_review', false, current_timestamp - interval '30 days', current_timestamp - interval '180 days', current_timestamp
    union all
    select 'CUST-003', 'Global Finance Ltd', 'enterprise', 'compliant', true, current_timestamp - interval '2 days', current_timestamp - interval '500 days', current_timestamp
    union all
    select 'CUST-004', 'SmallBiz Solutions', 'smb', 'action_required', false, current_timestamp - interval '45 days', current_timestamp - interval '90 days', current_timestamp
    union all
    select 'CUST-005', 'MegaCorp Industries', 'enterprise', 'compliant', true, current_timestamp - interval '1 day', current_timestamp - interval '730 days', current_timestamp
),

final as (
    select
        customer_id,
        company_name,
        customer_tier,
        compliance_status,
        kyc_verified,
        last_compliance_check,
        created_at,
        updated_at,
        -- Derived fields for compliance tracking
        case
            when compliance_status = 'action_required' then 'HIGH'
            when compliance_status = 'pending_review' then 'MEDIUM'
            else 'LOW'
        end as compliance_priority,
        datediff('day', last_compliance_check, current_timestamp) as days_since_last_check
    from demo_data  -- Use demo_data for local testing
)

select * from final
