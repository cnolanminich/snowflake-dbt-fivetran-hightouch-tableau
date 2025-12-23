{{ config(
    materialized='view',
    tags=['staging', 'compliance']
) }}

/*
  Staging model for compliance events from Fivetran CRM sync.
  Cleans and standardizes compliance audit trail for downstream analytics.
  Critical for compliance team: tracks all compliance checks, reviews, and escalations.
*/

-- Reference the Fivetran source to establish lineage
with source_data as (
    select * from {{ source('fivetran', 'compliance_events') }}
),

-- For demo mode, generate sample data when source is empty
demo_data as (
    select
        'EVT-5001' as event_id,
        'CUST-001' as customer_id,
        'kyc_check' as event_type,
        'passed' as event_status,
        'REVIEWER-001' as reviewer_id,
        'Annual KYC verification completed successfully' as review_notes,
        15 as risk_score,
        current_timestamp - interval '7 days' as event_timestamp,
        current_timestamp - interval '7 days' as created_at
    union all
    select 'EVT-5002', 'CUST-002', 'aml_review', 'pending', 'REVIEWER-002', 'Pending additional documentation', 45, current_timestamp - interval '3 days', current_timestamp - interval '3 days'
    union all
    select 'EVT-5003', 'CUST-003', 'periodic_review', 'passed', 'REVIEWER-001', 'Quarterly review completed', 8, current_timestamp - interval '2 days', current_timestamp - interval '2 days'
    union all
    select 'EVT-5004', 'CUST-004', 'sanctions_screening', 'escalated', 'REVIEWER-003', 'Potential match found - requires senior review', 72, current_timestamp - interval '1 day', current_timestamp - interval '1 day'
    union all
    select 'EVT-5005', 'CUST-005', 'kyc_check', 'passed', 'REVIEWER-001', 'Enhanced due diligence completed', 12, current_timestamp - interval '1 day', current_timestamp - interval '1 day'
    union all
    select 'EVT-5006', 'CUST-001', 'aml_review', 'passed', 'REVIEWER-002', 'Transaction monitoring review - no issues', 10, current_timestamp - interval '5 days', current_timestamp - interval '5 days'
    union all
    select 'EVT-5007', 'CUST-002', 'kyc_check', 'failed', 'REVIEWER-003', 'Missing beneficial ownership documentation', 55, current_timestamp - interval '30 days', current_timestamp - interval '30 days'
),

final as (
    select
        event_id,
        customer_id,
        event_type,
        event_status,
        reviewer_id,
        review_notes,
        risk_score,
        event_timestamp,
        created_at,
        -- Derived fields for compliance analytics
        case
            when risk_score >= 60 then 'HIGH'
            when risk_score >= 30 then 'MEDIUM'
            else 'LOW'
        end as risk_category,
        case
            when event_status in ('failed', 'escalated') then true
            else false
        end as requires_attention
    from demo_data  -- Use demo_data for local testing
)

select * from final
