{{ config(
    materialized='table',
    tags=['marts', 'reverse_etl', 'hubspot']
) }}

/*
  HubSpot Customer Sync mart model.
  Prepares customer data for reverse ETL to HubSpot via Hightouch.
  Enables sales and success teams to see compliance status directly in HubSpot.

  This model is consumed by Hightouch to sync:
  - Customer compliance status
  - Risk level indicators
  - Order value for prioritization
  - Last review dates for follow-up
*/

with compliance_dashboard as (
    select * from {{ ref('compliance_dashboard') }}
),

final as (
    select
        -- HubSpot contact identifiers
        customer_id as external_id,
        company_name,

        -- Compliance fields for HubSpot custom properties
        compliance_status,
        overall_risk_level as risk_level,
        kyc_verified,

        -- Business context for sales/success teams
        customer_tier,
        total_orders,
        total_order_value,

        -- Compliance timeline for follow-up automation
        days_since_last_check,
        review_sla_status,
        latest_event_type as last_compliance_check_type,
        latest_event_status as last_compliance_check_result,

        -- Risk indicators for HubSpot workflows
        case
            when overall_risk_level = 'CRITICAL' then 100
            when overall_risk_level = 'HIGH' then 75
            when overall_risk_level = 'MEDIUM' then 50
            else 25
        end as hubspot_risk_score,

        -- Flags for HubSpot workflow triggers
        case when review_sla_status = 'OVERDUE' then true else false end as compliance_overdue,
        case when pending_compliance_orders > 0 then true else false end as has_pending_orders,
        case when escalated_compliance_events > 0 then true else false end as has_escalations,

        -- Sync metadata
        refreshed_at as dagster_last_sync

    from compliance_dashboard
)

select * from final
