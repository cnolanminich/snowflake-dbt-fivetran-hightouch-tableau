{{ config(
    materialized='table',
    tags=['marts', 'compliance', 'tableau']
) }}

/*
  Compliance Dashboard mart model.
  Aggregates customer compliance status for the compliance team's 15-minute refresh requirement.
  This model powers Tableau dashboards showing real-time compliance health.

  Key metrics:
  - Customers by compliance status
  - Days since last compliance check
  - Risk score distribution
  - Pending reviews count
*/

with customers as (
    select * from {{ ref('stg_customers') }}
),

compliance_events as (
    select * from {{ ref('stg_compliance_events') }}
),

orders as (
    select * from {{ ref('stg_orders') }}
),

-- Get latest compliance event per customer
latest_events as (
    select
        customer_id,
        event_type,
        event_status,
        risk_score,
        event_timestamp,
        row_number() over (partition by customer_id order by event_timestamp desc) as rn
    from compliance_events
),

-- Aggregate order metrics per customer
customer_orders as (
    select
        customer_id,
        count(*) as total_orders,
        sum(order_amount) as total_order_value,
        sum(case when pending_compliance_approval then 1 else 0 end) as pending_compliance_orders,
        sum(case when requires_compliance_review then 1 else 0 end) as orders_requiring_review
    from orders
    group by customer_id
),

-- Count compliance events by type and status
event_summary as (
    select
        customer_id,
        count(*) as total_compliance_events,
        sum(case when event_status = 'passed' then 1 else 0 end) as passed_events,
        sum(case when event_status = 'failed' then 1 else 0 end) as failed_events,
        sum(case when event_status = 'pending' then 1 else 0 end) as pending_events,
        sum(case when event_status = 'escalated' then 1 else 0 end) as escalated_events,
        avg(risk_score) as avg_risk_score,
        max(risk_score) as max_risk_score
    from compliance_events
    group by customer_id
),

final as (
    select
        c.customer_id,
        c.company_name,
        c.customer_tier,
        c.compliance_status,
        c.kyc_verified,
        c.last_compliance_check,
        c.compliance_priority,
        c.days_since_last_check,

        -- Latest compliance event
        le.event_type as latest_event_type,
        le.event_status as latest_event_status,
        le.risk_score as latest_risk_score,
        le.event_timestamp as latest_event_timestamp,

        -- Order metrics
        coalesce(co.total_orders, 0) as total_orders,
        coalesce(co.total_order_value, 0) as total_order_value,
        coalesce(co.pending_compliance_orders, 0) as pending_compliance_orders,
        coalesce(co.orders_requiring_review, 0) as orders_requiring_review,

        -- Compliance event summary
        coalesce(es.total_compliance_events, 0) as total_compliance_events,
        coalesce(es.passed_events, 0) as passed_compliance_events,
        coalesce(es.failed_events, 0) as failed_compliance_events,
        coalesce(es.pending_events, 0) as pending_compliance_events,
        coalesce(es.escalated_events, 0) as escalated_compliance_events,
        coalesce(es.avg_risk_score, 0) as avg_risk_score,
        coalesce(es.max_risk_score, 0) as max_risk_score,

        -- Calculated risk flags
        case
            when es.escalated_events > 0 then 'CRITICAL'
            when es.failed_events > 0 or c.compliance_status = 'action_required' then 'HIGH'
            when es.pending_events > 0 or c.compliance_status = 'pending_review' then 'MEDIUM'
            else 'LOW'
        end as overall_risk_level,

        -- SLA tracking for compliance team
        case
            when c.days_since_last_check > 90 then 'OVERDUE'
            when c.days_since_last_check > 60 then 'DUE_SOON'
            else 'CURRENT'
        end as review_sla_status,

        current_timestamp as refreshed_at

    from customers c
    left join latest_events le on c.customer_id = le.customer_id and le.rn = 1
    left join customer_orders co on c.customer_id = co.customer_id
    left join event_summary es on c.customer_id = es.customer_id
)

select * from final
