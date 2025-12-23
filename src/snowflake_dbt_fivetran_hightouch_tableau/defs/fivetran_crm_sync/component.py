"""Custom Fivetran component with demo mode for CRM data syncing.

This component syncs CRM data (customers, orders, compliance_events) from source
systems to Snowflake via Fivetran. Demo mode generates realistic compliance-focused
data locally without requiring Fivetran API credentials.

Asset keys are designed as flat 2-level format ["fivetran", "table_name"] so that
dbt can use source('fivetran', 'table_name') for easy consumption.
"""

import dagster as dg
from dagster_fivetran import FivetranAccountComponent


class FivetranCrmSyncComponent(FivetranAccountComponent, dg.Model):
    """Fivetran CRM sync component with demo mode support.

    Syncs customers, orders, and compliance_events tables from CRM sources
    to Snowflake. In demo mode, generates realistic compliance-focused sample data.
    """

    demo_mode: bool = False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build definitions, using demo mode if enabled."""
        if self.demo_mode:
            return self._build_demo_defs(context)
        return super().build_defs(context)

    def _build_demo_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build demo mode definitions with mocked CRM sync assets."""

        @dg.asset(
            key=dg.AssetKey(["fivetran", "customers"]),
            description="Customer master data synced from CRM via Fivetran. Contains customer profile, tier, and compliance status.",
            kinds={"fivetran", "snowflake"},
            metadata={
                "source_system": "Salesforce CRM",
                "sync_frequency": "15 minutes",
                "destination": "Snowflake RAW.FIVETRAN.CUSTOMERS",
            },
            group_name="fivetran_crm",
            owners=["team:data-engineering"],
            tags={"domain": "crm", "tier": "bronze"},
        )
        def fivetran_customers(context: dg.AssetExecutionContext):
            """Sync customer data from CRM to Snowflake."""
            context.log.info("Demo mode: Simulating Fivetran sync for customers table")

            # Simulate realistic compliance-focused customer data
            demo_data = {
                "records_synced": 15420,
                "sync_duration_seconds": 45,
                "schema": {
                    "customer_id": "VARCHAR",
                    "company_name": "VARCHAR",
                    "customer_tier": "VARCHAR",  # enterprise, mid-market, smb
                    "compliance_status": "VARCHAR",  # compliant, pending_review, action_required
                    "kyc_verified": "BOOLEAN",
                    "last_compliance_check": "TIMESTAMP",
                    "created_at": "TIMESTAMP",
                    "updated_at": "TIMESTAMP",
                },
                "sample_records": [
                    {"customer_id": "CUST-001", "company_name": "Acme Corp", "customer_tier": "enterprise", "compliance_status": "compliant"},
                    {"customer_id": "CUST-002", "company_name": "TechStart Inc", "customer_tier": "mid-market", "compliance_status": "pending_review"},
                    {"customer_id": "CUST-003", "company_name": "Global Finance Ltd", "customer_tier": "enterprise", "compliance_status": "compliant"},
                ],
            }

            context.log.info(f"Synced {demo_data['records_synced']} customer records")
            return dg.MaterializeResult(
                metadata={
                    "records_synced": demo_data["records_synced"],
                    "sync_duration_seconds": demo_data["sync_duration_seconds"],
                    "demo_mode": True,
                }
            )

        @dg.asset(
            key=dg.AssetKey(["fivetran", "orders"]),
            description="Order transaction data synced from CRM via Fivetran. Contains order details, amounts, and processing status.",
            kinds={"fivetran", "snowflake"},
            metadata={
                "source_system": "Salesforce CRM",
                "sync_frequency": "15 minutes",
                "destination": "Snowflake RAW.FIVETRAN.ORDERS",
            },
            group_name="fivetran_crm",
            owners=["team:data-engineering"],
            tags={"domain": "crm", "tier": "bronze"},
        )
        def fivetran_orders(context: dg.AssetExecutionContext):
            """Sync order data from CRM to Snowflake."""
            context.log.info("Demo mode: Simulating Fivetran sync for orders table")

            demo_data = {
                "records_synced": 48750,
                "sync_duration_seconds": 78,
                "schema": {
                    "order_id": "VARCHAR",
                    "customer_id": "VARCHAR",
                    "order_date": "TIMESTAMP",
                    "order_amount": "DECIMAL(18,2)",
                    "currency": "VARCHAR",
                    "status": "VARCHAR",  # pending, approved, completed, cancelled
                    "requires_compliance_review": "BOOLEAN",
                    "compliance_approved_at": "TIMESTAMP",
                    "created_at": "TIMESTAMP",
                    "updated_at": "TIMESTAMP",
                },
                "sample_records": [
                    {"order_id": "ORD-10001", "customer_id": "CUST-001", "order_amount": 125000.00, "status": "completed", "requires_compliance_review": True},
                    {"order_id": "ORD-10002", "customer_id": "CUST-002", "order_amount": 45000.00, "status": "pending", "requires_compliance_review": False},
                ],
            }

            context.log.info(f"Synced {demo_data['records_synced']} order records")
            return dg.MaterializeResult(
                metadata={
                    "records_synced": demo_data["records_synced"],
                    "sync_duration_seconds": demo_data["sync_duration_seconds"],
                    "demo_mode": True,
                }
            )

        @dg.asset(
            key=dg.AssetKey(["fivetran", "compliance_events"]),
            description="Compliance audit trail synced from CRM via Fivetran. Contains compliance checks, reviews, and status changes.",
            kinds={"fivetran", "snowflake"},
            metadata={
                "source_system": "Salesforce CRM",
                "sync_frequency": "15 minutes",
                "destination": "Snowflake RAW.FIVETRAN.COMPLIANCE_EVENTS",
            },
            group_name="fivetran_crm",
            owners=["team:compliance"],
            tags={"domain": "compliance", "tier": "bronze", "sensitive": "true"},
        )
        def fivetran_compliance_events(context: dg.AssetExecutionContext):
            """Sync compliance event data from CRM to Snowflake."""
            context.log.info("Demo mode: Simulating Fivetran sync for compliance_events table")

            demo_data = {
                "records_synced": 8934,
                "sync_duration_seconds": 23,
                "schema": {
                    "event_id": "VARCHAR",
                    "customer_id": "VARCHAR",
                    "event_type": "VARCHAR",  # kyc_check, aml_review, sanctions_screening, periodic_review
                    "event_status": "VARCHAR",  # passed, failed, pending, escalated
                    "reviewer_id": "VARCHAR",
                    "review_notes": "VARCHAR",
                    "risk_score": "INTEGER",
                    "event_timestamp": "TIMESTAMP",
                    "created_at": "TIMESTAMP",
                },
                "sample_records": [
                    {"event_id": "EVT-5001", "customer_id": "CUST-001", "event_type": "kyc_check", "event_status": "passed", "risk_score": 15},
                    {"event_id": "EVT-5002", "customer_id": "CUST-002", "event_type": "aml_review", "event_status": "pending", "risk_score": 45},
                    {"event_id": "EVT-5003", "customer_id": "CUST-003", "event_type": "periodic_review", "event_status": "passed", "risk_score": 8},
                ],
            }

            context.log.info(f"Synced {demo_data['records_synced']} compliance event records")
            return dg.MaterializeResult(
                metadata={
                    "records_synced": demo_data["records_synced"],
                    "sync_duration_seconds": demo_data["sync_duration_seconds"],
                    "demo_mode": True,
                }
            )

        return dg.Definitions(
            assets=[fivetran_customers, fivetran_orders, fivetran_compliance_events]
        )
