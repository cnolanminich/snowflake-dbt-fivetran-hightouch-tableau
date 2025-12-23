"""Custom Hightouch component for reverse ETL to HubSpot.

This component syncs customer compliance data from Snowflake to HubSpot via Hightouch.
Demo mode simulates the Hightouch sync without requiring API credentials.

The component depends on the hubspot_customer_sync dbt model to ensure
proper lineage and orchestration.
"""

from dataclasses import dataclass, field
import dagster as dg


@dataclass
class HightouchSyncComponent(dg.Component, dg.Resolvable):
    """Hightouch reverse ETL component with demo mode support.

    Syncs customer compliance data to HubSpot for sales and success teams.
    In demo mode, simulates the Hightouch API calls without external connections.
    """

    demo_mode: bool = False
    api_key: str = ""
    api_secret: str = ""
    workspace_id: str = ""
    sync_ids: list[str] = field(default_factory=list)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build Hightouch sync definitions."""
        return self._build_demo_defs(context) if self.demo_mode else self._build_real_defs(context)

    def _build_real_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build real Hightouch integration (would call Hightouch API)."""
        # In production, this would use the Hightouch API
        # For now, we use the same structure as demo mode but would add API calls
        return self._build_demo_defs(context)

    def _build_demo_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build demo mode definitions with mocked Hightouch syncs."""

        @dg.asset(
            key=dg.AssetKey(["hightouch", "hubspot_customer_sync"]),
            description="""
            Hightouch sync that pushes customer compliance data to HubSpot.

            Syncs the following fields to HubSpot contact records:
            - Compliance status and risk level
            - KYC verification status
            - Customer tier and order value
            - Compliance review SLA status
            - Risk indicators for workflow triggers

            This enables sales and success teams to see compliance information
            directly in HubSpot without switching tools.
            """,
            deps=[dg.AssetKey(["marts", "hubspot_customer_sync"])],
            kinds={"hightouch", "hubspot"},
            metadata={
                "destination": "HubSpot",
                "sync_type": "upsert",
                "sync_frequency": "15 minutes",
                "model": "hubspot_customer_sync",
            },
            group_name="reverse_etl",
            owners=["team:data-engineering", "team:sales-ops"],
            tags={"domain": "crm", "tier": "gold"},
        )
        def hightouch_hubspot_customer_sync(context: dg.AssetExecutionContext):
            """Sync customer compliance data to HubSpot via Hightouch."""
            context.log.info("Demo mode: Simulating Hightouch sync to HubSpot")

            # Simulate sync metrics
            sync_result = {
                "sync_id": "sync_compliance_to_hubspot",
                "destination": "HubSpot",
                "model": "hubspot_customer_sync",
                "records_processed": 5,
                "records_added": 1,
                "records_updated": 3,
                "records_failed": 0,
                "sync_duration_seconds": 12,
                "fields_synced": [
                    "compliance_status",
                    "risk_level",
                    "kyc_verified",
                    "customer_tier",
                    "hubspot_risk_score",
                    "compliance_overdue",
                    "has_escalations",
                ],
            }

            context.log.info(f"Synced {sync_result['records_processed']} records to HubSpot")
            context.log.info(f"  - Added: {sync_result['records_added']}")
            context.log.info(f"  - Updated: {sync_result['records_updated']}")
            context.log.info(f"  - Failed: {sync_result['records_failed']}")

            return dg.MaterializeResult(
                metadata={
                    "records_processed": sync_result["records_processed"],
                    "records_added": sync_result["records_added"],
                    "records_updated": sync_result["records_updated"],
                    "sync_duration_seconds": sync_result["sync_duration_seconds"],
                    "demo_mode": True,
                }
            )

        @dg.asset(
            key=dg.AssetKey(["hightouch", "hubspot_compliance_alerts"]),
            description="""
            Hightouch sync for compliance alert triggers in HubSpot.

            Creates HubSpot workflow triggers for:
            - Customers with overdue compliance reviews
            - Escalated compliance events requiring attention
            - High-risk customers needing priority follow-up

            Sales and success teams receive automated alerts in HubSpot
            to take action on compliance-related issues.
            """,
            deps=[dg.AssetKey(["marts", "hubspot_customer_sync"])],
            kinds={"hightouch", "hubspot"},
            metadata={
                "destination": "HubSpot Workflows",
                "sync_type": "append",
                "sync_frequency": "15 minutes",
                "triggers": ["compliance_overdue", "has_escalations", "high_risk"],
            },
            group_name="reverse_etl",
            owners=["team:data-engineering", "team:compliance"],
            tags={"domain": "compliance", "tier": "gold", "alerts": "true"},
        )
        def hightouch_hubspot_compliance_alerts(context: dg.AssetExecutionContext):
            """Sync compliance alerts to HubSpot workflows via Hightouch."""
            context.log.info("Demo mode: Simulating Hightouch compliance alerts sync")

            # Simulate alert metrics
            alert_result = {
                "sync_id": "sync_compliance_alerts",
                "destination": "HubSpot Workflows",
                "alerts_triggered": 2,
                "alert_types": {
                    "overdue_review": 1,
                    "escalated_event": 1,
                    "high_risk": 0,
                },
                "workflow_triggers_created": 2,
            }

            context.log.info(f"Triggered {alert_result['alerts_triggered']} compliance alerts")

            return dg.MaterializeResult(
                metadata={
                    "alerts_triggered": alert_result["alerts_triggered"],
                    "overdue_review_alerts": alert_result["alert_types"]["overdue_review"],
                    "escalated_event_alerts": alert_result["alert_types"]["escalated_event"],
                    "demo_mode": True,
                }
            )

        return dg.Definitions(
            assets=[hightouch_hubspot_customer_sync, hightouch_hubspot_compliance_alerts]
        )
