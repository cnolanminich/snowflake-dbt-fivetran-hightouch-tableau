"""Custom Tableau component for BI dashboard refresh.

This component triggers Tableau extract refreshes after dbt transformations complete.
Demo mode simulates the Tableau API calls without requiring credentials.

The component depends on the compliance_dashboard dbt model to ensure
proper lineage - dashboards are refreshed only after data is updated.
"""

from dataclasses import dataclass, field
import dagster as dg


@dataclass
class TableauRefreshComponent(dg.Component, dg.Resolvable):
    """Tableau dashboard refresh component with demo mode support.

    Refreshes Tableau extracts and workbooks after upstream data updates.
    In demo mode, simulates the Tableau API calls without external connections.
    """

    demo_mode: bool = False
    server_url: str = ""
    site_id: str = ""
    token_name: str = ""
    token_value: str = ""
    workbook_ids: list[str] = field(default_factory=list)

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build Tableau refresh definitions."""
        return self._build_demo_defs(context) if self.demo_mode else self._build_real_defs(context)

    def _build_real_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build real Tableau integration (would call Tableau API)."""
        # In production, this would use the Tableau REST API
        return self._build_demo_defs(context)

    def _build_demo_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build demo mode definitions with mocked Tableau refreshes."""

        @dg.asset(
            key=dg.AssetKey(["tableau", "compliance_dashboard"]),
            description="""
            Tableau Compliance Dashboard workbook refresh.

            This dashboard provides the compliance team with real-time visibility into:
            - Customer compliance status distribution
            - Risk score trends and alerts
            - SLA tracking for compliance reviews
            - Pending compliance actions by priority

            Refreshed every 15 minutes to meet the compliance team's
            near-real-time visibility requirements.
            """,
            deps=[dg.AssetKey(["marts", "compliance_dashboard"])],
            kinds={"tableau"},
            metadata={
                "workbook_name": "Compliance Dashboard",
                "project": "Compliance Analytics",
                "refresh_type": "extract",
                "data_source": "Snowflake",
            },
            group_name="bi_dashboards",
            owners=["team:compliance", "team:data-engineering"],
            tags={"domain": "compliance", "tier": "gold", "visibility": "internal"},
        )
        def tableau_compliance_dashboard(context: dg.AssetExecutionContext):
            """Refresh Tableau Compliance Dashboard extract."""
            context.log.info("Demo mode: Simulating Tableau extract refresh")

            # Simulate refresh metrics
            refresh_result = {
                "workbook_id": "wb_compliance_dashboard",
                "workbook_name": "Compliance Dashboard",
                "refresh_type": "extract",
                "status": "success",
                "rows_refreshed": 5,
                "refresh_duration_seconds": 45,
                "extract_size_mb": 2.5,
                "last_refresh": "2024-01-15T10:30:00Z",
            }

            context.log.info(f"Refreshed workbook: {refresh_result['workbook_name']}")
            context.log.info(f"  - Rows: {refresh_result['rows_refreshed']}")
            context.log.info(f"  - Duration: {refresh_result['refresh_duration_seconds']}s")

            return dg.MaterializeResult(
                metadata={
                    "workbook_name": refresh_result["workbook_name"],
                    "rows_refreshed": refresh_result["rows_refreshed"],
                    "refresh_duration_seconds": refresh_result["refresh_duration_seconds"],
                    "extract_size_mb": refresh_result["extract_size_mb"],
                    "demo_mode": True,
                }
            )

        @dg.asset(
            key=dg.AssetKey(["tableau", "executive_compliance_summary"]),
            description="""
            Tableau Executive Compliance Summary workbook refresh.

            High-level dashboard for leadership showing:
            - Overall compliance health metrics
            - Risk distribution by customer tier
            - Compliance event trends
            - Key performance indicators

            Provides executives with at-a-glance compliance posture.
            """,
            deps=[dg.AssetKey(["marts", "compliance_dashboard"])],
            kinds={"tableau"},
            metadata={
                "workbook_name": "Executive Compliance Summary",
                "project": "Executive Reporting",
                "refresh_type": "extract",
                "data_source": "Snowflake",
            },
            group_name="bi_dashboards",
            owners=["team:data-engineering"],
            tags={"domain": "compliance", "tier": "gold", "visibility": "executive"},
        )
        def tableau_executive_compliance_summary(context: dg.AssetExecutionContext):
            """Refresh Tableau Executive Compliance Summary extract."""
            context.log.info("Demo mode: Simulating Tableau executive dashboard refresh")

            refresh_result = {
                "workbook_id": "wb_exec_compliance",
                "workbook_name": "Executive Compliance Summary",
                "refresh_type": "extract",
                "status": "success",
                "rows_refreshed": 5,
                "refresh_duration_seconds": 30,
                "extract_size_mb": 1.2,
            }

            context.log.info(f"Refreshed workbook: {refresh_result['workbook_name']}")

            return dg.MaterializeResult(
                metadata={
                    "workbook_name": refresh_result["workbook_name"],
                    "rows_refreshed": refresh_result["rows_refreshed"],
                    "refresh_duration_seconds": refresh_result["refresh_duration_seconds"],
                    "demo_mode": True,
                }
            )

        @dg.asset(
            key=dg.AssetKey(["tableau", "customer_risk_analysis"]),
            description="""
            Tableau Customer Risk Analysis workbook refresh.

            Detailed risk analysis dashboard showing:
            - Individual customer risk profiles
            - Compliance event history
            - Order patterns and flags
            - Drill-down capabilities for investigation

            Used by compliance analysts for deep-dive investigations.
            """,
            deps=[dg.AssetKey(["marts", "compliance_dashboard"])],
            kinds={"tableau"},
            metadata={
                "workbook_name": "Customer Risk Analysis",
                "project": "Compliance Analytics",
                "refresh_type": "extract",
                "data_source": "Snowflake",
            },
            group_name="bi_dashboards",
            owners=["team:compliance"],
            tags={"domain": "compliance", "tier": "gold", "visibility": "analysts"},
        )
        def tableau_customer_risk_analysis(context: dg.AssetExecutionContext):
            """Refresh Tableau Customer Risk Analysis extract."""
            context.log.info("Demo mode: Simulating Tableau risk analysis refresh")

            refresh_result = {
                "workbook_id": "wb_risk_analysis",
                "workbook_name": "Customer Risk Analysis",
                "refresh_type": "extract",
                "status": "success",
                "rows_refreshed": 5,
                "refresh_duration_seconds": 55,
                "extract_size_mb": 4.8,
            }

            context.log.info(f"Refreshed workbook: {refresh_result['workbook_name']}")

            return dg.MaterializeResult(
                metadata={
                    "workbook_name": refresh_result["workbook_name"],
                    "rows_refreshed": refresh_result["rows_refreshed"],
                    "refresh_duration_seconds": refresh_result["refresh_duration_seconds"],
                    "demo_mode": True,
                }
            )

        return dg.Definitions(
            assets=[
                tableau_compliance_dashboard,
                tableau_executive_compliance_summary,
                tableau_customer_risk_analysis,
            ]
        )
