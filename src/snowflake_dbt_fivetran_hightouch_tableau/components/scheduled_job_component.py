"""Scheduled job component for flexible asset scheduling.

This component allows you to create schedules using asset selection syntax
instead of hardcoded asset keys, making schedules maintainable and scalable.
"""

import dagster as dg


class ScheduledJobComponent(dg.Component, dg.Model, dg.Resolvable):
    """Component for scheduling assets using flexible selection syntax.

    Adds a Dagster schedule for a given asset selection string and cron schedule.

    Asset selection examples:
    - "tag:schedule=daily" - All assets tagged with schedule=daily
    - "group:marketing" - All assets in the marketing group
    - "kind:dbt" - All dbt assets
    - "*customers*" - All assets with 'customers' in the key
    """

    job_name: str
    cron_schedule: str
    asset_selection: str
    description: str = ""

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build a scheduled job with flexible asset selection."""

        job = dg.define_asset_job(
            name=self.job_name,
            selection=self.asset_selection,
            description=self.description,
        )

        schedule = dg.ScheduleDefinition(
            job=job,
            cron_schedule=self.cron_schedule,
        )

        return dg.Definitions(
            schedules=[schedule],
            jobs=[job],
        )
