"""
Example 4: dbt Orchestration with Conditional Alerts
─────────────────────────────────────────────────────
Run dbt models, check if results are valid, and notify the team on
success or alert on failure.

Showcases: dbt, condition_node, notify, branching.

A dbt node reads from the warehouse itself, so it is a source: it takes
no upstream input. The run starts at the dbt build.

Run:
    brokoli deploy examples/04_dbt_with_alerts.py --server http://localhost:8080
"""

from brokoli import Pipeline, condition_node, dbt, notify


with Pipeline(
    "dbt-analytics",
    description="Run dbt models and alert team",
    schedule="0 4 * * *",
    tags=["dbt", "analytics"],
) as p:

    models = dbt(
        "Build Models",
        command="build",
        select="staging.events marts.revenue marts.engagement",
        project_dir="/app/dbt",
        target="prod",
    )

    models_ok = condition_node(
        "Models produced rows?",
        expression="row_count > 0",
        input=models,
    )

    success_alert = notify(
        "Slack: Success",
        notify_type="slack",
        webhook_url="https://hooks.slack.com/services/T.../B.../xxx",
        message="dbt build completed: {{rows}} models processed",
        channel="#data-team",
    )

    failure_alert = notify(
        "Slack: Failure",
        notify_type="slack",
        webhook_url="https://hooks.slack.com/services/T.../B.../xxx",
        message="dbt build FAILED — check logs for pipeline {{pipeline}}",
        channel="#data-alerts",
    )

    models_ok.when(success_alert)
    models_ok.otherwise(failure_alert)
