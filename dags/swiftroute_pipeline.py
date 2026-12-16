from datetime import datetime, timedelta
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.hooks.athena import AthenaHook
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.utils.trigger_rule import TriggerRule

from reconciliation_check import (
    GOLD_KEYS,
    SILVER_KEYS,
    ReconciliationError,
    check_keys,
    check_revenue,
    key_check_sql,
    revenue_sql,
)

S3_BUCKET = "swiftroute-logistics-de-bucket"
AWS_CONN_ID = "aws_default"  # Airflow connection that holds the AWS credentials
AWS_REGION = "us-east-1"
# Same names as GLUE_SETTINGS in src/swiftroute/config.py (a unit test compares them)
SILVER_DB = "swiftroute_silver"
GOLD_DB = "swiftroute_gold"
ATHENA_OUTPUT_S3 = f"s3://{S3_BUCKET}/athena-results/"

# Passed on every Glue run (run arguments override the job's defaults):
# the swiftroute package zip built by CI, and Iceberg support.
GLUE_RUN_ARGS = {
    "--extra-py-files": f"s3://{S3_BUCKET}/scripts/swiftroute.zip",
    "--datalake-formats": "iceberg",
}

default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "start_date": datetime(2026, 1, 1),
    # Bounded retries for transient cloud/network faults only
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
}


def run_athena_query(sql):
    """Run one query in Athena and return its rows (header removed)."""
    # Same Airflow connection as the Glue tasks, not boto3's own credential lookup
    hook = AthenaHook(aws_conn_id=AWS_CONN_ID, region_name=AWS_REGION)
    query_id = hook.run_query(
        query=sql,
        query_context={"Database": SILVER_DB},
        result_configuration={"OutputLocation": ATHENA_OUTPUT_S3},
    )
    state = hook.poll_query_status(query_id, max_polling_attempts=60, sleep_time=5)
    if state != "SUCCEEDED":
        raise RuntimeError(f"Athena query {query_id} ended as {state}: {hook.get_state_change_reason(query_id)}")
    rows = hook.get_query_results(query_id)["ResultSet"]["Rows"]
    return [[cell.get("VarCharValue") for cell in row["Data"]] for row in rows[1:]]


def verify_silver_quality_gate(**context):
    """Before Gold: every Silver table has rows and one row per key."""
    rows = run_athena_query(key_check_sql(SILVER_DB, SILVER_KEYS))
    try:
        print(f"[PASS] Silver rows per table: {check_keys(rows, SILVER_KEYS)}")
    except ReconciliationError as error:
        # Bad data stays bad on a retry, so fail now and block Gold
        raise AirflowFailException(f"[SILVER GATE FAILED] {error}")


def verify_gold_reconciliation(**context):
    """After Gold: one row per key in every mart, and revenue equal to Silver."""
    rows = run_athena_query(key_check_sql(GOLD_DB, GOLD_KEYS))
    revenue = run_athena_query(revenue_sql(SILVER_DB, GOLD_DB))[0]
    try:
        print(f"[PASS] Gold rows per mart: {check_keys(rows, GOLD_KEYS)}")
        print(f"[PASS] Revenue matches in Silver and Gold: {check_revenue(revenue):,.2f}")
    except ReconciliationError as error:
        raise AirflowFailException(f"[GOLD RECONCILIATION FAILED] {error}")


with DAG(
    dag_id="swiftroute_medallion_pipeline",
    default_args=default_args,
    description="Resilient Medallion Lakehouse DAG with validation gates, bounded retries, and reconciliation",
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["swiftroute", "lakehouse", "glue", "iceberg"],
) as dag:

    run_silver_job = GlueJobOperator(
        task_id="silver_etl",
        job_name="swiftroute-bronze-to-silver-etl",
        iam_role_name="AWSGlueServiceRole-SwiftRoute",
        script_location=f"s3://{S3_BUCKET}/scripts/silver_etl.py",
        # Which landing batch to process: pass {"batch_id": "..."} when
        # triggering, otherwise the run's logical date.
        script_args={**GLUE_RUN_ARGS, "--batch_id": "{{ dag_run.conf.get('batch_id', ds) }}"},
        aws_conn_id=AWS_CONN_ID,
        region_name=AWS_REGION,
        wait_for_completion=True,
    )

    validate_silver_gate = PythonOperator(
        task_id="validate_silver_gate",
        python_callable=verify_silver_quality_gate,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    run_gold_job = GlueJobOperator(
        task_id="gold_etl",
        job_name="swiftroute-silver-to-gold-etl",
        iam_role_name="AWSGlueServiceRole-SwiftRoute",
        script_location=f"s3://{S3_BUCKET}/scripts/gold_etl.py",
        script_args=GLUE_RUN_ARGS,
        aws_conn_id=AWS_CONN_ID,
        region_name=AWS_REGION,
        wait_for_completion=True,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    reconcile_gold_marts = PythonOperator(
        task_id="reconcile_gold_marts",
        python_callable=verify_gold_reconciliation,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    run_silver_job >> validate_silver_gate >> run_gold_job >> reconcile_gold_marts