from airflow import DAG
from airflow.operators.bash import BashOperator     # <--- for dbt CLI
from datetime import datetime, timedelta

# Raw tables this DAG needs (see martech_datasets.py)
from martech_datasets import (
    GOOGLE_ADS_PERFORMANCE_RAW,
    GOOGLE_ADS_CAMPAIGN_DIM,
    META_ADS_PERFORMANCE_RAW,
    META_ADS_CAMPAIGN_DIM,
    CRM_CONVERSIONS_RAW,
)
from martech_freshness import freshness_gate, RETRY_ARGS, FRESHNESS_PARAMS   # V1.1.7, V1.2.4

# Single source of truth: triggers the DAG AND is checked by the freshness gate
UPSTREAM = [
    GOOGLE_ADS_PERFORMANCE_RAW,
    GOOGLE_ADS_CAMPAIGN_DIM,
    META_ADS_PERFORMANCE_RAW,
    META_ADS_CAMPAIGN_DIM,
    CRM_CONVERSIONS_RAW,
]

# ==============================================================================
# DAG CONFIGURATION (DEV ENVIRONMENT)
# ==============================================================================
# Goal: Build the Ads Performance mart and the ROI / ROAS mart (Ads + CRM).
# Scope: ONLY ads_performance and ads_roi_roas (+ their Silver parents).
#        Other marts are built by their own DAGs.
# Schedule: Data-aware (Airflow Datasets). Runs automatically once ALL five
#           raw tables below have been refreshed by their extract DAGs.
#           The weekly event-dates load is NOT a trigger (it would hold this
#           DAG until Monday); the Silver view always reads its latest data.
# ==============================================================================

default_args = {
    'owner': 'Prasanna',
    'depends_on_past': False,
    'email': ['prasanna@euromedicom.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    **RETRY_ARGS,           # 3 retries, exponential backoff (see martech_freshness.py)
    'pool': 'dbt_pool',  # <--- one dbt process at a time (shared dbt project folder)
}

with DAG(
    'ads_performance_dag',
    default_args=default_args,
    description='Orchestrates Ads Performance (Ads + CRM) dbt Silver and Gold transformations (Dev)',
    schedule=UPSTREAM,  # <--- Runs when all five are updated (can still be triggered manually)
    params=FRESHNESS_PARAMS,  # V1.2.4: 'Skip freshness check' checkbox in Trigger DAG
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['dbt', 'transformation', 'dev', 'roi', 'roas', 'performance'],
) as dag:

    # 0. Freshness gate (V1.1.7): wait until every upstream raw table was
    #    loaded TODAY - Datasets alone only mean "since my last run".
    wait_for_fresh_raw = freshness_gate(UPSTREAM)

    # 1. Check Connection
    dbt_debug = BashOperator(
        task_id='dbt_debug',
        bash_command="""
        cd /opt/airflow/dbt_project && \
        dbt debug --profiles-dir /opt/airflow/secrets
        """
    )

    # 2. Run Silver (only the staging views these two marts depend on)
    # Note: In Dev, this uses the 14-day "Cost Saver" logic automatically
    dbt_silver = BashOperator(
        task_id='dbt_silver',
        bash_command="""
        cd /opt/airflow/dbt_project && \
        dbt run --select "+ads_roi_roas,tag:silver" --profiles-dir /opt/airflow/secrets
        """
    )

    # 3. Run Gold (ads_performance first, then ads_roi_roas - dbt orders them)
    dbt_gold = BashOperator(
        task_id='dbt_gold',
        bash_command="""
        cd /opt/airflow/dbt_project && \
        dbt run --select ads_performance ads_roi_roas --profiles-dir /opt/airflow/secrets
        """
    )

    # 4. Test Data Quality (both marts and everything upstream)
    dbt_test = BashOperator(
        task_id='dbt_test',
        bash_command="""
        cd /opt/airflow/dbt_project && \
        dbt test --select +ads_roi_roas --profiles-dir /opt/airflow/secrets
        """
    )

    # Execution Order
    wait_for_fresh_raw >> dbt_debug >> dbt_silver >> dbt_gold >> dbt_test