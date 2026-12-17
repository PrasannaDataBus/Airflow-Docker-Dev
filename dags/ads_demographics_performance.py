from airflow import DAG
from airflow.operators.bash import BashOperator    # <--- for dbt CLI
from datetime import datetime, timedelta

# Raw tables this DAG needs (see martech_datasets.py)
from martech_datasets import (
    GOOGLE_ADS_AGE_RANGE_RAW,
    GOOGLE_ADS_GENDER_RAW,
    GOOGLE_ADS_CAMPAIGN_DIM,
    META_ADS_AGE_GENDER_RAW,
    META_ADS_CAMPAIGN_DIM,
)
from martech_freshness import freshness_gate, RETRY_ARGS, FRESHNESS_PARAMS   # V1.1.7, V1.2.4

# Single source of truth: triggers the DAG AND is checked by the freshness gate
UPSTREAM = [
    GOOGLE_ADS_AGE_RANGE_RAW,
    GOOGLE_ADS_GENDER_RAW,
    GOOGLE_ADS_CAMPAIGN_DIM,
    META_ADS_AGE_GENDER_RAW,
    META_ADS_CAMPAIGN_DIM,
]

# ==============================================================================
# DAG CONFIGURATION (DEV ENVIRONMENT)
# ==============================================================================
# Goal: Test dbt transformations for Age & Gender performance (Google & Meta).
# Schedule: Data-aware (Airflow Datasets). Runs automatically once ALL
#           5 raw tables below have been refreshed by their extract DAGs.
#           Not triggers: the weekly event-dates load
#           (they would hold this DAG); the Silver views read their latest data.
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
    'ads_demographics_dag',
    default_args=default_args,
    description='Orchestrates Ads Demographics (Age/Gender) dbt Silver and Gold transformations',
    schedule=UPSTREAM,  # <--- Runs when all 5 are updated (can still be triggered manually)
    params=FRESHNESS_PARAMS,  # V1.2.4: 'Skip freshness check' checkbox in Trigger DAG
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=['dbt', 'transformation', 'dev', 'demographics', 'age', 'gender'],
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

    # 2. Run Silver (Staging Views for Demographics ONLY)
    # We select the Google Demographics and Meta Demographics scripts
    dbt_silver = BashOperator(
        task_id='dbt_silver',
        bash_command="""
        cd /opt/airflow/dbt_project && \
        dbt run --select stg_google_ads_demographics stg_meta_ads_demographics --profiles-dir /opt/airflow/secrets
        """
    )

    # 3. Run Gold (Marts Table for Demographics ONLY)
    # Target the unified ads_demographics_performance table
    dbt_gold = BashOperator(
        task_id='dbt_gold',
        bash_command="""
        cd /opt/airflow/dbt_project && \
        dbt run --select ads_demographics_performance --profiles-dir /opt/airflow/secrets
        """
    )

    # 4. Test Data Quality
    # Run tests on the ads_demographics_performance model and its parents
    dbt_test = BashOperator(
        task_id='dbt_test',
        bash_command="""
        cd /opt/airflow/dbt_project && \
        dbt test --select +ads_demographics_performance --profiles-dir /opt/airflow/secrets
        """
    )

    # Execution Order
    wait_for_fresh_raw >> dbt_debug >> dbt_silver >> dbt_gold >> dbt_test