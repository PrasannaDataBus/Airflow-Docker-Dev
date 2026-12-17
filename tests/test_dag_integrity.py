"""
DAG integrity and policy tests - run by CI on every push (.github/workflows/ci.yml).

Identical file in Airflow-Docker-Dev and Airflow-Docker-Prod.

What this protects:
  1. Every DAG file imports (a broken import = a DAG silently missing in Airflow).
  2. Platform conventions that are currently true everywhere stay true:
     environment tag, catchup=False, owner, failure emails.
  3. The reliability design keeps working:
     - every dbt task runs in dbt_pool (one dbt process at a time),
     - every Dataset-triggered mart starts with the freshness gate (V1.1.7),
       and the gate checks exactly the Datasets that trigger the DAG,
       and offers the 'skip_freshness' checkbox defaulting to False (V1.2.4),
     - mart tasks retry with exponential backoff,
     - every Dataset a mart waits for is produced by some extract DAG
       (catches a missing `outlets=` or a typo in martech_datasets.py).

The CI workflow recreates the container layout (warehouse repo at
/opt/airflow/repos/..., dummy /opt/airflow/secrets/params.env) because the
extract modules load their config and create a BigQuery client at import time.
The BigQuery client is mocked: no network, no credentials, no cost.
"""

import os
from unittest import mock

import pytest

DAGS_FOLDER = os.path.join(os.path.dirname(__file__), os.pardir, "dags")

# Environment tag every DAG must carry: 'dev' or 'prod' (set by the CI workflow).
ENV_TAG = os.environ.get("MARTECH_ENV", "dev")

# DAGs outside this platform's conventions (separate Terraform test project).
EXEMPT_DAGS = {"test_bq_terraform_dev_connection"}

OWNER = "Prasanna"
GATE_TASK_ID = "wait_for_fresh_raw"


@pytest.fixture(scope="session")
def dagbag():
    # Extract modules create bigquery.Client() at import time -> mock it.
    with mock.patch("google.cloud.bigquery.Client"):
        from airflow.models import DagBag

        return DagBag(dag_folder=DAGS_FOLDER, include_examples=False)


def _platform_dags(dagbag):
    return [d for d in dagbag.dags.values() if d.dag_id not in EXEMPT_DAGS]


def _dataset_uris(dag):
    return {uri for uri, _ in dag.dataset_triggers.iter_datasets()}


def _is_dbt_task(task):
    return "dbt " in str(getattr(task, "bash_command", ""))


# --------------------------------------------------------------------------- #
# 1. Imports
# --------------------------------------------------------------------------- #
def test_no_import_errors(dagbag):
    errors = "\n\n".join(f"{path}:\n{err}" for path, err in dagbag.import_errors.items())
    assert not dagbag.import_errors, f"DAG import errors:\n{errors}"


def test_dags_were_loaded(dagbag):
    assert len(dagbag.dags) >= 40, f"Only {len(dagbag.dags)} DAGs loaded - files missing?"


# --------------------------------------------------------------------------- #
# 2. Platform conventions
# --------------------------------------------------------------------------- #
def test_every_dag_has_environment_tag(dagbag):
    missing = sorted(d.dag_id for d in _platform_dags(dagbag) if ENV_TAG not in d.tags)
    assert not missing, f"DAGs without the '{ENV_TAG}' tag: {missing}"


def test_no_dag_uses_catchup(dagbag):
    bad = sorted(d.dag_id for d in _platform_dags(dagbag) if d.catchup)
    assert not bad, f"catchup=True would back-fill every missed day: {bad}"


def test_owner_and_failure_emails(dagbag):
    bad = sorted(
        f"{d.dag_id}.{t.task_id}"
        for d in _platform_dags(dagbag)
        for t in d.tasks
        if t.owner != OWNER or not t.email_on_failure
    )
    assert not bad, f"Tasks without owner '{OWNER}' or email_on_failure: {bad}"


# --------------------------------------------------------------------------- #
# 3. Reliability design
# --------------------------------------------------------------------------- #
def test_dbt_tasks_run_in_dbt_pool(dagbag):
    bad = sorted(
        f"{d.dag_id}.{t.task_id} (pool={t.pool})"
        for d in dagbag.dags.values()
        for t in d.tasks
        if _is_dbt_task(t) and t.pool != "dbt_pool"
    )
    assert not bad, f"dbt tasks outside dbt_pool can clash on target/ and logs/: {bad}"


def test_dbt_tasks_retry_with_backoff(dagbag):
    bad = sorted(
        f"{d.dag_id}.{t.task_id} (retries={t.retries}, backoff={t.retry_exponential_backoff})"
        for d in dagbag.dags.values()
        for t in d.tasks
        if _is_dbt_task(t) and (t.retries < 3 or not t.retry_exponential_backoff)
    )
    assert not bad, f"dbt tasks without 3 retries + exponential backoff: {bad}"


def test_dataset_marts_start_with_freshness_gate(dagbag):
    problems = []
    for d in dagbag.dags.values():
        if not d.dataset_triggers:
            continue
        if GATE_TASK_ID not in d.task_ids:
            problems.append(f"{d.dag_id}: no {GATE_TASK_ID} task")
            continue
        gate = d.get_task(GATE_TASK_ID)
        roots = [t.task_id for t in d.roots]
        if roots != [GATE_TASK_ID]:
            problems.append(f"{d.dag_id}: first task(s) {roots}, expected only {GATE_TASK_ID}")
        if set(gate.op_kwargs.get("uris", [])) != _dataset_uris(d):
            problems.append(f"{d.dag_id}: gate checks different Datasets than the schedule")
        if gate.mode != "reschedule" or gate.pool != "default_pool":
            problems.append(f"{d.dag_id}: gate must be mode=reschedule in default_pool")
        if "skip_freshness" not in d.params or d.params["skip_freshness"] is not False:
            problems.append(f"{d.dag_id}: needs param skip_freshness defaulting to False (V1.2.4)")
    assert not problems, "Freshness gate problems:\n" + "\n".join(problems)


def test_every_consumed_dataset_has_a_producer(dagbag):
    produced = {
        outlet.uri
        for d in dagbag.dags.values()
        for t in d.tasks
        for outlet in (t.outlets or [])
        if hasattr(outlet, "uri")
    }
    orphans = sorted(
        f"{d.dag_id} waits for {uri}"
        for d in dagbag.dags.values()
        if d.dataset_triggers
        for uri in _dataset_uris(d)
        if uri not in produced
    )
    assert not orphans, "Datasets no DAG produces (the mart would never run):\n" + "\n".join(orphans)