"""
martech_freshness.py - shared reliability settings for the mart (dbt) DAGs.

Identical file in Airflow-Docker-Dev and Airflow-Docker-Prod.

WHY THIS EXISTS
---------------
Airflow 2.x Dataset scheduling triggers a DAG once every upstream Dataset has
been updated *since that DAG's last run* - not *today*. When a slow extract
(e.g. Meta) finishes after the mart has already run, its event stays queued
and satisfies the NEXT day's condition. The mart then starts as soon as the
fast extracts land, and builds Gold before today's slow load arrives
(observed in Prod on 9 and 14 Dec 2026).

FIX: every Dataset-triggered mart starts with `freshness_gate`, a sensor that
holds the run until each upstream Dataset has a successful update since
midnight today (Europe/Paris). Datasets decide WHEN to wake up; the gate
decides WHETHER the data is ready.

  * Reads Airflow's own metadata DB (dataset events are only recorded when an
    extract task succeeds) - no BigQuery call, EUR 0.
  * mode="reschedule" + default_pool: holds no worker and no dbt_pool slot
    while waiting.
  * Times out (and emails, via email_on_failure) if a load never arrives,
    instead of silently building Gold on stale data.
  * Escape hatch for manual/backfill runs (V1.2.4): the "Skip freshness check"
    checkbox in the Trigger DAG form (or run config {"skip_freshness": true}).
    Scheduled / Dataset-triggered runs always use the default (False).
"""

from datetime import timedelta
import logging

import pendulum
from airflow.models.dataset import DatasetEvent, DatasetModel
from airflow.models.param import Param
from airflow.sensors.python import PythonSensor
from airflow.utils.session import create_session
from sqlalchemy import func

log = logging.getLogger(__name__)

LOCAL_TZ = pendulum.timezone("Europe/Paris")

# Retries with exponential backoff for every mart task.
# dbt runs are idempotent (views / full table rebuilds), so re-running is safe.
# Delays: ~2 min, ~4 min, ~8 min (Airflow adds jitter), capped at 20 min.
RETRY_ARGS = {
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=20),
}


def _to_utc(ts):
    """MAX() over the metadata DB may return a naive/aware datetime (or a string on
    SQLite) depending on the driver - normalise to an aware UTC pendulum time."""
    if ts is None:
        return None
    if isinstance(ts, str):
        return pendulum.parse(ts, tz="UTC")
    return pendulum.instance(ts, tz="UTC")  # naive values are stored as UTC


# V1.2.4: shown as a checkbox in the "Trigger DAG" form of every gated mart.
# Scheduled and Dataset-triggered runs always get the default (False).
FRESHNESS_PARAMS = {
    "skip_freshness": Param(
        False,
        type="boolean",
        title="Skip freshness check",
        description="Manual reruns / backfills only: run dbt even if today's raw "
                    "loads have not all landed. Leave unticked otherwise.",
    ),
}


def _stale_datasets(uris, since):
    """Return the URIs whose latest dataset event is older than `since` (or missing)."""
    with create_session() as session:
        rows = (
            session.query(DatasetModel.uri, func.max(DatasetEvent.timestamp))
            .join(DatasetEvent, DatasetEvent.dataset_id == DatasetModel.id)
            .filter(DatasetModel.uri.in_(uris))
            .group_by(DatasetModel.uri)
            .all()
        )
    latest = {uri: _to_utc(ts) for uri, ts in rows}
    stale = []
    for uri in uris:
        ts = latest.get(uri)
        log.info("%-80s last update: %s", uri, ts.in_timezone(LOCAL_TZ) if ts else "never")
        if ts is None or ts < since:
            stale.append(uri)
    return stale


def _all_fresh(uris, **context):
    params = context.get("params") or {}
    conf = context["dag_run"].conf or {}
    if params.get("skip_freshness") or conf.get("skip_freshness"):
        log.warning("skip_freshness=true in run config - freshness check bypassed.")
        return True

    since = pendulum.now(LOCAL_TZ).start_of("day")
    stale = _stale_datasets(uris, since)
    if stale:
        log.info("Waiting - not yet updated since %s: %s", since, stale)
        return False
    log.info("All %d upstream datasets updated since %s.", len(uris), since)
    return True


def freshness_gate(datasets, task_id="wait_for_fresh_raw",
                   poke_minutes=10, timeout_hours=6):
    """Sensor that passes once every Dataset in `datasets` was updated today."""
    return PythonSensor(
        task_id=task_id,
        python_callable=_all_fresh,
        op_kwargs={"uris": [d.uri for d in datasets]},
        mode="reschedule",                  # frees the worker between checks
        poke_interval=poke_minutes * 60,
        timeout=timeout_hours * 3600,       # then fails (no retry) -> email
        pool="default_pool",                # never waits inside dbt_pool
        retries=1,                          # only for metadata-DB hiccups
    )