#
# Copyright 2025 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
from __future__ import annotations

from sqlalchemy import exists
from sqlalchemy.ext.associationproxy import association_proxy
from sqlalchemy.orm import aliased

from airflow.jobs.job import Job
from airflow.models import (
    DagRun,
    Deadline,
    HITLDetail,
    Log,
    RenderedTaskInstanceFields,
    TaskInstance,
    TaskReschedule,
)
from airflow.models.asset import AssetEvent
from airflow.models.backfill import Backfill, BackfillDagRun
from airflow.models.connection_test import ConnectionTestRequest, ConnectionTestState
from airflow.models.dag_version import DagVersion
from airflow.models.dagcode import DagCode
from airflow.models.deadline_alert import DeadlineAlert
from airflow.models.errors import ParseImportError
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.taskinstancehistory import TaskInstanceHistory
from airflow.models.xcom import XComModel

# Cap serialized_dag delete batches because each row can hold multi-MB TOAST
# payloads (e.g. XL/XXL environments pass batch_size=15,000).
SERIALIZED_DAG_MAX_BATCH_SIZE = 100


def _eligible_dag_version_filter(exp_dt):
    """
    Return filter matching DagVersion rows eligible for deletion.

    A DagVersion is eligible when it is older than ``exp_dt``, a newer version
    exists for the same DAG (keeping the latest version per DAG), and no
    TaskInstance still references it (ON DELETE RESTRICT). Shared across
    dag_version and its child tables (deadline_alert, serialized_dag, dag_code)
    so children are never deleted for a kept dag_version row.
    """
    newer_dag_version = aliased(DagVersion)
    return (
        (DagVersion.created_at < exp_dt)
        & exists().where(
            (newer_dag_version.dag_id == DagVersion.dag_id)
            & (newer_dag_version.version_number > DagVersion.version_number)
        )
        & ~exists().where(TaskInstance.dag_version_id == DagVersion.id)
    )


def _add_associations():
    """
    Dynamically adds association proxies to Airflow models for database retention.

    Some models (such as TaskInstanceHistory, Deadline, and BackfillDagRun) do not
    have a direct timestamp column indicating their expiration date, but are associated
    with a parent model (e.g. DagRun or Backfill) that does.

    Attaching SQLAlchemy `association_proxy` attributes allows us to reference parent
    timestamp fields (such as `logical_date` or `created_at`) directly, enabling standard
    `age_column < expiration_datetime` filtering without requiring custom join queries.
    """
    TaskInstanceHistory.db_trim_logical_date = association_proxy("dag_run", "logical_date")
    Deadline.db_trim_logical_date = association_proxy("dagrun", "logical_date")
    BackfillDagRun.db_trim_created_at = association_proxy("backfill", "created_at")


def tables_to_trim(trim_af3_tables: bool = False, trim_af3_tables_v2: bool = False):
    """
    Return list of tables to trim.

    Note: the order of tables in the list matter. Some tables depend on others, and should be cleaned up
    in a specific order.
    """
    if trim_af3_tables:
        _add_associations()

    # (enabled, table_config) pairs listed in bottom-up pruning order.
    tables = [
        (True, _compile_table_data(Job, Job.latest_heartbeat)),
        (True, _compile_table_data(Log, Log.dttm)),
        (True, _compile_table_data(ParseImportError, ParseImportError.timestamp)),
        (trim_af3_tables, _compile_table_data(AssetEvent, AssetEvent.timestamp)),
        (
            True,
            _compile_table_data(
                XComModel,
                XComModel.logical_date,
                {
                    "primary_key": [
                        XComModel.dag_run_id,
                        XComModel.task_id,
                        XComModel.map_index,
                        XComModel.key,
                    ]
                },
            ),
        ),
        (
            True,
            _compile_table_data(
                RenderedTaskInstanceFields,
                RenderedTaskInstanceFields.logical_date,
                {
                    "primary_key": [
                        RenderedTaskInstanceFields.dag_id,
                        RenderedTaskInstanceFields.task_id,
                        RenderedTaskInstanceFields.run_id,
                        RenderedTaskInstanceFields.map_index,
                    ],
                },
            ),
        ),
        (
            trim_af3_tables,
            _compile_table_data(
                TaskReschedule,
                None,
                {
                    "custom_filter": lambda exp_dt: exists().where(
                        (TaskInstance.id == TaskReschedule.ti_id)
                        & (TaskInstance.dag_id == DagRun.dag_id)
                        & (TaskInstance.run_id == DagRun.run_id)
                        & (DagRun.logical_date < exp_dt)
                    )
                },
            ),
        ),
        (
            trim_af3_tables,
            _compile_table_data(
                TaskInstanceHistory,
                TaskInstanceHistory.db_trim_logical_date if trim_af3_tables else None,
                {
                    "primary_key": [TaskInstanceHistory.task_instance_id],
                },
            ),
        ),
        (
            trim_af3_tables,
            _compile_table_data(
                HITLDetail,
                None,
                {
                    "primary_key": [HITLDetail.ti_id],
                    "custom_filter": lambda exp_dt: exists().where(
                        (TaskInstance.id == HITLDetail.ti_id)
                        & (TaskInstance.dag_id == DagRun.dag_id)
                        & (TaskInstance.run_id == DagRun.run_id)
                        & (DagRun.logical_date < exp_dt)
                    ),
                },
            ),
        ),
        (
            True,
            _compile_table_data(
                TaskInstance,
                TaskInstance.logical_date,
                {
                    "primary_key": [
                        TaskInstance.dag_id,
                        TaskInstance.task_id,
                        TaskInstance.run_id,
                        TaskInstance.map_index,
                    ],
                },
            ),
        ),
        (
            trim_af3_tables,
            _compile_table_data(
                Deadline,
                Deadline.db_trim_logical_date if trim_af3_tables else None,
            ),
        ),
        (
            trim_af3_tables,
            _compile_table_data(
                BackfillDagRun,
                BackfillDagRun.db_trim_created_at if trim_af3_tables else None,
            ),
        ),
        (
            trim_af3_tables and trim_af3_tables_v2,
            _compile_table_data(
                TaskStateStoreModel,
                None,
                {
                    "custom_filter": lambda exp_dt: exists().where(
                        (DagRun.id == TaskStateStoreModel.dag_run_id) & (DagRun.logical_date < exp_dt)
                    ),
                },
            ),
        ),
        (True, _compile_table_data(DagRun, DagRun.logical_date, {"keep_last": True})),
        (trim_af3_tables, _compile_table_data(Backfill, Backfill.created_at)),
        (
            trim_af3_tables and trim_af3_tables_v2,
            _compile_table_data(
                DeadlineAlert,
                None,
                {
                    "custom_filter": lambda exp_dt: exists().where(
                        (SerializedDagModel.id == DeadlineAlert.serialized_dag_id)
                        & (DagVersion.id == SerializedDagModel.dag_version_id)
                        & _eligible_dag_version_filter(exp_dt)
                    ),
                },
            ),
        ),
        (
            trim_af3_tables and trim_af3_tables_v2,
            _compile_table_data(
                SerializedDagModel,
                None,
                {
                    "max_batch_size": SERIALIZED_DAG_MAX_BATCH_SIZE,
                    "custom_filter": lambda exp_dt: exists().where(
                        (DagVersion.id == SerializedDagModel.dag_version_id)
                        & _eligible_dag_version_filter(exp_dt)
                    ),
                },
            ),
        ),
        (
            trim_af3_tables and trim_af3_tables_v2,
            _compile_table_data(
                DagCode,
                None,
                {
                    "custom_filter": lambda exp_dt: exists().where(
                        (DagVersion.id == DagCode.dag_version_id) & _eligible_dag_version_filter(exp_dt)
                    ),
                },
            ),
        ),
        (
            trim_af3_tables and trim_af3_tables_v2,
            _compile_table_data(
                DagVersion,
                None,
                {
                    "custom_filter": _eligible_dag_version_filter,
                },
            ),
        ),
        (
            trim_af3_tables and trim_af3_tables_v2,
            _compile_table_data(
                ConnectionTestRequest,
                None,
                {
                    "custom_filter": lambda exp_dt: (
                        ConnectionTestRequest.state.in_(
                            [ConnectionTestState.SUCCESS.value, ConnectionTestState.FAILED.value]
                        )
                        & (ConnectionTestRequest.created_at < exp_dt)
                    ),
                },
            ),
        ),
    ]

    return [table for enabled, table in tables if enabled]


def get_table_primary_key(table):
    if "primary_key" in table:
        return table["primary_key"]
    return [table["airflow_db_model"].id]


def _compile_table_data(model_class, age_column, extra_data=None):
    result = {"airflow_db_model": model_class, "age_column": age_column}
    if extra_data:
        result.update(extra_data)

    return result
