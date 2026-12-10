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

import os
import signal
from datetime import timedelta
from unittest import mock
from uuid import uuid4

import pytest
from sqlalchemy import delete, func as sqlfunc, select, text

from airflow import DAG
from airflow._shared.timezones import timezone
from airflow.composer.patches.database_retention.trim import (
    _count_and_log_num_rows,
    _run_trimming_loop,
    _sigalrm_handler,
    _sigint_handler,
    execute_trim,
)
from airflow.jobs.job import Job
from airflow.models import (
    DagModel,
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
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagcode import DagCode
from airflow.models.deadline_alert import DeadlineAlert
from airflow.models.errors import ParseImportError
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.taskinstancehistory import TaskInstanceHistory
from airflow.models.xcom import XComModel
from airflow.sdk.definitions.deadline import AsyncCallback
from airflow.serialization.serialized_objects import LazyDeserializedDAG


def _create_dag_with_bundle(session, prefix):
    bundle_name = f"bundle-{uuid4()}"
    dag_id = f"{prefix}_{uuid4()}"
    session.add(DagBundleModel(name=bundle_name))
    session.flush()
    session.add(DagModel(dag_id=dag_id, bundle_name=bundle_name))
    session.flush()
    return dag_id, bundle_name


def _add_dag_version(session, dag_id, bundle_name, version_number, created_at, *, with_children=False):
    dv = DagVersion(
        dag_id=dag_id,
        version_number=version_number,
        bundle_name=bundle_name,
        created_at=created_at,
        last_updated=created_at,
    )
    session.add(dv)
    session.flush()
    alert_id = None
    if with_children:
        serdag = SerializedDagModel(LazyDeserializedDAG.from_dag(DAG(dag_id=dag_id)))
        serdag.dag_version_id = dv.id
        session.add(serdag)
        session.flush()
        alert = DeadlineAlert(
            serialized_dag_id=serdag.id,
            reference={"reference_type": "DagRunLogicalDateDeadline"},
            interval={"seconds": 60},
            callback_def={"path": "dummy"},
        )
        session.add(alert)
        session.add(DagCode(dv, f"/tmp/{dag_id}.py", source_code=f"# v{version_number}"))
        session.flush()
        alert_id = alert.id
    return dv, alert_id


class TestTrim:
    @mock.patch.dict(os.environ, {"AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True"})
    @mock.patch("airflow.composer.patches.database_retention.trim.logger")
    def test_execute_trim_session_table(self, mock_logger, session):
        # It is not easy to access `session` model, thus we are using raw queries here.
        session.execute(
            text("DELETE FROM session")
        )  # Drop the whole table, as it anyway shouldn't be used across the tests.
        session.execute(text("INSERT INTO session(id, expiry) VALUES(1, '1900-01-03 07:28:41.405961')"))
        session.execute(text("INSERT INTO session(id, expiry) VALUES(2, '2024-01-03 07:28:41.405961')"))
        session.execute(text("INSERT INTO session(id, expiry) VALUES(3, '2135-01-03 07:28:41.405961')"))
        session.commit()

        session_ids = session.execute(text("SELECT id FROM session WHERE id in (1, 2, 3) ORDER BY id")).all()
        assert session_ids == [(1,), (2,), (3,)]

        execute_trim(30, batch_size=100, sleep_between_batches_seconds=0)

        session_ids = session.execute(text("SELECT id FROM session WHERE id in (1, 2, 3) ORDER BY id")).all()
        assert session_ids == [(3,)]

        # Verify that the row estimation was logged correctly
        mock_logger.info.assert_any_call(
            "Airflow metadata cleanup calculated number of expired rows to remove for table '%s': %s",
            "session",
            "2",
        )

        # Clean up table after test execution.
        session.execute(text("DELETE FROM session"))
        session.commit()

    @mock.patch.dict(os.environ, {"AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True"})
    @mock.patch("airflow.composer.patches.database_retention.trim.logger")
    def test_execute_trim_job_table(self, mock_logger, session):
        retention_days = 30
        utcnow = timezone.utcnow()
        # Drop the whole table, as it anyway shouldn't be used across the tests.
        session.execute(delete(Job))
        for ind, latest_heartbeat in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            session.add(Job(id=ind + 1, latest_heartbeat=latest_heartbeat))
        session.commit()

        job_ids = session.execute(select(Job.id).filter(Job.id.in_([1, 2, 3]))).all()
        assert job_ids == [(1,), (2,), (3,)]

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        job_ids = session.execute(select(Job.id).filter(Job.id.in_([1, 2, 3]))).all()
        assert job_ids == [(3,)]

        # Verify that the row estimation was logged correctly
        mock_logger.info.assert_any_call(
            "Airflow metadata cleanup calculated number of expired rows to remove for table '%s': %s",
            "job",
            "2",
        )

    def test_execute_trim_log_table(self, session):
        retention_days = 30
        utcnow = timezone.utcnow()
        # Drop the whole table, as it anyway shouldn't be used across the tests.
        session.execute(delete(Log))
        for ind, dttm in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            log = Log(event=f"event_{ind}")
            log.id = ind + 1
            log.dttm = dttm
            session.add(log)
        session.commit()

        log_ids = session.execute(select(Log.id).filter(Log.id.in_([1, 2, 3]))).all()
        assert log_ids == [(1,), (2,), (3,)]

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        log_ids = session.execute(select(Log.id).filter(Log.id.in_([1, 2, 3]))).all()
        assert log_ids == [(3,)]

    def test_execute_trim_parse_import_error_table(self, session):
        retention_days = 30
        utcnow = timezone.utcnow()
        # Drop the whole table, as it anyway shouldn't be used across the tests.
        session.execute(delete(ParseImportError))
        for ind, timestamp in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            parse_import_error = ParseImportError(
                id=ind + 1,
                timestamp=timestamp,
            )
            session.add(parse_import_error)
        session.commit()

        parse_import_error_ids = session.execute(
            select(ParseImportError.id).filter(ParseImportError.id.in_([1, 2, 3]))
        ).all()
        assert parse_import_error_ids == [(1,), (2,), (3,)]

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        parse_import_error_ids = session.execute(
            select(ParseImportError.id).filter(ParseImportError.id.in_([1, 2, 3]))
        ).all()
        assert parse_import_error_ids == [(3,)]

    def test_execute_trim_xcom_table(self, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()

        # Drop the whole table, as it anyway shouldn't be used across the tests.
        session.execute(delete(XComModel))
        for ind, logical_date in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            ti = create_task_instance(run_id=f"run_id_{ind}")

            ti.dag_run.logical_date = logical_date
            xcom = XComModel(
                dag_run_id=ti.dag_run.id,
                task_id=ti.task_id,
                map_index=ti.map_index,
                key="key",
                dag_id=ti.dag_id,
                run_id=ti.run_id,
            )
            session.add(ti)
            session.add(xcom)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(XComModel)) == 3

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        assert session.scalar(select(sqlfunc.count()).select_from(XComModel)) == 1
        assert session.scalars(select(XComModel)).first().logical_date == utcnow - timedelta(
            days=retention_days
        ) + timedelta(seconds=10)

    def test_execute_trim_rendered_task_instance_fields_table(self, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()

        # Drop the whole table, as it anyway shouldn't be used across the tests.
        session.execute(delete(RenderedTaskInstanceFields))
        for ind, logical_date in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            ti = create_task_instance(run_id=f"trim_rendered_task_instance_fields_{ind}")

            ti.dag_run.logical_date = logical_date
            rendered_task_instance_fields = RenderedTaskInstanceFields(ti=ti, render_templates=False)
            session.add(ti)
            session.add(rendered_task_instance_fields)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(RenderedTaskInstanceFields)) == 3

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        assert session.scalar(select(sqlfunc.count()).select_from(RenderedTaskInstanceFields)) == 1
        assert session.scalars(select(RenderedTaskInstanceFields)).first().logical_date[
            0
        ] == utcnow - timedelta(days=retention_days) + timedelta(seconds=10)

    def test_execute_trim_task_instance_dag_run_tables(self, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()

        # Drop tables, as they anyway shouldn't be used across the tests.
        session.execute(delete(TaskInstance))
        session.execute(delete(DagRun))
        for ind, logical_date in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            ti = create_task_instance(run_id=f"trim_task_instance_dag_run_{ind}")

            ti.dag_run.logical_date = logical_date
            session.add(ti)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(TaskInstance)) == 3
        assert session.scalar(select(sqlfunc.count()).select_from(DagRun)) == 3

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        assert session.scalar(select(sqlfunc.count()).select_from(TaskInstance)) == 1
        assert session.scalar(select(sqlfunc.count()).select_from(DagRun)) == 1
        assert session.scalars(select(TaskInstance)).first().logical_date == utcnow - timedelta(
            days=retention_days
        ) + timedelta(seconds=10)
        assert session.scalars(select(DagRun)).first().logical_date == utcnow - timedelta(
            days=retention_days
        ) + timedelta(seconds=10)

    def test_execute_trim_task_instance_dag_run_tables_keep_last(self, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()

        # Drop tables, as they anyway shouldn't be used across the tests.
        session.execute(delete(TaskInstance))
        session.execute(delete(DagRun))
        for ind, logical_date in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=5),
            ]
        ):
            ti = create_task_instance(run_id=f"trim_task_instance_dag_run_keep_last_{ind}")

            ti.dag_run.logical_date = logical_date
            session.add(ti)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(TaskInstance)) == 3
        assert session.scalar(select(sqlfunc.count()).select_from(DagRun)) == 3

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        assert session.scalar(select(sqlfunc.count()).select_from(TaskInstance)) == 0
        assert session.scalar(select(sqlfunc.count()).select_from(DagRun)) == 1
        assert session.scalars(select(DagRun)).first().logical_date == utcnow - timedelta(
            days=retention_days
        ) - timedelta(seconds=5)

    def test_execute_trim_task_instance_dag_run_tables_logical_date_null(self, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()

        # Drop tables, as they anyway shouldn't be used across the tests.
        session.execute(delete(TaskInstance))
        session.execute(delete(DagRun))
        for ind, logical_date in enumerate(
            [
                None,
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            ti = create_task_instance(run_id=f"trim_task_instance_dag_run_{ind}")

            ti.dag_run.logical_date = logical_date
            session.add(ti)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(TaskInstance)) == 4
        assert session.scalar(select(sqlfunc.count()).select_from(DagRun)) == 4

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        assert session.scalar(select(sqlfunc.count()).select_from(TaskInstance)) == 2
        assert session.scalar(select(sqlfunc.count()).select_from(DagRun)) == 2
        assert set(ti.logical_date for ti in session.scalars(select(TaskInstance)).all()) == {
            None,
            utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
        }
        assert set(ti.logical_date for ti in session.scalars(select(DagRun)).all()) == {
            None,
            utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
        }

    @mock.patch.dict(os.environ, {"AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True"})
    def test_execute_trim_asset_event_table(self, session):
        retention_days = 30
        utcnow = timezone.utcnow()
        session.execute(delete(AssetEvent))
        for timestamp in [
            utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
            utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
            utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
        ]:
            event = AssetEvent(asset_id=1, extra={})
            event.timestamp = timestamp
            session.add(event)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(AssetEvent)) == 3
        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)
        assert session.scalar(select(sqlfunc.count()).select_from(AssetEvent)) == 1
        assert session.scalars(select(AssetEvent)).first().timestamp == utcnow - timedelta(
            days=retention_days
        ) + timedelta(seconds=10)

    @mock.patch.dict(os.environ, {"AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True"})
    def test_execute_trim_task_reschedule_table(self, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()
        session.execute(delete(TaskReschedule))
        for ind, logical_date in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            ti = create_task_instance(run_id=f"run_id_reschedule_{ind}")
            ti.dag_run.logical_date = logical_date
            tr = TaskReschedule(
                ti_id=ti.id,
                start_date=utcnow - timedelta(days=retention_days) - timedelta(seconds=2000),
                end_date=utcnow - timedelta(days=retention_days) - timedelta(seconds=1500),
                reschedule_date=logical_date,
            )
            session.add(ti)
            session.add(tr)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(TaskReschedule)) == 3
        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)
        assert session.scalar(select(sqlfunc.count()).select_from(TaskReschedule)) == 1
        assert session.scalars(select(TaskReschedule)).first().reschedule_date == utcnow - timedelta(
            days=retention_days
        ) + timedelta(seconds=10)

    @mock.patch.dict(os.environ, {"AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True"})
    def test_execute_trim_task_instance_history_table(self, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()
        session.execute(delete(TaskInstanceHistory))
        for ind, logical_date in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            ti = create_task_instance(run_id=f"run_id_history_{ind}")
            ti.dag_run.logical_date = logical_date
            ti.end_date = logical_date
            tih = TaskInstanceHistory(ti=ti, state="success")
            session.add(ti)
            session.add(tih)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(TaskInstanceHistory)) == 3
        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)
        assert session.scalar(select(sqlfunc.count()).select_from(TaskInstanceHistory)) == 1
        assert session.scalars(select(TaskInstanceHistory)).first().end_date == utcnow - timedelta(
            days=retention_days
        ) + timedelta(seconds=10)

    @mock.patch.dict(os.environ, {"AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True"})
    def test_execute_trim_hitl_detail_table(self, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()
        session.execute(delete(HITLDetail))
        for ind, logical_date in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            ti = create_task_instance(run_id=f"run_id_hitl_{ind}")
            ti.dag_run.logical_date = logical_date
            hitl = HITLDetail(
                ti_id=ti.id,
                options={"o": "k"},
                subject="subj",
                created_at=logical_date,
            )
            session.add(ti)
            session.add(hitl)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(HITLDetail)) == 3
        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)
        assert session.scalar(select(sqlfunc.count()).select_from(HITLDetail)) == 1
        assert session.scalars(select(HITLDetail)).first().created_at == utcnow - timedelta(
            days=retention_days
        ) + timedelta(seconds=10)

    @mock.patch.dict(os.environ, {"AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True"})
    def test_execute_trim_deadline_table(self, session, create_task_instance):

        async def dummy_callback():
            pass

        retention_days = 30
        utcnow = timezone.utcnow()
        session.execute(delete(Deadline))
        for ind, logical_date in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            ti = create_task_instance(run_id=f"run_id_deadline_{ind}")
            ti.dag_run.logical_date = logical_date
            callback = AsyncCallback(dummy_callback)
            deadline = Deadline(
                deadline_time=logical_date,
                callback=callback,
                dagrun_id=ti.dag_run.id,
                deadline_alert_id=None,
            )
            session.add(ti)
            session.add(deadline)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(Deadline)) == 3
        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)
        assert session.scalar(select(sqlfunc.count()).select_from(Deadline)) == 1
        assert session.scalars(select(Deadline)).first().deadline_time == utcnow - timedelta(
            days=retention_days
        ) + timedelta(seconds=10)

    @mock.patch.dict(os.environ, {"AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True"})
    def test_execute_trim_backfill_tables(self, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()
        session.execute(delete(BackfillDagRun))
        session.execute(delete(Backfill))
        for ind, date in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) + timedelta(seconds=10),
            ]
        ):
            backfill = Backfill(
                dag_id="dag",
                from_date=utcnow,
                to_date=utcnow,
                created_at=date,
            )
            session.add(backfill)
            session.flush()

            ti = create_task_instance(run_id=f"run_id_backfill_{ind}")
            ti.dag_run.logical_date = date

            bdr = BackfillDagRun(
                backfill_id=backfill.id,
                dag_run_id=ti.dag_run.id,
                logical_date=date,
                sort_ordinal=1,
            )
            session.add(ti)
            session.add(bdr)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(Backfill)) == 3
        assert session.scalar(select(sqlfunc.count()).select_from(BackfillDagRun)) == 3

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        assert session.scalar(select(sqlfunc.count()).select_from(Backfill)) == 1
        assert session.scalar(select(sqlfunc.count()).select_from(BackfillDagRun)) == 1
        assert session.scalars(select(Backfill)).first().created_at == utcnow - timedelta(
            days=retention_days
        ) + timedelta(seconds=10)
        assert session.scalars(select(BackfillDagRun)).first().logical_date == utcnow - timedelta(
            days=retention_days
        ) + timedelta(seconds=10)

    @mock.patch.dict(os.environ, {"AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "False"})
    def test_execute_trim_new_tables_skipped_when_flag_disabled(self, session):
        retention_days = 30
        utcnow = timezone.utcnow()
        session.execute(delete(AssetEvent))
        for timestamp in [
            utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
            utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
        ]:
            event = AssetEvent(asset_id=1, extra={})
            event.timestamp = timestamp
            session.add(event)
        session.commit()

        assert session.scalar(select(sqlfunc.count()).select_from(AssetEvent)) == 2
        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)
        assert session.scalar(select(sqlfunc.count()).select_from(AssetEvent)) == 2

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True",
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES_V2": "True",
        },
    )
    @mock.patch("airflow.composer.patches.database_retention.trim.logger")
    def test_execute_trim_dag_version_and_children_bottom_up(self, mock_logger, session):
        retention_days = 30
        utcnow = timezone.utcnow()
        expired_old = utcnow - timedelta(days=retention_days) - timedelta(seconds=1000)
        expired_tied = utcnow - timedelta(days=retention_days) - timedelta(seconds=10)
        recent = utcnow - timedelta(days=retention_days) + timedelta(seconds=10)

        dag_all_expired, bundle = _create_dag_with_bundle(session, "dag_all_expired")
        dag_with_recent = f"dag_with_recent_{uuid4()}"
        session.add(DagModel(dag_id=dag_with_recent, bundle_name=bundle))
        session.flush()

        # v2 and v3 share the same created_at to verify latest is chosen by version_number.
        dv_a1, alert_a1 = _add_dag_version(
            session, dag_all_expired, bundle, 1, expired_old, with_children=True
        )
        _add_dag_version(session, dag_all_expired, bundle, 2, expired_tied)
        dv_a3, alert_a3 = _add_dag_version(
            session, dag_all_expired, bundle, 3, expired_tied, with_children=True
        )
        _add_dag_version(session, dag_with_recent, bundle, 1, expired_old)
        dv_b2, _ = _add_dag_version(session, dag_with_recent, bundle, 2, recent)
        session.commit()

        dv_a3_id, dv_b2_id = dv_a3.id, dv_b2.id

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        assert session.scalars(select(DagVersion.id).where(DagVersion.dag_id == dag_all_expired)).all() == [
            dv_a3_id
        ]
        assert session.scalars(select(DagVersion.id).where(DagVersion.dag_id == dag_with_recent)).all() == [
            dv_b2_id
        ]
        assert session.scalars(
            select(DeadlineAlert.id).where(DeadlineAlert.id.in_([alert_a1, alert_a3]))
        ).all() == [alert_a3]
        assert session.scalars(
            select(SerializedDagModel.dag_version_id).where(SerializedDagModel.dag_id == dag_all_expired)
        ).all() == [dv_a3_id]
        assert session.scalars(
            select(DagCode.dag_version_id).where(DagCode.dag_id == dag_all_expired)
        ).all() == [dv_a3_id]

        # Verify each child table pruned its own rows in bottom-up order (not via CASCADE).
        completed_msg = "Airflow metadata cleanup completed for table '%s'. Removed a total of %s rows."
        pruned = [
            (call.args[1], int(call.args[2].replace(",", "")))
            for call in mock_logger.info.call_args_list
            if call.args
            and call.args[0] == completed_msg
            and call.args[1] in {"deadline_alert", "serialized_dag", "dag_code", "dag_version"}
        ]
        assert [name for name, _ in pruned] == ["deadline_alert", "serialized_dag", "dag_code", "dag_version"]
        assert all(count >= 1 for _, count in pruned)

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True",
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES_V2": "True",
        },
    )
    def test_execute_trim_dag_version_skips_referenced_by_task_instance(self, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()
        expired = utcnow - timedelta(days=retention_days) - timedelta(seconds=1000)
        recent = utcnow - timedelta(days=retention_days) + timedelta(seconds=100)

        dag_id = f"dag_ti_ref_{uuid4()}"
        recent_ti = create_task_instance(dag_id=dag_id, run_id=f"recent_{uuid4()}")
        recent_ti.dag_run.logical_date = recent
        expired_ti = create_task_instance(
            dag_id=dag_id, task_id=recent_ti.task_id, run_id=f"expired_{uuid4()}"
        )
        expired_ti.dag_run.logical_date = expired
        session.flush()

        bundle = session.scalar(select(DagModel.bundle_name).where(DagModel.dag_id == dag_id))
        dv_pinned, pinned_alert = _add_dag_version(session, dag_id, bundle, 10, expired, with_children=True)
        dv_released, released_alert = _add_dag_version(
            session, dag_id, bundle, 11, expired, with_children=True
        )
        _add_dag_version(session, dag_id, bundle, 12, expired)  # latest version

        # Recent TI keeps dv_pinned alive; expired TI is trimmed first, freeing dv_released.
        recent_ti.dag_version_id = dv_pinned.id
        expired_ti.dag_version_id = dv_released.id
        session.commit()

        pinned_id, released_id = dv_pinned.id, dv_released.id

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        for col in (DagVersion.id, SerializedDagModel.dag_version_id, DagCode.dag_version_id):
            assert session.scalars(select(col).where(col.in_([pinned_id, released_id]))).all() == [pinned_id]
        assert session.scalars(
            select(DeadlineAlert.id).where(DeadlineAlert.id.in_([pinned_alert, released_alert]))
        ).all() == [pinned_alert]

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True",
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES_V2": "True",
        },
    )
    def test_execute_trim_dag_version_nulls_dag_run_and_deadline_fks(self, session, create_task_instance):
        async def dummy_callback():
            pass

        retention_days = 30
        utcnow = timezone.utcnow()
        expired = utcnow - timedelta(days=retention_days) - timedelta(seconds=1000)
        recent = utcnow - timedelta(days=retention_days) + timedelta(seconds=100)

        dag_id = f"dag_fk_null_{uuid4()}"
        recent_ti = create_task_instance(dag_id=dag_id, run_id=f"recent_{uuid4()}")
        recent_ti.dag_run.logical_date = recent
        session.flush()

        bundle = session.scalar(select(DagModel.bundle_name).where(DagModel.dag_id == dag_id))
        dv_old, old_alert_id = _add_dag_version(session, dag_id, bundle, 10, expired, with_children=True)
        _add_dag_version(session, dag_id, bundle, 11, expired)  # latest version

        recent_ti.dag_run.created_dag_version_id = dv_old.id
        recent_deadline = Deadline(
            deadline_time=recent,
            callback=AsyncCallback(dummy_callback),
            dagrun_id=recent_ti.dag_run.id,
            deadline_alert_id=old_alert_id,
        )
        session.add(recent_deadline)
        session.commit()

        recent_dr_id, recent_deadline_id, old_dv_id = recent_ti.dag_run.id, recent_deadline.id, dv_old.id

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        session.expire_all()
        assert session.scalar(select(DagVersion.id).where(DagVersion.id == old_dv_id)) is None
        assert session.scalar(select(DagRun.created_dag_version_id).where(DagRun.id == recent_dr_id)) is None
        assert (
            session.scalar(select(Deadline.deadline_alert_id).where(Deadline.id == recent_deadline_id))
            is None
        )

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True",
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES_V2": "True",
        },
    )
    @mock.patch("airflow.composer.patches.database_retention.tables.SERIALIZED_DAG_MAX_BATCH_SIZE", 2)
    @mock.patch("airflow.composer.patches.database_retention.trim.logger")
    def test_execute_trim_serialized_dag_respects_max_batch_size(self, mock_logger, session):
        retention_days = 30
        expired = timezone.utcnow() - timedelta(days=retention_days) - timedelta(seconds=1000)

        dag_id, bundle = _create_dag_with_bundle(session, "dag_batched")
        # 5 expired versions -> 4 serialized_dag rows deleted in 2 batches of 2 despite batch_size=15000.
        versions = [
            _add_dag_version(session, dag_id, bundle, i, expired, with_children=True)[0] for i in range(1, 6)
        ]
        session.commit()
        latest_id = versions[-1].id

        execute_trim(retention_days, batch_size=15000, sleep_between_batches_seconds=0)

        assert session.scalars(select(DagVersion.id).where(DagVersion.dag_id == dag_id)).all() == [latest_id]
        assert session.scalars(
            select(SerializedDagModel.dag_version_id).where(SerializedDagModel.dag_id == dag_id)
        ).all() == [latest_id]
        progress_msg = "Airflow metadata cleanup in progress for table '%s'. Removed %s expired rows."
        serdag_batches = [
            call
            for call in mock_logger.info.call_args_list
            if call.args and call.args[0] == progress_msg and call.args[1] == "serialized_dag"
        ]
        assert len(serdag_batches) >= 2

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True",
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES_V2": "True",
        },
    )
    def test_execute_trim_connection_test_request_table(self, session):
        retention_days = 30
        utcnow = timezone.utcnow()
        expired = utcnow - timedelta(days=retention_days) - timedelta(seconds=1000)
        recent = utcnow - timedelta(days=retention_days) + timedelta(seconds=100)
        prefix = f"conn_test_{uuid4()}_"

        seeded: dict[str, object] = {}
        for state in ConnectionTestState:
            ct = ConnectionTestRequest(connection_id=f"{prefix}expired_{state.value}", conn_type="http")
            ct.state = state
            ct.created_at = expired
            session.add(ct)
            session.flush()
            seeded[f"expired_{state.value}"] = ct.id

        for state in (ConnectionTestState.SUCCESS, ConnectionTestState.FAILED):
            ct = ConnectionTestRequest(connection_id=f"{prefix}recent_{state.value}", conn_type="http")
            ct.state = state
            ct.created_at = recent
            session.add(ct)
            session.flush()
            seeded[f"recent_{state.value}"] = ct.id

        session.commit()

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        survivors = set(
            session.scalars(
                select(ConnectionTestRequest.id).where(ConnectionTestRequest.connection_id.like(f"{prefix}%"))
            ).all()
        )
        # In-flight states and recent terminal states survive; expired terminal states are deleted.
        for key in (
            "expired_pending",
            "expired_queued",
            "expired_running",
            "recent_success",
            "recent_failed",
        ):
            assert seeded[key] in survivors
        for key in ("expired_success", "expired_failed"):
            assert seeded[key] not in survivors

    @mock.patch.dict(
        os.environ,
        {
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True",
            "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES_V2": "True",
        },
    )
    @mock.patch("airflow.composer.patches.database_retention.trim.logger")
    def test_execute_trim_task_state_store_table(self, mock_logger, session, create_task_instance):
        retention_days = 30
        utcnow = timezone.utcnow()
        expired = utcnow - timedelta(days=retention_days) - timedelta(seconds=1000)
        recent = utcnow - timedelta(days=retention_days) + timedelta(seconds=100)

        dag_id = f"dag_tss_{uuid4()}"
        expired_ti = create_task_instance(dag_id=dag_id, run_id=f"expired_{uuid4()}")
        expired_ti.dag_run.logical_date = expired
        recent_ti = create_task_instance(
            dag_id=dag_id, task_id=expired_ti.task_id, run_id=f"recent_{uuid4()}"
        )
        recent_ti.dag_run.logical_date = recent
        session.flush()

        expired_entry = TaskStateStoreModel(
            dag_run_id=expired_ti.dag_run.id,
            task_id=expired_ti.task_id,
            map_index=-1,
            key="k1",
            dag_id=dag_id,
            run_id=expired_ti.run_id,
            value='"old"',
            expires_at=None,
        )
        recent_entry = TaskStateStoreModel(
            dag_run_id=recent_ti.dag_run.id,
            task_id=recent_ti.task_id,
            map_index=-1,
            key="k1",
            dag_id=dag_id,
            run_id=recent_ti.run_id,
            value='"new"',
            expires_at=None,
        )
        session.add_all([expired_entry, recent_entry])
        session.commit()
        recent_entry_id = recent_entry.id

        execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        assert session.scalars(
            select(TaskStateStoreModel.id).where(TaskStateStoreModel.dag_id == dag_id)
        ).all() == [recent_entry_id]

        # Verify task_state_store was explicitly pruned before dag_run (not via CASCADE).
        completed_msg = "Airflow metadata cleanup completed for table '%s'. Removed a total of %s rows."
        pruned = [
            (call.args[1], int(call.args[2].replace(",", "")))
            for call in mock_logger.info.call_args_list
            if call.args and call.args[0] == completed_msg and call.args[1] in {"task_state_store", "dag_run"}
        ]
        assert [name for name, _ in pruned] == ["task_state_store", "dag_run"]
        assert pruned[0][1] >= 1

    @pytest.mark.parametrize(
        "env_vars",
        [
            {
                "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "True",
                "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES_V2": "False",
            },
            {
                "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES": "False",
                "AIRFLOW3_DATABASE_RETENTION_NEW_TABLES_V2": "True",
            },
        ],
        ids=["v2_disabled", "v1_disabled"],
    )
    def test_execute_trim_v2_tables_skipped_when_either_flag_disabled(self, session, env_vars):
        retention_days = 30
        expired = timezone.utcnow() - timedelta(days=retention_days) - timedelta(seconds=1000)

        dag_id, bundle = _create_dag_with_bundle(session, "dag_flag_off")
        conn_id = f"conn_flag_off_{uuid4()}"
        _, alert_id = _add_dag_version(session, dag_id, bundle, 1, expired, with_children=True)
        _add_dag_version(session, dag_id, bundle, 2, expired)

        ct = ConnectionTestRequest(connection_id=conn_id, conn_type="http")
        ct.state = ConnectionTestState.SUCCESS
        ct.created_at = expired
        session.add(ct)
        session.commit()

        with mock.patch.dict(os.environ, env_vars):
            execute_trim(retention_days, batch_size=100, sleep_between_batches_seconds=0)

        assert (
            session.scalar(select(sqlfunc.count()).select_from(DagVersion).where(DagVersion.dag_id == dag_id))
            == 2
        )
        assert (
            session.scalar(
                select(sqlfunc.count())
                .select_from(SerializedDagModel)
                .where(SerializedDagModel.dag_id == dag_id)
            )
            == 1
        )
        assert (
            session.scalar(select(sqlfunc.count()).select_from(DagCode).where(DagCode.dag_id == dag_id)) == 1
        )
        assert (
            session.scalar(
                select(sqlfunc.count()).select_from(DeadlineAlert).where(DeadlineAlert.id == alert_id)
            )
            == 1
        )
        assert (
            session.scalar(
                select(sqlfunc.count())
                .select_from(ConnectionTestRequest)
                .where(ConnectionTestRequest.connection_id == conn_id)
            )
            == 1
        )

    @mock.patch("signal.signal", autospec=True)
    def test_execute_trim_signals(self, signal_mock):
        execute_trim(30, batch_size=100, sleep_between_batches_seconds=0)

        signal_mock.assert_has_calls(
            [
                mock.call(signal.SIGINT, _sigint_handler),
                mock.call(signal.SIGALRM, _sigalrm_handler),
            ]
        )

    @mock.patch("airflow.composer.patches.database_retention.trim._trim_session_table", autospec=True)
    def test_execute_trim_exception(self, trim_session_table_mock):
        trim_session_table_mock.side_effect = ValueError("cleanup failed")

        with pytest.raises(SystemExit) as exc:
            execute_trim(30, batch_size=100, sleep_between_batches_seconds=0)

        assert exc.value.code == 1

    def test_execute_trim_batches(self, session):
        retention_days = 30
        utcnow = timezone.utcnow()
        # Drop the whole table, as it anyway shouldn't be used across the tests.
        session.execute(delete(Job))
        for ind, latest_heartbeat in enumerate(
            [
                utcnow - timedelta(days=retention_days) - timedelta(seconds=1000),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=10),
                utcnow - timedelta(days=retention_days) - timedelta(seconds=5),
            ]
        ):
            session.add(Job(id=ind + 1, latest_heartbeat=latest_heartbeat))
        session.commit()

        job_ids = session.execute(select(Job.id)).all()
        assert job_ids == [(1,), (2,), (3,)]

        execute_trim(retention_days, batch_size=1, sleep_between_batches_seconds=0)

        job_ids = session.execute(select(Job.id)).all()
        assert job_ids == []

    def test_run_trimming_loop_retry_successful(self):
        def session_mock_commit_side_effect():
            session_mock_commit_side_effect.call_counter += 1
            if session_mock_commit_side_effect.call_counter == 1:
                raise Exception("Commit exception")

        session_mock_commit_side_effect.call_counter = 0
        session_mock = mock.MagicMock()
        session_mock.commit.side_effect = session_mock_commit_side_effect

        trim_batch_func = mock.MagicMock()
        trim_batch_func.side_effect = [
            10,
            10,
            0,
        ]

        _run_trimming_loop(session_mock, "test-table", trim_batch_func, 0)

        session_mock.rollback.assert_called_once_with()

    def test_run_trimming_loop_retry_unsuccessful(self):
        session_mock = mock.MagicMock()
        session_mock.commit.side_effect = ValueError("Commit error")
        trim_batch_func = mock.MagicMock()
        trim_batch_func.return_value = 10

        with pytest.raises(ValueError, match="Commit error") as exc:
            _run_trimming_loop(session_mock, "test-table", trim_batch_func, 0)

        assert isinstance(exc.value, ValueError)
        assert str(exc.value) == "Commit error"
        assert session_mock.rollback.call_args_list == [mock.call(), mock.call(), mock.call()]

    def test_sigint_handler(self):
        with pytest.raises(SystemExit) as exc:
            _sigint_handler("signum", "frame")

        assert isinstance(exc.value, SystemExit)
        assert exc.value.code == 0

    def test_sigalrm_handler(self):
        with pytest.raises(SystemExit) as exc:
            _sigalrm_handler("signum", "frame")

        assert isinstance(exc.value, SystemExit)
        assert exc.value.code == 0

    @mock.patch("airflow.composer.patches.database_retention.trim.logger")
    def test_count_and_log_num_rows_exception(self, mock_logger):
        error = RuntimeError("DB error")
        count_func_mock = mock.MagicMock(side_effect=error)

        _count_and_log_num_rows("test_table", count_func_mock)

        mock_logger.warning.assert_called_once_with(
            "Airflow metadata cleanup failed to calculate number of expired rows to remove for table '%s'. Error: %s",
            "test_table",
            error,
        )
        mock_logger.info.assert_not_called()
