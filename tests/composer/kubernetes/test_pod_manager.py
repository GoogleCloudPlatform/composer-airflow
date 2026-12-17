#
# Copyright 2021 Google LLC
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

import datetime
from unittest import mock

import pytest
import requests
from kubernetes.client import models as k8s

from airflow.composer.kubernetes.pod_manager import (
    MAX_PEER_VM_LOGS_READ_FAILURES_AFTER_TERMINATION,
    PEER_VM_LOGS_REQUEST_TIMEOUT,
    PeerVmLogsEndpointUnreachableException,
    _composer_await_container_completion,
    _composer_container_is_running,
    _composer_extract_xcom_json,
    _composer_extract_xcom_kill,
    _composer_fetch_container_logs,
    _composer_get_container_names,
    _composer_read_pod,
    _get_container_state_from_peer_vm_container_status,
    _stream_peer_vm_logs,
    _write_logs_from_peer_vm,
    patch_fetch_container_logs,
    patch_read_pod,
)
from airflow.composer.kubernetes.utils import (
    PEER_VM_ENDPOINT_ANNOTATION,
    PeerVmPlaceholderPodContainerNotFoundException,
    PeerVmPlaceholderPodShutDownException,
)
from airflow.exceptions import AirflowException
from airflow.providers.cncf.kubernetes.utils.pod_manager import PodManager


class TestPodManager:
    @mock.patch("airflow.composer.kubernetes.pod_manager._composer_await_container_completion", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager._composer_fetch_container_logs", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager._composer_get_container_names", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager._composer_container_is_running", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager._composer_extract_xcom_json", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager._composer_extract_xcom_kill", autospec=True)
    def test_patch_fetch_container_logs(
        self,
        composer_extract_xcom_kill_mock,
        composer_extract_xcom_json_mock,
        composer_container_is_running_mock,
        composer_get_container_names_mock,
        composer_fetch_container_logs_mock,
        composer_await_container_completion_mock,
    ):
        # test setUp
        PodManager.fetch_container_logs._composer_patched = False

        # Call twice to check patching occurres only once.
        patch_fetch_container_logs()
        patch_fetch_container_logs()

        composer_fetch_container_logs_mock.assert_called_once()
        assert getattr(PodManager.fetch_container_logs, "_composer_patched") is True
        composer_get_container_names_mock.assert_called_once()
        composer_container_is_running_mock.assert_called_once()
        composer_extract_xcom_json_mock.assert_called_once()
        composer_extract_xcom_kill_mock.assert_called_once()
        composer_await_container_completion_mock.assert_called_once()

    def test_composer_fetch_container_logs_not_peer_vm(self):
        pod_mock = mock.Mock()
        container_mock = mock.Mock()
        container_mock.name = "base"
        remote_pod_mock = mock.Mock()
        remote_pod_mock.spec = mock.Mock(containers=[container_mock])

        def read_pod_side_effect(pod):
            assert pod == pod_mock
            return remote_pod_mock

        self_mock = mock.Mock(read_pod=mock.Mock(side_effect=read_pod_side_effect))

        result_mock = mock.Mock()

        def f_mock_side_effect(self, pod=None, container_name=None):
            assert self == self_mock
            assert pod == pod_mock
            assert container_name == "base"
            return result_mock

        f_mock = mock.Mock(side_effect=f_mock_side_effect)

        result = _composer_fetch_container_logs(f_mock)(self_mock, pod=pod_mock, container_name="base")

        assert result == result_mock

    @mock.patch("airflow.composer.kubernetes.pod_manager._stream_peer_vm_logs", autospec=True)
    @mock.patch.dict("os.environ", {"GCP_TENANT_PROJECT": "test-project"})
    def test_composer_fetch_container_logs_peer_vm(self, stream_peer_vm_logs_mock):
        pod_mock = mock.Mock()
        container_mock = mock.Mock()
        container_mock.name = "peervm-placeholder"
        remote_pod_mock_1 = mock.Mock()
        remote_pod_mock_1.spec = mock.Mock(containers=[container_mock])
        remote_pod_mock_1.status = mock.Mock(phase="Running")
        remote_pod_mock_1.metadata = mock.Mock(annotations={})
        remote_pod_mock_2 = mock.Mock()
        remote_pod_mock_2.spec = mock.Mock(containers=[container_mock])
        remote_pod_mock_2.status = mock.Mock(phase="Running")
        remote_pod_mock_2.metadata = mock.Mock(
            creation_timestamp=datetime.datetime(2023, 5, 2, 10, 11, 12),
            annotations={"node.gke.io/peer-vm-endpoint": "10.5.3.2"},
        )

        def read_pod_side_effect(pod):
            assert pod == pod_mock
            read_pod_side_effect.call_counter += 1
            if read_pod_side_effect.call_counter == 1:
                return remote_pod_mock_1
            else:
                return remote_pod_mock_2

        read_pod_side_effect.call_counter = 0
        self_mock = mock.Mock(read_pod=mock.Mock(side_effect=read_pod_side_effect))

        _composer_fetch_container_logs(mock.Mock())(self_mock, pod=pod_mock, container_name="base")

        stream_peer_vm_logs_mock.assert_called_once_with(
            self_mock,
            pod=pod_mock,
            container_name="base",
            peer_vm_endpoint="10.5.3.2",
            after_timestamp="2023-05-02T10:11:12.0Z",
        )

    @mock.patch("airflow.composer.kubernetes.pod_manager._stream_peer_vm_logs", autospec=True)
    def test_composer_fetch_container_logs_peer_vm_no_annotation(self, stream_peer_vm_logs_mock):
        pod_mock = mock.Mock()
        container_mock = mock.Mock()
        container_mock.name = "peervm-placeholder"
        remote_pod_mock = mock.Mock()
        remote_pod_mock.spec = mock.Mock(containers=[container_mock])
        remote_pod_mock.status = mock.Mock(phase="Failed")
        remote_pod_mock.metadata = mock.Mock(annotations={})

        def read_pod_side_effect(pod):
            assert pod == pod_mock
            return remote_pod_mock

        self_mock = mock.Mock(read_pod=mock.Mock(side_effect=read_pod_side_effect))

        _composer_fetch_container_logs(mock.Mock())(self_mock, pod=pod_mock, container_name="base")

        stream_peer_vm_logs_mock.assert_not_called()

    @mock.patch("airflow.composer.kubernetes.pod_manager.time.sleep", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager.requests", autospec=True)
    @mock.patch(
        "airflow.composer.kubernetes.pod_manager.is_kubernetes_pod_operator_base_container_terminated",
        autospec=True,
    )
    def test_stream_peer_vm_logs(self, is_base_container_terminated_mock, requests_mock, time_sleep_mock):
        self_mock = mock.Mock()
        pod_mock = mock.Mock()

        def is_base_container_terminated_mock_side_effect(self, pod):
            assert self == self_mock
            assert pod == pod_mock
            is_base_container_terminated_mock_side_effect.call_counter += 1
            if is_base_container_terminated_mock_side_effect.call_counter <= 4:
                return False
            else:
                return True

        is_base_container_terminated_mock_side_effect.call_counter = 0
        is_base_container_terminated_mock.side_effect = is_base_container_terminated_mock_side_effect

        def requests_get_side_effect(url, params=None, timeout=None):
            requests_get_side_effect.call_counter += 1
            assert timeout == PEER_VM_LOGS_REQUEST_TIMEOUT
            # 3 calls before termination + 10 calls after termination = 13 calls in total.
            assert requests_get_side_effect.call_counter <= 13
            if requests_get_side_effect.call_counter == 1:
                assert url == "http://10.5.0.1:9080/logs"
                assert params == {
                    "container_name": "base",
                    "after_timestamp": "2023-05-02T10:11:12.0Z",
                    "max_log_lines": 1000,
                }
                return mock.Mock(status_code=500)
            elif requests_get_side_effect.call_counter == 2:
                assert url == "http://10.5.0.1:9080/logs"
                assert params == {
                    "container_name": "base",
                    "after_timestamp": "2023-05-02T10:11:12.0Z",
                    "max_log_lines": 1000,
                }
                return mock.Mock(
                    status_code=200,
                    json=mock.Mock(
                        return_value={
                            "logs": [
                                "2023-05-02T10:11:12.0Z stdout F A",
                                "2023-05-02T10:11:12.1Z stdout F B",
                                "2023-05-02T10:11:12.2Z stdout F C",
                            ]
                        }
                    ),
                )
            elif requests_get_side_effect.call_counter == 3:
                assert url == "http://10.5.0.1:9080/logs"
                assert params == {
                    "container_name": "base",
                    "after_timestamp": "2023-05-02T10:11:12.2Z",
                    "max_log_lines": 1000,
                }
                return mock.Mock(
                    status_code=200,
                    json=mock.Mock(
                        return_value={
                            "logs": [
                                "2023-05-02T10:11:15.5Z stdout F D",
                            ]
                        }
                    ),
                )
            elif requests_get_side_effect.call_counter == 4:
                assert url == "http://10.5.0.1:9080/logs"
                assert params == {
                    "container_name": "base",
                    "after_timestamp": "2023-05-02T10:11:15.5Z",
                    "max_log_lines": 1000,
                }
                return mock.Mock(
                    status_code=200,
                    json=mock.Mock(return_value={"logs": []}),
                )
            elif requests_get_side_effect.call_counter == 5:
                assert url == "http://10.5.0.1:9080/logs"
                assert params == {
                    "container_name": "base",
                    "after_timestamp": "2023-05-02T10:11:15.5Z",
                    "max_log_lines": 1000,
                }
                return mock.Mock(
                    status_code=200,
                    json=mock.Mock(
                        return_value={
                            "logs": [
                                "2023-05-02T10:11:16.6Z stdout F E",
                            ]
                        }
                    ),
                )
            elif requests_get_side_effect.call_counter >= 6:
                # Unexpected errors are only logged and fetching continues. Connection errors and timeouts
                # after termination stop it.
                raise Exception("Unexpected error")

        requests_get_side_effect.call_counter = 0
        requests_mock.get = mock.Mock(side_effect=requests_get_side_effect)

        _stream_peer_vm_logs(
            self_mock,
            pod=pod_mock,
            container_name="base",
            peer_vm_endpoint="10.5.0.1",
            after_timestamp="2023-05-02T10:11:12.0Z",
        )

        # 3 calls before termination + 10 calls after termination.
        time_sleep_mock.assert_has_calls([mock.call(10)] + [mock.call(1)] * 13)
        assert self_mock.log.info.call_args_list == [
            mock.call("A"),
            mock.call("B"),
            mock.call("C"),
            mock.call("D"),
            mock.call("E"),
        ]

    @mock.patch("airflow.composer.kubernetes.pod_manager.time.sleep", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager.requests", autospec=True)
    @mock.patch(
        "airflow.composer.kubernetes.pod_manager.is_kubernetes_pod_operator_base_container_terminated",
        autospec=True,
    )
    def test_stream_peer_vm_logs_many_iterations(
        self, is_base_container_terminated_mock, requests_mock, time_sleep_mock
    ):
        num_iterations = 10000
        self_mock = mock.Mock()
        pod_mock = mock.Mock()

        def is_base_container_terminated_mock_side_effect(self, pod):
            assert self == self_mock
            assert pod == pod_mock
            is_base_container_terminated_mock_side_effect.call_counter += 1
            if is_base_container_terminated_mock_side_effect.call_counter <= num_iterations:
                return False
            else:
                return True

        is_base_container_terminated_mock_side_effect.call_counter = 0
        is_base_container_terminated_mock.side_effect = is_base_container_terminated_mock_side_effect

        def requests_get_side_effect(url, params=None, timeout=None):
            return mock.Mock(
                status_code=200,
                json=mock.Mock(return_value={"logs": []}),
            )

        requests_mock.get = mock.Mock(side_effect=requests_get_side_effect)

        _stream_peer_vm_logs(
            self_mock,
            pod=pod_mock,
            container_name="base",
            peer_vm_endpoint="10.5.0.1",
            after_timestamp="2023-05-02T10:11:12.0Z",
        )

        # Additional 10 iterations after termination.
        time_sleep_mock.assert_has_calls([mock.call(10)] + [mock.call(1)] * (num_iterations + 10))

    @pytest.mark.parametrize(
        "exception, error",
        [
            (PeerVmPlaceholderPodContainerNotFoundException, "container not found"),
            (PeerVmPlaceholderPodShutDownException, "pod shut down"),
        ],
    )
    @mock.patch("airflow.composer.kubernetes.pod_manager.time.sleep", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager.requests", autospec=True)
    @mock.patch(
        "airflow.composer.kubernetes.pod_manager.is_kubernetes_pod_operator_base_container_terminated",
        autospec=True,
    )
    def test_stream_peer_vm_logs_placeholder_pod_exception_for_last_iteration(
        self,
        is_base_container_terminated_mock,
        requests_mock,
        time_sleep_mock,
        exception,
        error,
    ):
        self_mock = mock.Mock()
        pod_mock = mock.Mock()
        is_base_container_terminated_mock.side_effect = exception(error)

        def requests_get_side_effect(url, params=None, timeout=None):
            requests_get_side_effect.call_counter += 1
            assert requests_get_side_effect.call_counter <= 10
            if requests_get_side_effect.call_counter == 1:
                return mock.Mock(
                    status_code=200,
                    json=mock.Mock(
                        return_value={
                            "logs": [
                                "2023-05-02T10:11:12.0Z stdout F X",
                                "2023-05-02T10:11:12.1Z stdout F Y",
                                "2023-05-02T10:11:12.2Z stdout F Z",
                            ]
                        }
                    ),
                )
            else:
                return mock.Mock(status_code=500)

        requests_get_side_effect.call_counter = 0
        requests_mock.get = mock.Mock(side_effect=requests_get_side_effect)

        _stream_peer_vm_logs(
            self_mock,
            pod=pod_mock,
            container_name="base",
            peer_vm_endpoint="10.5.0.1",
            after_timestamp="2023-05-02T10:11:12.0Z",
        )

        # 10 calls after termination.
        assert time_sleep_mock.call_args_list == [mock.call(10)] + [mock.call(1)] * 10
        assert self_mock.log.info.call_args_list == [
            mock.call("X"),
            mock.call("Y"),
            mock.call("Z"),
        ]

    @pytest.mark.parametrize(
        "exception",
        [
            requests.exceptions.ConnectTimeout("connect timeout"),
            requests.exceptions.ConnectionError("no route to host"),
            requests.exceptions.ReadTimeout("read timeout"),
        ],
    )
    @mock.patch("airflow.composer.kubernetes.pod_manager.time.sleep", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager.requests", autospec=True)
    @mock.patch(
        "airflow.composer.kubernetes.pod_manager.is_kubernetes_pod_operator_base_container_terminated",
        autospec=True,
    )
    def test_stream_peer_vm_logs_stops_when_peer_vm_unreachable_after_termination(
        self, is_base_container_terminated_mock, requests_mock, time_sleep_mock, exception
    ):
        self_mock = mock.Mock()
        pod_mock = mock.Mock()
        is_base_container_terminated_mock.side_effect = PeerVmPlaceholderPodShutDownException("pod shut down")
        requests_mock.get = mock.Mock(side_effect=exception)

        _stream_peer_vm_logs(
            self_mock,
            pod=pod_mock,
            container_name="base",
            peer_vm_endpoint="10.5.0.1",
            after_timestamp="2023-05-02T10:11:12.0Z",
        )

        # The tolerated failures + the last one that stops fetching logs.
        expected_calls_count = MAX_PEER_VM_LOGS_READ_FAILURES_AFTER_TERMINATION + 1
        expected_call = mock.call(
            "http://10.5.0.1:9080/logs",
            params={
                "container_name": "base",
                "after_timestamp": "2023-05-02T10:11:12.0Z",
                "max_log_lines": 1000,
            },
            timeout=PEER_VM_LOGS_REQUEST_TIMEOUT,
        )
        assert requests_mock.get.call_args_list == [expected_call] * expected_calls_count
        assert time_sleep_mock.call_args_list == [mock.call(10)] + [mock.call(1)] * expected_calls_count
        self_mock.log.warning.assert_called_once()

    @mock.patch("airflow.composer.kubernetes.pod_manager.time.sleep", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager.requests", autospec=True)
    @mock.patch(
        "airflow.composer.kubernetes.pod_manager.is_kubernetes_pod_operator_base_container_terminated",
        autospec=True,
    )
    def test_stream_peer_vm_logs_resets_read_failures_after_successful_read(
        self, is_base_container_terminated_mock, requests_mock, time_sleep_mock
    ):
        # Failures are counted only while consecutive, so a successful read in between resets the count.
        self_mock = mock.Mock()
        pod_mock = mock.Mock()
        is_base_container_terminated_mock.side_effect = PeerVmPlaceholderPodShutDownException("pod shut down")
        success_response = mock.Mock(
            status_code=200,
            json=mock.Mock(return_value={"logs": ["2023-05-02T10:11:13.0Z stdout F A"]}),
        )
        requests_mock.get = mock.Mock(
            side_effect=[
                requests.exceptions.ConnectTimeout("connect timeout"),
                requests.exceptions.ReadTimeout("read timeout"),
                success_response,
                requests.exceptions.ConnectTimeout("connect timeout"),
                requests.exceptions.ReadTimeout("read timeout"),
                requests.exceptions.ConnectionError("no route to host"),
            ]
        )

        _stream_peer_vm_logs(
            self_mock,
            pod=pod_mock,
            container_name="base",
            peer_vm_endpoint="10.5.0.1",
            after_timestamp="2023-05-02T10:11:12.0Z",
        )

        assert requests_mock.get.call_count == 6
        self_mock.log.info.assert_called_once_with("A")
        self_mock.log.warning.assert_called_once()
        assert "no route to host" in str(self_mock.log.warning.call_args)

    @mock.patch("airflow.composer.kubernetes.pod_manager.time.sleep", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager.requests", autospec=True)
    @mock.patch(
        "airflow.composer.kubernetes.pod_manager.is_kubernetes_pod_operator_base_container_terminated",
        autospec=True,
    )
    def test_stream_peer_vm_logs_continues_when_peer_vm_unreachable_before_termination(
        self, is_base_container_terminated_mock, requests_mock, time_sleep_mock
    ):
        # Before termination an unreachable logs endpoint may be transient, so streaming goes on.
        self_mock = mock.Mock()
        pod_mock = mock.Mock()
        is_base_container_terminated_mock.side_effect = [False, True]

        def requests_get_side_effect(url, params=None, timeout=None):
            requests_get_side_effect.call_counter += 1
            if requests_get_side_effect.call_counter == 1:
                raise requests.exceptions.ConnectTimeout("connect timeout")
            return mock.Mock(
                status_code=200,
                json=mock.Mock(return_value={"logs": ["2023-05-02T10:11:12.0Z stdout F A"]}),
            )

        requests_get_side_effect.call_counter = 0
        requests_mock.get = mock.Mock(side_effect=requests_get_side_effect)

        _stream_peer_vm_logs(
            self_mock,
            pod=pod_mock,
            container_name="base",
            peer_vm_endpoint="10.5.0.1",
            after_timestamp="2023-05-02T10:11:12.0Z",
        )

        # 1 call before termination + 10 calls after termination.
        assert requests_mock.get.call_count == 11
        self_mock.log.warning.assert_not_called()

    @mock.patch("airflow.composer.kubernetes.pod_manager.requests", autospec=True)
    def test_write_logs_from_peer_vm_unreachable(self, requests_mock):
        self_mock = mock.Mock()
        requests_mock.get = mock.Mock(side_effect=requests.exceptions.ConnectTimeout("connect timeout"))

        # By default the error is only logged, e.g. for the single call in the deferrable mode.
        assert (
            _write_logs_from_peer_vm(self_mock, "base", "10.5.0.1", "2023-05-02T10:11:12.0Z")
            == "2023-05-02T10:11:12.0Z"
        )

        with pytest.raises(PeerVmLogsEndpointUnreachableException, match="connect timeout"):
            _write_logs_from_peer_vm(
                self_mock, "base", "10.5.0.1", "2023-05-02T10:11:12.0Z", raise_if_unreachable=True
            )

    @mock.patch("airflow.composer.kubernetes.pod_manager.requests", autospec=True)
    def test_write_logs_from_peer_vm_other_exception_not_raised(self, requests_mock):
        self_mock = mock.Mock()
        requests_mock.get = mock.Mock(side_effect=ValueError("unexpected"))

        assert (
            _write_logs_from_peer_vm(
                self_mock, "base", "10.5.0.1", "2023-05-02T10:11:12.0Z", raise_if_unreachable=True
            )
            == "2023-05-02T10:11:12.0Z"
        )

    @pytest.mark.parametrize(
        "original_container_names, expected_container_names",
        [
            (["base", "sidecar"], ["base", "sidecar"]),
            (["peervm-placeholder"], ["base"]),
        ],
    )
    def test_composer_get_container_names(self, original_container_names, expected_container_names):
        actual_container_names = _composer_get_container_names(lambda _: original_container_names)(
            mock.Mock()
        )

        assert actual_container_names == expected_container_names

    @pytest.mark.parametrize(
        "container_name, container_statuses, expected_result",
        [
            (
                "airflow-xcom-sidecar",
                [
                    {"container": "airflow-xcom-sidecar", "state": "RUNNING"},
                    {"container": "base", "state": "TERMINATED"},
                ],
                True,
            ),
            (
                "base",
                [
                    {"container": "airflow-xcom-sidecar", "state": "RUNNING"},
                    {"container": "base", "state": "TERMINATED"},
                ],
                False,
            ),
        ],
    )
    @mock.patch("airflow.composer.kubernetes.pod_manager.get_peer_vm_pod_container_statuses", autospec=True)
    def test_composer_container_is_running(
        self,
        get_peer_vm_pod_container_statuses_mock,
        container_name,
        container_statuses,
        expected_result,
    ):
        get_peer_vm_pod_container_statuses_mock.return_value = container_statuses
        self_mock = mock.Mock(
            read_pod=mock.Mock(
                return_value=k8s.V1Pod(
                    spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="peervm-placeholder")])
                )
            )
        )
        pod_mock = mock.Mock()

        actual_result = _composer_container_is_running(mock.Mock())(self_mock, pod_mock, container_name)

        self_mock.read_pod.assert_called_with(pod_mock)
        get_peer_vm_pod_container_statuses_mock.assert_called_with(self_mock, pod=pod_mock)
        assert actual_result == expected_result

    @mock.patch("airflow.composer.kubernetes.pod_manager.get_peer_vm_pod_container_statuses", autospec=True)
    def test_composer_container_is_running_not_found_container(self, get_peer_vm_pod_container_statuses_mock):
        get_peer_vm_pod_container_statuses_mock.return_value = [
            {"container": "airflow-xcom-sidecar", "state": "RUNNING"},
            {"container": "base", "state": "TERMINATED"},
        ]
        self_mock = mock.Mock(
            read_pod=mock.Mock(
                return_value=k8s.V1Pod(
                    spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="peervm-placeholder")])
                )
            )
        )
        pod_mock = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="test-pod"))

        with pytest.raises(ValueError) as exc:
            _composer_container_is_running(mock.Mock())(self_mock, pod_mock, "not-exist")

        self_mock.read_pod.assert_called_with(pod_mock)
        get_peer_vm_pod_container_statuses_mock.assert_called_with(self_mock, pod=pod_mock)
        assert str(exc.value) == "Not found container named as 'not-exist' for pod 'test-pod'"

    @mock.patch("airflow.composer.kubernetes.pod_manager.exec_on_placeholder_pod", autospec=True)
    def test_composer_extract_xcom_json(self, exec_on_placeholder_pod_mock):
        self_mock = mock.Mock(
            read_pod=mock.Mock(
                return_value=k8s.V1Pod(
                    spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="peervm-placeholder")])
                )
            )
        )
        pod_mock = mock.Mock()
        exec_on_placeholder_pod_mock.return_value = b"ggEBggUBMjIyCogCA+g="

        result = _composer_extract_xcom_json(mock.Mock())(self_mock, pod_mock)

        self_mock.read_pod.assert_called_with(pod_mock)
        exec_on_placeholder_pod_mock.assert_called_once_with(
            self_mock,
            pod=pod_mock,
            command=[
                "placeholder-pod",
                "exec",
                "airflow-xcom-sidecar",
                (
                    '["/bin/sh", "-c", '
                    '"if [ -s /airflow/xcom/return.json ]; then cat /airflow/xcom/return.json; '
                    'else echo __airflow_xcom_result_empty__; fi"]'
                ),
            ],
        )
        assert result == "222\n"

    @mock.patch("airflow.composer.kubernetes.pod_manager.exec_on_placeholder_pod", autospec=True)
    def test_composer_extract_xcom_json_empty_xcom_result(self, exec_on_placeholder_pod_mock):
        self_mock = mock.Mock(
            read_pod=mock.Mock(
                return_value=k8s.V1Pod(
                    spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="peervm-placeholder")])
                )
            )
        )
        pod_mock = mock.Mock()
        exec_on_placeholder_pod_mock.return_value = (
            b"ggEBgh8BX19haXJmbG93X3hjb21fcmVzdWx0X2VtcHR5X18KiAID6A=="
        )

        result = _composer_extract_xcom_json(mock.Mock())(self_mock, pod_mock)

        assert result == "__airflow_xcom_result_empty__\n"

    @mock.patch("airflow.composer.kubernetes.pod_manager.exec_on_placeholder_pod", autospec=True)
    def test_composer_extract_xcom_json_failure(self, exec_on_placeholder_pod_mock):
        self_mock = mock.Mock(
            read_pod=mock.Mock(
                return_value=k8s.V1Pod(
                    spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="peervm-placeholder")])
                )
            )
        )
        pod_mock = k8s.V1Pod(metadata=k8s.V1ObjectMeta(name="test-pod"))
        exec_on_placeholder_pod_mock.return_value = None

        with pytest.raises(AirflowException) as exc:
            _composer_extract_xcom_json(mock.Mock())(self_mock, pod_mock)

        assert str(exc.value) == "Failed to extract xcom from pod: test-pod"

    @mock.patch("airflow.composer.kubernetes.pod_manager.exec_on_placeholder_pod", autospec=True)
    def test_composer_extract_xcom_kill(self, exec_on_placeholder_pod_mock):
        self_mock = mock.Mock(
            read_pod=mock.Mock(
                return_value=k8s.V1Pod(
                    spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="peervm-placeholder")])
                )
            )
        )
        pod_mock = mock.Mock()

        _composer_extract_xcom_kill(mock.Mock())(self_mock, pod_mock)

        self_mock.read_pod.assert_called_with(pod_mock)
        exec_on_placeholder_pod_mock.assert_called_once_with(
            self_mock,
            pod=pod_mock,
            command=["placeholder-pod", "exec", "airflow-xcom-sidecar", '["/bin/sh", "-c", "kill -2 1"]'],
        )

    @mock.patch("airflow.composer.kubernetes.pod_manager.await_pod_endpoint_creation", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager.time.sleep", autospec=True)
    @mock.patch("airflow.composer.kubernetes.pod_manager.get_peer_vm_pod_container_statuses", autospec=True)
    def test_composer_await_container_completion(
        self,
        get_peer_vm_pod_container_statuses_mock,
        time_sleep_mock,
        await_pod_endpoint_creation_mock,
    ):
        container_name = "base"

        def get_peer_vm_pod_container_statuses_mock_side_effect(self, pod):
            get_peer_vm_pod_container_statuses_mock_side_effect.call_counter += 1
            assert self == self_mock
            assert pod == pod_mock
            assert get_peer_vm_pod_container_statuses_mock_side_effect.call_counter <= 2

            if get_peer_vm_pod_container_statuses_mock_side_effect.call_counter == 1:
                return [
                    {"container": "base", "state": "RUNNING"},
                ]
            if get_peer_vm_pod_container_statuses_mock_side_effect.call_counter == 2:
                return [
                    {"container": "base", "state": "TERMINATED"},
                ]

        get_peer_vm_pod_container_statuses_mock_side_effect.call_counter = 0
        get_peer_vm_pod_container_statuses_mock.side_effect = (
            get_peer_vm_pod_container_statuses_mock_side_effect
        )
        read_pod_mock_return_value = k8s.V1Pod(
            spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="peervm-placeholder")]),
            metadata=k8s.V1ObjectMeta(annotations={PEER_VM_ENDPOINT_ANNOTATION: "test-endpoint"}),
            status=k8s.V1PodStatus(phase="Running"),
        )
        self_mock = mock.Mock(read_pod=mock.Mock(return_value=read_pod_mock_return_value))
        pod_mock = mock.Mock()

        _composer_await_container_completion(mock.Mock())(self_mock, pod_mock, container_name)

        await_pod_endpoint_creation_mock.assert_called_with(
            self_mock, pod=pod_mock, remote_pod=read_pod_mock_return_value
        )
        time_sleep_mock.assert_called_with(1)
        self_mock.read_pod.assert_called_with(pod_mock)
        get_peer_vm_pod_container_statuses_mock.assert_called_with(self_mock, pod=pod_mock)

    @mock.patch("airflow.composer.kubernetes.pod_manager._composer_read_pod", autospec=True)
    def test_patch_read_pod(
        self,
        composer_read_pod_mock,
    ):
        # test setUp
        PodManager.read_pod._composer_patched = False

        # Call twice to check patching occurres only once.
        patch_read_pod()
        patch_read_pod()

        composer_read_pod_mock.assert_called_once()
        assert getattr(PodManager.read_pod, "_composer_patched") is True

    @pytest.mark.parametrize(
        ("peer_vm_container_statuses", "container_statuses"),
        [
            (
                [
                    {"container": "airflow-xcom-sidecar", "state": "RUNNING"},
                    {"container": "base", "state": "TERMINATED"},
                ],
                {
                    "airflow-xcom-sidecar": k8s.V1ContainerState(running=k8s.V1ContainerStateRunning()),
                    "base": k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=0)),
                },
            ),
            (
                [
                    {"container": "airflow-xcom-sidecar", "state": "RUNNING"},
                    {"container": "base", "state": "RUNNING"},
                ],
                {
                    "airflow-xcom-sidecar": k8s.V1ContainerState(running=k8s.V1ContainerStateRunning()),
                    "base": k8s.V1ContainerState(running=k8s.V1ContainerStateRunning()),
                },
            ),
            (
                [
                    {"container": "airflow-xcom-sidecar", "state": "TERMINATED"},
                    {"container": "base", "state": "TERMINATED"},
                ],
                {
                    "airflow-xcom-sidecar": k8s.V1ContainerState(
                        terminated=k8s.V1ContainerStateTerminated(exit_code=0)
                    ),
                    "base": k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=0)),
                },
            ),
        ],
    )
    @mock.patch(
        "airflow.composer.kubernetes.pod_manager.get_peer_vm_pod_container_statuses",
        autospec=True,
    )
    def test_composer_pod_manager_read_pod(
        self,
        get_peer_vm_pod_container_statuses_mock,
        peer_vm_container_statuses,
        container_statuses,
    ):
        expected_container_statuses = [
            k8s.V1ContainerStatus(
                name="airflow-xcom-sidecar",
                state=container_statuses["airflow-xcom-sidecar"],
                image="",
                image_id="",
                ready=False,
                restart_count=0,
            ),
            k8s.V1ContainerStatus(
                name="base",
                state=container_statuses["base"],
                image="",
                image_id="",
                ready=False,
                restart_count=0,
            ),
        ]

        get_peer_vm_pod_container_statuses_mock.return_value = peer_vm_container_statuses
        remote_pod_mock_return_value = k8s.V1Pod(
            spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="peervm-placeholder")]),
            metadata=k8s.V1ObjectMeta(annotations={PEER_VM_ENDPOINT_ANNOTATION: "test-endpoint"}),
            status=k8s.V1PodStatus(
                phase="Running",
                container_statuses=[
                    k8s.V1ContainerStatus(
                        name="peervm-placeholder",
                        state=k8s.V1ContainerState(running=k8s.V1ContainerStateRunning()),
                        image="",
                        image_id="",
                        ready=False,
                        restart_count=0,
                    )
                ],
            ),
        )
        self_mock = mock.Mock()
        pod_mock = mock.Mock()

        remote_pod_result = _composer_read_pod(mock.Mock(return_value=remote_pod_mock_return_value))(
            self_mock, pod_mock
        )

        get_peer_vm_pod_container_statuses_mock.assert_called_with(self_mock, pod=pod_mock)
        assert expected_container_statuses == remote_pod_result.status.container_statuses
        assert len(remote_pod_result.status.container_statuses) == 2

    @pytest.mark.parametrize(
        ("peer_vm_container_status", "expected_container_state"),
        [
            (
                "RUNNING",
                k8s.V1ContainerState(running=k8s.V1ContainerStateRunning()),
            ),
            (
                "TERMINATED",
                k8s.V1ContainerState(terminated=k8s.V1ContainerStateTerminated(exit_code=0)),
            ),
            (
                "WAITING",
                k8s.V1ContainerState(waiting=k8s.V1ContainerStateWaiting()),
            ),
        ],
    )
    def test_get_container_state_from_peer_vm_container_status(
        self,
        peer_vm_container_status,
        expected_container_state,
    ):
        assert expected_container_state == _get_container_state_from_peer_vm_container_status(
            peer_vm_container_status
        )
