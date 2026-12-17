#
# Copyright 2020 Google LLC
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
"""
Module that extends airflow.providers.cncf.kubernetes.utils.pod_manager module.

See go/composer25-kpo-logs-airflow-worker for implementation details.
"""

from __future__ import annotations

import functools
import json
import time
from typing import TYPE_CHECKING

import requests
import tenacity
from kubernetes.client.models import (
    V1ContainerState,
    V1ContainerStateRunning,
    V1ContainerStateTerminated,
    V1ContainerStateWaiting,
    V1ContainerStatus,
)
from requests.exceptions import ConnectionError as RequestsConnectionError, Timeout as RequestsTimeout

from airflow.composer.kubernetes.utils import (
    PEER_VM_ENDPOINT_ANNOTATION,
    PEER_VM_PLACEHOLDER_CONTAINER,
    PeerVmPlaceholderPodContainerNotFoundException,
    PeerVmPlaceholderPodShutDownException,
    await_pod_endpoint_creation,
    exec_on_placeholder_pod,
    get_peer_vm_pod_container_statuses,
    is_kubernetes_pod_operator_base_container_terminated,
    parse_payload_from_peer_vm_exec_response,
)
from airflow.exceptions import AirflowException
from airflow.providers.cncf.kubernetes.utils.pod_manager import EMPTY_XCOM_RESULT, PodManager, PodPhase
from airflow.providers.cncf.kubernetes.utils.xcom_sidecar import PodDefaults

if TYPE_CHECKING:
    from kubernetes.client.models.v1_pod import V1Pod


# This is the time to sleep in seconds before first attempt to read log entries from Peer VM. Generally this
# is needed to allow Peer VM to finish required setup and be ready to for "container-statuses" command
# execution.
SLEEP_BEFORE_PEER_VM_LOGS_STREAMING = 10

# This is the time to sleep in seconds before first and every other attempt to read log entries
# from Peer VM. Note, that this also defines time between placeholder container not running
# and last attempt to read logs.
SLEEP_BETWEEN_PEER_VM_LOGS_STREAMING_ITERATIONS = 1

# The number of iterations to continue fetching logs after the base container has terminated.
# This accounts for the potential delay between the container's termination and its logs
# becoming available due to Fluent Bit log collection delays on the Peer VM.
FETCH_LOGS_ITERATIONS_AFTER_TERMINATION = 10

# Timeouts in seconds (connect, read) for requests to the Peer VM logs endpoint.
PEER_VM_LOGS_REQUEST_TIMEOUT = (5, 30)

# The number of consecutive failed attempts to read logs from an unreachable Peer VM that are tolerated after
# the base container has terminated. Fetching logs stops on the next consecutive failure. This prevents
# transient network issues from stopping it prematurely.
MAX_PEER_VM_LOGS_READ_FAILURES_AFTER_TERMINATION = 2


class PeerVmLogsEndpointUnreachableException(Exception):
    """Exception raised when the Peer VM logs endpoint can't be reached, e.g. the Peer VM was deleted."""


def patch_fetch_container_logs():
    if getattr(PodManager.fetch_container_logs, "_composer_patched", False):
        return

    PodManager.fetch_container_logs = _composer_fetch_container_logs(PodManager.fetch_container_logs)
    setattr(PodManager.fetch_container_logs, "_composer_patched", True)

    # Patch get_container_names method as well, needed for PodManager to start fetching container logs.
    PodManager.get_container_names = _composer_get_container_names(PodManager.get_container_names)

    # Patch container_is_running method, needed for PodManager to be able to check statuses of Peer VM
    # containers.
    PodManager.container_is_running = _composer_container_is_running(PodManager.container_is_running)

    # Patch extract_xcom_json method, needed for PodManager to be able to extract XCOM from Peer VM pod.
    PodManager.extract_xcom_json = _composer_extract_xcom_json(PodManager.extract_xcom_json)

    # Patch extract_xcom_kill method, needed for PodManager to be able to kill XCOM sidecar container on Peer
    # VM pod.
    PodManager.extract_xcom_kill = _composer_extract_xcom_kill(PodManager.extract_xcom_kill)

    # Patch await_container_completion method, needed for PodManager to be able to run KPO with get_logs=False
    PodManager.await_container_completion = _composer_await_container_completion(
        PodManager.await_container_completion
    )


def _composer_fetch_container_logs(f):
    @functools.wraps(f)
    def wrapper(self, *args, **kwargs):
        pod = kwargs["pod"]
        container_name = kwargs["container_name"]
        remote_pod = self.read_pod(pod)

        if remote_pod.spec.containers[0].name != PEER_VM_PLACEHOLDER_CONTAINER:
            # KPO pod is running as regular k8s pod, execute native implementation of the
            # fetch_container_logs method.
            return f(self, *args, **kwargs)

        self.log.info("Fetching container logs")
        # Placeholder pod can get to the 'Running' state but annotation with Peer VM endpoint may be absent,
        # this can happen (as observed) if VM is still being created.
        remote_pod = await_pod_endpoint_creation(self, pod, remote_pod, raise_exception=False)

        if remote_pod is None:
            return

        _stream_peer_vm_logs(
            self,
            pod=pod,
            container_name=container_name,
            peer_vm_endpoint=remote_pod.metadata.annotations.get(PEER_VM_ENDPOINT_ANNOTATION),
            after_timestamp=remote_pod.metadata.creation_timestamp.strftime("%Y-%m-%dT%H:%M:%S.0") + "Z",
        )

    return wrapper


def _stream_peer_vm_logs(self, pod, container_name, peer_vm_endpoint, after_timestamp):
    """
    Streams Peer VM logs of given k8s placeholder pod to self.log logger.

    Args:
         pod: k8s placeholder pod.
         container_name: name of the container to read logs.
         peer_vm_endpoint: endpoint of the Peer VM, to retrieve logs.
         after_timestamp: timestamp since query logs in RFC 3339 format.
    """
    time.sleep(SLEEP_BEFORE_PEER_VM_LOGS_STREAMING)

    is_terminated = False
    post_termination_iterations = 0
    consecutive_read_failures = 0

    while True:
        if not is_terminated:
            try:
                is_terminated = is_kubernetes_pod_operator_base_container_terminated(self, pod=pod)
            except PeerVmPlaceholderPodContainerNotFoundException:
                self.log.debug(
                    "KubernetesPodOperator pod container is not found. Looks like it was terminated already."
                )
                is_terminated = True
            except PeerVmPlaceholderPodShutDownException:
                self.log.debug("KubernetesPodOperator pod is shut down.")
                is_terminated = True

        time.sleep(SLEEP_BETWEEN_PEER_VM_LOGS_STREAMING_ITERATIONS)

        try:
            after_timestamp = _write_logs_from_peer_vm(
                self,
                container_name,
                peer_vm_endpoint,
                after_timestamp,
                raise_if_unreachable=is_terminated,
            )
        except PeerVmLogsEndpointUnreachableException as e:
            consecutive_read_failures += 1
            if consecutive_read_failures > MAX_PEER_VM_LOGS_READ_FAILURES_AFTER_TERMINATION:
                self.log.warning(
                    "Stopped fetching container logs: the VM of the finished pod is no longer reachable "
                    "(%s consecutive failed attempts, last error: %s). "
                    "The last lines of the container logs may be missing.",
                    consecutive_read_failures,
                    e,
                )
                break
            self.log.debug("Failed to read logs from the VM of the finished pod, will retry: %s", e)
        else:
            consecutive_read_failures = 0

        if is_terminated:
            post_termination_iterations += 1
            if post_termination_iterations >= FETCH_LOGS_ITERATIONS_AFTER_TERMINATION:
                break


def _write_logs_from_peer_vm(
    self, container_name, peer_vm_endpoint, after_timestamp, raise_if_unreachable: bool = False
):
    """
    Write container logs from Peer VM to self.log logger.

    Args:
        container_name: name of the container to read logs.
        peer_vm_endpoint: endpoint of the Peer VM, to retrieve logs.
        after_timestamp: timestamp since query logs in RFC 3339 format.
        raise_if_unreachable: raise PeerVmLogsEndpointUnreachableException instead of only logging it if
            the Peer VM logs endpoint can't be connected to or doesn't respond in time.
    Returns:
        Timestamp of the last available log string.
    Raises:
        PeerVmLogsEndpointUnreachableException: if raise_if_unreachable is set and the Peer VM logs endpoint
            is unreachable.
    """
    url = f"http://{peer_vm_endpoint}:9080/logs"
    params = {
        "container_name": container_name,
        "after_timestamp": after_timestamp,
        "max_log_lines": 1000,
    }
    self.log.debug("Reading logs, url: %s, params: %s", url, params)
    try:
        response = requests.get(url, params=params, timeout=PEER_VM_LOGS_REQUEST_TIMEOUT)
    except (RequestsConnectionError, RequestsTimeout) as e:
        if raise_if_unreachable:
            raise PeerVmLogsEndpointUnreachableException(str(e)) from e
        self.log.debug("Exception occurred on request: %s", e)
    except Exception as e:
        self.log.debug("Exception occurred on request: %s", e)
    else:
        if response.status_code != 200:
            self.log.debug("Got %s response, reason: %s", response.status_code, response.reason)
        else:
            for log in response.json()["logs"] or []:
                # Example of log: "2023-05-02T10:11:12.2Z stdout F Creating dataset"
                after_timestamp, _, _, msg = log.split(" ", 3)
                self.log.info(msg)
    return after_timestamp


def _composer_get_container_names(f):
    @functools.wraps(f)
    def wrapper(self, *args, **kwargs):
        container_names = f(self, *args, **kwargs)
        if PEER_VM_PLACEHOLDER_CONTAINER in container_names:
            # Hack. Pretend as it is a regular k8s pod (of KPO) with base container, so that PodManager will
            # start to fetch container logs.
            container_names = ["base"]

        return container_names

    return wrapper


def _composer_container_is_running(f):
    @functools.wraps(f)
    def wrapper(self, pod: V1Pod, container_name: str) -> bool:
        remote_pod = self.read_pod(pod)
        if remote_pod.spec.containers[0].name != PEER_VM_PLACEHOLDER_CONTAINER:
            # KPO pod is running as regular k8s pod, execute native implementation.
            return f(self, pod, container_name)

        container_statuses = get_peer_vm_pod_container_statuses(self, pod=pod)
        for container_status in container_statuses:
            if container_status["container"] == container_name:
                return container_status["state"] == "RUNNING"

        raise ValueError(f"Not found container named as '{container_name}' for pod '{pod.metadata.name}'")

    return wrapper


def _composer_extract_xcom_json(f):
    @functools.wraps(f)
    @tenacity.retry(
        stop=tenacity.stop_after_attempt(5),
        wait=tenacity.wait_exponential(multiplier=1, min=4, max=10),
        reraise=True,
    )
    def wrapper(self, pod: V1Pod) -> str:
        remote_pod = self.read_pod(pod)
        if remote_pod.spec.containers[0].name != PEER_VM_PLACEHOLDER_CONTAINER:
            # KPO pod is running as regular k8s pod, execute native implementation.
            return f(self, pod)

        command_to_extract_xcom = (
            f"if [ -s {PodDefaults.XCOM_MOUNT_PATH}/return.json ]; "
            f"then cat {PodDefaults.XCOM_MOUNT_PATH}/return.json; "
            f"else echo {EMPTY_XCOM_RESULT}; fi"
        )
        resp = exec_on_placeholder_pod(
            self,
            pod=pod,
            command=[
                "placeholder-pod",
                "exec",
                PodDefaults.SIDECAR_CONTAINER_NAME,
                json.dumps(["/bin/sh", "-c", command_to_extract_xcom]),
            ],
        )

        if resp is not None:
            payload = parse_payload_from_peer_vm_exec_response(resp)

            if payload.rstrip() != EMPTY_XCOM_RESULT:
                # Note: result string is parsed to check if its valid json.
                # This function still returns a string which is converted into json in the calling method.
                json.loads(payload)

            return payload

        raise AirflowException(f"Failed to extract xcom from pod: {pod.metadata.name}")

    return wrapper


def _composer_extract_xcom_kill(f):
    @functools.wraps(f)
    @tenacity.retry(
        stop=tenacity.stop_after_attempt(5),
        wait=tenacity.wait_exponential(multiplier=1, min=4, max=10),
        reraise=True,
    )
    def wrapper(self, pod: V1Pod):
        remote_pod = self.read_pod(pod)
        if remote_pod.spec.containers[0].name != PEER_VM_PLACEHOLDER_CONTAINER:
            # KPO pod is running as regular k8s pod, execute native implementation.
            return f(self, pod)

        exec_on_placeholder_pod(
            self,
            pod=pod,
            command=[
                "placeholder-pod",
                "exec",
                PodDefaults.SIDECAR_CONTAINER_NAME,
                json.dumps(["/bin/sh", "-c", "kill -2 1"]),
            ],
        )

    return wrapper


def _composer_await_container_completion(f):
    @functools.wraps(f)
    def wrapper(self, pod: V1Pod, container_name: str, polling_time: float = 1) -> None:
        remote_pod = self.read_pod(pod)

        if remote_pod.spec.containers[0].name != PEER_VM_PLACEHOLDER_CONTAINER:
            # KPO pod is running as regular k8s pod, execute native implementation.
            return f(self, pod, container_name, polling_time)

        await_pod_endpoint_creation(self, pod, remote_pod)

        while True:
            try:
                container_statuses = get_peer_vm_pod_container_statuses(self, pod=pod)
            except PeerVmPlaceholderPodContainerNotFoundException:
                self.log.debug(
                    "KubernetesPodOperator pod container is not found. Looks like it was terminated already."
                )
                break
            except PeerVmPlaceholderPodShutDownException:
                self.log.debug("KubernetesPodOperator pod is shut down.")
                break

            container_status = next(c for c in container_statuses if c["container"] == container_name)
            if container_status["state"] == "TERMINATED":
                break

            self.log.info("Waiting for container '%s' state to be completed", container_name)
            time.sleep(polling_time)

    return wrapper


def patch_read_pod():
    if not getattr(PodManager.read_pod, "_composer_patched", False):
        PodManager.read_pod = _composer_read_pod(PodManager.read_pod)
        setattr(PodManager.read_pod, "_composer_patched", True)


def _composer_read_pod(f):
    @functools.wraps(f)
    def wrapper(self, pod: V1Pod) -> V1Pod:
        remote_pod = f(self, pod)
        if remote_pod.spec.containers[0].name != PEER_VM_PLACEHOLDER_CONTAINER:
            return remote_pod

        # For establishing connection and getting container statuses from PeerVM, placeholder Pod needs to have PeerVM host
        # assigned. Because Peer VM host assignment and Peer VM annotation set happen around the same time, so we need to wait
        # until annotation is available before establishing the connection.
        # We can not use `await_pod_endpoint_creation` here because inside this method the code calls `read_pod` method which
        # creates recursion and as a result leads to infinite loop.
        while remote_pod.status.phase in (
            PodPhase.RUNNING,
            PodPhase.PENDING,
        ) and not remote_pod.metadata.annotations.get(PEER_VM_ENDPOINT_ANNOTATION):
            self.log.info("Awaiting for pod to start execution")
            time.sleep(5)
            remote_pod = f(self, pod)

        container_statuses: list[V1ContainerStatus] = []
        try:
            pod_container_statuses = get_peer_vm_pod_container_statuses(self, pod=pod)

            for container_status in pod_container_statuses:
                container_statuses.append(
                    V1ContainerStatus(
                        name=container_status["container"],
                        state=_get_container_state_from_peer_vm_container_status(container_status["state"]),
                        # TODO: these fields should be retrieved from the response of "container-statuses" command (PeerVM code),
                        # PeerVM code should be updated.
                        image="",
                        image_id="",
                        ready=False,
                        restart_count=0,
                    )
                )
        except (PeerVmPlaceholderPodContainerNotFoundException, PeerVmPlaceholderPodShutDownException) as e:
            self.log.debug("Failed to inject container statuses for Peer VM: %s", e)
            # In case when PeerVmPlaceholderPodContainerNotFoundException or PeerVmPlaceholderPodShutDownException we still
            # need to return container status to the KPO for finished operator execution. Because we can not collect
            # information about container from PeerVM we decided to return TERMINATED status for BASE container as compromise
            # solution. Also, user can run XCOM container using `do_xcom_push` parameter. In Airflow we do not have a logic
            # which check XCOM container status during `await_pod_completion`. In the KPO Pod counts as completed if BASE
            # container complete. We have this logic because XCOM sidecar container, unlike BASE container, can not have
            # ability to terminate itself and in the past we had situation when BASE container terminated,
            # but XCOM runs infinitely and Airflow's task stuck.
            container_statuses.append(
                V1ContainerStatus(
                    name="base",
                    state=_get_container_state_from_peer_vm_container_status("TERMINATED"),
                    image="",
                    image_id="",
                    ready=False,
                    restart_count=0,
                )
            )
        except Exception as e:
            self.log.debug("Failed to inject container statuses for Peer VM: %s", e)
            raise AirflowException(e)

        remote_pod.status.container_statuses = container_statuses
        return remote_pod

    return wrapper


def _get_container_state_from_peer_vm_container_status(peer_vm_container_status: str):
    """Return V1ContainerState object based on Peer VM container status."""
    if peer_vm_container_status == "RUNNING":
        return V1ContainerState(running=V1ContainerStateRunning())
    if peer_vm_container_status == "TERMINATED":
        return V1ContainerState(terminated=V1ContainerStateTerminated(exit_code=0))
    if peer_vm_container_status == "WAITING":
        return V1ContainerState(waiting=V1ContainerStateWaiting())
    return None
