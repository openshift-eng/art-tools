"""Collect and persist build and integration test TaskRuns using the existing schema."""

import asyncio
import logging
from datetime import datetime, timezone
from typing import Dict, List, Optional

from artcommonlib import bigquery, firestore
from artcommonlib import constants as artlib_constants
from doozerlib.backend.pipelinerun_utils import PipelineRunInfo, PodInfo
from google.cloud.bigquery.retry import DEFAULT_RETRY

LOGGER = logging.getLogger(__name__)
TASKRUN_INSERT_TIMEOUT_SECONDS = 60


def insert_taskrun_rows(rows: List[Dict]) -> tuple[int, bool | None]:
    taskrun_db_client = bigquery.BigQueryClient()
    taskrun_db_client.bind(artlib_constants.TASKRUN_TABLE_ID)
    errors = taskrun_db_client.client.insert_rows_json(
        taskrun_db_client.table_ref,
        rows,
        retry=DEFAULT_RETRY.with_timeout(TASKRUN_INSERT_TIMEOUT_SECONDS),
        timeout=TASKRUN_INSERT_TIMEOUT_SECONDS,
    )
    if errors:
        failed_indices = {error['index'] for error in errors}
        LOGGER.warning('BigQuery rejected %s TaskRun rows; skipping their Firestore copies', len(failed_indices))
        rows = [row for index, row in enumerate(rows) if index not in failed_indices]
    mirrored = firestore.mirror_records(artlib_constants.TASKRUN_TABLE_ID, rows)
    return len(rows), mirrored


def build_taskrun_records(
    pipelinerun_info: PipelineRunInfo, build_id: Optional[str] = None, record_id: Optional[str] = None
) -> List[Dict]:
    """
    Build taskrun records from a PipelineRunInfo instance.

    This extracts all relevant information about pods and their containers
    to create records suitable for BigQuery or other analytics storage.

    :param pipelinerun_info: The PipelineRunInfo containing pod information
    :param build_id: Optional build ID to include in records
    :param record_id: Optional record ID to include in records
    :return: List of taskrun record dictionaries
    """
    rows = []
    pods = pipelinerun_info.get_pods()

    for pod_info in pods:
        pod = pod_info.to_dict()
        pod_metadata = pod.get('metadata', {})
        max_finished_time = None
        all_containers_finished = True
        exit_code_sum = 0
        creation_timestamp = pod_info.creation_timestamp
        pod_name = pod_info.name
        task_name = pod_metadata['labels']['tekton.dev/pipelineTask']  # e.g. "build-images"
        task_run = pod_metadata['labels'][
            'tekton.dev/taskRun'
        ]  # e.g. "ose-4-19-pf-status-relay-operator-h5pj5-build-images-1"
        task_run_uid = pod_metadata['labels']['tekton.dev/taskRunUID']  # e.g. "58b6cdea-e72e-4c45-aac9-7010aa67fa28"
        pipeline_run_name = pod_metadata['labels'][
            'tekton.dev/pipelineRun'
        ]  # e.g. "ose-4-19-pf-status-relay-operator-h5pj5"
        pipeline_run_uid = pod_metadata['labels'][
            'tekton.dev/pipelineRunUID'
        ]  # e.g. "d288cbd8-de96-49d9-8294-b65246eff937"
        pod_status = pod.get('status') or {}

        pod_start_time = pod_info.start_time

        pod_scheduled_condition = pod_info.find_condition('PodScheduled')
        pod_initialized_condition = pod_info.find_condition('Initialized')

        containers_info = []

        # Process all containers using ContainerInfo objects
        for container in pod_info.get_all_containers():
            state, state_reason = container.get_state()
            exit_code = container.exit_code

            # Update tracking variables
            if container.is_terminated:
                if exit_code is not None:
                    exit_code_sum += exit_code
                if container.finished_time:
                    if max_finished_time is None or container.finished_time > max_finished_time:
                        max_finished_time = container.finished_time
            else:
                all_containers_finished = False

            container_info = {
                'name': container.name,
                'is_init': container.is_init_container,
                'image': container.image,
                'started_time': container.started_time.isoformat() if container.started_time else None,
                'finished_time': container.finished_time.isoformat() if container.finished_time else None,
                'state': state,
                'exit_code': exit_code,
                'reason': state_reason,
                'log_output': container.get_log_content(),
            }
            containers_info.append(container_info)

        taskrun_record = {
            'creation_time': creation_timestamp.isoformat() if creation_timestamp else None,
            'task': task_name,
            'task_run': task_run,
            'task_run_uid': task_run_uid,
            'pipeline_run': pipeline_run_name,
            'pod_phase': pod_status.get('phase', 'Unknown'),
            'scheduled_time': pod_scheduled_condition.last_transition_time.isoformat()
            if pod_scheduled_condition and pod_scheduled_condition.is_status_true()
            else None,
            'initialized_time': pod_initialized_condition.last_transition_time.isoformat()
            if pod_initialized_condition and pod_initialized_condition.is_status_true()
            else None,
            'start_time': pod_start_time.isoformat() if pod_start_time else None,
            'containers': containers_info,
            'capture_time': datetime.now(tz=timezone.utc).isoformat(),
            'max_finished_time': max_finished_time.isoformat()
            if max_finished_time and all_containers_finished
            else None,
            'pod_name': pod_name,
            'pipeline_run_uid': pipeline_run_uid,
            'success': pod_status.get('phase') == 'Succeeded' and all_containers_finished and exit_code_sum == 0,
        }

        # Add optional fields
        if build_id is not None:
            taskrun_record['build_id'] = build_id
        if record_id is not None:
            taskrun_record['record_id'] = record_id

        rows.append(taskrun_record)

    return rows


async def collect_its_pipeline_run(client, name, namespace, fallback=None):
    """Snapshot all available ITS step logs, including successful report steps."""

    def collect():
        pods = {pod.name: pod for pod in fallback.get_pods()} if fallback is not None else {}
        try:
            pod_api = client.dyn_client.resources.get(api_version="v1", kind="Pod")
            response = pod_api.get(
                namespace=namespace,
                label_selector=f'tekton.dev/pipelineRun={name}',
                _request_timeout=60,
            )
            for pod in response.items:
                info = PodInfo(pod)
                cached = pods.get(info.name)
                logs = (
                    {
                        container.name: container.get_log_content()
                        for container in cached.get_all_containers()
                        if container.get_log_content() is not None
                    }
                    if cached is not None
                    else {}
                )
                pods[info.name] = PodInfo(info.to_dict(), logs)
        except Exception:
            LOGGER.warning('Could not refresh ITS pods for %s/%s; using available snapshots', namespace, name)
        if not pods:
            LOGGER.warning('No ITS pods available for log capture: %s/%s', namespace, name)
        captured = {}
        for pod in pods.values():
            logs = {}
            for container in pod.get_all_containers():
                cached = container.get_log_content()
                if cached is not None:
                    logs[container.name] = cached
                state, _ = container.get_state()
                if state not in ('running', 'terminated'):
                    continue
                try:
                    # Bypass Kubernetes client deserialization, which stringifies JSON as a Python dict.
                    with client.corev1_client.read_namespaced_pod_log(
                        name=pod.name,
                        namespace=namespace,
                        container=container.name,
                        _request_timeout=60,
                        _preload_content=False,
                    ) as response:
                        logs[container.name] = response.data.decode('utf-8', errors='replace')
                except Exception:
                    LOGGER.warning('Could not capture ITS log %s/%s/%s', namespace, pod.name, container.name)
            captured[pod.name] = PodInfo(pod.to_dict(), logs)
        return PipelineRunInfo({'metadata': {'name': name, 'namespace': namespace}}, captured)

    return await asyncio.to_thread(collect)


async def record_its_taskruns(pipeline_runs, build_record, logger=LOGGER):
    """Persist captured ITS tasks with their owning build; storage never changes its outcome."""
    for pipeline_run in pipeline_runs:
        if build_record is None:
            for database in ('BigQuery', 'Firestore'):
                logger.warning('ITS logs not saved to %s for %s (no build record)', database, pipeline_run.name)
            continue
        try:
            rows = build_taskrun_records(pipeline_run, build_id=build_record.build_id, record_id=build_record.record_id)
            if not rows:
                for database in ('BigQuery', 'Firestore'):
                    logger.warning('ITS logs not saved to %s for %s (no taskrun data)', database, pipeline_run.name)
                continue
            saved, mirrored = await asyncio.to_thread(insert_taskrun_rows, rows)
        except Exception as exc:
            for database in ('BigQuery', 'Firestore'):
                logger.warning('ITS logs not saved to %s for %s (%s)', database, pipeline_run.name, type(exc).__name__)
            continue

        containers = [container for row in rows for container in row.get('containers', [])]
        captured = sum(container.get('log_output') is not None for container in containers)
        complete = saved == len(rows) and bool(containers) and captured == len(containers)
        status = 'saved' if complete else 'partially saved' if saved and captured else 'not saved'
        log = logger.info if complete else logger.warning
        log('ITS logs %s to BigQuery for %s', status, pipeline_run.name)
        if mirrored is True:
            log('ITS logs %s to Firestore for %s', status, pipeline_run.name)
        elif mirrored is False:
            logger.warning('ITS logs not fully saved to Firestore for %s', pipeline_run.name)
        else:
            reason = 'disabled' if saved else 'no rows accepted by BigQuery'
            logger.info('ITS logs not saved to Firestore for %s (%s)', pipeline_run.name, reason)
