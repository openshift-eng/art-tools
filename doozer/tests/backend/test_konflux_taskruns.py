import json
from io import BytesIO
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase
from unittest.mock import MagicMock, patch

from doozerlib.backend.konflux_taskruns import build_taskrun_records, collect_its_pipeline_run, record_its_taskruns
from doozerlib.backend.pipelinerun_utils import PipelineRunInfo, PodInfo
from kubernetes.client import ApiClient
from urllib3.response import HTTPResponse


def make_pod(exit_code=0, run='its-run'):
    def container(name, code):
        return {
            'name': name,
            'image': 'registry.example/conforma@sha256:abc',
            'state': {
                'terminated': {
                    'exitCode': code,
                    'startedAt': '2026-12-12T12:00:00Z',
                    'finishedAt': '2026-12-12T12:01:00Z',
                    'reason': 'Completed' if code == 0 else 'Error',
                }
            },
        }

    return {
        'metadata': {
            'name': run + '-verify-pod',
            'namespace': 'tenant',
            'creationTimestamp': '2026-12-12T12:00:00Z',
            'labels': {
                'tekton.dev/pipelineTask': 'verify',
                'tekton.dev/taskRun': run + '-verify',
                'tekton.dev/taskRunUID': run + '-task-uid',
                'tekton.dev/pipelineRun': run,
                'tekton.dev/pipelineRunUID': run + '-uid',
            },
        },
        'status': {
            'phase': 'Succeeded' if exit_code == 0 else 'Failed',
            'startTime': '2026-12-12T12:00:00Z',
            'initContainerStatuses': [container('prepare', 0)],
            'containerStatuses': [container('step-assert', exit_code), container('step-report-json', 0)],
        },
    }


class TestItsTaskruns(IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = MagicMock()
        self.pod = make_pod()
        self.pod_api = self.client.dyn_client.resources.get.return_value
        self.pod_api.get.return_value = SimpleNamespace(items=[self.pod])
        self.report = json.dumps(
            {
                'success': True,
                'components': [
                    {
                        'name': 'component',
                        'violations': [],
                        'warnings': [
                            {
                                'msg': 'A test reported warnings',
                                'metadata': {'code': 'test.no_test_warnings'},
                            }
                        ],
                    }
                ],
            }
        )
        self.logs = {'prepare': 'prepared', 'step-assert': 'true', 'step-report-json': self.report}
        self.client.corev1_client.read_namespaced_pod_log.side_effect = self.read_log
        self.build = SimpleNamespace(build_id='image-build-uid', record_id='final-build-record')
        self.bq = self.enterContext(patch('doozerlib.backend.konflux_taskruns.bigquery.BigQueryClient')).return_value
        self.bq.client.insert_rows_json.return_value = []
        self.mirror = self.enterContext(patch('doozerlib.backend.konflux_taskruns.firestore.mirror_records'))
        self.mirror.return_value = True

    def read_log(self, **kwargs):
        response = HTTPResponse(body=BytesIO(self.logs[kwargs['container']].encode()), preload_content=False)
        if kwargs.get('_preload_content', True):
            return ApiClient().deserialize(response, 'str')
        return response

    async def test_json_report_preserves_raw_text_instead_of_python_representation(self):
        raw = '{\n  "success": true, "optional": null, "warnings": []\n}\n'
        self.logs['step-report-json'] = raw
        captured = await self.capture()
        report = captured.get_pods()[0].get_log_content('step-report-json')
        self.assertEqual(report, raw)
        self.assertEqual(json.loads(report), {'success': True, 'optional': None, 'warnings': []})
        for args in self.client.corev1_client.read_namespaced_pod_log.call_args_list:
            self.assertIs(args.kwargs['_preload_content'], False)

    def test_non_successful_pods_without_container_statuses_are_not_successful(self):
        for phase in ('Pending', 'Running', 'Failed', 'Unknown', None):
            for empty_arrays in (False, True):
                with self.subTest(phase=phase, empty_arrays=empty_arrays):
                    pod = make_pod()
                    if phase is None:
                        pod.pop('status')
                    else:
                        pod['status'] = {'phase': phase}
                    if empty_arrays:
                        pod.setdefault('status', {}).update(initContainerStatuses=[], containerStatuses=[])
                    run = PipelineRunInfo({}, {'pod': PodInfo(pod)})
                    self.assertFalse(build_taskrun_records(run)[0]['success'])

    def test_success_requires_both_successful_phase_and_finished_zero_exit_containers(self):
        for phase, exit_code, running, expected in (
            ('Succeeded', 0, False, True),
            ('Running', 0, False, False),
            ('Failed', 0, False, False),
            ('Succeeded', 1, False, False),
            ('Succeeded', 0, True, False),
        ):
            with self.subTest(phase=phase, exit_code=exit_code, running=running):
                pod = make_pod(exit_code=exit_code)
                pod['status']['phase'] = phase
                if running:
                    pod['status']['containerStatuses'][0]['state'] = {'running': {}}
                run = PipelineRunInfo({}, {'pod': PodInfo(pod)})
                self.assertEqual(build_taskrun_records(run)[0]['success'], expected)

    async def capture(self, fallback=None):
        return await collect_its_pipeline_run(self.client, 'its-run', 'tenant', fallback)

    async def test_success_with_warnings_preserves_json_and_build_link_in_both_databases(self):
        captured = await self.capture()
        await record_its_taskruns([captured], self.build)
        self.pod_api.get.assert_called_once_with(
            namespace='tenant',
            label_selector='tekton.dev/pipelineRun=its-run',
            _request_timeout=60,
        )
        rows = self.bq.client.insert_rows_json.call_args.args[1]
        row = rows[0]
        self.assertEqual(row['build_id'], 'image-build-uid')
        self.assertEqual(row['record_id'], 'final-build-record')
        self.assertEqual(row['pipeline_run'], 'its-run')
        self.assertEqual(row['pipeline_run_uid'], 'its-run-uid')
        self.assertEqual(row['task_run_uid'], 'its-run-task-uid')
        self.assertTrue(row['success'])
        logs = {c['name']: c['log_output'] for c in row['containers']}
        self.assertEqual(logs, self.logs)
        self.assertEqual(
            json.loads(logs['step-report-json'])['components'][0]['warnings'][0]['metadata']['code'],
            'test.no_test_warnings',
        )
        self.mirror.assert_called_once_with('taskruns', rows)

    async def test_reports_database_results_separately(self):
        captured = await self.capture()
        for mirrored, expected in (
            (True, 'ITS logs saved to Firestore for its-run'),
            (False, 'ITS logs not fully saved to Firestore for its-run'),
            (None, 'ITS logs not saved to Firestore for its-run (disabled)'),
        ):
            with self.subTest(mirrored=mirrored):
                self.mirror.return_value = mirrored
                with self.assertLogs('doozerlib.backend.konflux_taskruns', level='INFO') as output:
                    await record_its_taskruns([captured], self.build)
                messages = [record.getMessage() for record in output.records]
                self.assertEqual(messages, ['ITS logs saved to BigQuery for its-run', expected])

    async def test_partial_bigquery_insert_is_not_logged_as_full_success(self):
        captured = await self.capture()
        captured = PipelineRunInfo(
            {'metadata': {'name': 'its-run'}},
            {
                'first': captured.get_pods()[0],
                'second': captured.get_pods()[0],
            },
        )
        self.bq.client.insert_rows_json.return_value = [{'index': 1}]
        with self.assertLogs('doozerlib.backend.konflux_taskruns', level='WARNING') as output:
            await record_its_taskruns([captured], self.build)
        messages = [record.getMessage() for record in output.records]
        self.assertIn('ITS logs partially saved to BigQuery for its-run', messages)
        self.assertIn('ITS logs partially saved to Firestore for its-run', messages)
        self.assertEqual(len(self.mirror.call_args.args[1]), 1)

    async def test_bigquery_rejection_reports_both_destinations_without_success(self):
        captured = await self.capture()
        self.bq.client.insert_rows_json.return_value = [{'index': 0}]
        self.mirror.return_value = None
        with self.assertLogs('doozerlib.backend.konflux_taskruns', level='INFO') as output:
            await record_its_taskruns([captured], self.build)
        messages = [record.getMessage() for record in output.records]
        self.assertIn('ITS logs not saved to BigQuery for its-run', messages)
        self.assertIn('ITS logs not saved to Firestore for its-run (no rows accepted by BigQuery)', messages)
        self.assertFalse(any('ITS logs saved' in message for message in messages))

    async def test_bigquery_exception_reports_both_destinations_without_success(self):
        captured = await self.capture()
        self.bq.client.insert_rows_json.side_effect = TimeoutError('BigQuery unavailable')
        with self.assertLogs('doozerlib.backend.konflux_taskruns', level='WARNING') as output:
            await record_its_taskruns([captured], self.build)
        messages = [record.getMessage() for record in output.records]
        self.assertEqual(
            messages,
            [
                'ITS logs not saved to BigQuery for its-run (TimeoutError)',
                'ITS logs not saved to Firestore for its-run (TimeoutError)',
            ],
        )
        self.mirror.assert_not_called()

    async def test_metadata_without_logs_does_not_report_logs_saved(self):
        captured = PipelineRunInfo({'metadata': {'name': 'its-run'}}, {'pod': PodInfo(self.pod)})
        with self.assertLogs('doozerlib.backend.konflux_taskruns', level='WARNING') as output:
            await record_its_taskruns([captured], self.build)
        self.assertEqual(
            [record.getMessage() for record in output.records],
            [
                'ITS logs not saved to BigQuery for its-run',
                'ITS logs not saved to Firestore for its-run',
            ],
        )

    async def test_failed_its_also_captures_successful_report_steps(self):
        self.pod = make_pod(exit_code=1)
        self.pod_api.get.return_value = SimpleNamespace(items=[self.pod])
        captured = await self.capture()
        await record_its_taskruns([captured], self.build)
        row = self.bq.client.insert_rows_json.call_args.args[1][0]
        self.assertFalse(row['success'])
        self.assertEqual({c['name']: c['log_output'] for c in row['containers']}, self.logs)

    async def test_success_without_warnings_is_stored_too(self):
        self.logs['step-report-json'] = '{"success":true,"components":[]}'
        await record_its_taskruns([await self.capture()], self.build)
        self.bq.client.insert_rows_json.assert_called_once()
        self.mirror.assert_called_once()

    async def test_one_missing_log_does_not_discard_other_steps_or_status(self):
        del self.logs['prepare']
        captured = await self.capture()
        with self.assertLogs('doozerlib.backend.konflux_taskruns', level='WARNING') as output:
            await record_its_taskruns([captured], self.build)
        self.assertEqual(
            [record.getMessage() for record in output.records],
            [
                'ITS logs partially saved to BigQuery for its-run',
                'ITS logs partially saved to Firestore for its-run',
            ],
        )
        row = self.bq.client.insert_rows_json.call_args.args[1][0]
        self.assertTrue(row['success'])
        self.assertIsNone(row['containers'][0]['log_output'])
        self.assertEqual(row['containers'][-1]['log_output'], self.report)

    async def test_pruned_pods_keep_cached_logs(self):
        self.pod_api.get.side_effect = RuntimeError('pod API unavailable')
        fallback = PipelineRunInfo(
            {'metadata': {'name': 'its-run'}},
            {
                self.pod['metadata']['name']: PodInfo(self.pod, self.logs),
            },
        )
        self.client.corev1_client.read_namespaced_pod_log.side_effect = RuntimeError('pod removed')
        captured = await self.capture(fallback)
        self.assertEqual(captured.get_pods()[0].get_log_content('step-report-json'), self.report)

    async def test_refresh_preserves_cached_log_when_reread_fails(self):
        fallback = PipelineRunInfo({}, {self.pod['metadata']['name']: PodInfo(self.pod, self.logs)})
        self.client.corev1_client.read_namespaced_pod_log.side_effect = RuntimeError('log unavailable')
        captured = await self.capture(fallback)
        self.assertEqual(captured.get_pods()[0].get_log_content('step-report-json'), self.report)

    async def test_running_and_waiting_steps_keep_partial_status(self):
        statuses = self.pod['status']['containerStatuses']
        statuses[0]['state'] = {'running': {'startedAt': '2026-12-12T12:00:00Z'}}
        statuses[1]['state'] = {'waiting': {'reason': 'PodInitializing'}}
        captured = await self.capture()
        await record_its_taskruns([captured], self.build)
        row = self.bq.client.insert_rows_json.call_args.args[1][0]
        self.assertFalse(row['success'])
        self.assertEqual(row['containers'][1]['log_output'], 'true')
        self.assertIsNone(row['containers'][2]['log_output'])
        self.assertEqual(self.client.corev1_client.read_namespaced_pod_log.call_count, 2)

    async def test_storage_failure_is_nonfatal_and_other_runs_are_attempted(self):
        captured = await self.capture()
        self.bq.client.insert_rows_json.side_effect = [RuntimeError('BigQuery unavailable'), []]
        await record_its_taskruns([captured, captured], self.build)
        self.assertEqual(self.bq.client.insert_rows_json.call_count, 2)
        self.mirror.assert_called_once()

    async def test_no_build_record_or_no_pods_does_not_write(self):
        captured = await self.capture()
        await record_its_taskruns([captured], None)
        self.pod_api.get.return_value = SimpleNamespace(items=[])
        await record_its_taskruns([await self.capture()], self.build)
        self.bq.client.insert_rows_json.assert_not_called()
        self.mirror.assert_not_called()
