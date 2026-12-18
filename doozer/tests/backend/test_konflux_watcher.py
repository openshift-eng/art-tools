import asyncio
from unittest import IsolatedAsyncioTestCase
from unittest.mock import MagicMock, patch

from doozerlib.backend.konflux_watcher import KonfluxWatcher
from kubernetes.client import ApiException, Configuration
from kubernetes.dynamic.exceptions import UnauthorizedError


class TestKonfluxWatcher(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        # Drive individual polls without starting the background loop or doing API discovery.
        with patch('doozerlib.backend.konflux_watcher.DynamicClient'), patch('threading.Thread.start'):
            self.watcher = KonfluxWatcher('tenant', Configuration(), asyncio.get_running_loop())
        self.plrs = MagicMock()
        self.pods = MagicMock()
        self.watcher.dyn_client.resources.get.side_effect = lambda *, api_version, kind: (
            self.plrs if kind == 'PipelineRun' else self.pods
        )
        self.plr = MagicMock()
        self.plr.metadata.name = 'build'
        self.plr.to_dict.return_value = {'metadata': {'name': 'build'}}
        self.plrs.get.return_value.items = [self.plr]
        self.pods.get.return_value.items = []

    async def test_first_401_releases_all_waiters_and_fails_late_callers(self):
        self.watcher._poll_pipelineruns()
        waiters = asyncio.gather(
            self.watcher.wait_for_pipelinerun_termination('build'),
            self.watcher.wait_for_pipelinerun_termination('missing'),
            self.watcher.get_pipelinerun_info('missing'),
            return_exceptions=True,
        )
        await asyncio.sleep(0)
        self.assertEqual(len(self.watcher._waiter_events), 3)
        self.plrs.get.side_effect = UnauthorizedError(ApiException(status=401, reason='Unauthorized'))
        self.watcher._poll_pipelineruns()

        for error in await asyncio.wait_for(waiters, timeout=1):
            self.assertIsInstance(error, PermissionError)
            self.assertIn('401', str(error))
        self.assertTrue(self.watcher._stop_event.is_set())
        self.assertFalse(self.watcher._waiter_events)

        for lookup in (
            self.watcher.get_pipelinerun_info('build'),
            self.watcher.get_pipelinerun_infos(),
            self.watcher.wait_for_pipelinerun_termination('build'),
        ):
            with self.assertRaisesRegex(PermissionError, '401'):
                await asyncio.wait_for(lookup, timeout=1)
        self.assertFalse(self.watcher._waiter_events)

    async def test_401_listing_pods_is_fatal(self):
        self.pods.get.side_effect = ApiException(status=401)
        self.watcher._poll_pipelineruns()
        self.assertTrue(self.watcher._stop_event.is_set())

    async def test_401_reading_container_logs_is_fatal(self):
        self.pods.get.return_value.items = [
            {
                'metadata': {'name': 'pod'},
                'status': {
                    'phase': 'Failed',
                    'containerStatuses': [{'name': 'step', 'state': {'terminated': {'exitCode': 1}}}],
                },
            }
        ]
        with patch.object(self.watcher.corev1_client, 'read_namespaced_pod_log', side_effect=ApiException(status=401)):
            self.watcher._poll_pipelineruns()
        self.assertTrue(self.watcher._stop_event.is_set())

    async def test_401_cancelling_timed_out_run_is_fatal(self):
        self.plr.to_dict.return_value['metadata']['creationTimestamp'] = '2020-01-01T00:00:00Z'
        self.plrs.patch.side_effect = ApiException(status=401)
        self.watcher._poll_pipelineruns()
        self.assertTrue(self.watcher._stop_event.is_set())

    async def test_transient_error_allows_next_successful_poll(self):
        waiter = asyncio.create_task(self.watcher.wait_for_pipelinerun_termination('build'))
        await asyncio.sleep(0)
        self.plrs.get.side_effect = ApiException(status=503)
        self.watcher._poll_pipelineruns()
        self.assertFalse(self.watcher._stop_event.is_set())
        self.plrs.get.side_effect = None
        self.plr.to_dict.return_value['status'] = {'conditions': [{'type': 'Succeeded', 'status': 'True'}]}
        self.watcher._poll_pipelineruns()
        self.assertTrue((await asyncio.wait_for(waiter, timeout=1)).is_terminal())
