import json
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, call, patch

import click
from pyartcd.pipelines.scheduled import schedule_tag_rpms as scheduler


class TestTagRpmSchedule(IsolatedAsyncioTestCase):
    @patch.object(scheduler.tekton, 'start_pipeline_run')
    @patch.object(scheduler, '_wait_for_terminal_run', side_effect=[False, True])
    async def test_waits_in_jenkins_order_and_reports_child_failures(self, wait: AsyncMock, start: MagicMock) -> None:
        calls = MagicMock()
        calls.attach_mock(start, 'start')
        calls.attach_mock(wait, 'wait')

        with self.assertRaisesRegex(click.ClickException, '4.22'):
            await scheduler._schedule_tag_rpms(MagicMock(dry_run=False), ('5.0', '4.22', '4.22'), 'art', 'tag-rpms-1')

        self.assertEqual(
            calls.mock_calls,
            [
                call.start(
                    'tag-rpms',
                    {'version': '4.22', 'dry-run': 'false', 'scheduled': 'true'},
                    namespace='art',
                    run_name='tag-rpms-1-4-22',
                    scheduler_job='art/tag-rpms-1',
                    pipeline_timeout='20m',
                    service_account='pipeline',
                ),
                call.wait('art', 'tag-rpms-1-4-22'),
                call.start(
                    'tag-rpms',
                    {'version': '5.0', 'dry-run': 'false', 'scheduled': 'true'},
                    namespace='art',
                    run_name='tag-rpms-1-5-0',
                    scheduler_job='art/tag-rpms-1',
                    pipeline_timeout='20m',
                    service_account='pipeline',
                ),
                call.wait('art', 'tag-rpms-1-5-0'),
            ],
        )

    @patch.object(scheduler.tekton, 'start_pipeline_run')
    async def test_dry_run_does_not_submit_pipeline_runs(self, start: MagicMock) -> None:
        await scheduler._schedule_tag_rpms(MagicMock(dry_run=True), ('4.22',), 'art', 'tag-rpms-1')

        start.assert_not_called()

    @patch.object(scheduler, '_wait_for_terminal_run', return_value=True)
    @patch.object(scheduler.tekton, 'start_pipeline_run')
    async def test_versions_are_processed_in_numeric_order(self, start: MagicMock, _wait: AsyncMock) -> None:
        await scheduler._schedule_tag_rpms(
            MagicMock(dry_run=False), ('5.10', '4.9', '5.2', '4.22'), 'art', 'tag-rpms-1'
        )

        self.assertEqual(
            [call.args[1]['version'] for call in start.call_args_list],
            ['4.9', '4.22', '5.2', '5.10'],
        )

    @patch.object(scheduler.tekton, 'start_pipeline_run')
    async def test_zero_padded_versions_are_rejected(self, start: MagicMock) -> None:
        with self.assertRaisesRegex(click.UsageError, '4.09'):
            await scheduler._schedule_tag_rpms(MagicMock(dry_run=False), ('4.9', '4.09'), 'art', 'tag-rpms-1')
        start.assert_not_called()

    @patch.object(scheduler.tekton, 'start_pipeline_run')
    @patch.object(scheduler, '_wait_for_terminal_run', side_effect=click.ClickException('unknown'))
    async def test_poll_failure_stops_remaining_versions(self, _wait: AsyncMock, start: MagicMock) -> None:
        with self.assertRaises(click.ClickException):
            await scheduler._schedule_tag_rpms(MagicMock(dry_run=False), ('4.22', '5.0'), 'art', 'tag-rpms-1')
        start.assert_called_once()

    @patch.object(scheduler.asyncio, 'sleep')
    @patch.object(scheduler.exectools, 'cmd_gather_async')
    async def test_wait_ignores_missing_and_nonterminal_conditions(self, get_run: AsyncMock, sleep: AsyncMock) -> None:
        get_run.side_effect = [
            (0, '{}', ''),
            (0, json.dumps({'status': {'conditions': [{'type': 'Succeeded', 'status': 'Unknown'}]}}), ''),
            (0, json.dumps({'status': {'conditions': [{'type': 'Succeeded', 'status': 'False'}]}}), ''),
        ]

        self.assertFalse(await scheduler._wait_for_terminal_run('art', 'tag-rpms-1-4-22'))
        self.assertEqual(sleep.await_count, 2)

    @patch.object(scheduler.asyncio, 'sleep')
    @patch.object(scheduler.exectools, 'cmd_gather_async')
    async def test_wait_retries_failed_status_polls(self, get_run: AsyncMock, sleep: AsyncMock) -> None:
        get_run.side_effect = [
            ChildProcessError('temporary API failure'),
            (0, json.dumps({'status': {'conditions': [{'type': 'Succeeded', 'status': 'True'}]}}), ''),
        ]

        self.assertTrue(await scheduler._wait_for_terminal_run('art', 'tag-rpms-1-4-22'))
        self.assertEqual(get_run.await_count, 2)
        sleep.assert_awaited_once_with(scheduler.STATUS_POLL_BACKOFF_SECONDS)

    @patch.object(scheduler.asyncio, 'sleep')
    @patch.object(scheduler.exectools, 'cmd_gather_async')
    async def test_wait_fails_after_bounded_poll_retries(self, get_run: AsyncMock, sleep: AsyncMock) -> None:
        get_run.side_effect = ChildProcessError('API unavailable')

        with self.assertRaisesRegex(click.ClickException, 'after 6 attempts'):
            await scheduler._wait_for_terminal_run('art', 'tag-rpms-1-4-22')

        self.assertEqual(get_run.await_count, scheduler.STATUS_POLL_RETRIES + 1)
        self.assertEqual(sleep.await_count, scheduler.STATUS_POLL_RETRIES)
