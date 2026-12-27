from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, patch

from pyartcd.pipelines import tag_rpms


class TestTagRpms(IsolatedAsyncioTestCase):
    @patch.object(tag_rpms, '_run_and_report')
    @patch.object(tag_rpms.util, 'get_freeze_automation', return_value='scheduled')
    @patch.object(tag_rpms.locks, 'get_run_lock_owner', return_value='a-tekton-run')
    @patch.object(tag_rpms.locks.LockManager, 'from_lock')
    async def test_scheduled_freeze_skips_tagging_and_releases_version_lock(
        self, from_lock: MagicMock, _lock_owner: MagicMock, freeze: AsyncMock, run: AsyncMock
    ) -> None:
        manager = from_lock.return_value
        manager.lock = AsyncMock(return_value=MagicMock())
        manager.destroy = AsyncMock()
        pipeline = MagicMock(group='openshift-4.22', data_path='build-data')
        pipeline.handle_failure = AsyncMock()
        runtime = MagicMock(dry_run=False, doozer_working='/tmp/doozer-working')

        await tag_rpms._run_from_tekton(pipeline, runtime, scheduled=True)

        manager.lock.assert_awaited_once_with(resource='lock:tag-rpms:4.22', lock_identifier='a-tekton-run')
        manager.lock.return_value.__aexit__.assert_awaited_once()
        manager.destroy.assert_awaited_once()
        freeze.assert_awaited_once_with(
            group='openshift-4.22', doozer_data_path='build-data', doozer_working='/tmp/doozer-working'
        )
        run.assert_not_awaited()
        pipeline.handle_failure.assert_not_awaited()

        await tag_rpms._run_from_tekton(pipeline, runtime, scheduled=False)

        run.assert_awaited_once_with(pipeline, runtime)
        pipeline.handle_failure.assert_not_awaited()

    @patch.object(tag_rpms, 'TagRPMsPipeline')
    async def test_dry_run_does_not_update_failure_counter(self, pipeline_class: MagicMock) -> None:
        pipeline = pipeline_class.return_value
        pipeline.run = AsyncMock()
        pipeline.handle_success = AsyncMock()
        runtime = MagicMock(dry_run=True)

        await tag_rpms._run_and_report(pipeline, runtime)

        pipeline.run.assert_awaited_once()
        pipeline.handle_success.assert_not_awaited()

    @patch.object(tag_rpms, 'TagRPMsPipeline')
    async def test_failed_dry_run_does_not_increment_failure_counter(self, pipeline_class: MagicMock) -> None:
        pipeline = pipeline_class.return_value
        pipeline.run = AsyncMock(side_effect=ChildProcessError)
        pipeline.handle_failure = AsyncMock()
        runtime = MagicMock(dry_run=True)

        with self.assertRaises(ChildProcessError):
            await tag_rpms._run_and_report(pipeline, runtime)

        pipeline.handle_failure.assert_not_awaited()

    @patch.object(tag_rpms, '_run_and_report')
    @patch.object(tag_rpms.util, 'get_freeze_automation', return_value='no')
    @patch.object(tag_rpms.locks, 'get_run_lock_owner', return_value='a-tekton-run')
    @patch.object(tag_rpms.locks.LockManager, 'from_lock')
    async def test_tekton_dry_run_uses_lock_and_freeze(
        self, from_lock: MagicMock, _lock_owner: MagicMock, _freeze: AsyncMock, run: AsyncMock
    ) -> None:
        manager = from_lock.return_value
        manager.lock = AsyncMock(return_value=MagicMock())
        manager.destroy = AsyncMock()
        pipeline = MagicMock(group='openshift-4.22', data_path='build-data')
        runtime = MagicMock(dry_run=True, doozer_working='/tmp/doozer-working')

        await tag_rpms._run_from_tekton(pipeline, runtime, scheduled=False)

        manager.lock.assert_awaited_once_with(resource='lock:tag-rpms:4.22', lock_identifier='a-tekton-run')
        run.assert_awaited_once_with(pipeline, runtime)

    async def test_dry_run_does_not_send_slack_notifications(self) -> None:
        pipeline = object.__new__(tag_rpms.TagRPMsPipeline)
        pipeline._runtime = MagicMock(dry_run=True)
        pipeline.group = 'openshift-4.22'
        pipeline.logger = MagicMock()
        pipeline.slack_client = MagicMock()
        pipeline.slack_client.say = AsyncMock()
        pipeline.tag_rpms = AsyncMock(return_value={'tagged': {'target': ['foo-1.0-1']}, 'untagged': {}})

        await pipeline.run()

        pipeline.slack_client.say.assert_not_awaited()

    async def test_live_run_sends_slack_notifications(self) -> None:
        pipeline = object.__new__(tag_rpms.TagRPMsPipeline)
        pipeline._runtime = MagicMock(dry_run=False)
        pipeline.group = 'openshift-4.22'
        pipeline.logger = MagicMock()
        pipeline.slack_client = MagicMock()
        pipeline.slack_client.say = AsyncMock()
        pipeline.tag_rpms = AsyncMock(return_value={'tagged': {'target': ['foo-1.0-1']}, 'untagged': {}})

        await pipeline.run()

        pipeline.slack_client.say.assert_awaited_once()

    @patch.object(tag_rpms, '_run_and_report')
    @patch.object(tag_rpms.util, 'get_freeze_automation', side_effect=ChildProcessError('build-data unavailable'))
    @patch.object(tag_rpms.locks, 'get_run_lock_owner', return_value='a-tekton-run')
    @patch.object(tag_rpms.locks.LockManager, 'from_lock')
    async def test_freeze_read_failure_uses_failure_counter(
        self, from_lock: MagicMock, _lock_owner: MagicMock, _freeze: AsyncMock, run: AsyncMock
    ) -> None:
        manager = from_lock.return_value
        manager.lock = AsyncMock(return_value=MagicMock())
        manager.destroy = AsyncMock()
        pipeline = MagicMock(group='openshift-4.22', data_path='build-data')
        pipeline.handle_failure = AsyncMock()
        runtime = MagicMock(dry_run=False, doozer_working='/tmp/doozer-working')

        with self.assertRaises(ChildProcessError):
            await tag_rpms._run_from_tekton(pipeline, runtime, scheduled=True)

        pipeline.handle_failure.assert_awaited_once()
        run.assert_not_awaited()

    @patch.object(tag_rpms, '_run_and_report')
    @patch.object(tag_rpms.util, 'get_freeze_automation', side_effect=ChildProcessError('build-data unavailable'))
    @patch.object(tag_rpms.locks, 'get_run_lock_owner', return_value='a-tekton-run')
    @patch.object(tag_rpms.locks.LockManager, 'from_lock')
    async def test_freeze_read_failure_dry_run_skips_failure_counter(
        self, from_lock: MagicMock, _lock_owner: MagicMock, _freeze: AsyncMock, run: AsyncMock
    ) -> None:
        manager = from_lock.return_value
        manager.lock = AsyncMock(return_value=MagicMock())
        manager.destroy = AsyncMock()
        pipeline = MagicMock(group='openshift-4.22', data_path='build-data')
        pipeline.handle_failure = AsyncMock()
        runtime = MagicMock(dry_run=True, doozer_working='/tmp/doozer-working')

        with self.assertRaises(ChildProcessError):
            await tag_rpms._run_from_tekton(pipeline, runtime, scheduled=True)

        pipeline.handle_failure.assert_not_awaited()
        run.assert_not_awaited()

    @patch.object(tag_rpms.util, 'get_freeze_automation', return_value='no')
    @patch.object(tag_rpms.locks, 'get_run_lock_owner', return_value='a-tekton-run')
    @patch.object(tag_rpms.locks.LockManager, 'from_lock')
    async def test_tagger_failure_is_not_counted_twice(
        self, from_lock: MagicMock, _lock_owner: MagicMock, _freeze: AsyncMock
    ) -> None:
        manager = from_lock.return_value
        manager.lock = AsyncMock(return_value=MagicMock())
        manager.destroy = AsyncMock()
        pipeline = MagicMock(group='openshift-4.22', data_path='build-data')
        pipeline.run = AsyncMock(side_effect=ChildProcessError('tagger failed'))
        pipeline.handle_failure = AsyncMock()
        runtime = MagicMock(dry_run=False, doozer_working='/tmp/doozer-working')

        with self.assertRaises(ChildProcessError):
            await tag_rpms._run_from_tekton(pipeline, runtime, scheduled=True)

        pipeline.handle_failure.assert_awaited_once()
