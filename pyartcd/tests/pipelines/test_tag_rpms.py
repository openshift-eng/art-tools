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
        runtime = MagicMock(doozer_working='/tmp/doozer-working')

        await tag_rpms._run_from_tekton(pipeline, runtime, scheduled=True)

        manager.lock.assert_awaited_once_with(resource='lock:tag-rpms:4.22', lock_identifier='a-tekton-run')
        manager.lock.return_value.__aexit__.assert_awaited_once()
        manager.destroy.assert_awaited_once()
        freeze.assert_awaited_once_with(
            group='openshift-4.22', doozer_data_path='build-data', doozer_working='/tmp/doozer-working'
        )
        run.assert_not_awaited()

        await tag_rpms._run_from_tekton(pipeline, runtime, scheduled=False)

        run.assert_awaited_once_with(pipeline, runtime)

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
