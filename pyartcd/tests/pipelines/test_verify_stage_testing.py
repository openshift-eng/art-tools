import asyncio
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, MagicMock, patch

from click.testing import CliRunner
from pyartcd.pipelines.verify_stage_testing import StageTestingPipeline, verify_stage_testing_cli
from pyartcd.runtime import Runtime


class TestStageTestingPipeline(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.runtime = MagicMock(dry_run=False)
        self.runtime.working_dir = MagicMock()
        self.runtime.working_dir.__truediv__ = MagicMock(return_value=MagicMock(mkdir=MagicMock()))

    @patch("pyartcd.pipelines.verify_stage_testing.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_run_already_passed(self, mock_gather):
        label_result = json.dumps(
            {
                "passed": True,
                "state": "success",
                "mr_url": "https://example.com/mr/1",
            }
        )
        mock_gather.return_value = (0, label_result, "")

        pipeline = StageTestingPipeline(runtime=self.runtime, version="4.22", assembly="4.22.9")
        result = await pipeline.run()

        self.assertTrue(result["passed"])
        self.assertTrue(result["already_passed"])
        mock_gather.assert_called_once()

    @patch("pyartcd.pipelines.verify_stage_testing.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_run_trigger_then_immediate_success(self, mock_gather):
        label_result = json.dumps({"passed": False, "state": "not_started", "mr_url": ""})
        trigger_result = json.dumps({"job_id": "job-123", "job_name": "test-job"})
        job_result = json.dumps(
            {
                "job_id": "job-123",
                "job_name": "test-job",
                "state": "success",
                "passed": True,
                "terminal": True,
                "label_added": True,
            }
        )
        mock_gather.side_effect = [
            (1, label_result, ""),
            (0, trigger_result, ""),
            (0, job_result, ""),
        ]

        pipeline = StageTestingPipeline(runtime=self.runtime, version="4.22", assembly="4.22.9")
        result = await pipeline.run()

        self.assertTrue(result["passed"])
        self.assertEqual(result["state"], "success")
        self.assertEqual(mock_gather.call_count, 3)

    @patch("pyartcd.pipelines.verify_stage_testing.asyncio.sleep", new_callable=AsyncMock)
    @patch("pyartcd.pipelines.verify_stage_testing.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_run_poll_then_success(self, mock_gather, mock_sleep):
        label_result = json.dumps({"passed": False, "state": "not_started", "mr_url": ""})
        trigger_result = json.dumps({"job_id": "job-123", "job_name": "test-job"})
        pending_result = json.dumps(
            {
                "job_id": "job-123",
                "job_name": "test-job",
                "state": "pending",
                "passed": False,
                "terminal": False,
            }
        )
        success_result = json.dumps(
            {
                "job_id": "job-123",
                "job_name": "test-job",
                "state": "success",
                "passed": True,
                "terminal": True,
                "label_added": True,
            }
        )
        mock_gather.side_effect = [
            (1, label_result, ""),
            (0, trigger_result, ""),
            (1, pending_result, ""),
            (0, success_result, ""),
        ]

        pipeline = StageTestingPipeline(runtime=self.runtime, version="4.22", assembly="4.22.9", poll_interval=10)
        result = await pipeline.run()

        self.assertTrue(result["passed"])
        self.assertEqual(mock_sleep.call_count, 1)

    @patch("pyartcd.pipelines.verify_stage_testing.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_run_trigger_then_failure(self, mock_gather):
        label_result = json.dumps({"passed": False, "state": "not_started", "mr_url": ""})
        trigger_result = json.dumps({"job_id": "job-123", "job_name": "test-job"})
        job_result = json.dumps(
            {
                "job_id": "job-123",
                "job_name": "test-job",
                "state": "failure",
                "passed": False,
                "terminal": True,
            }
        )
        mock_gather.side_effect = [
            (1, label_result, ""),
            (0, trigger_result, ""),
            (1, job_result, ""),
        ]

        pipeline = StageTestingPipeline(runtime=self.runtime, version="4.22", assembly="4.22.9")
        result = await pipeline.run()

        self.assertFalse(result["passed"])
        self.assertEqual(result["state"], "failure")

    @patch("pyartcd.pipelines.verify_stage_testing.asyncio.sleep", new_callable=AsyncMock)
    @patch("pyartcd.pipelines.verify_stage_testing.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_run_timeout(self, mock_gather, mock_sleep):
        label_result = json.dumps({"passed": False, "state": "not_started", "mr_url": ""})
        trigger_result = json.dumps({"job_id": "job-123", "job_name": "test-job"})
        pending_result = json.dumps(
            {
                "job_id": "job-123",
                "job_name": "test-job",
                "state": "pending",
                "passed": False,
                "terminal": False,
            }
        )
        mock_gather.side_effect = [
            (1, label_result, ""),
            (0, trigger_result, ""),
            (1, pending_result, ""),
            (1, pending_result, ""),
            (1, pending_result, ""),
        ]

        pipeline = StageTestingPipeline(
            runtime=self.runtime, version="4.22", assembly="4.22.9", poll_interval=10, timeout=25
        )

        with self.assertRaises(TimeoutError):
            await pipeline.run()

    @patch("pyartcd.pipelines.verify_stage_testing.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_commands_built_correctly(self, mock_gather):
        label_result = json.dumps({"passed": False, "state": "not_started", "mr_url": ""})
        trigger_result = json.dumps({"job_id": "job-123", "job_name": "test-job"})
        job_result = json.dumps(
            {
                "job_id": "job-123",
                "job_name": "test-job",
                "state": "success",
                "passed": True,
                "terminal": True,
            }
        )
        mock_gather.side_effect = [
            (1, label_result, ""),
            (0, trigger_result, ""),
            (0, job_result, ""),
        ]

        pipeline = StageTestingPipeline(runtime=self.runtime, version="4.22", assembly="4.22.9")
        await pipeline.run()

        label_cmd = mock_gather.call_args_list[0].args[0]
        self.assertIn("verify-stage-testing", label_cmd)
        self.assertNotIn("--trigger", label_cmd)
        self.assertNotIn("--job-id", label_cmd)

        trigger_cmd = mock_gather.call_args_list[1].args[0]
        self.assertIn("verify-stage-testing", trigger_cmd)
        self.assertIn("--trigger", trigger_cmd)

        check_cmd = mock_gather.call_args_list[2].args[0]
        self.assertIn("--job-id=job-123", check_cmd)

    @patch("pyartcd.pipelines.verify_stage_testing.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_run_retrigger_after_fail(self, mock_gather):
        label_result = json.dumps({"passed": False, "state": "fail", "mr_url": "https://example.com/mr/1"})
        trigger_result = json.dumps({"job_id": "job-456", "job_name": "test-job"})
        job_result = json.dumps(
            {
                "job_id": "job-456",
                "job_name": "test-job",
                "state": "success",
                "passed": True,
                "terminal": True,
                "label_added": True,
            }
        )
        mock_gather.side_effect = [
            (1, label_result, ""),
            (0, trigger_result, ""),
            (0, job_result, ""),
        ]

        pipeline = StageTestingPipeline(runtime=self.runtime, version="4.22", assembly="4.22.9")
        result = await pipeline.run()

        self.assertTrue(result["passed"])
        self.assertEqual(mock_gather.call_count, 3)

    @patch("pyartcd.pipelines.verify_stage_testing.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_run_retrigger_after_triggered(self, mock_gather):
        label_result = json.dumps({"passed": False, "state": "triggered", "mr_url": "https://example.com/mr/1"})
        trigger_result = json.dumps({"job_id": "job-789", "job_name": "test-job"})
        job_result = json.dumps(
            {
                "job_id": "job-789",
                "job_name": "test-job",
                "state": "success",
                "passed": True,
                "terminal": True,
                "label_added": True,
            }
        )
        mock_gather.side_effect = [
            (1, label_result, ""),
            (0, trigger_result, ""),
            (0, job_result, ""),
        ]

        pipeline = StageTestingPipeline(runtime=self.runtime, version="4.22", assembly="4.22.9")
        result = await pipeline.run()

        self.assertTrue(result["passed"])
        self.assertEqual(mock_gather.call_count, 3)

    @patch("pyartcd.pipelines.verify_stage_testing.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_label_check_failure_raises(self, mock_gather):
        mock_gather.return_value = (1, "", "some error")

        pipeline = StageTestingPipeline(runtime=self.runtime, version="4.22", assembly="4.22.9")

        with self.assertRaises(RuntimeError):
            await pipeline.run()


if __name__ == "__main__":
    unittest.main()


class TestStageTestingDryRun(unittest.TestCase):
    def setUp(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self.addCleanup(asyncio.set_event_loop, None)
        self.addCleanup(loop.close)
        self.runtime = Runtime({}, Path(self.enterContext(TemporaryDirectory())), dry_run=True)

    @patch("pyartcd.pipelines.verify_stage_testing.exectools.cmd_gather_async", new_callable=AsyncMock)
    def test_preview_never_polls(self, gather):
        preview = {"dry_run": True, "job_name": "test-job", "payload_url": "quay.io/example:4.22.9"}
        for state in ("not_started", "triggered", "fail", "success"):
            for output in ("text", "json"):
                with self.subTest(state=state, output=output):
                    passed = state == "success"
                    labels = {"passed": passed, "state": state}
                    gather.reset_mock()
                    gather.side_effect = [(0 if passed else 1, json.dumps(labels), ""), (0, json.dumps(preview), "")]
                    result = CliRunner().invoke(
                        verify_stage_testing_cli,
                        ["--version", "4.22", "--assembly", "4.22.9", "-o", output],
                        obj=self.runtime,
                    )
                    self.assertEqual(result.exit_code, 0 if passed else 1, result.output)
                    self.assertEqual(gather.await_count, 1 if passed else 2)
                    self.assertEqual(gather.await_args_list[0].args[0][-3:], ["verify-stage-testing", "-o", "json"])
                    if not passed:
                        self.assertEqual(
                            gather.await_args.args[0][-5:],
                            ["verify-stage-testing", "--trigger", "-o", "json", "--dry-run"],
                        )
                    if output == "json":
                        data = json.loads(result.stdout)
                        self.assertEqual(data["passed"], passed)
                        self.assertEqual(data["state"], state)
                        if not passed:
                            self.assertEqual(data, {**labels, **preview})
                    else:
                        self.assertIn("ALREADY PASSED" if passed else "Would trigger Prow job: test-job", result.stdout)
                        self.assertNotIn("Job ID:", result.stdout)
