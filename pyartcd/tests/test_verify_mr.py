import asyncio
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from click.testing import CliRunner
from pyartcd.pipelines.verify_advisory_transition import verify_advisory_transition_cli
from pyartcd.pipelines.verify_cdn_push import verify_cdn_push_cli
from pyartcd.pipelines.verify_release import StepResult, StepStatus, VerifyReleaseResult, verify_release_cli
from pyartcd.pipelines.verify_stage_testing import verify_stage_testing_cli
from pyartcd.runtime import Runtime
from pyartcd.verify_common import report_verify_job_start
from requests.exceptions import Timeout

MODULE = "pyartcd.verify_common"
BUILD_URL = "https://jenkins.example.com/job/verify/42"
MR_URL = "https://gitlab.example.com/art/shipments/-/merge_requests/17"
COMMANDS = (
    (
        "pyartcd.pipelines.verify_release",
        verify_release_cli,
        "VerifyReleasePipeline",
        VerifyReleaseResult([StepResult("signatures", StepStatus.PASS)]),
        VerifyReleaseResult([StepResult("signatures", StepStatus.FAIL)]),
    ),
    (
        "pyartcd.pipelines.verify_cdn_push",
        verify_cdn_push_cli,
        "VerifyCdnPushPipeline",
        {"passed": True},
        {"passed": False, "failed": True},
    ),
    (
        "pyartcd.pipelines.verify_stage_testing",
        verify_stage_testing_cli,
        "StageTestingPipeline",
        {"passed": True, "state": "success"},
        {"passed": False, "state": "fail"},
    ),
    (
        "pyartcd.pipelines.verify_advisory_transition",
        verify_advisory_transition_cli,
        "VerifyAdvisoryTransitionPipeline",
        True,
        None,
    ),
)


class TestVerifyMrReporting(unittest.TestCase):
    def setUp(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.addCleanup(asyncio.set_event_loop, None)
        self.addCleanup(self.loop.close)
        self.runtime = Runtime({}, Path.cwd(), dry_run=False)
        self.enterContext(patch.dict("os.environ", {"BUILD_URL": BUILD_URL + "/"}))
        self.config = self.enterContext(
            patch(
                f"{MODULE}.util.load_group_config",
                new_callable=AsyncMock,
                return_value={"shipment": {"url": MR_URL}},
            )
        )
        self.gitlab = self.enterContext(patch(f"{MODULE}.GitLabClient.from_url"))
        self.comment = self.gitlab.return_value.add_mr_comment
        self.slack = self.enterContext(patch.object(self.runtime, "new_slack_client"))

    def invoke(self, command, report_to_mr=True):
        args = ["--version", "4.22", "--assembly", "4.22.9"]
        if report_to_mr:
            args.append("--report-to-mr")
        return CliRunner().invoke(command, args, obj=self.runtime)

    def report(self):
        self.loop.run_until_complete(report_verify_job_start(self.runtime, "4.22", "4.22.9"))

    def test_comment_contains_only_normalized_build_url(self):
        self.report()
        self.config.assert_awaited_once_with(group="openshift-4.22", assembly="4.22.9")
        self.gitlab.assert_called_once_with(MR_URL, timeout=60)
        self.comment.assert_called_once_with(MR_URL, BUILD_URL)
        self.slack.assert_not_called()

    def test_each_retry_creates_a_new_comment(self):
        self.report()
        with patch.dict("os.environ", {"BUILD_URL": BUILD_URL.replace("/42", "/43")}):
            self.report()
        self.assertEqual(self.comment.call_count, 2)
        self.assertEqual(
            [call.args[1] for call in self.comment.call_args_list], [BUILD_URL, BUILD_URL.replace("/42", "/43")]
        )

    def test_dry_run_does_not_load_config_or_initialize_gitlab(self):
        self.runtime.dry_run = True
        self.report()
        self.config.assert_not_called()
        self.gitlab.assert_not_called()

    def test_missing_build_url_does_not_resolve_or_contact_gitlab(self):
        with patch.dict("os.environ", {"BUILD_URL": ""}), self.assertLogs(MODULE, level="WARNING"):
            self.report()
        self.config.assert_not_called()
        self.gitlab.assert_not_called()

    def test_missing_shipment_mr_is_only_logged(self):
        self.config.return_value = {}
        with self.assertLogs(MODULE, level="WARNING"):
            self.report()
        self.gitlab.assert_not_called()

    def test_config_authentication_and_comment_errors_are_only_logged(self):
        for boundary in (self.config, self.gitlab, self.comment):
            with self.subTest(boundary=boundary):
                boundary.side_effect = RuntimeError("Reporting unavailable")
                with self.assertLogs(MODULE, level="WARNING"):
                    self.report()
                boundary.side_effect = None

    def test_reporting_defaults_off_for_all_workers_even_with_jenkins_env(self):
        for module, command, pipeline, success, _ in COMMANDS:
            with self.subTest(command=command.name):
                with patch(f"{module}.{pipeline}") as worker:
                    worker.return_value.run = AsyncMock(return_value=success)
                    result = self.invoke(command, report_to_mr=False)
                self.assertEqual(result.exit_code, 0, result.output)
        self.config.assert_not_called()
        self.gitlab.assert_not_called()
        self.slack.assert_not_called()

    def test_each_worker_comments_once_before_running_and_keeps_result(self):
        for module, command, pipeline, success, failed in COMMANDS:
            for outcome, exit_code in ((success, 0), (failed, 1)):
                if outcome is None:
                    continue
                with self.subTest(command=command.name, exit_code=exit_code):
                    self.comment.reset_mock()

                    async def run():
                        self.comment.assert_called_once_with(MR_URL, BUILD_URL)
                        return outcome

                    with patch(f"{module}.{pipeline}") as worker:
                        worker.return_value.run = AsyncMock(side_effect=run)
                        result = self.invoke(command)
                    self.assertEqual(result.exit_code, exit_code, result.output)
                    self.comment.assert_called_once_with(MR_URL, BUILD_URL)
        self.slack.assert_not_called()

    def test_worker_initialization_failure_keeps_start_link_and_original_error(self):
        for module, command, pipeline, _, _ in COMMANDS:
            with self.subTest(command=command.name):
                self.comment.reset_mock()
                error = OSError("Unable to initialize verification")

                def initialize(*args, **kwargs):
                    self.comment.assert_called_once_with(MR_URL, BUILD_URL)
                    raise error

                with patch(f"{module}.{pipeline}", side_effect=initialize):
                    result = self.invoke(command)
                self.assertIs(result.exception, error)
                self.comment.assert_called_once_with(MR_URL, BUILD_URL)

    def test_reporting_errors_preserve_success_failure_and_original_exception(self):
        for module, command, pipeline, success, failed in COMMANDS:
            error = TimeoutError("Verification timed out")
            for outcome, exception, exit_code in ((success, None, 0), (failed, None, 1), (None, error, 1)):
                if outcome is None and exception is None:
                    continue
                with self.subTest(command=command.name, exit_code=exit_code, exception=exception):
                    self.comment.reset_mock()
                    self.comment.side_effect = RuntimeError("GitLab unavailable")
                    with patch(f"{module}.{pipeline}") as worker, self.assertLogs(MODULE, level="WARNING"):
                        worker.return_value.run = AsyncMock(return_value=outcome, side_effect=exception)
                        result = self.invoke(command)
                    self.assertEqual(result.exit_code, exit_code, result.output)
                    if exception:
                        self.assertIs(result.exception, exception)
                    self.comment.assert_called_once_with(MR_URL, BUILD_URL)

    def test_auth_and_comment_timeouts_preserve_worker_results(self):
        for boundary in (self.gitlab, self.comment):
            boundary.side_effect = Timeout("GitLab request timed out")
            try:
                for module, command, pipeline, success, failed in COMMANDS:
                    error = RuntimeError("Verification failed")
                    for outcome, exception, exit_code in ((success, None, 0), (failed, None, 1), (None, error, 1)):
                        if outcome is None and exception is None:
                            continue
                        with self.subTest(
                            command=command.name, boundary=boundary, exit_code=exit_code, error=exception
                        ):
                            with patch(f"{module}.{pipeline}") as worker, self.assertLogs(MODULE, level="WARNING"):
                                worker.return_value.run = AsyncMock(return_value=outcome, side_effect=exception)
                                result = self.invoke(command)
                            self.assertEqual(result.exit_code, exit_code, result.output)
                            worker.return_value.run.assert_awaited_once()
                            if exception:
                                self.assertIs(result.exception, exception)
            finally:
                boundary.side_effect = None

    def test_dry_run_workers_never_comment_on_success_or_error(self):
        self.runtime.dry_run = True
        for module, command, pipeline, success, _ in COMMANDS:
            for error in (None, RuntimeError("Verification failed")):
                with self.subTest(command=command.name, error=error):
                    with patch(f"{module}.{pipeline}") as worker:
                        worker.return_value.run = AsyncMock(return_value=success, side_effect=error)
                        result = self.invoke(command)
                    self.assertEqual(result.exit_code, 1 if error else 0, result.output)
        self.config.assert_not_called()
        self.gitlab.assert_not_called()

    def test_started_noop_workers_still_get_one_start_link(self):
        for module, command, pipeline, result in (
            (
                COMMANDS[2][0],
                verify_stage_testing_cli,
                "StageTestingPipeline",
                {"passed": True, "already_passed": True},
            ),
            (COMMANDS[3][0], verify_advisory_transition_cli, "VerifyAdvisoryTransitionPipeline", False),
        ):
            with self.subTest(command=command.name):
                self.comment.reset_mock()
                with patch(f"{module}.{pipeline}") as worker:
                    worker.return_value.run = AsyncMock(return_value=result)
                    invocation = self.invoke(command)
                self.assertEqual(invocation.exit_code, 0, invocation.output)
                self.comment.assert_called_once_with(MR_URL, BUILD_URL)
        self.slack.assert_not_called()
