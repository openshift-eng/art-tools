import json
from unittest import TestCase
from unittest.mock import MagicMock, patch

from artcommonlib.assembly import AssemblyTypes
from click import ClickException
from click.testing import CliRunner
from elliottlib.cli.verify_stage_testing_cli import (
    LabelCheckResult,
    StageTestingResult,
    TriggerResult,
    _get_mr_labels,
    _handle_trigger,
    _parse_gitlab_mr_url,
    _set_mr_label,
    get_job_status,
    trigger_prow_job,
    verify_stage_testing_cli,
)


class TestStageTestingResult(TestCase):
    def test_success(self):
        r = StageTestingResult(job_id="abc", job_name="test", state="success")
        self.assertTrue(r.passed)
        self.assertFalse(r.failed)
        self.assertTrue(r.terminal)
        self.assertFalse(r.pending)

    def test_failure(self):
        r = StageTestingResult(job_id="abc", job_name="test", state="failure")
        self.assertFalse(r.passed)
        self.assertTrue(r.failed)
        self.assertTrue(r.terminal)

    def test_pending(self):
        r = StageTestingResult(job_id="abc", job_name="test", state="pending")
        self.assertFalse(r.passed)
        self.assertFalse(r.failed)
        self.assertFalse(r.terminal)
        self.assertTrue(r.pending)

    def test_aborted(self):
        r = StageTestingResult(job_id="abc", job_name="test", state="aborted")
        self.assertFalse(r.passed)
        self.assertTrue(r.failed)
        self.assertTrue(r.terminal)

    def test_error(self):
        r = StageTestingResult(job_id="abc", job_name="test", state="error")
        self.assertFalse(r.passed)
        self.assertTrue(r.failed)
        self.assertTrue(r.terminal)

    def test_to_dict(self):
        r = StageTestingResult(
            job_id="abc",
            job_name="test",
            state="success",
            url="https://prow.ci/view/123",
        )
        d = r.to_dict()
        self.assertEqual(d["job_id"], "abc")
        self.assertTrue(d["passed"])
        self.assertTrue(d["terminal"])
        self.assertEqual(d["url"], "https://prow.ci/view/123")
        self.assertFalse(d["label_added"])

    def test_to_dict_with_label(self):
        r = StageTestingResult(job_id="abc", job_name="test", state="success", label_added=True)
        d = r.to_dict()
        self.assertTrue(d["label_added"])

    def test_render_text(self):
        r = StageTestingResult(
            job_id="abc",
            job_name="test",
            state="success",
            url="https://prow.ci/view/123",
        )
        text = r.render_text()
        self.assertIn("SUCCESS", text)
        self.assertIn("abc", text)
        self.assertIn("https://prow.ci/view/123", text)

    def test_render_text_with_label(self):
        r = StageTestingResult(job_id="abc", job_name="test", state="success", label_added=True)
        text = r.render_text()
        self.assertIn("stage-testing-success", text)

    def test_render_text_with_fail_label(self):
        r = StageTestingResult(job_id="abc", job_name="test", state="failure", label_added=True)
        text = r.render_text()
        self.assertIn("stage-testing-fail", text)

    def test_render_text_with_triggered_label(self):
        r = StageTestingResult(job_id="abc", job_name="test", state="pending", label_added=True)
        text = r.render_text()
        self.assertIn("stage-testing-triggered", text)

    def test_label_error(self):
        r = StageTestingResult(job_id="abc", job_name="test", state="success", label_error="connection refused")
        self.assertFalse(r.passed)
        self.assertTrue(r.failed)
        self.assertTrue(r.terminal)
        d = r.to_dict()
        self.assertEqual(d["label_error"], "connection refused")
        self.assertFalse(d["passed"])
        text = r.render_text()
        self.assertIn("Label update failed", text)


class TestLabelCheckResult(TestCase):
    def test_success(self):
        r = LabelCheckResult(state="success", mr_url="https://gitlab/mr/1")
        self.assertTrue(r.passed)
        self.assertFalse(r.failed)
        d = r.to_dict()
        self.assertTrue(d["passed"])
        self.assertEqual(d["state"], "success")

    def test_fail(self):
        r = LabelCheckResult(state="fail", mr_url="https://gitlab/mr/1")
        self.assertFalse(r.passed)
        self.assertTrue(r.failed)
        self.assertIn("FAIL", r.render_text())

    def test_triggered(self):
        r = LabelCheckResult(state="triggered", mr_url="https://gitlab/mr/1")
        self.assertFalse(r.passed)
        self.assertTrue(r.failed)
        self.assertIn("PENDING", r.render_text())

    def test_not_started(self):
        r = LabelCheckResult(state="not_started", mr_url="https://gitlab/mr/1")
        self.assertFalse(r.passed)
        self.assertTrue(r.failed)
        self.assertIn("NOT STARTED", r.render_text())

    def test_render_text_success(self):
        r = LabelCheckResult(state="success", mr_url="https://gitlab/mr/1")
        text = r.render_text()
        self.assertIn("PASS", text)


class TestParseGitlabMrUrl(TestCase):
    def test_valid_url(self):
        url = "https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data/-/merge_requests/456"
        base, project, iid = _parse_gitlab_mr_url(url)
        self.assertEqual(base, "https://gitlab.cee.redhat.com")
        self.assertEqual(project, "hybrid-platforms/art/ocp-shipment-data")
        self.assertEqual(iid, "456")

    def test_invalid_url(self):
        with self.assertRaises(ClickException):
            _parse_gitlab_mr_url("https://example.com/not-a-mr")


class TestGetJobStatus(TestCase):
    @patch("elliottlib.cli.verify_stage_testing_cli._get_session")
    def test_get_status_success(self, mock_session):
        prow_yaml = """
status:
  state: success
  url: https://prow.ci.openshift.org/view/gs/test-platform-results/logs/job/123
  startTime: "2026-09-30T10:00:00Z"
  completionTime: "2026-09-30T12:00:00Z"
spec:
  job: periodic-ci-openshift-openshift-tests-private-release-4.22-stage-testing-e2e-aws-ipi
"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.text = prow_yaml
        mock_session.return_value.get.return_value = mock_response

        result = get_job_status("job-123")

        self.assertEqual(result.job_id, "job-123")
        self.assertEqual(result.state, "success")
        self.assertTrue(result.passed)
        self.assertFalse(result.failed)

    @patch("elliottlib.cli.verify_stage_testing_cli._get_session")
    def test_get_status_pending(self, mock_session):
        prow_yaml = """
status:
  state: pending
  url: https://prow.ci.openshift.org/view/gs/test-platform-results/logs/job/123
  startTime: "2026-09-30T10:00:00Z"
spec:
  job: periodic-ci-openshift-openshift-tests-private-release-4.22-stage-testing-e2e-aws-ipi
"""
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.text = prow_yaml
        mock_session.return_value.get.return_value = mock_response

        result = get_job_status("job-123")
        self.assertTrue(result.pending)
        self.assertFalse(result.failed)
        self.assertIsNone(result.completion_time)

    @patch("elliottlib.cli.verify_stage_testing_cli._get_session")
    def test_get_status_http_error(self, mock_session):
        mock_response = MagicMock()
        mock_response.status_code = 404
        mock_response.reason = "Not Found"
        mock_session.return_value.get.return_value = mock_response

        with self.assertRaises(ClickException):
            get_job_status("nonexistent")

    @patch("elliottlib.cli.verify_stage_testing_cli._get_session")
    def test_get_status_empty_response(self, mock_session):
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.text = ""
        mock_session.return_value.get.return_value = mock_response

        with self.assertRaises(ClickException):
            get_job_status("job-123")


class TestGetMrLabels(TestCase):
    @patch("elliottlib.cli.verify_stage_testing_cli._get_gitlab_headers")
    @patch("elliottlib.cli.verify_stage_testing_cli._get_session")
    def test_returns_labels(self, mock_session, mock_headers):
        mock_headers.return_value = {"PRIVATE-TOKEN": "token"}
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"labels": ["stage-testing-success", "other"]}
        mock_session.return_value.get.return_value = mock_response

        result = _get_mr_labels("https://gitlab.cee.redhat.com/group/project/-/merge_requests/1")
        self.assertEqual(result, ["stage-testing-success", "other"])

    @patch("elliottlib.cli.verify_stage_testing_cli._get_gitlab_headers")
    @patch("elliottlib.cli.verify_stage_testing_cli._get_session")
    def test_empty_labels(self, mock_session, mock_headers):
        mock_headers.return_value = {"PRIVATE-TOKEN": "token"}
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"labels": []}
        mock_session.return_value.get.return_value = mock_response

        result = _get_mr_labels("https://gitlab.cee.redhat.com/group/project/-/merge_requests/1")
        self.assertEqual(result, [])


class TestSetMrLabel(TestCase):
    @patch("elliottlib.cli.verify_stage_testing_cli.GitLabClient.from_url")
    def test_replaces_other_stage_testing_labels_for_every_state(self, from_url):
        mr_url = "https://gitlab.example.com/group/project/-/merge_requests/1"
        labels = {"stage-testing-triggered", "stage-testing-success", "stage-testing-fail"}
        for label in sorted(labels):
            with self.subTest(label=label):
                from_url.reset_mock()
                _set_mr_label(mr_url, label)
                from_url.assert_called_once_with(mr_url)
                from_url.return_value.add_mr_labels.assert_called_once_with(
                    mr_url, [label], remove_labels=sorted(labels - {label})
                )

    @patch("elliottlib.cli.verify_stage_testing_cli.GitLabClient.from_url")
    def test_label_update_error_is_propagated(self, from_url):
        from_url.return_value.add_mr_labels.side_effect = RuntimeError("403 Forbidden")
        with self.assertRaisesRegex(RuntimeError, "403 Forbidden"):
            _set_mr_label("https://gitlab.example.com/group/project/-/merge_requests/1", "stage-testing-success")


class TestTriggerResult(TestCase):
    def test_triggered(self):
        result = TriggerResult(job_id="job-123", job_name="test-job")
        self.assertTrue(result.passed)
        d = result.to_dict()
        self.assertEqual(d["job_id"], "job-123")
        self.assertEqual(d["job_name"], "test-job")

    def test_empty(self):
        result = TriggerResult()
        self.assertFalse(result.passed)

    def test_render_text(self):
        result = TriggerResult(job_id="job-123", job_name="test-job")
        text = result.render_text()
        self.assertIn("TRIGGERED", text)
        self.assertIn("job-123", text)


class TestTriggerProwJob(TestCase):
    @patch("elliottlib.cli.verify_stage_testing_cli._get_session")
    @patch.dict("os.environ", {"GANGWAY_TOKEN": "test-token"})
    def test_trigger_success(self, mock_session):
        mock_response = MagicMock()
        mock_response.status_code = 200
        mock_response.json.return_value = {"id": "job-456"}
        mock_session.return_value.post.return_value = mock_response

        job_id, job_name = trigger_prow_job("4.22", "4.22.9")

        self.assertEqual(job_id, "job-456")
        self.assertIn("4.22-stage-testing", job_name)
        call_kwargs = mock_session.return_value.post.call_args
        self.assertEqual(
            call_kwargs.kwargs["url"],
            "https://gangway-ci.apps.master.ci.devcluster.openshift.com/v1/executions/"
            "periodic-ci-openshift-openshift-tests-private-release-4.22-stage-testing-e2e-aws-ipi",
        )
        data = call_kwargs.kwargs["json"]
        self.assertEqual(
            data["pod_spec_options"]["envs"]["RELEASE_IMAGE_LATEST"],
            "quay.io/openshift-release-dev/ocp-release:4.22.9-x86_64",
        )

    @patch("elliottlib.cli.verify_stage_testing_cli._get_session")
    @patch.dict("os.environ", {"GANGWAY_TOKEN": "test-token"})
    def test_trigger_http_error(self, mock_session):
        mock_response = MagicMock()
        mock_response.status_code = 403
        mock_response.reason = "Forbidden"
        mock_session.return_value.post.return_value = mock_response

        with self.assertRaises(ClickException):
            trigger_prow_job("4.22", "4.22.9")

    @patch("elliottlib.cli.verify_stage_testing_cli._get_session")
    @patch.dict("os.environ", {}, clear=False)
    def test_trigger_no_token(self, mock_session):
        import os

        os.environ.pop("GANGWAY_TOKEN", None)

        with self.assertRaises(ClickException):
            trigger_prow_job("4.22", "4.22.9")


class TestStageTestingDryRun(TestCase):
    def setUp(self):
        self.runtime = MagicMock(group="openshift-4.22", assembly="4.22.9", assembly_type=AssemblyTypes.STANDARD)
        module = "elliottlib.cli.verify_stage_testing_cli"
        self.enterContext(patch(f"{module}.get_assembly_shipment_url", return_value="https://gitlab/mr/1"))
        self.labels = self.enterContext(patch(f"{module}._get_mr_labels", return_value=["stage-release-success"]))
        self.trigger = self.enterContext(patch(f"{module}.trigger_prow_job"))
        self.set_label = self.enterContext(patch(f"{module}._set_mr_label"))

    def invoke(self, *args):
        result = CliRunner().invoke(verify_stage_testing_cli, [*args, "--dry-run"], obj=self.runtime)
        self.trigger.assert_not_called()
        self.set_label.assert_not_called()
        return result

    def test_preview_trigger(self):
        result = self.invoke("--trigger", "-o", "json")
        self.assertEqual(result.exit_code, 0, result.output)
        preview = json.loads(result.stdout)
        self.assertTrue(preview["dry_run"])
        self.assertNotIn("job_id", preview)
        self.assertIn("release-4.22-stage-testing", preview["job_name"])
        self.assertEqual(preview["payload_url"], "quay.io/openshift-release-dev/ocp-release:4.22.9-x86_64")
        text = self.invoke("--trigger")
        self.assertIn("Would trigger Prow job", text.stdout)
        self.assertIn(preview["payload_url"], text.stdout)

    def test_preview_requires_stage_release(self):
        self.labels.return_value = []
        result = self.invoke("--trigger")
        self.assertEqual(result.exit_code, 1)
        self.assertIn("stage-release-success", result.output)

    @patch("elliottlib.cli.verify_stage_testing_cli.get_job_status")
    def test_job_check_preserves_status_without_updating_labels(self, status):
        for state, rc in (("pending", 0), ("success", 0), ("failure", 1)):
            with self.subTest(state=state):
                status.return_value = StageTestingResult(job_id="job-1", state=state)
                result = self.invoke("--job-id", "job-1", "-o", "json")
                self.assertEqual(result.exit_code, rc, result.output)
                data = json.loads(result.stdout)
                self.assertEqual(data["state"], state)
                self.assertFalse(data["label_added"])


class TestHandleTrigger(TestCase):
    @patch("elliottlib.cli.verify_stage_testing_cli.handle_verify_result")
    @patch("elliottlib.cli.verify_stage_testing_cli._set_mr_label", side_effect=Exception("GitLab timeout"))
    @patch(
        "elliottlib.cli.verify_stage_testing_cli.trigger_prow_job", return_value=("job-789", "periodic-stage-testing")
    )
    @patch("elliottlib.cli.verify_stage_testing_cli._get_mr_labels", return_value=["stage-release-success"])
    @patch(
        "elliottlib.cli.verify_stage_testing_cli.get_assembly_shipment_url",
        return_value="https://gitlab.example.com/project/-/merge_requests/1",
    )
    def test_label_failure_still_returns_trigger_result(
        self, mock_shipment_url, mock_labels, mock_trigger, mock_set_label, mock_handle
    ):
        runtime = MagicMock()
        runtime.group = "openshift-4.22"
        runtime.assembly = "4.22.9"
        runtime.assembly_type = AssemblyTypes.STANDARD

        _handle_trigger(runtime, "json")

        mock_trigger.assert_called_once_with("4.22", "4.22.9")
        result = mock_handle.call_args[0][0]
        self.assertIsInstance(result, TriggerResult)
        self.assertEqual(result.job_id, "job-789")

    @patch("elliottlib.cli.verify_stage_testing_cli._set_mr_label")
    @patch(
        "elliottlib.cli.verify_stage_testing_cli.trigger_prow_job",
        side_effect=ClickException("Gangway HTTP 500"),
    )
    @patch("elliottlib.cli.verify_stage_testing_cli._get_mr_labels")
    @patch(
        "elliottlib.cli.verify_stage_testing_cli.get_assembly_shipment_url",
        return_value="https://gitlab.example.com/project/-/merge_requests/1",
    )
    def test_trigger_error_records_failure_and_preserves_original_error(
        self, mock_shipment_url, mock_labels, mock_trigger, mock_set_label
    ):
        runtime = MagicMock(group="openshift-4.23", assembly="4.23.0", assembly_type=AssemblyTypes.STANDARD)
        for previous_success, label_error in [(False, None), (False, RuntimeError("GitLab failed")), (True, None)]:
            with self.subTest(previous_success=previous_success, label_error=label_error):
                mock_labels.return_value = ["stage-release-success"]
                if previous_success:
                    mock_labels.return_value.append("stage-testing-success")
                mock_set_label.reset_mock()
                mock_set_label.side_effect = label_error

                with self.assertRaisesRegex(ClickException, "Gangway HTTP 500"):
                    _handle_trigger(runtime, "json")

                mock_set_label.assert_called_once_with(mock_shipment_url.return_value, "stage-testing-fail")
