import asyncio
import json
from unittest.mock import MagicMock, patch

import pytest

from pyartcd import tekton


class TestIsTektonContext:
    """Test is_tekton_context() detection logic."""

    def test_tekton_context_both_vars_present(self, monkeypatch):
        """When both TASKRUN_NAME and TEKTON_PIPELINERUN_NAME are set, return True."""
        monkeypatch.setenv("TASKRUN_NAME", "my-task-run")
        monkeypatch.setenv("TEKTON_PIPELINERUN_NAME", "my-pipeline-run")
        assert tekton.is_tekton_context() is True

    def test_jenkins_context_no_vars(self, monkeypatch):
        """When neither env var is set, return False (Jenkins context)."""
        monkeypatch.delenv("TASKRUN_NAME", raising=False)
        monkeypatch.delenv("TEKTON_PIPELINERUN_NAME", raising=False)
        assert tekton.is_tekton_context() is False

    def test_jenkins_context_only_taskrun(self, monkeypatch):
        """When only TASKRUN_NAME is set, return False (incomplete Tekton config)."""
        monkeypatch.setenv("TASKRUN_NAME", "my-task-run")
        monkeypatch.delenv("TEKTON_PIPELINERUN_NAME", raising=False)
        assert tekton.is_tekton_context() is False

    def test_jenkins_context_only_pipelinerun(self, monkeypatch):
        """When only TEKTON_PIPELINERUN_NAME is set, return False (incomplete Tekton config)."""
        monkeypatch.delenv("TASKRUN_NAME", raising=False)
        monkeypatch.setenv("TEKTON_PIPELINERUN_NAME", "my-pipeline-run")
        assert tekton.is_tekton_context() is False

    def test_jenkins_context_empty_strings(self, monkeypatch):
        """When vars are set to empty strings, return False."""
        monkeypatch.setenv("TASKRUN_NAME", "")
        monkeypatch.setenv("TEKTON_PIPELINERUN_NAME", "")
        assert tekton.is_tekton_context() is False

    def test_tekton_context_with_empty_taskrun(self, monkeypatch):
        """When TASKRUN_NAME is empty but TEKTON_PIPELINERUN_NAME is set, return False."""
        monkeypatch.setenv("TASKRUN_NAME", "")
        monkeypatch.setenv("TEKTON_PIPELINERUN_NAME", "my-pipeline-run")
        assert tekton.is_tekton_context() is False

    def test_tekton_context_with_empty_pipelinerun(self, monkeypatch):
        """When TEKTON_PIPELINERUN_NAME is empty but TASKRUN_NAME is set, return False."""
        monkeypatch.setenv("TASKRUN_NAME", "my-task-run")
        monkeypatch.setenv("TEKTON_PIPELINERUN_NAME", "")
        assert tekton.is_tekton_context() is False


class TestGetCurrentPipelineRunName:
    """Test get_current_pipelinerun_name() function."""

    def test_returns_name_when_set(self, monkeypatch):
        """Return the PipelineRun name when TEKTON_PIPELINERUN_NAME is set."""
        monkeypatch.setenv("TEKTON_PIPELINERUN_NAME", "my-pipeline-run-abc123")
        assert tekton.get_current_pipelinerun_name() == "my-pipeline-run-abc123"

    def test_returns_none_when_not_set(self, monkeypatch):
        """Return None when TEKTON_PIPELINERUN_NAME is not set."""
        monkeypatch.delenv("TEKTON_PIPELINERUN_NAME", raising=False)
        assert tekton.get_current_pipelinerun_name() is None

    def test_returns_none_when_empty(self, monkeypatch):
        """Return None when TEKTON_PIPELINERUN_NAME is empty string."""
        monkeypatch.setenv("TEKTON_PIPELINERUN_NAME", "")
        assert tekton.get_current_pipelinerun_name() is None


class TestStartPipelineRunLineage:
    @pytest.fixture(autouse=True)
    def context(self, monkeypatch):
        monkeypatch.setenv('TASKRUN_NAMESPACE', 'art-test-tenant')
        monkeypatch.setenv('TEKTON_PIPELINERUN_NAME', 'new-scan')
        monkeypatch.setenv('TEKTON_PIPELINE_NAME', 'layered-products-scan')
        monkeypatch.setenv('TEKTON_CONSOLE_URL', 'https://console.example')

    def create(self, **kwargs):
        with patch.object(tekton.subprocess, 'run', return_value=MagicMock(stdout='build-fbc-retry created')) as oc:
            assert tekton.start_pipeline_run('build-fbc', {'group': 'test-1.0'}, **kwargs) == 'build-fbc-retry'
        return json.loads(oc.call_args.kwargs['input'])['metadata']

    def test_normal_trigger_still_uses_current_parent(self):
        metadata = self.create()
        assert metadata['labels']['art.openshift.io/parent-pipelinerun'] == 'new-scan'
        assert metadata['labels']['art.openshift.io/parent-pipeline'] == 'layered-products-scan'

    def test_scheduler_job_is_recorded_as_provenance(self):
        metadata = self.create(scheduler_job='art-test-tenant/scheduler-12345')
        assert metadata['annotations']['art.openshift.io/scheduler-job'] == 'art-test-tenant/scheduler-12345'
        assert 'ownerReferences' not in metadata

    def test_recovery_uses_original_parent_and_retry_uid(self):
        parent = {
            'metadata': {'name': 'original-bundle', 'namespace': 'art-test-tenant'},
            'spec': {'pipelineRef': {'name': 'olm-bundle-konflux'}},
        }
        original = {
            'metadata': {'name': 'failed-fbc', 'namespace': 'art-test-tenant', 'uid': 'original-uid'},
            'spec': {'pipelineRef': {'name': 'build-fbc'}},
        }
        metadata = self.create(parent_run=parent, rebuilt_from=original, use_current_parent=False)
        assert metadata['labels']['art.openshift.io/parent-pipelinerun'] == 'original-bundle'
        assert metadata['labels']['art.openshift.io/parent-pipeline'] == 'olm-bundle-konflux'
        assert metadata['annotations'] == {
            'art.openshift.io/parent-pipelinerun-console-url': 'https://art-pipelines-ui-art-pipelines-ui.apps.artc2023.pc3z.p1.openshiftapps.com/#/run/art-test-tenant/original-bundle?tab=logs',
            'art.openshift.io/rebuilt-from': 'original-uid',
            'art.openshift.io/rebuilt-from-name': 'failed-fbc',
            'art.openshift.io/recovery-scan': 'new-scan',
        }

    def test_unresolved_recovery_does_not_use_scan_as_parent(self):
        metadata = self.create(use_current_parent=False)
        assert 'art.openshift.io/parent-pipelinerun' not in metadata['labels']
        assert metadata['annotations']['art.openshift.io/recovery-scan'] == 'new-scan'
        assert metadata['annotations']['art.openshift.io/recovery-lineage'] == 'unresolved'

    def test_cross_namespace_parent_is_rejected_before_create(self):
        with patch.object(tekton.subprocess, 'run') as oc, pytest.raises(ValueError, match='namespace'):
            self.create(parent_run={'metadata': {'namespace': 'other'}})
        oc.assert_not_called()


def test_pipeline_timeout_is_forwarded_without_changing_default():
    with patch.object(tekton.subprocess, 'run', return_value=MagicMock(stdout='okd-123 created')) as oc:
        tekton.start_pipeline_run('okd', {'version': '5.2'}, pipeline_timeout='24h0m0s')
        assert json.loads(oc.call_args.kwargs['input'])['spec']['timeouts'] == {'pipeline': '24h0m0s'}
        tekton.start_pipeline_run('okd', {'version': '5.2'})
        assert 'timeouts' not in json.loads(oc.call_args.kwargs['input'])['spec']


def test_service_account_is_forwarded_without_changing_default():
    with patch.object(tekton.subprocess, 'run', return_value=MagicMock(stdout='okd-123 created')) as oc:
        tekton.start_pipeline_run('okd', {'version': '5.2'}, service_account='pipeline')
        assert json.loads(oc.call_args.kwargs['input'])['spec']['taskRunTemplate'] == {'serviceAccountName': 'pipeline'}
        tekton.start_pipeline_run('okd', {'version': '5.2'})
        assert 'taskRunTemplate' not in json.loads(oc.call_args.kwargs['input'])['spec']


class TestPipelineWarnings:
    @pytest.fixture(autouse=True)
    def context(self, monkeypatch):
        monkeypatch.setenv('TASKRUN_NAME', 'task')
        monkeypatch.setenv('TEKTON_PIPELINERUN_NAME', 'okd-123')
        monkeypatch.setenv('TASKRUN_NAMESPACE', 'art-openshift-tenant')

    def test_reported_failures_and_exceptions_are_accumulated(self):
        @tekton.with_pipeline_warnings('art.openshift.io/okd-warning')
        async def command():
            tekton.record_pipeline_warning('Rebase failures: cli')
            tekton.record_pipeline_warning('Build failures: installer')
            raise ConnectionError('imagestream connection unavailable')

        with patch.object(tekton, 'annotate_current_pipelinerun') as annotate:
            asyncio.run(command())
        warning = annotate.call_args.args[0]['art.openshift.io/okd-warning']
        assert 'Rebase failures: cli' in warning
        assert 'Build failures: installer' in warning
        assert 'ConnectionError: imagestream connection unavailable' in warning
        assert annotate.call_args.kwargs == {'strict': True}

    def test_success_without_failures_does_not_annotate(self):
        @tekton.with_pipeline_warnings('art.openshift.io/okd-warning')
        async def command():
            return 'done'

        with patch.object(tekton, 'annotate_current_pipelinerun') as annotate:
            assert asyncio.run(command()) == 'done'
        annotate.assert_not_called()

    @pytest.mark.parametrize('error', [ConnectionError('disconnected'), SystemExit(1)])
    def test_errors_become_warnings_in_tekton(self, error):
        @tekton.with_pipeline_warnings('art.openshift.io/okd-warning')
        async def command():
            raise error

        with patch.object(tekton, 'annotate_current_pipelinerun') as annotate:
            asyncio.run(command())
        assert type(error).__name__ in annotate.call_args.args[0]['art.openshift.io/okd-warning']

    @pytest.mark.parametrize('error', [ConnectionError('disconnected'), SystemExit(1)])
    def test_jenkins_preserves_existing_failure_behavior(self, monkeypatch, error):
        monkeypatch.delenv('TASKRUN_NAME')

        @tekton.with_pipeline_warnings('art.openshift.io/okd-warning')
        async def command():
            raise error

        with patch.object(tekton, 'annotate_current_pipelinerun') as annotate, pytest.raises(type(error)):
            asyncio.run(command())
        annotate.assert_not_called()

    def test_failure_to_persist_warning_is_fatal(self):
        @tekton.with_pipeline_warnings('art.openshift.io/okd-warning')
        async def command():
            raise ConnectionError('build service unavailable')

        with (
            patch.object(tekton.subprocess, 'run', return_value=MagicMock(returncode=1, stderr='Forbidden')),
            pytest.raises(RuntimeError, match='Failed to annotate PipelineRun'),
        ):
            asyncio.run(command())

    def test_warning_context_does_not_leak_between_commands(self):
        @tekton.with_pipeline_warnings('art.openshift.io/okd-warning')
        async def command(message):
            tekton.record_pipeline_warning(message)

        with patch.object(tekton, 'annotate_current_pipelinerun') as annotate:
            asyncio.run(command('first'))
            asyncio.run(command('second'))
            tekton.record_pipeline_warning('outside command')
        assert annotate.call_count == 2
        assert annotate.call_args.args[0] == {'art.openshift.io/okd-warning': 'second'}

    @pytest.mark.parametrize('error', [SystemExit(0), asyncio.CancelledError()])
    def test_normal_exit_and_cancellation_are_not_warnings(self, error):
        @tekton.with_pipeline_warnings('art.openshift.io/okd-warning')
        async def command():
            raise error

        with patch.object(tekton, 'annotate_current_pipelinerun') as annotate, pytest.raises(type(error)):
            asyncio.run(command())
        annotate.assert_not_called()
