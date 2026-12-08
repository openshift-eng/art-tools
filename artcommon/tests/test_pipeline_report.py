import asyncio
import copy
import json
import os
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, patch

from artcommonlib.pipeline_report import (
    COMPONENT_PREFIX,
    REPORT_ANNOTATION,
    PipelineReporter,
    component_annotation,
    get_reporter,
)


class MemoryReporter(PipelineReporter):
    def __init__(self, run=None, uid=''):
        super().__init__('art-tenant', 'art-run', uid)
        self.run = run if run is not None else {'metadata': {'uid': 'art-uid', 'annotations': {}}}
        self.patches = []

    async def _command(self, args):
        if args[0] == 'get':
            return json.dumps(self.run)
        payload = json.loads(args[-1])
        assert payload['metadata']['uid'] == self.run['metadata']['uid']
        self.patches.append(payload)
        self.run['metadata']['annotations'].update(payload['metadata']['annotations'])
        return '{}'

    def entry(self, kind='image', name='operator'):
        return json.loads(self.run['metadata']['annotations'][component_annotation(kind, name)])


class Client:
    @staticmethod
    def resource_url(data):
        return 'https://konflux.example/ns/tenant/pipelineruns/' + data['metadata']['name']


def build(name='build-1', status='Unknown'):
    return {
        'kind': 'PipelineRun',
        'metadata': {'name': name, 'namespace': 'tenant'},
        'status': {'conditions': [{'type': 'Succeeded', 'status': status, 'reason': 'BuildResult'}]},
    }


class PipelineReportTests(IsolatedAsyncioTestCase):
    async def test_direct_no_build_status_clears_current_metadata_but_keeps_history(self):
        for status in ('Skipped', 'Reused', 'DryRun'):
            with self.subTest(status=status):
                reporter = MemoryReporter()
                report = reporter.component('image', 'operator')
                await report.configure_checks(
                    [{'kind': 'release', 'name': 'Release', 'blocking': True}], release_required=True
                )
                await report.observe(build(status='True'), Client(), attempt=1)
                await report.set_status('Failed', blocked_by=['base-rhel9'])
                later = reporter.component('image', 'operator')
                await later.set_status(status)
                entry = reporter.entry()
                self.assertIsNone(entry['currentAttempt'])
                self.assertNotIn('blockedBy', entry)
                self.assertNotIn('releaseRequired', entry)
                self.assertNotIn('checks', entry)
                self.assertEqual(entry['pipelineRuns'][0]['status'], 'Succeeded')
                self.assertTrue(entry['pipelineRuns'][0]['releaseRequired'])

    async def test_release_applicability_is_recorded_per_attempt(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.configure_checks([], release_required=False)
        await report.observe(build(status='True'), Client(), attempt=1)
        await report.configure_checks([{'kind': 'release', 'name': 'Release', 'blocking': True}], release_required=True)
        await report.observe(build('public-retry', 'True'), Client(), attempt=2)
        entry = reporter.entry()
        self.assertTrue(entry['releaseRequired'])
        self.assertEqual([attempt['releaseRequired'] for attempt in entry['pipelineRuns']], [False, True])
        await reporter.component('image', 'operator').observe(build('public-retry', 'True'), Client(), attempt=2)
        self.assertTrue(reporter.entry()['pipelineRuns'][1]['releaseRequired'])

    async def test_new_invocation_clears_current_attempt_and_old_parent_blockers(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.set_status('Pending')
        await report.configure_checks([{'kind': 'release', 'name': 'Release', 'blocking': True}])
        await report.observe(build(status='True'), Client(), attempt=1)
        await report.check_callback('release')('Release', 'Failed')
        self.assertEqual(reporter.entry()['currentAttempt'], 1)
        await report.set_status('Failed', reason='Parent failed', blocked_by=['base-rhel9'])
        self.assertEqual(reporter.entry()['blockedBy'], ['base-rhel9'])
        later = MemoryReporter(reporter.run).component('image', 'operator')
        await later.set_status('Pending')
        await later.failed('Preparation failed')
        self.assertIsNone(reporter.entry()['currentAttempt'])
        self.assertNotIn('blockedBy', reporter.entry())
        self.assertNotIn('checks', reporter.entry())
        self.assertEqual(reporter.entry()['pipelineRuns'][0]['checks'][0]['status'], 'Failed')
        self.assertEqual(reporter.entry()['pipelineRuns'][0]['status'], 'Succeeded')
        await later.observe(build('retry', 'Unknown'), Client(), attempt=1)
        self.assertEqual(reporter.entry()['currentAttempt'], 2)

    async def test_declared_release_waits_for_build_and_stays_with_each_retry(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'base-rhel9')
        await report.configure_checks([{'kind': 'release', 'name': 'Release', 'blocking': True}])
        await report.observe(build(status='False'), Client(), attempt=1)
        self.assertEqual(reporter.entry(name='base-rhel9')['checks'][0]['status'], 'Skipped')
        await report.observe(build('retry', 'True'), Client(), attempt=2)
        self.assertEqual(reporter.entry(name='base-rhel9')['checks'][0]['status'], 'Pending')
        await report.check_callback('release')('Release', 'Succeeded', url='https://konflux.example/release')
        entry = reporter.entry(name='base-rhel9')
        self.assertEqual(entry['currentAttempt'], 2)
        self.assertEqual(
            [attempt['checks'][0]['status'] for attempt in entry['pipelineRuns']], ['Skipped', 'Succeeded']
        )

    async def test_checks_preserve_build_success_and_attempt_history(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.configure_checks([{'kind': 'conforma', 'name': 'Conforma', 'blocking': True}])
        await report.observe(build(status='True'), Client(), attempt=1)
        first = report.check_callback('conforma')
        await first('Conforma', 'Failed', url='https://konflux.example/check-1', reason='Policy failed')
        self.assertEqual(reporter.entry()['status'], 'Succeeded')
        self.assertEqual(reporter.entry()['checks'][0]['status'], 'Failed')

        await report.observe(build('build-2', 'True'), Client(), attempt=2)
        await report.check_callback('conforma')('Conforma', 'Succeeded', url='https://konflux.example/check-2')
        await first('Conforma', 'Failed', reason='Delayed first-attempt update')
        entry = reporter.entry()
        self.assertEqual(entry['checks'][0]['status'], 'Succeeded')
        self.assertEqual([r['checks'][0]['status'] for r in entry['pipelineRuns']], ['Failed', 'Succeeded'])
        await report.observe(build('build-2', 'True'), Client(), attempt=2)
        self.assertEqual(reporter.entry()['checks'][0]['url'], 'https://konflux.example/check-2')

    async def test_enabled_checks_survive_interrupted_wait(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.configure_checks([{'kind': 'custom', 'name': 'qe', 'blocking': True}])
        await report.observe(build(status='True'), Client(), attempt=1)
        await report.check_callback('custom')('qe', 'Running', url='https://konflux.example/qe')
        await report.failed('interrupted')
        await report.finish_checks()
        self.assertEqual(reporter.entry()['checks'][0]['status'], 'Running')
        self.assertEqual(reporter.entry()['status'], 'Succeeded')

    async def test_release_checks_added_after_build_are_bound_to_their_attempt(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.observe(build(status='True'), Client(), attempt=1)
        first = report.check_callback('release', blocking=True)
        await first('Release', 'Running')
        await first('Release', 'Failed', url='https://konflux.example/release-1', reason='Release failed')
        await report.observe(build('retry', 'True'), Client(), attempt=2)
        await report.check_callback('release', blocking=True)(
            'Release', 'Succeeded', url='https://konflux.example/release-2'
        )
        await first('Release', 'Failed', url='https://konflux.example/release-1', reason='Late failure detail')

        entry = reporter.entry()
        self.assertEqual(entry['status'], 'Succeeded')
        self.assertEqual(entry['checks'][0]['status'], 'Succeeded')
        self.assertEqual(entry['checks'][0]['url'], 'https://konflux.example/release-2')
        first_attempt, second_attempt = entry['pipelineRuns']
        self.assertEqual([first_attempt['status'], second_attempt['status']], ['Succeeded', 'Succeeded'])
        self.assertEqual(first_attempt['checks'][0]['status'], 'Failed')
        self.assertEqual(first_attempt['checks'][0]['reason'], 'Late failure detail')
        self.assertTrue(first_attempt['checks'][0]['blocking'])

    async def test_failed_build_skips_checks_and_retry_starts_fresh(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.configure_checks([{'kind': 'conforma', 'name': 'Conforma', 'blocking': True}])
        await report.observe(build(status='False'), Client(), attempt=1)
        self.assertEqual(reporter.entry()['checks'][0]['status'], 'Skipped')
        await report.observe(build('retry'), Client(), attempt=2)
        self.assertEqual(reporter.entry()['checks'][0]['status'], 'Pending')

    async def test_preparation_failure_marks_enabled_checks_not_run(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.configure_checks([{'kind': 'conforma', 'name': 'Conforma', 'blocking': True}])
        await report.failed('preparation failed')
        await report.finish_checks()
        self.assertEqual(reporter.entry()['checks'][0]['status'], 'Skipped')
        self.assertEqual(reporter.entry()['pipelineRuns'], [])

    async def test_check_reporting_failure_is_nonfatal(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.configure_checks([{'kind': 'conforma', 'name': 'Conforma', 'blocking': True}])
        await report.observe(build(status='True'), Client(), attempt=1)
        reporter._command = AsyncMock(side_effect=RuntimeError('forbidden'))
        await report.check_callback('conforma')('Conforma', 'Failed')
        self.assertTrue(reporter._partial)
        self.assertEqual(reporter.entry()['status'], 'Succeeded')

    async def test_new_invocation_clears_current_checks_but_keeps_history(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.configure_checks([{'kind': 'conforma', 'name': 'Conforma', 'blocking': True}])
        await report.observe(build(status='True'), Client(), attempt=1)
        await report.check_callback('conforma')('Conforma', 'Failed')
        later = MemoryReporter(reporter.run).component('image', 'operator')
        await later.set_status('Pending')
        await later.configure_checks([])
        await later.observe(build('retry', 'True'), Client(), attempt=1)
        self.assertEqual(reporter.entry()['checks'], [])
        self.assertEqual(reporter.entry()['pipelineRuns'][0]['checks'][0]['status'], 'Failed')

    async def test_disabled_outside_art_tekton(self):
        with patch.dict(os.environ, {}, clear=True):
            reporter = get_reporter()
        reporter._command = AsyncMock()
        await reporter.component('image', 'operator').set_status('Pending')
        reporter._command.assert_not_awaited()

    async def test_reporter_shared_in_one_invocation(self):
        with patch.dict(
            os.environ,
            {'TASKRUN_NAME': 'task', 'TASKRUN_NAMESPACE': 'art-tenant', 'TEKTON_PIPELINERUN_NAME': 'art-run'},
        ):
            self.assertIs(get_reporter(), get_reporter())

    async def test_parallel_components_use_separate_annotations(self):
        reporter = MemoryReporter()
        await asyncio.gather(*(reporter.component('image', str(i)).set_status('Pending') for i in range(10)))
        self.assertEqual(len([k for k in reporter._annotations if k.startswith(COMPONENT_PREFIX)]), 10)
        for payload in reporter.patches:
            self.assertEqual(len([k for k in payload['metadata']['annotations'] if k.startswith(COMPONENT_PREFIX)]), 1)

    async def test_preparation_failure_without_pipeline_run(self):
        reporter = MemoryReporter()
        with self.assertRaisesRegex(RuntimeError, 'rebase failed'):
            async with reporter.component('image', 'operator').preparing():
                raise RuntimeError('rebase failed')
        self.assertEqual(reporter.entry()['status'], 'Failed')
        self.assertEqual(reporter.entry()['pipelineRuns'], [])

    async def test_retry_retains_failed_and_successful_links(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.observe(build(status='False'), Client(), attempt=1)
        await report.observe(build('build-2', 'True'), Client(), attempt=2)
        entry = reporter.entry()
        self.assertEqual(entry['status'], 'Succeeded')
        self.assertEqual([r['status'] for r in entry['pipelineRuns']], ['Failed', 'Succeeded'])
        self.assertEqual(
            [r['url'] for r in entry['pipelineRuns']],
            [
                'https://konflux.example/ns/tenant/pipelineruns/build-1',
                'https://konflux.example/ns/tenant/pipelineruns/build-2',
            ],
        )

    async def test_post_build_failure_does_not_change_native_success(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.observe(build(status='True'), Client(), attempt=1)
        await report.failed('EC or ITS or release failed')
        self.assertEqual(reporter.entry()['status'], 'Succeeded')
        self.assertNotIn('stages', reporter.entry())
        self.assertNotIn('resources', reporter.entry())

    async def test_wait_error_retains_link_without_inventing_native_failure(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.observe(build(), Client(), attempt=1)
        await report.failed('wait interrupted')
        self.assertEqual(reporter.entry()['status'], 'Unknown')
        self.assertEqual(len(reporter.entry()['pipelineRuns']), 1)

    async def test_new_preparation_failure_retains_previous_terminal_build(self):
        for kind in ('image', 'bundle', 'fbc'):
            for status in ('True', 'False'):
                with self.subTest(kind=kind, previous_status=status):
                    reporter = MemoryReporter()
                    await reporter.component(kind, 'operator').observe(build(status=status), Client(), attempt=1)
                    previous = reporter.entry(kind)['pipelineRuns']
                    later = MemoryReporter(reporter.run)
                    with self.assertRaisesRegex(RuntimeError, 'rebase failed'):
                        async with later.component(kind, 'operator').preparing():
                            raise RuntimeError('rebase failed')
                    self.assertEqual(later.entry(kind)['status'], 'Failed')
                    self.assertEqual(later.entry(kind)['reason'], 'rebase failed')
                    self.assertEqual(later.entry(kind)['pipelineRuns'], previous)

    async def test_builder_failure_before_new_build_ignores_previous_result(self):
        reporter = MemoryReporter()
        await reporter.component('image', 'operator').observe(build(status='True'), Client(), attempt=1)
        report = MemoryReporter(reporter.run).component('image', 'operator')
        await report.set_status('Pending')
        await report.failed('build preparation failed')
        self.assertEqual(reporter.entry()['status'], 'Failed')
        self.assertEqual(reporter.entry()['pipelineRuns'][0]['status'], 'Succeeded')

    async def test_previous_active_build_does_not_hide_preparation_failure(self):
        reporter = MemoryReporter()
        await reporter.component('image', 'operator').observe(build(), Client(), attempt=1)
        with self.assertRaises(RuntimeError):
            async with MemoryReporter(reporter.run).component('image', 'operator').preparing():
                raise RuntimeError('rebase failed')
        self.assertEqual(reporter.entry()['status'], 'Failed')

    async def test_wrapper_preserves_terminal_result_from_separate_builder_handle(self):
        for kind in ('bundle', 'fbc'):
            for status, expected in (('True', 'Succeeded'), ('False', 'Failed')):
                with self.subTest(kind=kind, current_status=status):
                    reporter = MemoryReporter()
                    await reporter.component(kind, 'operator').observe(build(status='True'), Client(), attempt=1)
                    later = MemoryReporter(reporter.run)
                    with self.assertRaisesRegex(RuntimeError, 'later error'):
                        async with later.component(kind, 'operator').preparing():
                            builder = later.component(kind, 'operator')
                            await builder.set_status('Pending')
                            await builder.observe(build('build-2', status), Client(), attempt=1)
                            await builder.failed('later error')
                            raise RuntimeError('later error')
                    self.assertEqual(later.entry(kind)['status'], expected)
                    self.assertEqual(len(later.entry(kind)['pipelineRuns']), 2)

    async def test_same_handle_can_start_a_new_preparation_operation(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.observe(build(status='True'), Client(), attempt=1)
        with self.assertRaises(RuntimeError):
            async with report.preparing():
                raise RuntimeError('new preparation failed')
        self.assertEqual(reporter.entry()['status'], 'Failed')

    async def test_attempt_numbers_increase_across_invocations(self):
        for kind in ('image', 'bundle', 'fbc'):
            with self.subTest(kind=kind):
                reporter = MemoryReporter()
                report = reporter.component(kind, 'operator')
                await report.observe(build(status='False'), Client(), attempt=1)
                await report.observe(build('build-2', 'True'), Client(), attempt=2)
                later = MemoryReporter(reporter.run)
                report = later.component(kind, 'operator')
                await report.set_status('Pending')
                await report.observe(build('build-3'), Client(), attempt=1)
                self.assertEqual(later.entry(kind)['status'], 'Running')
                await report.observe(build('build-3', 'False'), Client(), attempt=1)
                self.assertEqual(later.entry(kind)['status'], 'Failed')
                self.assertEqual([r['attempt'] for r in later.entry(kind)['pipelineRuns']], [1, 2, 3])

    async def test_equal_attempt_number_in_later_invocation_wins(self):
        reporter = MemoryReporter()
        await reporter.component('image', 'operator').observe(build(status='False'), Client(), attempt=1)
        later = MemoryReporter(reporter.run)
        await later.component('image', 'operator').observe(build('build-2', 'True'), Client(), attempt=1)
        self.assertEqual(later.entry()['status'], 'Succeeded')
        self.assertEqual([r['attempt'] for r in later.entry()['pipelineRuns']], [1, 2])

    async def test_delayed_earlier_observation_does_not_replace_latest_result(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.observe(build(), Client(), attempt=1)
        await report.observe(build('build-2', 'True'), Client(), attempt=2)
        await report.observe(build(status='False'), Client(), attempt=1)
        self.assertEqual(reporter.entry()['status'], 'Succeeded')
        await report.observe(build('build-2'), Client(), attempt=2)
        self.assertEqual(reporter.entry()['status'], 'Succeeded')
        self.assertEqual([r['status'] for r in reporter.entry()['pipelineRuns']], ['Failed', 'Succeeded'])

    async def test_component_update_preserves_marker_reason_and_state(self):
        reporter = MemoryReporter()
        await reporter.note('Waiting for image selection')
        await reporter.component('image', 'operator').set_status('Pending')
        marker = json.loads(reporter.run['metadata']['annotations'][REPORT_ANNOTATION])
        self.assertEqual(marker['reason'], 'Waiting for image selection')
        self.assertEqual(marker['state'], 'pending')

    async def test_capacity_reason_survives_later_component_and_progress_updates(self):
        reporter = MemoryReporter()
        await reporter.note('Waiting for image selection')
        with patch('artcommonlib.pipeline_report.REPORT_BUDGET', 1):
            await reporter.component('image', 'operator').set_status('Pending')
        reporter._retry_after = 0
        await reporter.component('image', 'other').set_status('Pending')
        await reporter.note('Waiting for bundle selection')
        marker = json.loads(reporter.run['metadata']['annotations'][REPORT_ANNOTATION])
        self.assertTrue(marker['partial'])
        self.assertEqual(marker['reason'], 'Component reporting exceeded annotation capacity')
        self.assertEqual(marker['state'], 'pending')

    async def test_reporting_warning_does_not_log_exception_or_resource_identity(self):
        for error in (RuntimeError('https://internal.example/token=secret'), TimeoutError('secret')):
            with self.subTest(error_type=type(error).__name__):
                reporter = MemoryReporter()
                reporter._command = AsyncMock(side_effect=error)
                with self.assertLogs('artcommonlib.pipeline_report', level='WARNING') as logs:
                    await reporter.component('image', 'operator').set_status('Pending')
                message = ' '.join(logs.output)
                self.assertIn('Component reporting is incomplete', message)
                for sensitive in ('internal.example', 'secret', 'art-tenant', 'art-run'):
                    self.assertNotIn(sensitive, message)
                self.assertEqual(len(logs.output), 1)

    async def test_second_process_preserves_build_attempts(self):
        reporter = MemoryReporter()
        await reporter.component('bundle', 'operator').observe(build(status='True'), Client(), attempt=1)
        later = MemoryReporter(reporter.run)
        await later.note('Waiting for FBC builds')
        await later.component('fbc', 'operator').set_status('Reused')
        self.assertEqual(later.entry('bundle')['status'], 'Succeeded')
        self.assertEqual(len(later.entry('bundle')['pipelineRuns']), 1)

    async def test_repeated_observation_does_not_patch(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.observe(build(status='True'), Client(), attempt=1)
        await report.observe(build(status='True'), Client(), attempt=1)
        self.assertEqual(len(reporter.patches), 1)

    async def test_reporting_errors_nonfatal(self):
        reporter = MemoryReporter()
        reporter._command = AsyncMock(side_effect=RuntimeError('forbidden'))
        await reporter.component('image', 'operator').set_status('Pending')
        self.assertTrue(reporter._partial)

    async def test_failed_patch_retries_identical_observation(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.set_status('Pending')
        command = reporter._command
        reporter._command = AsyncMock(side_effect=RuntimeError('temporary outage'))
        await report.observe(build(status='True'), Client(), attempt=1)
        reporter._command = command
        reporter._retry_after = 0
        await report.observe(build(status='True'), Client(), attempt=1)
        self.assertEqual(reporter.entry()['status'], 'Succeeded')
        self.assertTrue(json.loads(reporter.run['metadata']['annotations'][REPORT_ANNOTATION])['partial'])

    async def test_invalid_resource_does_not_escape_to_builder(self):
        reporter = MemoryReporter()
        await reporter.component('image', 'operator').observe(object(), Client(), attempt=1)
        self.assertTrue(reporter._partial)

    async def test_uid_guard_rejects_replaced_parent(self):
        reporter = MemoryReporter(uid='old-uid')
        await reporter.component('image', 'operator').set_status('Pending')
        self.assertEqual(reporter.patches, [])

    async def test_capacity_preserves_published_links(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator')
        await report.observe(build(), Client(), attempt=1)
        previous = copy.deepcopy(reporter.entry())
        with patch('artcommonlib.pipeline_report.REPORT_BUDGET', 1):
            await report.observe(build(status='True'), Client(), attempt=1)
        self.assertEqual(reporter.entry(), previous)
        self.assertTrue(json.loads(reporter.run['metadata']['annotations'][REPORT_ANNOTATION])['partial'])

    async def test_dry_run_has_no_fabricated_links(self):
        reporter = MemoryReporter()
        report = reporter.component('image', 'operator', dry_run=True)
        await report.set_status('Pending')
        await report.observe(build(status='True'), Client(), attempt=1)
        self.assertEqual(reporter.entry()['status'], 'DryRun')
        self.assertEqual(reporter.entry()['pipelineRuns'], [])

    async def test_reused_build_has_no_link_for_this_run(self):
        reporter = MemoryReporter()
        await reporter.component('bundle', 'operator').set_status('Reused', reason='Existing successful bundle reused')
        self.assertEqual(reporter.entry('bundle')['status'], 'Reused')
        self.assertEqual(reporter.entry('bundle')['pipelineRuns'], [])
