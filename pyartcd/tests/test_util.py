import asyncio
import os
import tempfile
from pathlib import Path
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import redis.exceptions
from artcommonlib.redis import RedisError as ArtRedisError
from artcommonlib.variants import BuildVariant
from pyartcd.build_strategy import BuildStrategy
from pyartcd.counter_models import (
    BaseCounterModel,
    BuildFailCounterContext,
    FailedImageCategories,
    FailedImageCounterContext,
    RebaseCounterContext,
)
from pydantic import ValidationError
from tenacity import wait_none

from pyartcd import util


class TestUtil(IsolatedAsyncioTestCase):
    @patch.dict(os.environ, {'TASKRUN_NAME': 'task', 'TEKTON_PIPELINERUN_NAME': 'build'}, clear=True)
    def test_run_reporting_can_log_without_annotations_in_tekton(self):
        with (
            patch('pyartcd.tekton.annotate_current_pipelinerun') as annotate,
            patch('pyartcd.jenkins.update_title') as update_title,
            patch('pyartcd.jenkins.update_description') as update_description,
            self.assertLogs('pyartcd.util') as logs,
        ):
            util.update_run_title(' [READY]')
            description = util.update_run_description('One image<br/><a href="https://example.com">Build history</a>')

        self.assertEqual(description, 'One image\n<a href="https://example.com">Build history</a>')
        self.assertEqual([record.getMessage() for record in logs.records], ['Run status: [READY]', description])
        annotate.assert_not_called()
        update_title.assert_not_called()
        update_description.assert_not_called()

    @patch('pyartcd.util.GitRepository')
    @patch('pyartcd.util.get_github_client_for_org')
    async def test_brew_assembly_auto_sync_fails_before_git_or_github_changes(self, github, repository):
        with self.assertRaisesRegex(ValueError, 'Brew build-sync has been retired'):
            await util.create_or_update_assembly_pr(
                runtime=MagicMock(),
                group='openshift-4.19',
                assembly='custom',
                build_system='brew',
                assembly_definition={},
                title='Custom assembly',
                body='',
                working_dir=Path('/unused'),
                logger=MagicMock(),
                auto_trigger_build_sync=True,
            )
        repository.assert_not_called()
        github.assert_not_called()

    def test_fail_counter_helpers_are_defined_in_pyartcd_util(self):
        """Failure counter helpers are owned by the pyartcd utility module."""
        self.assertEqual(util.increment_fail_counter.__module__, util.__name__)
        self.assertEqual(util.reset_fail_counter.__module__, util.__name__)

    @patch("pyartcd.util.redis.set_value", new_callable=AsyncMock)
    @patch("pyartcd.util.redis.call", new_callable=AsyncMock)
    async def test_increment_fail_counter_new(self, mock_call, mock_set):
        """Incrementing a counter stores its non-null metadata."""
        mock_call.return_value = 1

        await util.increment_fail_counter("count:test:branch", url="http://j/1", nvr="test-1.0-1")

        mock_call.assert_called_once_with("incr", "count:test:branch:failure")
        mock_set.assert_any_call(key="count:test:branch:url", value="http://j/1")
        mock_set.assert_any_call(key="count:test:branch:nvr", value="test-1.0-1")

    @patch("pyartcd.util.redis.call", new_callable=AsyncMock)
    async def test_increment_fail_counter_existing(self, mock_call):
        """Incrementing a counter without metadata only increments the failure field."""
        mock_call.return_value = 6

        await util.increment_fail_counter("count:test:branch")

        mock_call.assert_called_once_with("incr", "count:test:branch:failure")

    @patch("pyartcd.util.redis.call", new_callable=AsyncMock)
    async def test_increment_fail_counter_limits_concurrency(self, mock_call):
        """Counter increments are limited to fifty concurrent Redis calls."""
        active_calls = 0
        max_active_calls = 0

        async def tracked_call(*args, **kwargs):
            nonlocal active_calls, max_active_calls
            active_calls += 1
            max_active_calls = max(max_active_calls, active_calls)
            await asyncio.sleep(0.01)
            active_calls -= 1

        mock_call.side_effect = tracked_call

        await asyncio.gather(*(util.increment_fail_counter(f"count:test:branch:{index}") for index in range(100)))

        self.assertLessEqual(max_active_calls, 50)

    @patch("pyartcd.util.redis.delete_keys_by_pattern", new_callable=AsyncMock)
    async def test_reset_fail_counter(self, mock_delete):
        """Resetting a counter removes all keys in its Redis branch."""
        await util.reset_fail_counter("count:test:branch")

        mock_delete.assert_called_once_with("count:test:branch:*")

    def test_counter_contexts_share_base_model(self):
        """Counter contexts inherit their shared counter fields."""
        self.assertTrue(issubclass(RebaseCounterContext, BaseCounterModel))
        self.assertTrue(issubclass(FailedImageCounterContext, BaseCounterModel))
        self.assertTrue(issubclass(BuildFailCounterContext, BaseCounterModel))

    def test_rebase_counter_context_requires_build_variant(self):
        """Rebase counters require a build variant."""
        with self.assertRaises(ValidationError):
            self._rebase_counter_context(build_variant=None)

    def test_counter_context_normalizes_build_variant(self):
        """Counter contexts normalize build variant values to BuildVariant."""
        context = self._rebase_counter_context(build_variant="ocp")

        self.assertIs(context.build_variant, BuildVariant.OCP)

    @staticmethod
    def _rebase_counter_context(**overrides):
        context = {
            "group": "openshift-4.18",
            "assembly": "stream",
            "build_variant": "ocp",
            "jenkins_url": "https://jenkins/1",
            "image_build_strategy": BuildStrategy.ALL,
            "group_images": [],
            "requested_images": [],
            "images_excluded": [],
            "state_path": None,
            "reset_counter": AsyncMock(),
            "increment_counter": AsyncMock(),
        }
        context.update(overrides)
        return RebaseCounterContext(**context)

    def test_isolate_el_version_in_release(self):
        # Existing .elN patterns
        self.assertEqual(util.isolate_el_version_in_release('1.2.3-y.p.p1.assembly.4.9.99.el7'), 7)
        self.assertEqual(util.isolate_el_version_in_release('1.2.3-y.p.p1.assembly.4.9.el7'), 7)
        self.assertEqual(util.isolate_el_version_in_release('1.2.3-y.p.p1.assembly.art12398.el199'), 199)
        self.assertEqual(util.isolate_el_version_in_release('1.2.3-y.p.p1.assembly.art12398'), None)
        self.assertEqual(util.isolate_el_version_in_release('1.2.3-y.p.p1.assembly.4.7.e.8'), None)
        # Floating image tags with -rhelN suffix (delegated to artcommonlib)
        self.assertEqual(util.isolate_el_version_in_release('golang-builder-v1.22-rhel9'), 9)
        self.assertEqual(util.isolate_el_version_in_release('golang-builder-v1.22-rhel8'), 8)

    def test_isolate_el_version_in_branch(self):
        self.assertEqual(util.isolate_el_version_in_branch('rhaos-4.9-rhel-7-candidate'), 7)
        self.assertEqual(util.isolate_el_version_in_branch('rhaos-4.9-rhel-7-hotfix'), 7)
        self.assertEqual(util.isolate_el_version_in_branch('rhaos-4.9-rhel-7'), 7)
        self.assertEqual(util.isolate_el_version_in_branch('rhaos-4.9-rhel-777'), 777)
        self.assertEqual(util.isolate_el_version_in_branch('rhaos-4.9'), None)

    def test_nightlies_with_pullspecs(self):
        nightly_tags = [
            '4.14.0-0.nightly-arm64-2023-09-15-082316',
            '4.14.0-0.nightly-ppc64le-2023-09-15-125921',
            '4.14.0-0.nightly-s390x-2023-09-15-114441',
            '4.14.0-0.nightly-2023-09-15-055234',
        ]

        expected = {
            'aarch64': 'registry.ci.openshift.org/ocp-arm64/release-arm64:4.14.0-0.nightly-arm64-2023-09-15-082316',
            'ppc64le': 'registry.ci.openshift.org/ocp-ppc64le/release-ppc64le:4.14.0-0.nightly-ppc64le-2023-09-15-125921',
            's390x': 'registry.ci.openshift.org/ocp-s390x/release-s390x:4.14.0-0.nightly-s390x-2023-09-15-114441',
            'x86_64': 'registry.ci.openshift.org/ocp/release:4.14.0-0.nightly-2023-09-15-055234',
        }
        self.assertEqual(util.nightlies_with_pullspecs(nightly_tags), expected)

    @patch("tempfile.mkdtemp")
    @patch("shutil.rmtree")
    @patch("artcommonlib.exectools.cmd_gather_async")
    async def test_load_group_config(self, cmd_gather_async: AsyncMock, *_):
        group_config_content = """
        key: "value"
        """
        cmd_gather_async.return_value = (0, group_config_content, "")
        actual = await util.load_group_config("openshift-4.9", "art0001")
        self.assertEqual(actual["key"], "value")

    @patch("pyartcd.util.get_global_freeze_automation", new_callable=AsyncMock, return_value='no')
    @patch("artcommonlib.exectools.cmd_gather_async")
    async def test_get_freeze_automation(self, cmd_gather_async: AsyncMock, global_freeze: AsyncMock):
        # When the global master switch is 'no', defer to the group's own value via config:read-group.
        cmd_gather_async.return_value = (0, 'scheduled\n', '')

        self.assertEqual(await util.get_freeze_automation(group='openshift-4.15'), 'scheduled')
        cmd_gather_async.assert_awaited_once_with(
            [
                'doozer',
                '',
                '--assembly=stream',
                '--data-path=https://github.com/openshift-eng/ocp-build-data',
                '--group=openshift-4.15',
                'config:read-group',
                '--default=no',
                'freeze_automation',
            ]
        )

        cmd_gather_async.reset_mock()
        await util.get_freeze_automation(
            group='openshift-4.15',
            doozer_data_path='https://github.com/random-fork/ocp-build-data',
            doozer_working='doozer_working',
            doozer_data_gitref='random-branch',
        )
        cmd_gather_async.assert_awaited_once_with(
            [
                'doozer',
                '--working-dir=doozer_working',
                '--assembly=stream',
                '--data-path=https://github.com/random-fork/ocp-build-data',
                '--group=openshift-4.15@random-branch',
                'config:read-group',
                '--default=no',
                'freeze_automation',
            ]
        )

        # A non-'no' global state takes precedence and is propagated without ever reading the group.
        for global_state in ('yes', 'scheduled', 'weekdays'):
            with self.subTest(global_state=global_state):
                global_freeze.return_value = global_state
                cmd_gather_async.reset_mock()
                self.assertEqual(await util.get_freeze_automation(group='openshift-4.15'), global_state)
                cmd_gather_async.assert_not_awaited()

    @patch('pyartcd.util.get_weekday', return_value='Wednesday')
    @patch('pyartcd.util.is_manual_build', return_value=False)
    @patch('pyartcd.util.get_global_freeze_automation', new_callable=AsyncMock, return_value='no')
    @patch('pyartcd.util.exectools.cmd_gather_async', new_callable=AsyncMock)
    async def test_group_freeze_values_are_normalized_before_build_check(self, read_group, *_):
        for value, normalized, permitted in [
            ('Scheduled\n', 'scheduled', False),
            (' weekdays \n', 'weekdays', False),
            ('True\n', 'yes', False),
            ('yes\n', 'yes', False),
            ('False\n', 'no', True),
            ('false\n', 'no', True),
            ('no\n', 'no', True),
        ]:
            with self.subTest(value=value):
                read_group.return_value = (0, value, '')
                self.assertEqual(await util.get_freeze_automation(group='openshift-4.18'), normalized)
                self.assertEqual(await util.is_build_permitted(group='openshift-4.18'), permitted)

    @patch('pyartcd.util.is_manual_build', return_value=True)
    @patch('pyartcd.util.get_global_freeze_automation', new_callable=AsyncMock, return_value='no')
    @patch('pyartcd.util.exectools.cmd_gather_async', new_callable=AsyncMock)
    async def test_invalid_group_freeze_values_stop_build_checks(self, read_group, _global_freeze, is_manual):
        for value in ['weekday', 'bogus', '', '\n', '42', '{}', '[]']:
            with self.subTest(value=value):
                read_group.return_value = (0, value, '')
                with self.assertRaisesRegex(ValueError, 'Invalid freeze_automation value'):
                    await util.get_freeze_automation(group='openshift-4.18')
                with self.assertRaisesRegex(ValueError, 'Invalid freeze_automation value'):
                    await util.is_build_permitted(group='openshift-4.18')
        is_manual.assert_not_called()

    @patch("pyartcd.util.aiohttp.ClientSession")
    async def test_is_global_automation_frozen(self, session_class):
        response = MagicMock(status=200)
        session = MagicMock()
        session_class.return_value.__aenter__.return_value = session
        session.get.return_value.__aenter__.return_value = response
        # A hard freeze is only the global 'yes'/true; scheduled/weekdays/false are NOT hard freezes.
        for value, expected in [
            ('true', True),
            ('yes', True),
            ('false', False),
            ('scheduled', False),
            ('weekdays', False),
        ]:
            with self.subTest(value=value):
                response.text = AsyncMock(return_value=f'freeze_automation: {value}\n')
                self.assertIs(await util.is_global_automation_frozen(), expected)
        session.get.assert_called_with(
            'https://raw.githubusercontent.com/openshift-eng/ocp-build-data/main/config/automation.yml'
        )

    @patch("pyartcd.util.aiohttp.ClientSession")
    async def test_get_global_freeze_automation(self, session_class):
        response = MagicMock(status=200)
        session = MagicMock()
        session_class.return_value.__aenter__.return_value = session
        session.get.return_value.__aenter__.return_value = response
        # YAML booleans and the valid string constants are all accepted and normalized.
        for value, expected in [
            ('true', 'yes'),
            ('false', 'no'),
            ('"yes"', 'yes'),
            ('scheduled', 'scheduled'),
            ('weekdays', 'weekdays'),
        ]:
            with self.subTest(value=value):
                response.text = AsyncMock(return_value=f'freeze_automation: {value}\n')
                self.assertEqual(await util.get_global_freeze_automation(), expected)
        session.get.assert_called_with(
            'https://raw.githubusercontent.com/openshift-eng/ocp-build-data/main/config/automation.yml'
        )

    @patch("pyartcd.util.aiohttp.ClientSession")
    async def test_global_freeze_missing_config(self, session_class):
        response = MagicMock(status=404)
        session = MagicMock()
        session_class.return_value.__aenter__.return_value = session
        session.get.return_value.__aenter__.return_value = response
        # 404 -> not frozen for both the string and boolean views of the switch.
        self.assertEqual(await util.get_global_freeze_automation(), 'no')
        self.assertFalse(await util.is_global_automation_frozen())
        response.text.assert_not_called()

    @patch("pyartcd.util.aiohttp.ClientSession")
    async def test_global_freeze_invalid_config(self, session_class):
        response = MagicMock(status=200)
        session = MagicMock()
        session_class.return_value.__aenter__.return_value = session
        session.get.return_value.__aenter__.return_value = response
        # Only genuine junk raises; 'scheduled'/'weekdays' are now valid values (covered elsewhere).
        for config in ['', '{}', '[]', 'freeze_automation: bogus', 'freeze_automation: maybe', 'invalid: [']:
            with self.subTest(config=config):
                response.text = AsyncMock(return_value=config)
                with self.assertRaises((ValueError, util.yaml.YAMLError)):
                    await util.get_global_freeze_automation()

    @patch("pyartcd.util.aiohttp.ClientSession")
    async def test_global_freeze_read_failure(self, session_class):
        # Neutralize the tenacity retry wait so repeated transient failures don't add real sleeps.
        original_wait = util.get_global_freeze_automation.retry.wait
        util.get_global_freeze_automation.retry.wait = wait_none()
        self.addCleanup(setattr, util.get_global_freeze_automation.retry, "wait", original_wait)

        session = MagicMock()
        session_class.return_value.__aenter__.return_value = session
        response = MagicMock(status=503)
        session.get.return_value.__aenter__.return_value = response
        response.raise_for_status.side_effect = aiohttp.ClientError('Service unavailable')
        with self.assertRaises(aiohttp.ClientError):
            await util.get_global_freeze_automation()
        # Transient ClientError is retried up to 3 attempts before reraising.
        self.assertEqual(response.raise_for_status.call_count, 3)
        session.get.return_value.__aenter__.side_effect = asyncio.TimeoutError
        with self.assertRaises(asyncio.TimeoutError):
            await util.get_global_freeze_automation()

    @patch("pyartcd.util.is_manual_build", return_value=True)
    @patch("pyartcd.util.get_global_freeze_automation", new_callable=AsyncMock, return_value='yes')
    @patch("artcommonlib.exectools.cmd_gather_async")
    async def test_global_freeze_overrides_groups(self, cmd_gather_async, global_freeze, manual_build):
        # A global 'yes' is a hard stop: even manual runs and custom group refs cannot override it,
        # and the group value is never read.
        for group in ['openshift-4.18', 'openshift-4.22', 'acm-2.17']:
            with self.subTest(group=group):
                self.assertFalse(
                    await util.is_build_permitted(
                        group=group,
                        data_path='https://github.com/random-fork/ocp-build-data',
                        doozer_data_gitref='custom-ref',
                    )
                )
        cmd_gather_async.assert_not_awaited()
        manual_build.assert_not_called()

        # A global 'scheduled' is manual-aware: it permits a manual build but blocks a non-manual one,
        # still without reading the group value.
        global_freeze.return_value = 'scheduled'
        manual_build.return_value = True
        self.assertTrue(await util.is_build_permitted(group='openshift-4.18'))
        manual_build.return_value = False
        self.assertFalse(await util.is_build_permitted(group='openshift-4.18'))
        cmd_gather_async.assert_not_awaited()

    @patch("pyartcd.util.get_weekday")
    @patch("pyartcd.util.is_manual_build")
    @patch("pyartcd.util.get_freeze_automation")
    async def test_is_build_permitted(self, get_freeze_automation_mock: AsyncMock, is_manual_build_mock, weekday_mock):
        # Automation is frozen
        get_freeze_automation_mock.return_value = 'yes'
        res = await util.is_build_permitted(version='4.15')
        self.assertFalse(res)

        get_freeze_automation_mock.return_value = 'True'
        res = await util.is_build_permitted(version='4.15')
        self.assertFalse(res)

        # Scheduled automation is frozen, scheduled build
        get_freeze_automation_mock.return_value = 'scheduled'
        is_manual_build_mock.return_value = False
        res = await util.is_build_permitted(version='4.15')
        self.assertFalse(res)

        # Scheduled automation is frozen, manual build
        is_manual_build_mock.return_value = True
        res = await util.is_build_permitted(version='4.15')
        self.assertTrue(res)

        # Automation frozen during weekdays; scheduled builds
        get_freeze_automation_mock.return_value = 'weekdays'
        is_manual_build_mock.return_value = False
        weekday_mock.return_value = 'Sunday'
        res = await util.is_build_permitted(version='4.15')
        self.assertTrue(res)
        weekday_mock.return_value = 'Monday'
        res = await util.is_build_permitted(version='4.15')
        self.assertFalse(res)

        # Unknown value for 'freeze_automation'
        get_freeze_automation_mock.return_value = 'unknown'
        with self.assertRaisesRegex(ValueError, 'Invalid freeze_automation value'):
            await util.is_build_permitted(version='4.15')

    @patch("pyartcd.util.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_is_okd_version_enabled(self, cmd_gather_async: AsyncMock):
        cmd_gather_async.return_value = (0, 'True\n', '')

        base_cmd = ['doozer', '--variant=okd', '--group=openshift-4.21']
        self.assertTrue(await util.is_okd_version_enabled(base_cmd))
        cmd_gather_async.assert_awaited_once()
        cmd = cmd_gather_async.await_args.args[0]
        self.assertIn('--variant=okd', cmd)
        self.assertEqual(cmd[-3:], ['config:read-group', 'enabled', '--default=False'])

        cmd_gather_async.return_value = (0, 'False\n', '')
        self.assertFalse(await util.is_okd_version_enabled(base_cmd))

    @patch("pyartcd.util.exectools.cmd_gather_async", new_callable=AsyncMock)
    async def test_get_okd_enabled_versions(self, cmd_gather_async: AsyncMock):
        cmd_gather_async.side_effect = [(0, 'True\n', ''), (0, 'False\n', '')]

        enabled = await util.get_okd_enabled_versions(
            working_dir='/tmp/wd',
            candidates=['4.21', '4.23'],
        )
        self.assertEqual(enabled, ['4.21'])
        self.assertEqual(cmd_gather_async.await_count, 2)

    @patch("pyartcd.util.load_group_config")
    async def test_get_signing_mode(self, load_group_config_mock: AsyncMock):
        group_config = {'software_lifecycle': {'phase': 'release'}}
        signing_mode = await util.get_signing_mode(group_config=group_config)
        self.assertEqual(signing_mode, 'signed')

        group_config = {'software_lifecycle': {'phase': 'eol'}}
        signing_mode = await util.get_signing_mode(group_config=group_config)
        self.assertEqual(signing_mode, 'signed')

        group_config = {'software_lifecycle': {'phase': 'pre-release'}}
        signing_mode = await util.get_signing_mode(group_config=group_config)
        self.assertEqual(signing_mode, 'unsigned')

        load_group_config_mock.return_value = {'software_lifecycle': {'phase': 'release'}}
        group = 'bogus'
        assembly = 'bogus'

        with self.assertRaises(AssertionError) as _:
            await util.get_signing_mode(group_config=None)
        with self.assertRaises(AssertionError) as _:
            await util.get_signing_mode(group=group, group_config=None)
        with self.assertRaises(AssertionError) as _:
            await util.get_signing_mode(assembly=assembly, group_config=None)

        signing_mode = await util.get_signing_mode(group, assembly, None)
        self.assertEqual(signing_mode, 'signed')

    def test_get_rpm_if_pinned_directly(self):
        rpms = {'el8': 'foo-1.0.0-1.el8', 'el9': 'foo-1.0.0-1.el9'}
        releases_config = {
            'releases': {
                '4.11.1': {
                    'assembly': {
                        'basis': {'assembly': '4.11.0'},
                    },
                },
                '4.11.0': {
                    'assembly': {
                        'members': {
                            'rpms': [{'distgit_key': 'foo', 'metadata': {'is': rpms}}],
                        },
                    },
                },
            },
        }
        self.assertEqual(util.get_rpm_if_pinned_directly(releases_config, '4.11.0', 'foo'), rpms)
        self.assertEqual(util.get_rpm_if_pinned_directly(releases_config, '4.11.1', 'foo'), dict())
        self.assertEqual(util.get_rpm_if_pinned_directly(releases_config, '4.11.0', 'bar'), dict())

    def test_get_failed_images_for_counter_updates_preserves_mixed_failure_behavior(self):
        """Mixed infrastructure failures preserve the existing counter behavior."""
        failed_images = ["real-failure", "infrastructure-failure", "parent-failure"]
        failed_entries = {
            "real-failure": {"task_id": "plr-1", "message": "Build failed"},
            "infrastructure-failure": {"task_id": "n/a", "message": "Infrastructure failure"},
            "parent-failure": {
                "task_id": "n/a",
                "message": "The following parent images failed to build: parent-image",
            },
        }

        counter_images = util.get_failed_images_for_counter_updates(failed_images, failed_entries)

        self.assertEqual(counter_images, ["real-failure", "infrastructure-failure"])

    def test_get_failed_images_for_counter_updates_skips_all_unattempted_failures(self):
        """All infrastructure and parent-dependent failures produce no counter updates."""
        failed_images = ["infrastructure-failure", "parent-failure"]
        failed_entries = {
            "infrastructure-failure": {"task_id": "n/a", "message": "Infrastructure failure"},
            "parent-failure": {"task_id": "n/a", "message": "parent images failed to build"},
        }

        counter_images = util.get_failed_images_for_counter_updates(failed_images, failed_entries)

        self.assertEqual(counter_images, [])

    def test_get_no_attempted_builds_warning(self):
        """The no-attempt warning includes the group, failure count, and Jenkins URL."""
        warning = util.get_no_attempted_builds_warning("openshift-4.18", 2, "https://jenkins/job/1")

        self.assertEqual(
            warning,
            "No builds were actually attempted for openshift-4.18: all 2 failures "
            "have task_id=n/a (infrastructure failure) or are parent-dependency failures. "
            "Skipping individual image counter updates. Jenkins job: https://jenkins/job/1",
        )

    def test_categorize_failed_images_by_outcome(self):
        """Failure and cancellation outcomes use distinct counter categories."""
        failed_images = [
            "build-failure",
            "its-failure",
            "release-failure",
            "post-build-failure",
            "cancelled-build",
            "unknown-failure",
        ]
        failed_entries = {
            "build-failure": {"outcome": "build_error"},
            "its-failure": {"outcome": "its_error"},
            "release-failure": {"outcome": "release_error"},
            "unknown-failure": {"outcome": "unexpected_error"},
            "post-build-failure": {"outcome": "post_build_error"},
            "cancelled-build": {"outcome": "cancelled"},
        }

        categories = util.categorize_failed_images(failed_images, failed_entries)

        self.assertEqual(categories.build, ["build-failure", "unknown-failure"])
        self.assertEqual(categories.its, ["its-failure"])
        self.assertEqual(categories.release, ["release-failure"])
        self.assertEqual(categories.post_build, ["post-build-failure"])
        self.assertEqual(categories.cancelled, ["cancelled-build"])

    def test_failed_image_categories_validate_image_lists(self):
        """Failure categories reject values that are not image lists."""
        with self.assertRaises(ValidationError):
            FailedImageCategories(
                build="build-failure",
                its=[],
                release=[],
            )

    @patch("pyartcd.util.increment_fail_counter", new_callable=AsyncMock)
    async def test_increment_failed_image_counters(self, mock_increment):
        """Failure categories map to their counter and pipeline metadata."""
        categories = FailedImageCategories(
            build=["build-failure"],
            its=["its-failure"],
            release=["release-failure"],
            post_build=["post-build-failure"],
            cancelled=["cancelled-build"],
        )
        failed_entries = {
            "build-failure": {
                "nvrs": "build-1.0-1",
                "build_pipeline_url": "https://build/1",
            },
            "its-failure": {
                "nvrs": "its-1.0-1",
                "ec_pipeline_url": "https://its/1",
            },
            "post-build-failure": {
                "task_id": "post-build-task",
                "outcome": "post_build_error",
                "nvrs": "post-build-1.0-1",
                "post_build_pipeline": "https://post-build/1",
            },
            "release-failure": {
                "nvrs": "release-1.0-1",
                "release_pipeline": "https://release/1",
            },
            "cancelled-build": {
                "nvrs": "cancelled-1.0-1",
                "build_pipeline_url": "https://build/cancelled",
            },
        }

        await util.increment_failed_image_counters(
            context=FailedImageCounterContext(
                group="openshift-4.18",
                build_variant=BuildVariant.OCP,
                jenkins_url="https://jenkins/1",
                failure_categories=categories,
                failed_entries=failed_entries,
                increment_counter=mock_increment,
            )
        )

        self.assertEqual(
            [call.args[0] for call in mock_increment.await_args_list],
            [
                "count:build-failure:konflux:openshift-4.18:build-failure",
                "count:ec-failure:konflux:openshift-4.18:its-failure",
                "count:release-failure:konflux:openshift-4.18:release-failure",
                "count:post-build-failure:konflux:openshift-4.18:post-build-failure",
                "count:plr-cancellation:konflux:openshift-4.18:cancelled-build",
            ],
        )
        mock_increment.assert_any_await(
            "count:ec-failure:konflux:openshift-4.18:its-failure",
            build_variant="ocp",
            jenkins_url="https://jenkins/1",
            nvr="its-1.0-1",
            pipeline_url="https://its/1",
        )

        mock_increment.assert_any_await(
            "count:post-build-failure:konflux:openshift-4.18:post-build-failure",
            build_variant="ocp",
            jenkins_url="https://jenkins/1",
            nvr="post-build-1.0-1",
            pipeline_url="https://post-build/1",
        )
        mock_increment.assert_any_await(
            "count:plr-cancellation:konflux:openshift-4.18:cancelled-build",
            build_variant="ocp",
            jenkins_url="https://jenkins/1",
            nvr="cancelled-1.0-1",
            pipeline_url="https://build/cancelled",
        )

    async def test_update_build_fail_counters(self):
        """Build counters reset successes and update only meaningful failures."""
        mock_reset = AsyncMock()
        mock_increment = AsyncMock()
        mock_logger = MagicMock()
        failed_images = ["build-failure", "its-failure", "release-failure", "post-build-failure", "parent-failure"]
        failed_entries = {
            "build-failure": {
                "task_id": "build-task",
                "outcome": "build_error",
                "nvrs": "build-1.0-1",
                "build_pipeline_url": "https://build/1",
            },
            "its-failure": {
                "task_id": "its-task",
                "outcome": "its_error",
                "nvrs": "its-1.0-1",
                "ec_pipeline_url": "https://its/1",
            },
            "post-build-failure": {
                "task_id": "post-build-task",
                "outcome": "post_build_error",
                "nvrs": "post-build-1.0-1",
                "post_build_pipeline": "https://post-build/1",
            },
            "release-failure": {
                "task_id": "release-task",
                "outcome": "release_error",
                "nvrs": "release-1.0-1",
                "release_pipeline": "https://release/1",
            },
            "parent-failure": {
                "task_id": "n/a",
                "message": "parent images failed to build",
            },
        }

        with patch.object(util, "logger", mock_logger):
            await util.update_build_fail_counters(
                context=BuildFailCounterContext(
                    group="openshift-4.18",
                    assembly="stream",
                    build_variant=BuildVariant.OCP,
                    jenkins_url="https://jenkins/1",
                    built_images=["successful-image"],
                    failed_images=failed_images,
                    failed_entries=failed_entries,
                    reset_counter=mock_reset,
                    increment_counter=mock_increment,
                )
            )

        self.assertEqual(
            {call.args[0] for call in mock_reset.await_args_list},
            {
                "count:build-failure:konflux:openshift-4.18:successful-image",
                "count:ec-failure:konflux:openshift-4.18:successful-image",
                "count:release-failure:konflux:openshift-4.18:successful-image",
                "count:post-build-failure:konflux:openshift-4.18:successful-image",
                "count:plr-cancellation:konflux:openshift-4.18:successful-image",
                "count:plr-cancellation:konflux:openshift-4.18:build-failure",
                "count:plr-cancellation:konflux:openshift-4.18:its-failure",
                "count:plr-cancellation:konflux:openshift-4.18:release-failure",
                "count:plr-cancellation:konflux:openshift-4.18:post-build-failure",
            },
        )
        self.assertEqual(
            [call.args[0] for call in mock_increment.await_args_list],
            [
                "count:build-failure:konflux:openshift-4.18:build-failure",
                "count:ec-failure:konflux:openshift-4.18:its-failure",
                "count:release-failure:konflux:openshift-4.18:release-failure",
                "count:post-build-failure:konflux:openshift-4.18:post-build-failure",
            ],
        )
        mock_logger.info.assert_called_once()

    async def test_build_and_cancellation_counter_transitions(self):
        """Cancellation preserves build failures; a real failure or success clears cancellations."""
        for build_only in (False, True):
            with self.subTest(build_only=build_only):
                counts = {}
                metadata = {}
                group = "okd-5.1" if build_only else "openshift-4.18"
                variant = BuildVariant.OKD if build_only else BuildVariant.OCP
                build_key = f"count:build-failure:konflux:{group}:stream-coreos-extensions"
                cancel_key = f"count:plr-cancellation:konflux:{group}:stream-coreos-extensions"

                async def reset_counter(branch):
                    counts.pop(branch, None)

                async def increment_counter(branch, **kwargs):
                    counts[branch] = counts.get(branch, 0) + 1
                    metadata[branch] = kwargs

                async def update(outcome):
                    success = outcome == "success"
                    await util.update_build_fail_counters(
                        context=BuildFailCounterContext(
                            group=group,
                            assembly="stream",
                            build_variant=variant,
                            jenkins_url="https://jenkins/1",
                            built_images=["stream-coreos-extensions"] if success else [],
                            failed_images=[] if success else ["stream-coreos-extensions"],
                            failed_entries={}
                            if success
                            else {
                                "stream-coreos-extensions": {
                                    "task_id": "plr-1",
                                    "outcome": outcome,
                                    "nvrs": "stream-coreos-extensions-1.0-1",
                                    "build_pipeline_url": "https://build/1",
                                }
                            },
                            reset_counter=reset_counter,
                            increment_counter=increment_counter,
                            build_only=build_only,
                        )
                    )

                await update("build_error")
                self.assertEqual(counts, {build_key: 1})

                await update("cancelled")
                self.assertEqual(counts, {build_key: 1, cancel_key: 1})
                self.assertEqual(metadata[cancel_key]["pipeline_url"], "https://build/1")

                await update("cancelled")
                self.assertEqual(counts, {build_key: 1, cancel_key: 2})

                await update("build_error")
                self.assertEqual(counts, {build_key: 2})

                await update("cancelled")
                self.assertEqual(counts, {build_key: 2, cancel_key: 1})

                await update("success")
                self.assertEqual(counts, {})

    async def test_update_rebase_fail_counters(self):
        """Rebase counters reset successful images and increment direct failures only."""
        mock_reset = AsyncMock()
        mock_increment = AsyncMock()

        await util.update_rebase_fail_counters(
            context=self._rebase_counter_context(
                image_build_strategy=BuildStrategy.ALL,
                group_images=["successful-image", "failed-image", "skipped-image"],
                reset_counter=mock_reset,
                increment_counter=mock_increment,
                failed_images=["failed-image"],
                skipped_due_to_parent=["skipped-image"],
            ),
        )

        mock_reset.assert_awaited_once_with("count:rebase-failure:konflux:openshift-4.18:successful-image")
        mock_increment.assert_awaited_once_with(
            "count:rebase-failure:konflux:openshift-4.18:failed-image",
            build_variant="ocp",
            jenkins_url="https://jenkins/1",
        )

    async def test_update_rebase_fail_counters_skips_non_stream_assemblies(self):
        """Rebase counters are not updated outside the stream assembly."""
        mock_reset = AsyncMock()
        mock_increment = AsyncMock()

        await util.update_rebase_fail_counters(
            context=self._rebase_counter_context(
                assembly="4.18.1",
                image_build_strategy=BuildStrategy.ALL,
                group_images=["successful-image"],
                reset_counter=mock_reset,
                increment_counter=mock_increment,
            ),
        )

        mock_reset.assert_not_awaited()
        mock_increment.assert_not_awaited()

    async def test_update_rebase_fail_counters_rejects_string_strategy(self):
        """Rebase counters require a validated BuildStrategy value."""
        with self.assertRaises(ValidationError):
            self._rebase_counter_context(image_build_strategy="all")

    async def test_update_rebase_fail_counters_only_strategy_uses_state(self):
        """The ONLY strategy resets successful images recorded in rebase state."""
        mock_reset = AsyncMock()
        mock_increment = AsyncMock()

        with tempfile.TemporaryDirectory() as tempdir:
            state_path = Path(tempdir, "state.yaml")
            state_path.write_text("images:konflux:rebase:\n  images:\n    parent-image:\n      status: success\n")
            await util.update_rebase_fail_counters(
                context=self._rebase_counter_context(
                    image_build_strategy=BuildStrategy.ONLY,
                    group_images=["requested-image"],
                    requested_images=["requested-image"],
                    state_path=state_path,
                    failed_images=["failed-image"],
                    reset_counter=mock_reset,
                    increment_counter=mock_increment,
                ),
            )

        mock_reset.assert_awaited_once_with("count:rebase-failure:konflux:openshift-4.18:parent-image")

    async def test_update_rebase_fail_counters_except_strategy_uses_exclusions(self):
        """The EXCEPT strategy does not reset explicitly excluded images."""
        mock_reset = AsyncMock()
        mock_increment = AsyncMock()

        await util.update_rebase_fail_counters(
            context=self._rebase_counter_context(
                image_build_strategy=BuildStrategy.EXCEPT,
                group_images=["healthy-image", "excluded-image"],
                images_excluded=["excluded-image"],
                reset_counter=mock_reset,
                increment_counter=mock_increment,
            ),
        )

        mock_reset.assert_awaited_once_with("count:rebase-failure:konflux:openshift-4.18:healthy-image")

    async def test_update_rebase_fail_counters_swallows_redis_error(self):
        """A Redis error during rebase counter updates is logged, not raised."""
        mock_reset = AsyncMock(side_effect=redis.exceptions.TimeoutError("Timeout connecting to server"))
        mock_increment = AsyncMock()
        mock_logger = MagicMock()

        with patch.object(util, "logger", mock_logger):
            await util.update_rebase_fail_counters(
                context=self._rebase_counter_context(
                    image_build_strategy=BuildStrategy.ALL,
                    group_images=["successful-image"],
                    reset_counter=mock_reset,
                    increment_counter=mock_increment,
                ),
            )

        mock_logger.warning.assert_called_once()

    async def test_update_rebase_fail_counters_propagates_non_redis_error(self):
        """A non-Redis error during rebase counter updates still propagates."""
        mock_reset = AsyncMock(side_effect=ValueError("boom"))
        mock_increment = AsyncMock()

        with self.assertRaises(ValueError):
            await util.update_rebase_fail_counters(
                context=self._rebase_counter_context(
                    image_build_strategy=BuildStrategy.ALL,
                    group_images=["successful-image"],
                    reset_counter=mock_reset,
                    increment_counter=mock_increment,
                ),
            )

    async def test_update_build_fail_counters_swallows_redis_error(self):
        """A Redis error during build counter updates is logged, not raised."""
        mock_reset = AsyncMock(side_effect=redis.exceptions.ConnectionError("Error connecting to server"))
        mock_increment = AsyncMock()
        mock_logger = MagicMock()

        with patch.object(util, "logger", mock_logger):
            await util.update_build_fail_counters(
                context=BuildFailCounterContext(
                    group="openshift-4.18",
                    assembly="stream",
                    build_variant=BuildVariant.OCP,
                    jenkins_url="https://jenkins/1",
                    built_images=["successful-image"],
                    failed_images=[],
                    failed_entries={},
                    reset_counter=mock_reset,
                    increment_counter=mock_increment,
                )
            )

        mock_logger.warning.assert_called_once()

    async def test_update_build_fail_counters_propagates_non_redis_error(self):
        """A non-Redis error during build counter updates still propagates."""
        mock_reset = AsyncMock(side_effect=ValueError("boom"))
        mock_increment = AsyncMock()

        with self.assertRaises(ValueError):
            await util.update_build_fail_counters(
                context=BuildFailCounterContext(
                    group="openshift-4.18",
                    assembly="stream",
                    build_variant=BuildVariant.OCP,
                    jenkins_url="https://jenkins/1",
                    built_images=["successful-image"],
                    failed_images=[],
                    failed_entries={},
                    reset_counter=mock_reset,
                    increment_counter=mock_increment,
                )
            )

    async def test_update_rebase_fail_counters_swallows_missing_credential_error(self):
        """The artcommonlib RedisError (missing credential) is logged, not raised."""
        mock_reset = AsyncMock(side_effect=ArtRedisError("Please define REDIS_SERVER_PASSWORD env var"))
        mock_increment = AsyncMock()
        mock_logger = MagicMock()

        with patch.object(util, "logger", mock_logger):
            await util.update_rebase_fail_counters(
                context=self._rebase_counter_context(
                    image_build_strategy=BuildStrategy.ALL,
                    group_images=["successful-image"],
                    reset_counter=mock_reset,
                    increment_counter=mock_increment,
                ),
            )

        mock_logger.warning.assert_called_once()

    async def test_update_rebase_fail_counters_increments_despite_reset_redis_error(self):
        """A Redis error during the reset phase does not skip the increment phase."""
        mock_reset = AsyncMock(side_effect=redis.exceptions.TimeoutError("Timeout connecting to server"))
        mock_increment = AsyncMock()
        mock_logger = MagicMock()

        with patch.object(util, "logger", mock_logger):
            await util.update_rebase_fail_counters(
                context=self._rebase_counter_context(
                    image_build_strategy=BuildStrategy.ALL,
                    group_images=["successful-image", "failed-image"],
                    reset_counter=mock_reset,
                    increment_counter=mock_increment,
                    failed_images=["failed-image"],
                ),
            )

        mock_increment.assert_awaited_once_with(
            "count:rebase-failure:konflux:openshift-4.18:failed-image",
            build_variant="ocp",
            jenkins_url="https://jenkins/1",
        )
        mock_logger.warning.assert_called_once()

    async def test_update_build_fail_counters_increments_despite_reset_redis_error(self):
        """A reset-phase Redis error does not skip build-failure increments."""
        mock_reset = AsyncMock(side_effect=redis.exceptions.ConnectionError("Error connecting to server"))
        mock_increment = AsyncMock()
        mock_logger = MagicMock()
        failed_entries = {
            "build-failure": {
                "task_id": "build-task",
                "outcome": "build_error",
                "nvrs": "build-1.0-1",
                "build_pipeline_url": "https://build/1",
            },
        }

        with patch.object(util, "logger", mock_logger):
            await util.update_build_fail_counters(
                context=BuildFailCounterContext(
                    group="openshift-4.18",
                    assembly="stream",
                    build_variant=BuildVariant.OCP,
                    jenkins_url="https://jenkins/1",
                    built_images=["successful-image"],
                    failed_images=["build-failure"],
                    failed_entries=failed_entries,
                    reset_counter=mock_reset,
                    increment_counter=mock_increment,
                )
            )

        mock_increment.assert_awaited_once()
        self.assertEqual(mock_increment.await_args.args[0], "count:build-failure:konflux:openshift-4.18:build-failure")
        mock_logger.warning.assert_called_once()

    @patch("artcommonlib.redis.get_value", new_callable=AsyncMock)
    @patch("artcommonlib.redis.get_keys", new_callable=AsyncMock)
    async def test_get_counter_failures_build(self, mock_get_keys, mock_get_value):
        # Mock get_keys to handle both the initial failure key search and metadata discovery
        def mock_get_keys_side_effect(pattern):
            if pattern.endswith(':*:failure'):
                # Initial search for failure keys
                return [
                    'count:build-failure:konflux:openshift-4.21:ironic:failure',
                    'count:build-failure:konflux:openshift-4.21:ovn-kubernetes:failure',
                ]
            elif 'ironic' in pattern:
                # Metadata discovery for ironic
                return [
                    'count:build-failure:konflux:openshift-4.21:ironic:failure',
                    'count:build-failure:konflux:openshift-4.21:ironic:jenkins_url',
                    'count:build-failure:konflux:openshift-4.21:ironic:nvr',
                ]
            elif 'ovn-kubernetes' in pattern:
                # Metadata discovery for ovn-kubernetes
                return [
                    'count:build-failure:konflux:openshift-4.21:ovn-kubernetes:failure',
                    'count:build-failure:konflux:openshift-4.21:ovn-kubernetes:jenkins_url',
                    'count:build-failure:konflux:openshift-4.21:ovn-kubernetes:nvr',
                ]
            return []

        mock_get_keys.side_effect = mock_get_keys_side_effect
        mock_get_value.side_effect = lambda key: {
            'count:build-failure:konflux:openshift-4.21:ironic:failure': '5',
            'count:build-failure:konflux:openshift-4.21:ironic:jenkins_url': 'http://j/1',
            'count:build-failure:konflux:openshift-4.21:ironic:nvr': 'ironic-1.0-1',
            'count:build-failure:konflux:openshift-4.21:ovn-kubernetes:failure': '2',
            'count:build-failure:konflux:openshift-4.21:ovn-kubernetes:jenkins_url': '',
            'count:build-failure:konflux:openshift-4.21:ovn-kubernetes:nvr': None,
        }.get(key)
        result = await util.get_counter_failures('build-failure', 'openshift-4.21')
        self.assertEqual(result['ironic']['failure_count'], 5)
        self.assertEqual(result['ironic']['jenkins_url'], 'http://j/1')
        self.assertEqual(result['ironic']['nvr'], 'ironic-1.0-1')
        self.assertEqual(result['ovn-kubernetes']['failure_count'], 2)

    @patch("artcommonlib.redis.get_keys", new_callable=AsyncMock)
    async def test_get_counter_failures_empty(self, mock_get_keys):
        mock_get_keys.return_value = []
        result = await util.get_counter_failures('build-failure', 'openshift-4.21')
        self.assertEqual(result, {})

    @patch("artcommonlib.redis.get_value", new_callable=AsyncMock)
    @patch("artcommonlib.redis.get_keys", new_callable=AsyncMock)
    async def test_get_counter_failures_filters_by_build_variant(self, mock_get_keys, mock_get_value):
        """Only failure records matching the requested build variant are returned."""

        def mock_get_keys_side_effect(pattern):
            if pattern.endswith(":*:failure"):
                return [
                    "count:build-failure:konflux:oadp-1.4:shared-image:failure",
                    "count:build-failure:konflux:logging-6.6:shared-image:failure",
                ]
            if "oadp-1.4:shared-image" in pattern:
                return [
                    "count:build-failure:konflux:oadp-1.4:shared-image:failure",
                    "count:build-failure:konflux:oadp-1.4:shared-image:build_variant",
                ]
            if "logging-6.6:shared-image" in pattern:
                return [
                    "count:build-failure:konflux:logging-6.6:shared-image:failure",
                    "count:build-failure:konflux:logging-6.6:shared-image:build_variant",
                ]
            return []

        mock_get_keys.side_effect = mock_get_keys_side_effect
        mock_get_value.side_effect = lambda key: {
            "count:build-failure:konflux:oadp-1.4:shared-image:failure": "3",
            "count:build-failure:konflux:oadp-1.4:shared-image:build_variant": "oadp",
            "count:build-failure:konflux:logging-6.6:shared-image:failure": "5",
            "count:build-failure:konflux:logging-6.6:shared-image:build_variant": "openshift-logging",
        }.get(key)

        result = await util.get_counter_failures("build-failure", "*", build_variant="oadp")

        self.assertEqual(set(result), {"shared-image"})
        self.assertEqual(result["shared-image"]["build_variant"], "oadp")

    @patch("artcommonlib.redis.get_value", new_callable=AsyncMock)
    @patch("artcommonlib.redis.get_keys", new_callable=AsyncMock)
    async def test_get_rebase_failures_filters_by_build_variant(self, mock_get_keys, mock_get_value):
        """Rebase failure queries support the same build variant filter as other counters."""

        def mock_get_keys_side_effect(pattern):
            if pattern.endswith(":*:failure"):
                return [
                    "count:rebase-failure:konflux:openshift-4.21:ocp-image:failure",
                    "count:rebase-failure:konflux:okd-4.21:okd-image:failure",
                ]
            if "openshift-4.21:ocp-image" in pattern:
                return [
                    "count:rebase-failure:konflux:openshift-4.21:ocp-image:failure",
                    "count:rebase-failure:konflux:openshift-4.21:ocp-image:build_variant",
                ]
            if "okd-4.21:okd-image" in pattern:
                return [
                    "count:rebase-failure:konflux:okd-4.21:okd-image:failure",
                    "count:rebase-failure:konflux:okd-4.21:okd-image:build_variant",
                ]
            return []

        mock_get_keys.side_effect = mock_get_keys_side_effect
        mock_get_value.side_effect = lambda key: {
            "count:rebase-failure:konflux:openshift-4.21:ocp-image:failure": "3",
            "count:rebase-failure:konflux:openshift-4.21:ocp-image:build_variant": "ocp",
            "count:rebase-failure:konflux:okd-4.21:okd-image:failure": "2",
            "count:rebase-failure:konflux:okd-4.21:okd-image:build_variant": "okd",
        }.get(key)

        result = await util.get_rebase_failures("*", ["rebase-failure"], ["konflux"], build_variant="okd")

        self.assertEqual(set(result), {"okd-image"})
        self.assertNotIn("ocp-image", result)
        self.assertEqual(result["okd-image"]["failure_count"], 2)
        self.assertEqual(result["okd-image"]["build_variant"], "okd")

    @patch("artcommonlib.redis.get_keys", new_callable=AsyncMock)
    async def test_get_counter_failures_redis_error(self, mock_get_keys):
        mock_get_keys.side_effect = Exception("Redis connection refused")
        result = await util.get_counter_failures('build-failure', 'openshift-4.21', logger=MagicMock())
        self.assertEqual(result, {})

    @patch("artcommonlib.redis.get_value", new_callable=AsyncMock)
    @patch("artcommonlib.redis.get_keys", new_callable=AsyncMock)
    async def test_get_counter_failures_ec(self, mock_get_keys, mock_get_value):
        def mock_get_keys_side_effect(pattern):
            if pattern.endswith(':*:failure'):
                return ['count:ec-failure:konflux:openshift-4.21:ironic:failure']
            elif 'ironic' in pattern:
                return [
                    'count:ec-failure:konflux:openshift-4.21:ironic:failure',
                    'count:ec-failure:konflux:openshift-4.21:ironic:jenkins_url',
                    'count:ec-failure:konflux:openshift-4.21:ironic:pipeline_url',
                ]
            return []

        mock_get_keys.side_effect = mock_get_keys_side_effect
        mock_get_value.side_effect = lambda key: {
            'count:ec-failure:konflux:openshift-4.21:ironic:failure': '3',
            'count:ec-failure:konflux:openshift-4.21:ironic:jenkins_url': 'http://j/1',
            'count:ec-failure:konflux:openshift-4.21:ironic:pipeline_url': 'http://its/plr/1',
        }.get(key)
        result = await util.get_counter_failures('ec-failure', 'openshift-4.21')
        self.assertEqual(result['ironic']['failure_count'], 3)
        self.assertEqual(result['ironic']['jenkins_url'], 'http://j/1')
        self.assertEqual(result['ironic']['pipeline_url'], 'http://its/plr/1')

    @patch("artcommonlib.redis.get_value", new_callable=AsyncMock)
    @patch("artcommonlib.redis.get_keys", new_callable=AsyncMock)
    async def test_get_counter_failures_release(self, mock_get_keys, mock_get_value):
        def mock_get_keys_side_effect(pattern):
            if pattern.endswith(':*:failure'):
                return ['count:release-failure:konflux:openshift-4.21:ose-base:failure']
            elif 'ose-base' in pattern:
                return [
                    'count:release-failure:konflux:openshift-4.21:ose-base:failure',
                    'count:release-failure:konflux:openshift-4.21:ose-base:jenkins_url',
                    'count:release-failure:konflux:openshift-4.21:ose-base:nvr',
                ]
            return []

        mock_get_keys.side_effect = mock_get_keys_side_effect
        mock_get_value.side_effect = lambda key: {
            'count:release-failure:konflux:openshift-4.21:ose-base:failure': '2',
            'count:release-failure:konflux:openshift-4.21:ose-base:jenkins_url': 'http://j/2',
            'count:release-failure:konflux:openshift-4.21:ose-base:nvr': 'ose-base-1.0-1',
        }.get(key)
        result = await util.get_counter_failures('release-failure', 'openshift-4.21')
        self.assertEqual(result['ose-base']['failure_count'], 2)
        self.assertEqual(result['ose-base']['jenkins_url'], 'http://j/2')
        self.assertEqual(result['ose-base']['nvr'], 'ose-base-1.0-1')

    @patch("artcommonlib.redis.get_keys", new_callable=AsyncMock)
    async def test_get_counter_failures_ec_empty(self, mock_get_keys):
        mock_get_keys.return_value = []
        result = await util.get_counter_failures('ec-failure', 'openshift-4.21')
        self.assertEqual(result, {})


class TestSelectPackageOwner(IsolatedAsyncioTestCase):
    """Verify select_package_owner picks the ET package owner by software lifecycle phase."""

    def setUp(self):
        self.advisory_config = {
            "package_owner": "normal@redhat.com",
            "package_owner_eus": "eus@redhat.com",
        }

    def test_extended_support_uses_eus_owner(self):
        self.assertEqual(
            util.select_package_owner(self.advisory_config, "extended_support"),
            "eus@redhat.com",
        )

    def test_extended_support_raises_when_eus_owner_absent(self):
        config = {"package_owner": "normal@redhat.com"}
        with self.assertRaises(ValueError):
            util.select_package_owner(config, "extended_support")

    def test_extended_support_raises_when_eus_owner_empty(self):
        config = {"package_owner": "normal@redhat.com", "package_owner_eus": ""}
        with self.assertRaises(ValueError):
            util.select_package_owner(config, "extended_support")

    def test_release_phase_uses_normal_owner(self):
        self.assertEqual(util.select_package_owner(self.advisory_config, "release"), "normal@redhat.com")

    def test_none_phase_uses_normal_owner(self):
        self.assertEqual(util.select_package_owner(self.advisory_config, None), "normal@redhat.com")

    def test_unknown_phase_raises(self):
        with self.assertRaises(ValueError):
            util.select_package_owner(self.advisory_config, "unknown")


class TestMailBuildFailureOwnersKonflux(IsolatedAsyncioTestCase):
    """Tests for mail_build_failure_owners_konflux (ART-21640)."""

    def setUp(self):
        self.mail_client = MagicMock()
        self.default_owner = 'aos-art-automation+failed-ocp4-konflux-build@redhat.com'

    def _failure(self, **overrides):
        record = {
            'name': 'ironic',
            'nvrs': 'ironic-container-v4.20.0-1',
            'status': '-1',
            'owners': 'owner@redhat.com',
            'message': 'build failed',
            'build_pipeline_url': 'https://konflux.example/pipelinerun/abc',
            'task_url': 'https://konflux.example/pipelinerun/abc',
        }
        record.update(overrides)
        return record

    def test_sends_to_owners_with_pipeline_url(self):
        failed = {'ironic': self._failure()}
        util.mail_build_failure_owners_konflux(failed, self.mail_client, self.default_owner)

        self.mail_client.send_mail.assert_called_once()
        args, kwargs = self.mail_client.send_mail.call_args
        to = kwargs.get('to') or args[0]
        subject = kwargs.get('subject') or args[1]
        content = kwargs.get('content') or args[2]

        self.assertIn('owner@redhat.com', to)
        self.assertIn(self.default_owner, to)
        self.assertIn('ironic', subject)
        self.assertIn('https://konflux.example/pipelinerun/abc', content)
        self.assertIn('build failed', content)
        self.assertNotIn('OSBS', content)

    def test_skips_successful_status(self):
        failed = {'ironic': self._failure(status='0')}
        util.mail_build_failure_owners_konflux(failed, self.mail_client, self.default_owner)
        self.mail_client.send_mail.assert_not_called()

    def test_art_only_owner_uses_default(self):
        failed = {'ironic': self._failure(owners='aos-team-art@redhat.com')}
        util.mail_build_failure_owners_konflux(failed, self.mail_client, self.default_owner)

        to = self.mail_client.send_mail.call_args.kwargs.get('to') or self.mail_client.send_mail.call_args[0][0]
        self.assertEqual(to, [self.default_owner, self.default_owner])

    def test_missing_owners_uses_default(self):
        failed = {'ironic': self._failure(owners='')}
        util.mail_build_failure_owners_konflux(failed, self.mail_client, self.default_owner)

        to = self.mail_client.send_mail.call_args.kwargs.get('to') or self.mail_client.send_mail.call_args[0][0]
        self.assertEqual(to, [self.default_owner, self.default_owner])

    def test_falls_back_to_task_url(self):
        failed = {
            'ironic': self._failure(
                build_pipeline_url='',
                task_url='https://konflux.example/task/xyz',
            )
        }
        util.mail_build_failure_owners_konflux(failed, self.mail_client, self.default_owner)
        content = (
            self.mail_client.send_mail.call_args.kwargs.get('content') or self.mail_client.send_mail.call_args[0][2]
        )
        self.assertIn('https://konflux.example/task/xyz', content)

    def test_reports_consecutive_failure_count_when_known(self):
        failed = {'ironic': self._failure()}
        util.mail_build_failure_owners_konflux(
            failed, self.mail_client, self.default_owner, failure_counts={'ironic': 3}
        )
        content = (
            self.mail_client.send_mail.call_args.kwargs.get('content') or self.mail_client.send_mail.call_args[0][2]
        )
        self.assertIn('failed 3 consecutive Konflux builds', content)

    def test_falls_back_to_generic_text_without_failure_counts(self):
        failed = {'ironic': self._failure()}
        util.mail_build_failure_owners_konflux(failed, self.mail_client, self.default_owner)
        content = (
            self.mail_client.send_mail.call_args.kwargs.get('content') or self.mail_client.send_mail.call_args[0][2]
        )
        self.assertIn('only sent when the build fails consistently', content)

    def test_continues_after_one_delivery_fails(self):
        failed = {
            'ironic': self._failure(name='ironic'),
            'ceo': self._failure(name='ceo'),
        }
        self.mail_client.send_mail.side_effect = [Exception('smtp error'), None]
        util.mail_build_failure_owners_konflux(failed, self.mail_client, self.default_owner)
        self.assertEqual(self.mail_client.send_mail.call_count, 2)
