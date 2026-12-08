"""Fail-closed contract between the build caller and tenant verification."""

import asyncio
import copy
import json
import logging
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from artcommonlib.konflux.konflux_build_record import KonfluxFbcBuildRecord
from artcommonlib.model import Model
from doozerlib.backend.artifact_verification import (
    require_verified_reuse,
    verification_config,
    verification_identity,
)
from doozerlib.backend.konflux_client import KonfluxClient
from doozerlib.backend.pipelinerun_utils import PipelineRunInfo

CONFIG = {
    'url': 'https://gitlab.example.com/art-config.git',
    'revision': 'a' * 40,
    'path': 'integration-tests/tenant/verify-artifact.yaml',
    'params': {'TARGET': 'rhosdt'},
}


class TestVerificationConfig(unittest.TestCase):
    def test_absence_and_valid_configuration(self):
        self.assertIsNone(verification_config(Model()))
        self.assertIsNone(verification_config(Model({'konflux': {}})))
        self.assertEqual(verification_config(Model({'konflux': {'verification_pipeline': CONFIG}})), CONFIG)

    def test_invalid_or_reserved_configuration_fails(self):
        for field, value in (
            ('revision', 'main'),
            ('revision', ''),
            ('url', ''),
            ('url', 'http://example.com/a'),
            ('path', '../pipeline.yaml'),
            ('path', '/pipeline.yaml'),
            ('path', ''),
            ('params', {'SNAPSHOT': 'forged'}),
            ('params', {'ART_CONFIG_REVISION': 'main'}),
            ('params', {'POLICY_CONFIGURATION': 'other'}),
            ('params', {'EFFECTIVE_TIME': 'now'}),
            ('params', {'SINGLE_COMPONENT': 'false'}),
            ('params', {'X': 123}),
            ('params', {'RHOSDT_TESTS_REVISION': 'main'}),
            ('params', {'PRODUCT_TEST_TASK_REVISION': 'main'}),
            ('params', {'RHOSDT_TEST_IMAGE': 'quay.io/test/tool:latest'}),
            ('unknown', 'value'),
        ):
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                verification_config(Model({'konflux': {'verification_pipeline': {**CONFIG, field: value}}}))
        for value in ({}, None, 'pipeline'):
            with self.subTest(value=value), self.assertRaises(ValueError):
                verification_config(Model({'konflux': {'verification_pipeline': value}}))

    def test_only_matching_aggregate_provenance_can_be_reused(self):
        identity = verification_identity(CONFIG, 'tenant/policy')
        self.assertEqual(identity, verification_identity(copy.deepcopy(CONFIG), 'tenant/policy'))
        self.assertNotEqual(identity, verification_identity({**CONFIG, 'revision': 'f' * 40}, 'tenant/policy'))
        self.assertNotEqual(identity, verification_identity(CONFIG, 'tenant/other-policy'))
        record = KonfluxFbcBuildRecord(nvr='fbc-1-1')
        with self.assertRaisesRegex(ValueError, 'verification'):
            require_verified_reuse(record, CONFIG, 'tenant/policy')
        record.verification_pipeline_id = identity
        record.ec_pipeline_url = 'https://konflux.example.com/run'
        require_verified_reuse(record, CONFIG, 'tenant/policy')
        with self.assertRaises(ValueError):
            require_verified_reuse(record, {**CONFIG, 'revision': 'f' * 40}, 'tenant/policy')
        record.ec_pipeline_url = ''
        with self.assertRaises(ValueError):
            require_verified_reuse(record, CONFIG, 'tenant/policy')


class TestArtifactVerification(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.client = KonfluxClient.__new__(KonfluxClient)
        self.client.dry_run = False
        self.client._logger = logging.getLogger('test-verification')
        self.run = {
            'metadata': {'name': 'verify-artifact-test', 'namespace': 'tenant'},
            'status': {
                'conditions': [{'type': 'Succeeded', 'status': 'True'}],
                'results': [
                    {'name': 'verification-status', 'value': 'SUCCESS'},
                    {'name': 'TEST_OUTPUT', 'value': json.dumps({'result': 'SUCCESS', 'failures': 0})},
                ],
            },
        }
        self.client._create = AsyncMock(return_value=MagicMock(to_dict=lambda: self.run))
        self.client.wait_for_pipelinerun = AsyncMock(side_effect=lambda *a, **kw: PipelineRunInfo(self.run, {}))
        self.client.resource_url = MagicMock(return_value='https://konflux.example.com/verify-artifact-test')
        self.kwargs = dict(
            namespace='tenant',
            application_name='fbc-rhosdt-0-158',
            component_name='fbc-rhosdt-0-158-otel',
            image_pullspec='quay.io/example/fbc@sha256:' + 'c' * 64,
            source_url='https://github.com/example/fbc',
            commit_sha='d' * 40,
            pipeline_config=CONFIG,
            ec_policy='rhtap-releng-tenant/fbc-stage',
            logger=self.client._logger,
        )

    async def test_creates_pinned_run_with_digest_runner_architecture_and_watcher(self):
        result = await self.client.verify_artifact(**self.kwargs)
        self.assertFalse(result.failed)
        self.assertEqual(result.pipeline_url, 'https://konflux.example.com/verify-artifact-test')
        manifest = self.client._create.call_args.args[0]
        spec = manifest['spec']
        self.assertEqual(spec['pipelineRef']['resolver'], 'git')
        self.assertEqual(
            {p['name']: p['value'] for p in spec['pipelineRef']['params']},
            {
                'url': CONFIG['url'],
                'revision': CONFIG['revision'],
                'pathInRepo': CONFIG['path'],
            },
        )
        params = {p['name']: p['value'] for p in spec['params']}
        self.assertEqual(params['ART_CONFIG_REVISION'], CONFIG['revision'])
        self.assertEqual(params['POLICY_CONFIGURATION'], self.kwargs['ec_policy'])
        snapshot = json.loads(params['SNAPSHOT'])
        self.assertEqual(snapshot['application'], self.kwargs['application_name'])
        self.assertEqual(snapshot['components'][0]['containerImage'], self.kwargs['image_pullspec'])
        self.assertEqual(snapshot['components'][0]['source']['git']['revision'], self.kwargs['commit_sha'])
        self.assertEqual(spec['taskRunTemplate']['serviceAccountName'], 'konflux-integration-runner')
        self.assertEqual(spec['taskRunTemplate']['podTemplate']['nodeSelector'], {'kubernetes.io/arch': 'amd64'})
        self.assertEqual(spec['timeouts'], {'pipeline': '9h', 'finally': '5m'})
        self.assertGreater(int(manifest['metadata']['annotations']['art-overall-timeout-minutes']), 540)
        self.assertIn('doozer-watch-id', manifest['metadata']['labels'])
        self.assertEqual(manifest['metadata']['labels']['art.redhat.com/purpose'], 'artifact-verification')
        self.client.wait_for_pipelinerun.assert_awaited_once_with('verify-artifact-test', namespace='tenant')

    async def test_incomplete_or_contradictory_aggregate_never_passes(self):
        original = copy.deepcopy(self.run)
        cases = [
            [],
            original['status']['results'][:1],
            original['status']['results'][1:],
            original['status']['results'] * 2,
            [{'name': 'verification-status', 'value': 'FAILURE'}, original['status']['results'][1]],
        ]
        for output in (
            'invalid',
            '[]',
            'null',
            '{"result":"SUCCESS","failures":true}',
            '{"result":"SUCCESS","failures":"0"}',
            '{"result":"SUCCESS"}',
            '{"result":"FAILURE","failures":0}',
            '{"result":"SUCCESS","failures":1}',
        ):
            cases.append([original['status']['results'][0], {'name': 'TEST_OUTPUT', 'value': output}])
        for results in cases:
            with self.subTest(results=results):
                self.run['status']['results'] = results
                self.assertTrue((await self.client.verify_artifact(**self.kwargs)).failed)
        self.run['status']['results'] = original['status']['results']
        for conditions in (
            [],
            [{'type': 'Succeeded', 'status': 'Unknown'}],
            [{'type': 'Succeeded', 'status': 'False', 'reason': 'Cancelled'}],
        ):
            with self.subTest(conditions=conditions):
                self.run['status']['conditions'] = conditions
                self.assertTrue((await self.client.verify_artifact(**self.kwargs)).failed)

    async def test_wait_failure_retains_created_url(self):
        self.client.wait_for_pipelinerun.side_effect = TimeoutError('timed out')
        result = await self.client.verify_artifact(**self.kwargs)
        self.assertTrue(result.failed)
        self.assertEqual(result.pipeline_url, 'https://konflux.example.com/verify-artifact-test')

    async def test_unresponsive_watcher_has_local_deadline(self):
        async def never_returns(*args, **kwargs):
            await asyncio.Event().wait()

        self.client.wait_for_pipelinerun.side_effect = never_returns
        with patch('doozerlib.backend.konflux_client.ARTIFACT_VERIFICATION_TIMEOUT_SECONDS', 0.01, create=True):
            result = await asyncio.wait_for(self.client.verify_artifact(**self.kwargs), timeout=0.2)
        self.assertTrue(result.failed)
        self.assertEqual(result.pipeline_url, 'https://konflux.example.com/verify-artifact-test')

    async def test_creation_failure_does_not_wait(self):
        self.client._create.side_effect = RuntimeError('resolver unavailable')
        result = await self.client.verify_artifact(**self.kwargs)
        self.assertTrue(result.failed)
        self.assertEqual(result.pipeline_url, '')
        self.client.wait_for_pipelinerun.assert_not_awaited()

    async def test_reporting_failure_cannot_change_result(self):
        self.kwargs['on_check_update'] = AsyncMock(side_effect=RuntimeError('reporter unavailable'))
        self.assertFalse((await self.client.verify_artifact(**self.kwargs)).failed)

    async def test_dry_run_never_creates_or_waits(self):
        self.client.dry_run = True
        await self.client.verify_artifact(**self.kwargs)
        self.client._create.assert_not_awaited()
        self.client.wait_for_pipelinerun.assert_not_awaited()

    async def test_mutable_artifact_is_rejected_before_creation(self):
        self.kwargs['image_pullspec'] = 'quay.io/example/fbc:latest'
        self.assertTrue((await self.client.verify_artifact(**self.kwargs)).failed)
        self.client._create.assert_not_awaited()
