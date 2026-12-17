from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, patch

import aiohttp
import pytest
from artcommonlib.build_priority import (
    BUILD_PRIORITY_POLICY_URL,
    BuildPriorityPolicy,
    load_build_priority_policy,
    resolve_bundle_build_priority,
    resolve_image_build_priority,
)
from pydantic import ValidationError


def incident_policy(**overrides):
    return BuildPriorityPolicy.model_validate(
        {
            'enabled': True,
            'rules': [
                {'product': 'ocp', 'versions': ['4.19', '4.20', '4.21', '4.22', '5.0'], 'priority': 2},
                {'product': 'ocp', 'priority': 4},
            ],
            'default_priority': 3,
            **overrides,
        }
    )


@pytest.mark.parametrize('version', ['4.19', '4.20', '4.21', '4.22', '5.0'])
def test_development_cutoff_streams(version):
    assert incident_policy().priority_for('ocp', f'openshift-{version}') == '2'


@pytest.mark.parametrize('version', ['4.9', '4.13', '4.15', '4.17', '4.18', '4.23', '5.1'])
def test_other_ocp_streams(version):
    assert incident_policy().priority_for('ocp', f'openshift-{version}') == '4'


@pytest.mark.parametrize('product,group', [('rhacm2', 'acm-2.17'), ('openshift-logging', 'logging-6.6')])
def test_layered_products(product, group):
    assert incident_policy().priority_for(product, group) == '3'


def test_disabled_and_missing_flag_retain_existing_behavior():
    assert incident_policy(enabled=False).priority_for('ocp', 'openshift-4.20') is None
    assert BuildPriorityPolicy.model_validate({}).priority_for('ocp', 'openshift-4.20') is None


def test_min_version_uses_numeric_comparison():
    policy = incident_policy(rules=[{'product': 'ocp', 'min_version': '4.18', 'priority': 2}])
    assert policy.priority_for('ocp', 'openshift-4.9') == '3'
    assert policy.priority_for('ocp', 'openshift-4.18') == '2'
    assert policy.priority_for('ocp', 'openshift-4.20') == '2'
    assert policy.priority_for('ocp', 'openshift-5.0') == '2'
    assert policy.priority_for('ocp', 'unversioned') == '3'


def test_incident_override_precedes_general_rule():
    policy = incident_policy(
        rules=[
            {'product': 'rhacm2', 'versions': ['2.17'], 'priority': 2},
            {'product': 'rhacm2', 'priority': 4},
        ]
    )
    assert policy.priority_for('rhacm2', 'acm-2.17') == '2'
    assert policy.priority_for('rhacm2', 'acm-2.16') == '4'


@pytest.mark.parametrize(
    'config',
    [
        None,
        {'enabled': 'false'},
        {'enabled': 1},
        {'enabeld': True},
        {'default_priority': 0},
        {'default_priority': 1},
        {'default_priority': 11},
        {'default_priority': True},
        {'default_priority': '2'},
        {'rules': [{'product': 'unknown', 'priority': 3}]},
        {'rules': [{'product': 'ocp', 'priority': 0}]},
        {'rules': [{'product': 'ocp', 'priority': 1}]},
        {'rules': [{'product': 'ocp', 'priority': 11}]},
        {'rules': [{'product': 'ocp', 'priority': True}]},
        {'rules': [{'product': 'ocp', 'priority': 3, 'versions': []}]},
        {'rules': [{'product': 'ocp', 'priority': 3, 'versions': [4.20]}]},
        {'rules': [{'product': 'ocp', 'priority': 3, 'min_version': '4.18.0'}]},
    ],
)
def test_invalid_policy_is_rejected_even_when_disabled(config):
    with pytest.raises(ValidationError):
        BuildPriorityPolicy.model_validate(config)


class TestLoadBuildPriorityPolicy(IsolatedAsyncioTestCase):
    def setUp(self):
        patcher = patch('artcommonlib.build_priority.aiohttp.ClientSession')
        self.session_class = patcher.start()
        self.addCleanup(patcher.stop)
        self.session = MagicMock()
        self.session_class.return_value.__aenter__.return_value = self.session
        self.response = MagicMock()
        self.response.status = 200
        self.response.text = AsyncMock(return_value='enabled: true\ndefault_priority: 3\n')
        self.session.get.return_value.__aenter__.return_value = self.response

    async def test_fetches_canonical_main_snapshot(self):
        policy = await load_build_priority_policy()
        self.session.get.assert_called_once_with(BUILD_PRIORITY_POLICY_URL)
        self.response.raise_for_status.assert_called_once()
        assert policy.priority_for('rhacm2', 'acm-2.17') == '3'

    async def test_missing_file_retains_normal_priorities(self):
        self.response.status = 404
        policy = await load_build_priority_policy()
        assert not policy.enabled
        self.response.text.assert_not_awaited()

    async def test_http_failure_is_not_treated_as_disabled(self):
        self.response.raise_for_status.side_effect = aiohttp.ClientError('server unavailable')
        with pytest.raises(aiohttp.ClientError):
            await load_build_priority_policy()

    async def test_bad_policy_is_not_treated_as_disabled(self):
        self.response.text.return_value = 'enabled: "false"'
        with pytest.raises(ValidationError):
            await load_build_priority_policy()


@pytest.mark.parametrize(
    'priority,expected', [(1, '3'), (2, '3'), (3, '3'), (4, '4'), (5, '5'), (6, '6'), (7, '6'), (10, '6')]
)
def test_normal_image_priorities_stay_between_release_and_background(priority, expected):
    assert resolve_image_build_priority(priority) == expected
    assert resolve_image_build_priority(str(priority)) == expected


@pytest.mark.parametrize('priority,expected', [(1, '1'), (2, '3'), (6, '6'), (10, '6')])
def test_only_explicit_emergency_override_can_use_priority_one(priority, expected):
    assert resolve_image_build_priority(priority, emergency_override=True) == expected


@pytest.mark.parametrize(
    'product,assembly,expected',
    [
        ('rhacm2', 'stream', '3'),
        ('multicluster-engine', 'stream', '3'),
        ('openshift-logging', 'stream', '3'),
        ('ocp', 'stream', '7'),
        ('okd', 'stream', '7'),
        ('rhacm2', 'test', '7'),
        ('rhacm2', '2.17.1', '7'),
        ('ocp', 'test', '7'),
    ],
)
def test_bundle_and_fbc_defaults_prioritize_only_layered_product_streams(product, assembly, expected):
    assert resolve_bundle_build_priority(product, assembly) == expected


@pytest.mark.parametrize('product', ['rhacm2', 'ocp'])
@pytest.mark.parametrize('assembly', ['stream', 'test'])
@pytest.mark.parametrize('priority', ['1', '2', '7'])
def test_explicit_bundle_and_fbc_priorities_override_stream_defaults(product, assembly, priority):
    assert resolve_bundle_build_priority(product, assembly, priority) == priority
