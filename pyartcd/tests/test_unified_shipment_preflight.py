"""Shipment configuration failures must stop all unified builds before submission."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from artcommonlib.gitlab import GitLabClient
from pyartcd.pipelines.merge_layered_fbc import FbcTargetPlan, MergeLayeredFbcPipeline
from pyartcd.unified_shipment import preflight_unified_shipment
from yaml import safe_dump


@pytest.fixture
def shipment(tmp_path, monkeypatch):
    monkeypatch.setenv('GITLAB_TOKEN', 'test-token')
    runtime = Mock(
        working_dir=tmp_path,
        config={'shipment_config': {'shipment_data_url': 'https://gitlab.example/art/shipments'}},
        dry_run=False,
    )
    pipeline = MergeLayeredFbcPipeline(
        runtime,
        assemblies=('3.12.26',),
        product='quay',
        data_path='https://github.com/example/ocp-build-data',
        create_mr=True,
    )
    revision = 'a' * 40
    record = dict(group='quay-3.12', assembly='3.12.26', group_revision=revision, operator='quay-operator')
    plans = [FbcTargetPlan(target, {'fbc': record}) for target in ('4.16', '4.17')]
    repo = Mock(_directory=tmp_path)
    repo.setup = AsyncMock()
    repo.fetch_switch_branch = AsyncMock()
    config = {
        'applications': {
            'quay-fbc-unified': {
                'environments': {'stage': {'releasePlan': 'quay-stage'}, 'prod': {'releasePlan': 'quay-prod'}}
            }
        }
    }
    (tmp_path / 'config.yaml').write_text(safe_dump(config))
    mr_url = 'https://gitlab.example/art/shipments/-/merge_requests/1422'
    files = {
        'group.yml': {'mr_approvers': {'QE': ['alice']}},
        'images/quay-operator.yml': {'mr_approvers': {'QE': ['bob']}},
        'releases.yml': {'releases': {'3.12.26': {'assembly': {'group': {'shipment': {'mr': mr_url}}}}}},
    }
    build_data = Mock()

    def read(path, ref):
        assert ref == revision
        return SimpleNamespace(decoded_content=safe_dump(files[path]))

    build_data.get_contents.side_effect = read
    with (
        patch('artcommonlib.gitlab.gitlab.Gitlab'),
        patch('pyartcd.unified_shipment.GitRepository', return_value=repo),
        patch('artcommonlib.github_auth.get_github_client_for_org') as github,
    ):
        client = GitLabClient('https://gitlab.example', 'test-token')
        client._client.users.list.side_effect = lambda username: [Mock(id={'alice': 1, 'bob': 2}[username])]
        project = client._client.projects.get.return_value
        project.web_url = 'https://gitlab.example/art/shipments'
        project.path_with_namespace = 'art/shipments'
        project.mergerequests.list.return_value = []
        project.pipelines.list.return_value = []
        github.return_value.get_repo.return_value = build_data
        with patch('pyartcd.unified_shipment.GitLabClient.from_url', return_value=client) as authenticate:
            yield SimpleNamespace(
                pipeline=pipeline,
                plans=plans,
                repo=repo,
                client=client,
                project=project,
                files=files,
                mr_url=mr_url,
                authenticate=authenticate,
                config=config,
            )


def test_valid_preflight_checks_pinned_configuration_without_mutating_gitlab(shipment):
    s = shipment
    asyncio.run(preflight_unified_shipment(s.pipeline, s.plans))
    s.repo.setup.assert_awaited_once()
    s.repo.fetch_switch_branch.assert_awaited_once_with('main', remote='upstream')
    assert {c.kwargs['username'] for c in s.client._client.users.list.call_args_list} == {'alice', 'bob'}
    # Multiple targets share the same contributing assembly and MR.
    s.project.mergerequests.get.assert_called_once_with('1422')
    s.project.mergerequests.create.assert_not_called()
    s.project.mergerequests.get.return_value.approval_rules.create.assert_not_called()
    s.repo.create_branch.assert_not_called()
    s.repo.commit_push.assert_not_called()


@pytest.mark.parametrize(
    'failure,expected',
    [
        ('missing-token', 'GITLAB_TOKEN'),
        ('http-url', 'HTTPS'),
        ('other-push-host', 'configured shipment GitLab host'),
        ('source-access', 'Source project inaccessible'),
        ('authentication', 'GitLab unavailable'),
        ('project-access', 'Project inaccessible'),
        ('checkout', 'Cannot fetch shipment-data'),
        ('release-plan', 'releasePlan is not registered'),
        ('approver', "quay-3.12@.*assembly 3.12.26.*Approval rule 'QE'.*missing"),
        ('malformed-approvers', 'quay-3.12@.*assembly 3.12.26.*mr_approvers'),
        ('missing-pointer', 'quay-3.12@.*assembly 3.12.26.*image shipment reference'),
        ('malformed-pointer', 'malformed image shipment MR URL'),
        ('other-mr-host', 'configured shipment GitLab host'),
        ('missing-mr', 'image shipment reference.*MR inaccessible'),
        ('empty-mr', 'image shipment MR could not be retrieved'),
        ('overlap', 'Overlapping unified shipment'),
    ],
)
def test_preflight_failure_prevents_every_target_and_mr(shipment, monkeypatch, failure, expected):
    s = shipment
    shipment_settings = s.pipeline.runtime.config['shipment_config']
    if failure == 'missing-token':
        monkeypatch.delenv('GITLAB_TOKEN')
    elif failure == 'http-url':
        shipment_settings['shipment_data_url'] = 'http://gitlab.example/art/shipments'
    elif failure == 'other-push-host':
        shipment_settings['shipment_data_push_url'] = 'https://another.example/art/shipments'
    elif failure == 'authentication':
        s.authenticate.side_effect = RuntimeError('GitLab unavailable')
    elif failure == 'source-access':
        s.pipeline.runtime.config['shipment_config']['shipment_data_push_url'] = 'https://gitlab.example/fork/shipments'
        s.client._client.projects.get.side_effect = [s.project, RuntimeError('Source project inaccessible')]
    elif failure == 'project-access':
        s.client._client.projects.get.side_effect = RuntimeError('Project inaccessible')
    elif failure == 'checkout':
        s.repo.fetch_switch_branch.side_effect = RuntimeError('Cannot fetch shipment-data')
    elif failure == 'release-plan':
        s.config['applications']['quay-fbc-unified']['environments']['prod']['releasePlan'] = 'n/a'
        (s.repo._directory / 'config.yaml').write_text(safe_dump(s.config))
    elif failure == 'approver':
        s.files['group.yml']['mr_approvers']['QE'] = ['missing']
        s.client._client.users.list.return_value = []
        s.client._client.users.list.side_effect = None
    elif failure == 'malformed-approvers':
        s.files['group.yml']['mr_approvers']['QE'] = []
    elif failure in ('missing-pointer', 'malformed-pointer', 'other-mr-host'):
        shipment_config = s.files['releases.yml']['releases']['3.12.26']['assembly']['group']['shipment']
        if failure == 'missing-pointer':
            shipment_config.clear()
        else:
            shipment_config['mr'] = (
                'not-an-mr'
                if failure == 'malformed-pointer'
                else 'https://another.example/art/shipments/-/merge_requests/1422'
            )
    elif failure == 'empty-mr':
        s.project.mergerequests.get.return_value = None
    elif failure == 'missing-mr':
        s.project.mergerequests.get.side_effect = RuntimeError('MR inaccessible')
    elif failure == 'overlap':
        mr = Mock(iid=1, source_project_id=1, source_branch='unified-fbc-quay-existing', web_url='existing-MR')
        s.project.mergerequests.list.return_value = [mr]
        s.project.mergerequests.get.return_value = mr

    s.pipeline._resolve_assemblies = AsyncMock(return_value=s.plans)
    s.pipeline._target_worker = Mock()
    # Verify a stale aggregate result is removed even when preflight stops the run.
    s.pipeline.output_file.write_text('{"shipment_mr": "old-MR"}')
    with (
        patch('pyartcd.unified_shipment.candidate_targets', return_value={'4.16'}),
        patch('pyartcd.unified_shipment.create_unified_shipment', new_callable=AsyncMock) as create,
    ):
        with pytest.raises((ValueError, RuntimeError), match=expected):
            asyncio.run(s.pipeline._run_assembly_targets())
        s.pipeline._target_worker.assert_not_called()
        create.assert_not_awaited()
    assert not s.pipeline.output_file.exists()
    s.repo.create_branch.assert_not_called()
    s.repo.commit_push.assert_not_called()
    s.project.mergerequests.create.assert_not_called()


def test_valid_preflight_finishes_before_any_target_build(shipment):
    s = shipment
    s.pipeline._resolve_assemblies = AsyncMock(return_value=s.plans)
    workers = []
    for plan in s.plans:
        worker = Mock(target=plan.target, assembly_inputs=plan.inputs)
        worker.runtime.working_dir = s.repo._directory / plan.target
        worker._resolve_groups = AsyncMock(return_value=['quay-3.12'])

        async def build():
            s.project.mergerequests.get.assert_called_once_with('1422')
            assert s.client._client.users.list.call_count == 2
            return {'nvr': 'catalog'}

        worker._run_build = AsyncMock(side_effect=build)
        workers.append(worker)
    s.pipeline._target_worker = Mock(side_effect=workers)
    with patch('pyartcd.unified_shipment.create_unified_shipment', new_callable=AsyncMock, return_value='new-MR'):
        result = asyncio.run(s.pipeline._run_assembly_targets())
    assert result['shipment_mr'] == 'new-MR'
    assert result['failed_targets'] == []
    assert all(worker._run_build.await_count == 1 for worker in workers)


def test_no_configured_approvers_is_valid(shipment):
    s = shipment
    s.files['group.yml'] = {}
    s.files['images/quay-operator.yml'] = {}
    asyncio.run(preflight_unified_shipment(s.pipeline, s.plans))
    s.client._client.users.list.assert_not_called()
    s.project.mergerequests.get.assert_called_once_with('1422')
