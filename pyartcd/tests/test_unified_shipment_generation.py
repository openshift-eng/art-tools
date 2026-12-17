"""Focused tests for fresh unified shipment generation and bounded collision checks."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from artcommonlib.gitlab import GitLabClient
from pyartcd.pipelines.merge_layered_fbc import FbcTargetPlan, MergeLayeredFbcPipeline
from pyartcd.unified_shipment import UNIFIED_LABEL, check_overlap, create_unified_shipment, resolve_mr_approvers
from yaml import safe_load


def test_open_overlap_stops_without_scanning_pipeline_history():
    mr = SimpleNamespace(iid=1, source_project_id=9, source_branch='unified-fbc-mta-123', web_url='MR1')
    client, project = Mock(), Mock(path_with_namespace='art/shipments')
    project.mergerequests.get.return_value = mr
    client.list_merge_requests.return_value = [mr]
    with patch('pyartcd.unified_shipment.candidate_targets', return_value={'4.18', '4.19'}):
        with pytest.raises(RuntimeError, match='MR1'):
            check_overlap(client, project, 'mta', {'4.18'})
    project.pipelines.list.assert_not_called()
    assert client.list_merge_requests.call_args.kwargs['labels'] == [UNIFIED_LABEL]


def test_disjoint_target_and_other_product_do_not_block():
    mr = SimpleNamespace(iid=1, source_project_id=9, source_branch='unified-fbc-mta-123', web_url='MR1')
    other = SimpleNamespace(iid=2, source_branch='unified-fbc-coo-123')
    client, project = Mock(), Mock(path_with_namespace='art/shipments')
    project.mergerequests.get.return_value = mr
    project.pipelines.list.return_value = []
    client.list_merge_requests.return_value = [mr, other]
    with patch('pyartcd.unified_shipment.candidate_targets', return_value={'4.19'}) as targets:
        check_overlap(client, project, 'mta', {'4.18'})
    targets.assert_called_once()
    assert all(
        call.kwargs['status'] in ('created', 'waiting_for_resource', 'preparing', 'pending', 'running', 'scheduled')
        for call in project.pipelines.list.call_args_list
    )


@pytest.mark.parametrize('child_only', [False, True])
def test_active_delivery_for_closed_mr_blocks(child_only):
    client, project = Mock(), Mock(path_with_namespace='art/shipments')
    client.list_merge_requests.return_value = []
    mr = SimpleNamespace(
        iid=7,
        source_project_id=9,
        source_branch='unified-fbc-mta-123',
        web_url='closedMR',
        labels=[UNIFIED_LABEL],
        state='closed',
    )
    project.mergerequests.get.return_value = mr
    project.pipelines.list.side_effect = lambda **kw: (
        [SimpleNamespace(id=8, ref='refs/merge-requests/7/merge', web_url='activePipeline', sha='a' * 40)]
        if kw['status'] == 'running'
        else []
    )
    with patch('pyartcd.unified_shipment.candidate_targets', return_value={'4.18'}):
        with pytest.raises(RuntimeError, match='activePipeline'):
            check_overlap(client, project, 'mta', {'4.18'})


@pytest.mark.parametrize('kwargs', [{}, {'fbc_builds': ('a',)}, {'assemblies': ('8.2.3',), 'skip_rebase': True}])
def test_generation_rejects_nonassembly_or_existing_source_modes(tmp_path, kwargs):
    with pytest.raises(ValueError, match='requires named assemblies'):
        MergeLayeredFbcPipeline(Mock(working_dir=tmp_path), create_mr=True, **kwargs)


def test_target_failure_never_calls_generator(tmp_path):
    runtime = Mock(working_dir=tmp_path, dry_run=False)
    p = MergeLayeredFbcPipeline(runtime, assemblies=('8.2.3',), product='mta', create_mr=True)
    plans = [FbcTargetPlan(t, {'input': {'group': 'mta-8.2', 'assembly': '8.2.3'}}) for t in ('4.18', '4.19')]
    workers = []
    for i, plan in enumerate(plans):
        worker = Mock(target=plan.target, assembly_inputs=plan.inputs)
        worker.runtime.working_dir = tmp_path / plan.target
        worker._resolve_groups = AsyncMock(return_value=['mta-8.2'])
        worker._run_build = (
            AsyncMock(return_value={'nvr': 'good'}) if not i else AsyncMock(side_effect=ValueError('bad target'))
        )
        workers.append(worker)
    p._resolve_assemblies = AsyncMock(return_value=plans)
    p._target_worker = Mock(side_effect=workers)
    with patch('pyartcd.unified_shipment.create_unified_shipment', new_callable=AsyncMock) as generate:
        with pytest.raises(RuntimeError, match='4.19'):
            asyncio.run(p._run_assembly_targets())
        generate.assert_not_awaited()
    assert all(w._run_build.await_count == 1 for w in workers)


@pytest.mark.parametrize('dry_run,create_mr', [(False, True), (True, True), (False, False)])
def test_successful_targets_only_generate_shipment_when_requested(tmp_path, dry_run, create_mr):
    runtime = Mock(working_dir=tmp_path, dry_run=dry_run)
    p = MergeLayeredFbcPipeline(runtime, assemblies=('8.2.3',), product='mta', create_mr=create_mr)
    plans = [FbcTargetPlan(target, {'input': {'group': 'mta-8.2', 'assembly': '8.2.3'}}) for target in ('4.18', '4.19')]
    workers = []
    for plan, reused in zip(plans, (True, False)):
        worker = Mock(target=plan.target, assembly_inputs=plan.inputs)
        worker.runtime.working_dir = tmp_path / plan.target
        worker._resolve_groups = AsyncMock(return_value=['mta-8.2'])
        worker._run_build = AsyncMock(return_value={'nvr': 'unified-' + plan.target, 'reused': reused})
        workers.append(worker)
    p._resolve_assemblies = AsyncMock(return_value=plans)
    p._target_worker = Mock(side_effect=workers)
    with patch(
        'pyartcd.unified_shipment.create_unified_shipment', new_callable=AsyncMock, return_value='newMR'
    ) as generate:
        result = asyncio.run(p._run_assembly_targets())
    if create_mr and not dry_run:
        assert result['shipment_mr'] == 'newMR'
        assert generate.await_args.args[1] == plans
        assert generate.await_args.args[2][0]['status'] == 'Succeeded'
        assert [outcome['reused'] for outcome in generate.await_args.args[2]] == [True, False]
        assert [outcome['nvr'] for outcome in generate.await_args.args[2]] == ['unified-4.18', 'unified-4.19']
    else:
        generate.assert_not_awaited()
        assert 'shipment_mr' not in result


def test_missing_build_metadata_prevents_mr_creation(tmp_path, monkeypatch):
    monkeypatch.setenv('GITLAB_TOKEN', 'test-token')
    runtime = Mock(working_dir=tmp_path, config={}, dry_run=False)
    pipeline = SimpleNamespace(runtime=runtime, product='mta')
    repo = Mock(_directory=tmp_path)
    repo.setup = AsyncMock()
    repo.fetch_switch_branch = AsyncMock()
    with (
        patch('pyartcd.unified_shipment.GitLabClient'),
        patch('pyartcd.unified_shipment.GitRepository', return_value=repo),
    ):
        with pytest.raises(ValueError, match='incomplete successful'):
            asyncio.run(create_unified_shipment(pipeline, [SimpleNamespace(target='4.18')], [{'status': 'Succeeded'}]))
    repo.commit_push.assert_not_called()


@pytest.mark.parametrize(
    'failure',
    [
        None,
        'provenance',
        'rpa',
        'overlap',
        'escape',
        'approver-config',
        'approval',
        'missing-approver',
        'no-approvers',
        'ready',
        'ready-missing',
        'trigger',
        'trigger-empty',
    ],
)
def test_complete_publication_is_validated_and_locked(tmp_path, failure, monkeypatch):
    monkeypatch.setenv('GITLAB_TOKEN', 'test-token')
    revision = 'b' * 40
    pullspec = 'quay.io/example/fbc@sha256:' + 'a' * 64
    provenance = {
        'product': 'mta',
        'ocp_target_version': '4.18',
        'inputs': [
            {
                'group': 'mta-8.2',
                'assembly': '8.2.3',
                'assembly_group_revision': revision,
                'pullspec': pullspec,
            }
        ],
    }
    outcome = dict(
        status='Succeeded',
        nvr='mta-fbc-unified-4.18-20261123.ocp4.18',
        pullspec=pullspec,
        application='mta-fbc-unified',
        component='mta-fbc-unified-4-18',
        source_repo='https://github.com/openshift-priv/art-fbc.git',
        source_commit='c' * 40,
        build_url='https://konflux.example/build',
        provenance=provenance,
    )
    plan = FbcTargetPlan(
        '4.18',
        {
            'input': dict(
                group='mta-8.2', assembly='8.2.3', group_revision=revision, pullspec=pullspec, operator='mta-operator'
            )
        },
    )
    runtime = Mock(working_dir=tmp_path, config={}, dry_run=False)
    pipeline = SimpleNamespace(
        runtime=runtime,
        product='mta',
        data_path='https://github.com/example/ocp-build-data',
        options={'--registry-auth': None},
    )
    repo = Mock(_directory=tmp_path)
    if failure == 'escape':
        outside = tmp_path.parent / 'outside-checkout'
        outside.mkdir(exist_ok=True)
        (tmp_path / 'shipment').symlink_to(outside, target_is_directory=True)

    for name in ('setup', 'fetch_switch_branch', 'create_branch', 'commit_push'):
        setattr(repo, name, AsyncMock())
    client = Mock(dry_run=False)
    client.set_mr_approval_rules = AsyncMock()
    client.set_mr_ready = AsyncMock()
    client.trigger_ci_pipeline = AsyncMock()
    project = Mock(id=11)
    client.get_project.return_value = project
    build_data = Mock(html_url='https://github.com/example/ocp-build-data')
    releases_content = (
        b'releases:\n  8.2.3:\n    assembly:\n      group:\n        shipment:\n'
        b'          mr: https://gitlab.example/art/shipments/-/merge_requests/1\n'
    )
    config_files = {
        'releases.yml': releases_content,
        'group.yml': b'{}' if failure == 'no-approvers' else b'mr_approvers:\n  QE: [alice]\n',
        'images/mta-operator.yml': b'{}' if failure == 'no-approvers' else b'mr_approvers:\n  QE: [bob]\n',
    }
    build_data.get_contents.side_effect = lambda path, ref: SimpleNamespace(decoded_content=config_files[path])
    trace = []

    async def inline(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    async def locked(coro, *args, **kwargs):
        trace.append('locked')
        try:
            return await coro
        finally:
            trace.append('unlocked')

    def overlap(*args):
        assert trace == ['locked']
        if failure == 'overlap':
            raise RuntimeError('existing MR')

    async def create(*args):
        assert trace == ['locked']
        trace.append('created')
        return SimpleNamespace(web_url='newMR')

    ready_mr = SimpleNamespace(web_url='newMR', source_branch='unified-fbc-mta-123')

    async def ready(url):
        assert url == 'newMR'
        assert trace == published_trace
        trace.append('ready')
        if failure == 'ready':
            raise TimeoutError('GitLab unavailable')
        return None if failure == 'ready-missing' else ready_mr

    async def wait(seconds):
        assert seconds == 30
        assert trace[-1] == 'ready'
        trace.append('waited')

    async def trigger(mr):
        assert mr is ready_mr
        assert trace[-1] == 'waited'
        trace.append('triggered')
        if failure == 'trigger':
            raise RuntimeError('GitLab unavailable')
        return None if failure == 'trigger-empty' else 'pipelineURL'

    client.set_mr_ready.side_effect = ready
    client.trigger_ci_pipeline.side_effect = trigger
    approvers = {} if failure == 'no-approvers' else {'QE': ['alice', 'bob']}
    published_trace = ['locked', 'created'] + (['approved'] if approvers else []) + ['unlocked']

    async def approve(url, rules, *, fail_on_missing_users):
        assert url == 'newMR'
        assert rules == approvers
        assert fail_on_missing_users is True
        assert trace == ['locked', 'created']
        if failure == 'approval':
            raise RuntimeError('GitLab prohibited approval rules')
        if failure == 'missing-approver':
            client._client.users.list.side_effect = lambda username: [] if username == 'bob' else [Mock(id=1)]
            client._resolve_user_ids = lambda users, **kwargs: GitLabClient._resolve_user_ids(client, users, **kwargs)
            await GitLabClient.set_mr_approval_rules(client, url, rules, fail_on_missing_users=fail_on_missing_users)
        trace.append('approved')

    client.set_mr_approval_rules.side_effect = approve

    with (
        patch('pyartcd.unified_shipment.GitRepository', return_value=repo),
        patch('pyartcd.unified_shipment.GitLabClient.from_url', return_value=client) as gitlab,
        patch('pyartcd.unified_shipment.resolve_shipment_release_plans', return_value=('stage-plan', 'prod-plan')),
        patch('artcommonlib.github_auth.get_github_client_for_org') as github,
        patch(
            'pyartcd.unified_shipment.validate_unified_release',
            new_callable=AsyncMock,
            return_value={} if failure == 'provenance' else provenance,
        ),
        patch(
            'pyartcd.unified_shipment.validate_snapshot_against_rpa',
            new_callable=AsyncMock,
            side_effect=ValueError('RPA failure') if failure == 'rpa' else None,
        ),
        patch('pyartcd.unified_shipment.check_overlap', side_effect=overlap),
        patch('pyartcd.unified_shipment.exectools.to_thread', side_effect=inline),
        patch('pyartcd.locks.run_with_lock', side_effect=locked),
        patch('pyartcd.unified_shipment.create_shipment_mr_with_retry', side_effect=create) as mr,
        patch(
            'pyartcd.unified_shipment.resolve_mr_approvers',
            side_effect=ValueError('Invalid mr_approvers') if failure == 'approver-config' else resolve_mr_approvers,
        ) as resolve_approvers,
        patch('pyartcd.unified_shipment.asyncio.sleep', side_effect=wait) as sleep,
    ):
        github.return_value.get_repo.return_value = build_data
        if failure in ('provenance', 'rpa', 'overlap', 'escape', 'approver-config'):
            with pytest.raises((ValueError, RuntimeError)):
                asyncio.run(create_unified_shipment(pipeline, [plan], [outcome]))
            mr.assert_not_called()
            repo.commit_push.assert_not_awaited()
            client.set_mr_ready.assert_not_awaited()
            sleep.assert_not_awaited()
            client.trigger_ci_pipeline.assert_not_awaited()
            client.set_mr_approval_rules.assert_not_awaited()
        elif failure in ('approval', 'missing-approver'):
            error = 'GitLab prohibited' if failure == 'approval' else 'Could not resolve GitLab username: bob'
            with pytest.raises(RuntimeError, match=f'approval rules.*newMR.*{error}'):
                asyncio.run(create_unified_shipment(pipeline, [plan], [outcome]))
            client.set_mr_approval_rules.assert_awaited_once_with('newMR', approvers, fail_on_missing_users=True)
            if failure == 'missing-approver':
                client.get_mr_from_url.return_value.approval_rules.list.assert_not_called()
                client.get_mr_from_url.return_value.approval_rules.create.assert_not_called()
            assert trace == ['locked', 'created', 'unlocked']
            assert mr.await_args.args[1]['title'].startswith('Draft:')
            client.set_mr_ready.assert_not_awaited()
            sleep.assert_not_awaited()
            client.trigger_ci_pipeline.assert_not_awaited()
        else:
            assert asyncio.run(create_unified_shipment(pipeline, [plan], [outcome])) == 'newMR'
            gitlab.assert_called_once_with(repo.setup.await_args.args[0], gitlab_token='test-token')
            auth = repo.setup.await_args.kwargs['remote_auth_envs']['origin']
            assert auth['GIT_USERNAME'] == 'oauth2'
            assert auth['GIT_PASSWORD'] == 'test-token'
            assert auth['GIT_ASKPASS']
            repo.commit_push.assert_awaited_once()
            assert mr.await_args.args[1]['labels'] == ['unified-fbc']
            assert mr.await_args.args[1]['title'].startswith('Draft:')
            github.return_value.get_repo.assert_called_once_with('example/ocp-build-data')
            assert mr.await_args.args[1]['description'] == (
                'Assembly-based unified FBC catalogs.\n\n'
                '### Contributing assemblies and image shipments\n\n'
                f'- mta-8.2 / 8.2.3: [build-data commit `{revision[:7]}`]({build_data.html_url}/commit/{revision})'
                ' · [image shipment !1](https://gitlab.example/art/shipments/-/merge_requests/1)\n\n'
                '### Catalog provenance\n\n'
                '- OCP 4.18: [`unified-provenance.json`]'
                f'(https://github.com/openshift-priv/art-fbc/blob/{outcome["source_commit"]}/unified-provenance.json)'
            )
            files = list((tmp_path / 'shipment').rglob('*.yaml'))
            assert len(files) == 1
            shipment = safe_load(files[0].read_text())['shipment']
            assert shipment['unified']['assemblies'][0]['revision'] == revision
            assert shipment['metadata'] == {
                'product': 'mta',
                'application': 'mta-fbc-unified',
                'unified': True,
                'fbc': True,
            }
            client.set_mr_ready.assert_awaited_once_with('newMR')
            resolve_approvers.assert_called_once_with(build_data, [plan])
            if approvers:
                client.set_mr_approval_rules.assert_awaited_once_with('newMR', approvers, fail_on_missing_users=True)
            else:
                client.set_mr_approval_rules.assert_not_awaited()
            if failure in ('ready', 'ready-missing'):
                sleep.assert_not_awaited()
                client.trigger_ci_pipeline.assert_not_awaited()
                assert trace == published_trace + ['ready']
                if failure == 'ready':
                    runtime.logger.warning.assert_called_once()
                    message, url, error = runtime.logger.warning.call_args.args
                    assert 'Failed to mark shipment MR %s as ready' in message
                    assert 'manually before starting CI' in message
                    assert url == 'newMR'
                    assert str(error) == 'GitLab unavailable'
            else:
                sleep.assert_awaited_once_with(30)
                client.trigger_ci_pipeline.assert_awaited_once_with(ready_mr)
                assert trace == published_trace + ['ready', 'waited', 'triggered']
                if failure in ('trigger', 'trigger-empty'):
                    runtime.logger.warning.assert_called_once()
                    assert 'Failed to trigger CI pipeline' in runtime.logger.warning.call_args.args[0]
                else:
                    runtime.logger.info.assert_any_call('CI pipeline triggered: %s', 'pipelineURL')


def test_cli_defaults_to_generation_and_supports_build_only():
    from click.testing import CliRunner
    from pyartcd.pipelines.merge_layered_fbc import merge_layered_fbc
    from pyartcd.runtime import Runtime

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        for flags, expected in [([], True), (['--no-create-mr'], False)]:
            with patch('pyartcd.pipelines.merge_layered_fbc.MergeLayeredFbcPipeline') as factory:
                factory.return_value.run = AsyncMock(return_value={})
                result = CliRunner().invoke(
                    merge_layered_fbc, ['--product=mta', '--assembly=8.2.3'] + flags, obj=Mock(spec=Runtime)
                )
                assert result.exit_code == 0, result.output
                assert factory.call_args.kwargs['create_mr'] is expected
    finally:
        loop.close()
        asyncio.set_event_loop(None)
