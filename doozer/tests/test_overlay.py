import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from artcommonlib.assembly import AssemblyTypes
from artcommonlib.model import Model
from doozerlib.overlay import OverlayPlan


def runtime():
    return SimpleNamespace(
        image_metas=lambda: [],
        assembly='art27474',
        assembly_type=AssemblyTypes.OVERLAY,
        group='openshift-4.12',
        build_system='konflux',
        releases_config=Model(
            {
                'releases': {
                    'art27474': {
                        'assembly': {
                            'type': 'overlay',
                            'basis': {'assembly': 'stream'},
                        }
                    }
                }
            }
        ),
        group_config=Model(
            {
                'public_upstreams': [
                    {'private': 'https://github.com/openshift-priv', 'public': 'https://github.com/openshift'}
                ]
            }
        ),
        konflux_db=SimpleNamespace(get_latest_build=AsyncMock(return_value=None), get_build_record_by_nvr=AsyncMock()),
    )


def component(name='component', repo='component'):
    config = Model(
        {
            'name': name,
            'content': {
                'source': {
                    'git': {
                        'url': 'https://github.com/openshift-priv/' + repo,
                        'branch': {'target': 'release-4.12'},
                    }
                }
            },
        }
    )
    return SimpleNamespace(
        meta_type='image', distgit_key=name, config=config, raw_config=config, branch_el_target=lambda: 8
    )


@patch('doozerlib.overlay.get_github_git_auth_env', return_value={})
def test_branch_siblings_and_dependency_membership(auth):
    rt = runtime()
    parent = component('parent', 'shared')
    sibling = component('sibling', 'shared')
    child = component('child')
    child.config['from'] = {'member': 'parent'}
    rt.resolve_image = lambda key: parent
    plan = OverlayPlan(rt)

    def lookup(args, **kwargs):
        return (0, 'a' * 40 + '\t' + args[-1], '') if args[-2].endswith('/shared') else (2, '', '')

    with patch('doozerlib.overlay.exectools.cmd_gather', side_effect=lookup) as git:
        assert plan.source(parent).branch == 'release-4.12--art27474'
        assert plan.owner(sibling) == 'art27474'
        assert plan.owner(child) == 'art27474'
        assert git.call_count == 2


@patch('doozerlib.overlay.get_github_git_auth_env', return_value={})
@pytest.mark.parametrize('status', [1, 128])
def test_branch_lookup_errors_never_mean_absent(auth, status):
    with patch('doozerlib.overlay.exectools.cmd_gather', return_value=(status, '', 'lookup failed')):
        with pytest.raises(IOError, match='look up overlay branch'):
            OverlayPlan(runtime()).source(component())


@patch('doozerlib.overlay.get_github_git_auth_env', return_value={})
def test_child_branch_precedes_ancestor_and_deleted_branch_returns_to_basis(auth):
    rt = runtime()
    rt.releases_config.releases['art123'] = {'assembly': {'type': 'overlay', 'basis': {'assembly': 'stream'}}}
    rt.releases_config.releases.art27474.assembly.basis['assembly'] = 'art123'
    with patch(
        'doozerlib.overlay.exectools.cmd_gather',
        side_effect=[(2, '', ''), (0, 'b' * 40 + '\trefs/heads/release-4.12--art123', '')],
    ):
        assert OverlayPlan(rt).source(component()).assembly == 'art123'
    with patch('doozerlib.overlay.exectools.cmd_gather', return_value=(2, '', '')):
        assert OverlayPlan(rt).owner(component()) is None


def test_missing_overlay_build_does_not_fall_back_or_inherit_basis_cutoff():
    rt = runtime()
    plan = OverlayPlan(rt)
    meta = component()
    plan.owner = Mock(return_value='art27474')
    plan.source = Mock(return_value=SimpleNamespace(commit='a' * 40))
    plan.basis_build = AsyncMock()
    assert asyncio.run(plan.get_build(meta, completed_before='old')) is None
    plan.basis_build.assert_not_called()
    params = rt.konflux_db.get_latest_build.call_args.kwargs
    assert params['assembly'] == 'art27474' and params['embargoed'] is True
    assert params['extra_patterns'] == {'commitish': 'a' * 40}
    assert 'completed_before' not in params


def test_explicit_overlay_pin_wins_over_branch():
    rt = runtime()
    rt.releases_config.releases.art27474.assembly['members'] = {
        'images': [
            {
                'distgit_key': 'component',
                'metadata': {'is': {'nvr': 'component-v4.12.0-1.p3'}},
            }
        ]
    }
    plan = OverlayPlan(rt)
    plan.owner = Mock(side_effect=AssertionError('pin should win'))
    asyncio.run(plan.get_build(component()))
    rt.konflux_db.get_build_record_by_nvr.assert_awaited_once_with(
        'component-v4.12.0-1.p3', strict=True, exclude_large_columns=False
    )


def test_payload_selection_is_shared_across_implicit_and_explicit_el_targets():
    rt = runtime()
    plan = OverlayPlan(rt)
    plan.owner = Mock(return_value='art27474')
    plan.source = Mock(return_value=SimpleNamespace(commit='a' * 40))
    first = SimpleNamespace(nvr='component-v4.12-1.p3', source_repo='private', commitish='a' * 40)
    rt.konflux_db.get_latest_build.side_effect = [first, SimpleNamespace(nvr='newer')]

    async def resolve():
        assert await plan.get_build(component()) is first
        assert await plan.get_build(component(), el_target='el8') is first

    asyncio.run(resolve())
    rt.konflux_db.get_latest_build.assert_awaited_once()


def test_public_source_mapping_does_not_turn_an_external_fork_into_a_managed_source():
    from doozerlib.source_resolver import SourceResolver

    meta = component()
    meta.config.content.source.git['url_pull'] = 'https://github.com/example/fork'
    resolver = SourceResolver('/tmp/unused-overlay-test', None, runtime().group_config)
    assert resolver.configure_public_source(meta) is False
    assert meta.config.content.source.git.url_pull == 'https://github.com/example/fork'


def test_longest_private_prefix_wins_even_when_public_prefix_is_longer():
    from doozerlib.source_resolver import SourceResolver

    mappings = Model(
        {
            'mappings': [
                {
                    'private': 'https://github.com/openshift-priv',
                    'public': 'https://github.com/a-very-long-public-organization-name',
                },
                {
                    'private': 'https://github.com/openshift-priv/component',
                    'public': 'https://github.com/openshift/component',
                    'public_branch': 'release-4.12',
                },
            ]
        }
    ).mappings
    url, branch, matched = SourceResolver.get_public_upstream('https://github.com/openshift-priv/component', mappings)
    assert matched and url == 'https://github.com/openshift/component' and branch == 'release-4.12'


def test_pin_consumer_without_private_delivery_repo_is_rejected():
    rt = runtime()
    rt.rpm_map = {}
    rt.rpm_metas = lambda: []
    rt.gitdata = SimpleNamespace(load_data=lambda **_: {})
    rt.get_replace_vars = lambda _: {}
    meta = component()
    meta.get_assembly_rpm_package_dependencies = lambda _: ({}, {'example': 'example-2-1'})
    rt.image_metas = lambda: [meta]
    plan = OverlayPlan(rt)
    plan.basis_build = AsyncMock(return_value=SimpleNamespace(installed_packages=['example-1-1']))
    with pytest.raises(ValueError, match='no enabled private delivery plashet'):
        asyncio.run(plan.prepare())


def test_payload_holds_missing_overlay_build_without_selecting_basis():
    rt = runtime()
    rt.rpm_map = {'sentinel': object()}
    rt.rpm_metas = lambda: []
    meta = component()
    meta.get_assembly_rpm_package_dependencies = lambda _: ({}, {})
    rt.image_metas = lambda: [meta]
    plan = OverlayPlan(rt)
    plan.owner = Mock(return_value='art27474')
    plan.source = Mock(return_value=SimpleNamespace(commit='a' * 40))
    with pytest.raises(ValueError, match='waiting for a successful overlay build'):
        asyncio.run(plan.prepare(hold_missing=True))


def test_conditional_stream_revert_follows_public_selection():
    rt = runtime()
    plan = OverlayPlan(rt)
    meta = component()
    meta.get_payload_tag_info = lambda: 'component'
    plan.revert_tags = {
        'component': [{'name': 'component', 'annotations': {'reverted-from': 'old'}, 'from': {'name': 'accepted'}}]
    }
    plan.image_nvr = AsyncMock(side_effect=['reverted-nvr', 'accepted-nvr'])
    accepted = SimpleNamespace(nvr='accepted-nvr', embargoed=False)
    rt.konflux_db.get_build_record_by_nvr.return_value = accepted
    assert asyncio.run(plan.apply_stream_revert(meta, SimpleNamespace(nvr='reverted-nvr'))) is accepted
    plan.image_nvr = AsyncMock(return_value='reverted-nvr')
    newer = SimpleNamespace(nvr='newer-public-build')
    assert asyncio.run(plan.apply_stream_revert(meta, newer)) is newer


def test_public_source_fetch_retains_private_art_build_destination():
    from doozerlib.source_resolver import SourceResolver

    rt = runtime()
    meta = component()
    meta.config.content.source.git['url'] = 'https://github.com/openshift/component'
    resolver = SourceResolver('/tmp/unused-overlay-test', None, rt.group_config)
    assert resolver.configure_public_source(meta) is True
    git = meta.config.content.source.git
    assert git.url == 'https://github.com/openshift-priv/component'
    assert git.url_pull == 'https://github.com/openshift/component'
