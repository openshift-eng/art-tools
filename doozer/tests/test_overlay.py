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


def test_rpm_pin_inherits_an_ancestor_target_missing_from_the_child():
    rt = runtime()
    rt.releases_config.releases.art27474.assembly['basis'] = {'assembly': 'art123'}
    rt.releases_config.releases.art27474.assembly['members'] = {
        'rpms': [{'distgit_key': 'component', 'metadata': {'is': {'el9': 'rpm-9-1'}}}],
    }
    rt.releases_config.releases['art123'] = {
        'assembly': {
            'type': 'overlay',
            'basis': {'assembly': 'stream'},
            'members': {'rpms': [{'distgit_key': 'component', 'metadata': {'is': {'el8': 'rpm-8-1'}}}]},
        }
    }
    meta = component()
    meta.meta_type = 'rpm'
    plan = OverlayPlan(rt)
    assert plan.explicit_pin(meta, 'el8') == 'rpm-8-1'
    assert plan.explicit_pin(meta, 9) == 'rpm-9-1'
    assert plan.explicit_pin(meta, 10) is None


def test_basis_lookup_does_not_cache_a_caller_default_and_respects_cutoffs():
    plan = OverlayPlan(runtime())
    plan.owner = Mock(return_value=None)
    plan.basis_build = AsyncMock(return_value=None)
    meta = component()
    first, second = object(), object()
    assert asyncio.run(plan.get_build(meta, default=first)) is first
    assert asyncio.run(plan.get_build(meta, default=second)) is second
    record = SimpleNamespace(nvr='component-1-1')
    plan.basis_build.return_value = record
    assert asyncio.run(plan.get_build(meta)) is record
    assert asyncio.run(plan.get_build(meta, completed_before='cutoff')) is record
    assert plan.basis_build.call_args.kwargs['completed_before'] == 'cutoff'
    assert plan.basis_build.await_count == 4


def test_failed_revert_snapshot_is_retried_for_every_architecture():
    rt = runtime()
    rt.get_minor_version = lambda: '4.14'
    rt.group_config['konflux'] = {'arches': ['x86_64', 'aarch64']}
    plan = OverlayPlan(rt)
    meta = component()
    meta.get_payload_tag_info = lambda: 'component'
    record = SimpleNamespace(nvr='new')
    with patch(
        'doozerlib.overlay.exectools.cmd_gather_async',
        AsyncMock(
            side_effect=[
                (0, '{"spec":{"tags":[]}}', ''),
                (1, '', 'unavailable'),
                (0, '{"spec":{"tags":[]}}', ''),
                (0, '{"spec":{"tags":[]}}', ''),
            ]
        ),
    ) as command:
        with pytest.raises(IOError, match='aarch64'):
            asyncio.run(plan.apply_stream_revert(meta, record))
        assert plan.revert_tags is None
        assert asyncio.run(plan.apply_stream_revert(meta, record)) is record
        assert command.await_count == 4


def test_prepare_loads_rpm_metadata_without_cloning_sources():
    rt = runtime()
    rt.rpm_map = {}
    rt.rpm_metas = lambda: []
    entry = object()
    rt.gitdata = SimpleNamespace(load_data=lambda **_: {'rpm': entry})
    rt.get_replace_vars = lambda _: {}
    with patch('doozerlib.rpmcfg.RPMMetadata', return_value=SimpleNamespace(enabled=False)) as metadata:
        asyncio.run(OverlayPlan(rt).prepare())
    metadata.assert_called_once_with(rt, entry, clone_source=False, prevent_cloning=True)


@pytest.mark.parametrize('loaded_rpms', [False, True])
def test_prepare_skips_rpm_metadata_and_sources_but_still_selects_images(loaded_rpms):
    rt = runtime()
    rt.rpm_map = {'openshift4-aws-iso': object()} if loaded_rpms else {}
    rt.rpm_metas = Mock(side_effect=AssertionError('RPM discovery must be skipped'))
    rt.gitdata = SimpleNamespace(load_data=Mock(side_effect=AssertionError('RPM metadata must not be loaded')))
    image = component()
    image.get_assembly_rpm_package_dependencies = lambda _: ({}, {})
    rt.image_metas = lambda: [image]
    plan = OverlayPlan(rt)
    plan.get_build = AsyncMock(return_value=None)

    asyncio.run(plan.prepare(skip_rpms=True))

    rt.rpm_metas.assert_not_called()
    rt.gitdata.load_data.assert_not_called()
    plan.get_build.assert_awaited_once_with(image)
    assert plan.rpm_pins == {}


def test_effective_pin_digest_preserves_explicit_missing_package_requirements():
    rt = runtime()
    rt.rpm_map = {'sentinel': object()}
    rt.rpm_metas = lambda: []
    meta = component()
    meta.config['dependencies'] = {'rpms': [{'el8': 'required-b-2-1'}, {'el9': 'other-3-1'}]}
    meta.get_assembly_rpm_package_dependencies = lambda _: (
        {},
        {'required-a': 'required-a-2-1', 'required-b': 'required-b-2-1'},
    )
    rt.image_metas = lambda: [meta]
    plan = OverlayPlan(rt)
    plan.basis_build = AsyncMock(return_value=SimpleNamespace(installed_packages=['required-a-1-1']))
    plan.can_deliver = Mock(return_value=True)
    plan.get_build = AsyncMock(return_value=None)
    asyncio.run(plan.prepare())
    pins = meta.config.dependencies.primitive()['rpms']
    assert {'el8': 'required-b-2-1'} in pins
    assert {'el9': 'other-3-1'} in pins
    assert {'el8': 'required-a-2-1'} in pins


def test_private_repo_mapping_sorts_normalized_public_prefixes():
    from doozerlib.source_resolver import SourceResolver

    mappings = [
        {'public': 'https://github.com/openshift', 'private': 'https://github.com/openshift-priv'},
        {'public': 'git@github.com:openshift/a.git', 'private': 'git@github.com:openshift-priv/special.git'},
    ]
    assert (
        SourceResolver.private_build_url('https://github.com/openshift/a', mappings)
        == 'https://github.com/openshift-priv/special'
    )


@pytest.mark.parametrize('push,valid', [('public', False), ('openshift-priv', True)])
def test_cached_managed_source_checks_private_push_destination(tmp_path, push, valid):
    from doozerlib.source_resolver import SourceResolver

    rt = runtime()
    rt.overlay_plan = SimpleNamespace(configure_source=lambda _: None)
    meta = component()
    meta.runtime = rt
    meta.namespace, meta.name, meta.qualified_key = 'containers', 'component', 'containers/component'
    meta.commitish = 'a' * 40
    meta.config.content.source.git['url_pull'] = 'https://github.com/openshift/component'
    resolver = SourceResolver(str(tmp_path), None, rt.group_config)
    cached = SimpleNamespace(
        source_path=str(tmp_path),
        url=f'https://github.com/{push}/component',
        https_pull_url='https://github.com/openshift/component',
        commit_hash='a' * 40,
        public_upstream_url='https://github.com/openshift/component',
        public_upstream_branch='release-4.12',
    )
    resolver.source_resolutions['containers_component_component'] = cached
    if valid:
        assert resolver.resolve_source(meta) is cached and cached.managed_source
    else:
        with pytest.raises(IOError, match='push destination'):
            resolver.resolve_source(meta)


@pytest.mark.parametrize('pull', ['openshift', 'openshift-priv'])
def test_overlay_branch_protection_checks_the_actual_source_repository(tmp_path, pull):
    from doozerlib.source_resolver import SourceResolver

    rt = runtime()
    rt.overlay_plan = SimpleNamespace(configure_source=lambda _: None)
    meta = component()
    meta.runtime = rt
    meta.namespace, meta.name, meta.qualified_key = 'containers', 'component', 'containers/component'
    meta.commitish, meta.prevent_cloning = 'a' * 40, False
    meta.config.content.source.git['url_pull'] = f'https://github.com/{pull}/component'
    resolver = SourceResolver(str(tmp_path), None, rt.group_config)
    with (
        patch.object(resolver, 'detect_remote_source_branch', return_value=('release-4.12', None)),
        patch.object(resolver, '_check_branch_protection', return_value=True) as protection,
    ):
        resolver.resolve_source(meta, no_clone=True)
    protection.assert_called_once_with(f'https://github.com/{pull}/component', 'release-4.12')
