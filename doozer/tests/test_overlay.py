import asyncio
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from artcommonlib.assembly import AssemblyTypes
from artcommonlib.model import Model
from doozerlib.overlay import OverlayPlan


async def rpm_records(**kwargs):
    for record in []:
        yield record


def runtime():
    return SimpleNamespace(
        image_metas=lambda: [],
        rpm_map={},
        rpm_metas=lambda: [],
        gitdata=SimpleNamespace(load_data=Mock(return_value={})),
        get_replace_vars=lambda _: {},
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
        konflux_db=SimpleNamespace(
            get_latest_build=AsyncMock(return_value=None),
            get_build_record_by_nvr=AsyncMock(),
            bind=Mock(),
            search_builds_by_fields=Mock(side_effect=rpm_records),
        ),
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
        meta_type='image',
        distgit_key=name,
        config=config,
        raw_config=config,
        branch_el_target=lambda: 8,
        get_assembly_rpm_package_dependencies=lambda _: ({}, {}),
    )


@patch('doozerlib.overlay.get_github_git_auth_env', return_value={})
def test_branch_siblings_and_dependency_membership(auth):
    rt = runtime()
    parent = component('parent', 'shared')
    sibling = component('sibling', 'shared')
    child = component('child')
    child.config['from'] = {'member': 'parent'}
    rt.late_resolve_image = lambda key, add=False: parent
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
@pytest.mark.parametrize('meta_type', ['image', 'rpm'])
def test_branch_lookup_errors_never_mean_absent(auth, status, meta_type):
    meta = component()
    meta.meta_type = meta_type
    with patch('doozerlib.overlay.exectools.cmd_gather', return_value=(status, '', 'lookup failed')):
        with pytest.raises(IOError, match='look up overlay branch'):
            OverlayPlan(runtime()).source(meta)


@pytest.mark.parametrize('meta_type', ['image', 'rpm'])
@pytest.mark.parametrize('alias', [False, True])
def test_public_source_skips_overlay_branch_discovery_and_logs_once(meta_type, alias):
    rt = runtime()
    meta = component()
    meta.meta_type = meta_type
    git_config = {'url': 'git@github.com:openshift/c2s-install.git'}
    if alias:
        rt.group_config['sources'] = {'test-source': git_config}
        meta.config.content['source'] = {'alias': 'test-source'}
    else:
        meta.config.content.source['git'] = git_config
    plan = OverlayPlan(rt)
    with (
        patch('doozerlib.overlay.LOGGER') as logger,
        patch('doozerlib.overlay.exectools.cmd_gather') as git,
    ):
        assert plan.source(meta) is None
        assert plan.owner(meta) is None
    git.assert_not_called()
    logger.info.assert_called_once()
    message = logger.info.call_args.args[0]
    assert 'WARNING: skipping overlay branch discovery' in message
    assert 'embargo support is not enabled' in message
    assert 'forked to openshift-priv' in message


@patch('doozerlib.overlay.get_github_git_auth_env', return_value={})
@pytest.mark.parametrize('pinned', [False, True])
@pytest.mark.parametrize('private', [False, True])
def test_payload_rpm_inspection_uses_configured_source_visibility_and_preserves_pins(auth, pinned, private):
    from doozerlib.assembly_inspector import AssemblyInspector
    from doozerlib.rpmcfg import RPMMetadata

    rt = runtime()
    rt.assembly_basis_event = None
    rt.get_releases_config = lambda: rt.releases_config
    rpm = object.__new__(RPMMetadata)
    rpm.runtime = rt
    rpm.meta_type = 'rpm'
    rpm.distgit_key = 'openshift4-aws-iso'
    rpm.mode = 'enabled'
    source_url = f'https://github.com/{"openshift-priv" if private else "openshift"}/c2s-install'
    rpm.raw_config = rpm.config = Model(
        {
            'name': rpm.distgit_key,
            'content': {'source': {'git': {'url': source_url, 'branch': {'target': 'main'}}}},
        }
    )
    rpm.determine_rhel_targets = lambda: [8]
    rt.rpm_metas = lambda: [rpm]
    nvr = 'openshift4-aws-iso-1-1.el8'
    record = SimpleNamespace(nvr=nvr)
    rt.konflux_db.get_latest_build.return_value = record
    rt.konflux_db.get_build_record_by_nvr.return_value = record
    if pinned:
        rt.releases_config.releases.art27474.assembly['members'] = {
            'rpms': [{'distgit_key': rpm.distgit_key, 'metadata': {'is': {'el8': nvr}}}]
        }
    koji = SimpleNamespace(getBuild=Mock(return_value={'nvr': nvr}))
    rt.pooled_koji_client_session = lambda **_: nullcontext(koji)
    plan = rt.overlay_plan = OverlayPlan(rt)

    branch = 'refs/heads/main--art27474'
    with patch('doozerlib.overlay.exectools.cmd_gather', return_value=(0, 'a' * 40 + '\t' + branch, '')) as git:
        assert bool(plan.source(rpm)) is private
        assert plan.owner(rpm) == (rt.assembly if private else None)
        assert AssemblyInspector(rt).get_group_rpm_build_dicts(8) == {rpm.distgit_key: {'nvr': nvr}}
    if private:
        assert git.call_count == 1
        assert git.call_args.args[0] == ['git', 'ls-remote', '--exit-code', '--heads', source_url, branch]
    else:
        git.assert_not_called()
    if pinned:
        rt.konflux_db.get_build_record_by_nvr.assert_awaited_once_with(nvr, strict=True, exclude_large_columns=False)
        rt.konflux_db.get_latest_build.assert_not_awaited()
    else:
        params = rt.konflux_db.get_latest_build.await_args.kwargs
        assert params['assembly'] == (rt.assembly if private else 'stream')
        assert params['engine'] == 'brew'
        assert params['embargoed'] is private
        assert params['el_target'] == 'el8'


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


@pytest.mark.parametrize(
    'override,expected',
    [
        ({'is': {'nvr': 'child-1-1'}}, 'child-1-1'),
        ({'is!': {'nvr': 'child-1-1'}}, 'child-1-1'),
        ({'is?': {'nvr': 'child-1-1'}}, 'parent-1-1'),
        ({'is-': {}}, None),
        ({'is': {'nvr-': 'parent-1-1'}}, None),
    ],
)
@pytest.mark.parametrize('distgit_key', ['component', '*'])
def test_overlay_image_pin_uses_assembly_merge_rules(override, expected, distgit_key):
    rt = runtime()
    rt.releases_config.releases['art123'] = {
        'assembly': {
            'type': 'overlay',
            'basis': {'assembly': 'stream'},
            'members': {'images': [{'distgit_key': 'component', 'metadata': {'is': {'nvr': 'parent-1-1'}}}]},
        }
    }
    child = rt.releases_config.releases.art27474.assembly
    child.basis['assembly'] = 'art123'
    child['members'] = {'images': [{'distgit_key': distgit_key, 'metadata': override}]}
    plan = OverlayPlan(rt)
    meta = component()
    assert plan.explicit_pin(meta) == expected
    plan.owner = Mock(return_value=rt.assembly)
    plan.source = Mock(return_value=SimpleNamespace(commit='a' * 40))
    asyncio.run(plan.get_build(meta))
    if expected:
        rt.konflux_db.get_build_record_by_nvr.assert_awaited_once_with(
            expected, strict=True, exclude_large_columns=False
        )
        rt.konflux_db.get_latest_build.assert_not_awaited()
    else:
        rt.konflux_db.get_build_record_by_nvr.assert_not_awaited()
        rt.konflux_db.get_latest_build.assert_awaited_once()


@pytest.mark.parametrize(
    'override,expected',
    [
        ({'is': {'el9': 'rpm-9-1'}}, ('rpm-8-1', 'rpm-9-1')),
        ({'is!': {'el9': 'rpm-9-1'}}, (None, 'rpm-9-1')),
        ({'is?': {'el9': 'rpm-9-1'}}, ('rpm-8-1', None)),
        ({'is-': {}}, (None, None)),
        ({'is': {'el8-': 'rpm-8-1', 'el9': 'rpm-9-1'}}, (None, 'rpm-9-1')),
    ],
)
def test_overlay_rpm_pin_uses_assembly_merge_rules(override, expected):
    rt = runtime()
    rt.releases_config.releases['art123'] = {
        'assembly': {
            'type': 'overlay',
            'basis': {'assembly': 'stream'},
            'members': {'rpms': [{'distgit_key': 'component', 'metadata': {'is': {'el8': 'rpm-8-1'}}}]},
        }
    }
    child = rt.releases_config.releases.art27474.assembly
    child.basis['assembly'] = 'art123'
    child['members'] = {'rpms': [{'distgit_key': 'component', 'metadata': override}]}
    meta = component()
    meta.meta_type = 'rpm'
    meta.determine_rhel_targets = lambda: [8, 9]
    plan = OverlayPlan(rt)
    assert plan.explicit_pin(meta) == expected[0]
    assert plan.explicit_pin(meta, 'el8') == expected[0]
    assert plan.explicit_pin(meta, 9) == expected[1]


def test_overlay_pin_respects_member_order_without_promoting_basis_or_image_file_pins():
    rt = runtime()
    rt.releases_config.releases['4.12.99'] = {
        'assembly': {
            'type': 'standard',
            'members': {'images': [{'distgit_key': 'component', 'metadata': {'is': {'nvr': 'basis-1-1'}}}]},
        }
    }
    child = rt.releases_config.releases.art27474.assembly
    child.basis['assembly'] = '4.12.99'
    meta = component()
    meta.config['is'] = {'nvr': 'image-file-1-1'}
    assert OverlayPlan(rt).explicit_pin(meta) is None
    child['members'] = {
        'images': [
            {'distgit_key': 'component', 'metadata': {'is': {'nvr': 'first-1-1'}}},
            {'distgit_key': 'component', 'metadata': {'is': {'nvr': 'last-1-1'}}},
        ]
    }
    assert OverlayPlan(rt).explicit_pin(meta) == 'last-1-1'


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


def test_projected_build_lookup_does_not_hide_installed_packages_from_a_later_lookup():
    rt = runtime()
    plan = OverlayPlan(rt)
    plan.owner = Mock(return_value=rt.assembly)
    plan.source = Mock(return_value=SimpleNamespace(commit='a' * 40))
    projected = SimpleNamespace(nvr='component-1-1.p3', installed_packages=[])
    complete = SimpleNamespace(nvr='component-1-1.p3', installed_packages=['package-1-1'])
    rt.konflux_db.get_latest_build.side_effect = [projected, complete]
    meta = component()

    async def resolve():
        assert await plan.get_build(meta, exclude_large_columns=True) is projected
        assert await plan.get_build(meta) is complete
        assert await plan.get_build(meta, exclude_large_columns=True) is projected

    asyncio.run(resolve())
    assert rt.konflux_db.get_latest_build.await_count == 2


def test_preparing_an_image_invalidates_both_build_projections():
    rt = runtime()
    plan = OverlayPlan(rt)
    meta = component()
    for projected in (False, True):
        plan.build_cache[('image', meta.distgit_key, '8', projected)] = object()
    asyncio.run(plan.prepare_image(meta))
    assert not plan.build_cache


@pytest.mark.parametrize('visibility', ['p2', 'p3'])
def test_overlay_bundle_release_allocation_uses_the_normalized_version(visibility):
    from doozerlib.cli.images_konflux import KonfluxBundleCli

    cli = object.__new__(KonfluxBundleCli)
    cli.runtime = runtime()
    cli.stream_visibility = None
    queries = []

    async def builds(**kwargs):
        queries.append(kwargs['where'])
        yield SimpleNamespace(release='3')

    cli._db_for_bundles = SimpleNamespace(search_builds_by_fields=builds)
    meta = SimpleNamespace(get_olm_bundle_short_name=lambda: 'operator-bundle')
    operator = SimpleNamespace(nvr=f'operator-1-1.{visibility}', version='1', release=f'1.{visibility}')
    assert asyncio.run(cli._next_bundle_release(meta, operator)) == '4'
    assert queries[0]['version'] == '1.1.p3'
    assert 'operator_nvr' not in queries[0]


@pytest.mark.parametrize('hold_missing', [False, True])
@pytest.mark.parametrize('reuse_stream', [False, True])
def test_missing_participating_rpm_blocks_payloads_but_remains_scannable(hold_missing, reuse_stream):
    rt = runtime()
    rpm = component('rpm')
    rpm.meta_type = 'rpm'
    rpm.determine_rhel_targets = lambda: [8]
    rt.rpm_map = {'rpm': rpm}
    rt.rpm_metas = lambda: [rpm]
    plan = OverlayPlan(rt)
    plan.can_reuse_stream_plashets = AsyncMock(return_value=reuse_stream)
    plan.source = Mock(return_value=object())
    plan.get_build = AsyncMock(return_value=None)
    context = (
        pytest.raises(ValueError, match='successful overlay RPM builds: rpm:el8') if hold_missing else nullcontext()
    )
    with context:
        asyncio.run(plan.prepare(hold_missing=hold_missing, resolve_repos=False))


def test_public_source_mapping_does_not_turn_an_external_fork_into_a_managed_source():
    from doozerlib.source_resolver import SourceResolver

    meta = component()
    meta.config.content.source.git['url_pull'] = 'https://github.com/example/fork'
    resolver = SourceResolver('/tmp/unused-overlay-test', None, runtime().group_config)
    assert resolver.configure_public_source(meta) is False
    assert meta.config.content.source.git.url_pull == 'https://github.com/example/fork'


@pytest.mark.parametrize(
    'url_pull',
    [
        'https://github.com/openshift-priv/component',
        'git@github.com:openshift-priv/component.git',
        'ssh://git@github.com/openshift-priv/component.git',
        'https://github.com/OpenShift-Priv/component',
    ],
)
@pytest.mark.parametrize('alias', [False, True])
def test_public_source_rejects_private_pull_overrides(url_pull, alias):
    from doozerlib.source_resolver import SourceResolver

    rt = runtime()
    meta = component()
    meta.config.content.source.git['url_pull'] = url_pull
    if alias:
        rt.group_config['sources'] = {'test-source': meta.config.content.source.git.primitive()}
        meta.config.content['source'] = {'alias': 'test-source'}
    resolver = SourceResolver('/tmp/unused-overlay-test', None, rt.group_config)
    with pytest.raises(ValueError, match='private url_pull is forbidden'):
        resolver.configure_public_source(meta)


@pytest.mark.parametrize('url_pull', ['https://github.com/example/fork', '', None])
@pytest.mark.parametrize('meta_type', ['image', 'rpm'])
@pytest.mark.parametrize('alias', [False, True])
def test_overlay_rejects_configured_pull_overrides_before_source_lookup(url_pull, meta_type, alias):
    rt = runtime()
    meta = component()
    meta.meta_type = meta_type
    meta.config.content.source.git['url_pull'] = url_pull
    if alias:
        rt.group_config['sources'] = {'test-source': meta.config.content.source.git.primitive()}
        meta.config.content['source'] = {'alias': 'test-source'}
    plan = OverlayPlan(rt)
    with patch('doozerlib.overlay.exectools.cmd_gather') as lookup:
        with pytest.raises(ValueError, match='overlays do not support configured url_pull'):
            plan.configure_source(meta)
    lookup.assert_not_called()


def test_overlay_can_resolve_generated_basis_pull_url_more_than_once():
    rt = runtime()
    meta = component()
    plan = OverlayPlan(rt)
    plan.source_commit = Mock(return_value='a' * 40)
    with patch('doozerlib.overlay.exectools.cmd_gather', return_value=(2, '', '')):
        plan.configure_source(meta)
        plan.configure_source(meta)
    assert meta.config.content.source.git.url_pull == 'https://github.com/openshift/component'
    assert meta.commitish == 'a' * 40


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


@pytest.mark.parametrize('resolve_repos', [False, True])
def test_pin_consumer_without_private_delivery_repo_is_rejected(resolve_repos):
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
        asyncio.run(plan.prepare(resolve_repos=resolve_repos))


@pytest.mark.parametrize('resolve_repos', [False, True])
def test_payload_holds_missing_overlay_build_without_selecting_basis(resolve_repos):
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
        asyncio.run(plan.prepare(hold_missing=True, resolve_repos=resolve_repos))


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
    rt.releases_config.releases.art27474.assembly['members'] = {'rpms': [{'distgit_key': 'rpm'}]}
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


@pytest.mark.parametrize(
    'definition',
    [
        {'members': {'rpms': [{'distgit_key': 'rpm', 'metadata': {'is': {'el9': 'rpm-1-1.el9'}}}]}},
        {'group': {'dependencies': {'rpms': [{'el9': 'rpm-1-1.el9'}]}}},
        {
            'members': {
                'images': [{'distgit_key': 'cli', 'metadata': {'dependencies': {'rpms': [{'el9': 'rpm-1-1.el9'}]}}}]
            }
        },
        {'group': {'repos!': {}}},
        {'group': {'all_repos': []}},
        {'group': {'plashet': {'base_dir': 'custom'}}},
    ],
)
def test_stream_plashet_reuse_rejects_overlay_rpm_and_repo_overrides(definition):
    rt = runtime()
    rt.releases_config.releases.art27474.assembly.update(definition)
    assert not asyncio.run(OverlayPlan(rt).can_reuse_stream_plashets())
    rt.konflux_db.search_builds_by_fields.assert_not_called()


@pytest.mark.parametrize('has_build', [False, True])
def test_stream_plashet_reuse_checks_ancestor_rpm_builds_and_caches_result(has_build):
    rt = runtime()
    rt.releases_config.releases['art123'] = {'assembly': {'type': 'overlay', 'basis': {'assembly': 'stream'}}}
    rt.releases_config.releases.art27474.assembly.basis['assembly'] = 'art123'

    async def records(**kwargs):
        if has_build and kwargs['where']['assembly'] == 'art123':
            yield SimpleNamespace(nvr='rpm-1-1.p3.assembly.art123.el9')

    rt.konflux_db.search_builds_by_fields.side_effect = records
    plan = OverlayPlan(rt)
    assert asyncio.run(plan.can_reuse_stream_plashets()) is not has_build
    assert asyncio.run(plan.can_reuse_stream_plashets()) is not has_build
    assert rt.konflux_db.search_builds_by_fields.call_count == 2
    query = rt.konflux_db.search_builds_by_fields.call_args.kwargs
    assert query['where']['group'] == 'openshift-4.12'
    assert query['where']['engine'] == 'brew'
    assert query['where']['artifact_type'] == 'rpm'
    assert str(query['where']['outcome']) == 'success'


def test_stream_plashet_reuse_never_ignores_database_errors():
    rt = runtime()
    rt.konflux_db.search_builds_by_fields.side_effect = IOError('database unavailable')
    with pytest.raises(IOError, match='database unavailable'):
        asyncio.run(OverlayPlan(rt).can_reuse_stream_plashets())


def test_named_basis_keeps_its_own_plashets():
    rt = runtime()
    rt.releases_config.releases.art27474.assembly.basis['assembly'] = '4.12.1'
    rt.releases_config.releases['4.12.1'] = {'assembly': {'type': 'standard'}}
    assert not asyncio.run(OverlayPlan(rt).can_reuse_stream_plashets())
    rt.konflux_db.search_builds_by_fields.assert_not_called()


def test_prepare_without_rpm_overrides_never_probes_rpm_sources():
    rt = runtime()
    rt.rpm_map = {}
    rt.rpm_metas = Mock(side_effect=AssertionError('RPM sources must not be probed'))
    rt.gitdata = SimpleNamespace(load_data=Mock(side_effect=AssertionError('RPM metadata must not be loaded')))
    asyncio.run(OverlayPlan(rt).prepare())
    rt.rpm_metas.assert_not_called()
    rt.gitdata.load_data.assert_not_called()


@pytest.mark.parametrize('payload', [False, True])
def test_payload_planning_keeps_build_repo_requirements_out_of_existing_build_selection(payload):
    from doozerlib.cli.release_gen_payload import GenPayloadCli
    from doozerlib.runtime import Runtime

    rt = Runtime()
    rt._logger = Mock()
    rt.group = 'openshift-4.12'
    rt.assembly = 'art27474'
    rt.assembly_type = AssemblyTypes.OVERLAY
    rt.releases_config = runtime().releases_config
    rt.arches = ['x86_64', 'aarch64', 's390x', 'ppc64le']
    rt.gpgcheck = True
    rt.repos = object()
    rt.konflux_db = runtime().konflux_db
    rt.gitdata = SimpleNamespace(load_data=Mock(return_value={}))
    rt.get_replace_vars = Mock(return_value={'runtime_assembly': rt.assembly})
    group = {
        'repos': {
            'rhel-94-server-ose-rpms-embargoed': {
                'conf': {'baseurl': 'https://example.com/plashets/4.18/stream/el9-embargoed/latest/$basearch/os/'},
                'content_set': {'default': 'test-content-set'},
            }
        }
    }
    rt.group_config = Model(group)
    rt._build_data_loader = SimpleNamespace(load_group_config=Mock(return_value=group))
    image = component('local-storage-mustgather')
    image.config['for_payload'] = False
    image.config['enabled_repos'] = ['rhel-94-server-ose-rpms-embargoed']
    image.get_assembly_rpm_package_dependencies = lambda _: ({}, {})
    rt.image_metas = lambda: [image]
    plan = rt.overlay_plan = OverlayPlan(rt)
    plan.owner = Mock(return_value=rt.assembly)
    plan.get_build = AsyncMock(return_value=None)
    original_repos = rt.repos

    if payload:
        cli = object.__new__(GenPayloadCli)
        cli.runtime = rt
        cli.validate_parameters = Mock()
        with pytest.raises(ValueError, match='local-storage-mustgather: waiting for a successful overlay build'):
            asyncio.run(cli.run())
        plan.get_build.assert_awaited_once_with(image)
        assert rt.repos is original_repos
    else:
        with pytest.raises(ValueError, match='rhel-94-server-ose-rpms-embargoed: no public stream plashet sibling'):
            asyncio.run(plan.prepare())
        plan.get_build.assert_not_awaited()


@pytest.mark.parametrize('new_style', [False, True])
@pytest.mark.parametrize('missing_public', [False, True])
@pytest.mark.parametrize('consumer', ['enabled_repos', 'non_shipping_repos', 'rhcos'])
def test_public_stream_plashets_preserve_names_and_all_arches(new_style, missing_public, consumer):
    from copy import deepcopy

    from doozerlib.runtime import Runtime

    rt = Runtime()
    rt._logger = Mock()
    rt.assembly = 'art27474'
    rt.releases_config = runtime().releases_config
    rt.arches = ['x86_64', 'aarch64', 's390x', 'ppc64le']
    rt.gpgcheck = True
    rt.repos = object()
    rt.get_replace_vars = Mock(return_value={'runtime_assembly': rt.assembly})
    if new_style:
        public = {
            'name': 'public-rpms',
            'type': 'plashet',
            'plashet': {'source': {'type': 'brew', 'from_tags': []}},
            'content_set': {'default': 'test-content-set'},
        }
        private = deepcopy(public)
        private['name'] = 'private-rpms'
        private['plashet'].update(include_embargoed=True, embargoed_sibling='public-rpms')
        group = {
            'all_repos': [public, private],
            'plashet': {
                'base_dir': '$runtime_assembly/$slug',
                'plashet_dir': 'test',
                'base_url': 'https://example.com/plashets',
            },
        }
        public_name, private_name, slug = 'public-rpms', 'private-rpms', 'public-rpms'
    else:
        group = {
            'repos': {
                name: {
                    'conf': {
                        'baseurl': {
                            arch: f'https://example.com/plashets/4.14/art27474/{name}/latest/{arch}/os/'
                            for arch in rt.arches
                        }
                    },
                    'content_set': {'default': 'test-content-set'},
                }
                for name in ('el9', 'el9-embargoed')
            }
        }
        public_name, private_name, slug = 'el9', 'el9-embargoed', 'el9'
    external = {'conf': {'baseurl': 'https://example.com/rhel'}, 'content_set': {'default': 'rhel'}}
    if new_style:
        group['all_repos'].append({'name': 'rhel', 'type': 'external', **external})
        if missing_public:
            group['all_repos'] = [repo for repo in group['all_repos'] if repo['name'] != public_name]
    else:
        group['repos']['rhel'] = external
        if missing_public:
            del group['repos'][public_name]
    orphan = deepcopy(external)
    orphan['conf']['baseurl'] = 'https://example.com/plashets/4.18/art27474/el9-embargoed/latest/x86_64/os/'
    if new_style:
        group['all_repos'].append({'name': 'unused-embargoed', 'type': 'external', **orphan})
    else:
        group['repos']['unused-embargoed'] = orphan
    image = component()
    image.config['enabled_repos'] = [public_name]
    if consumer == 'rhcos':
        group['rhcos'] = {'enabled_repos': [private_name]}
    else:
        image.config[consumer] = list(image.config.get(consumer, [])) + [private_name]
    rt.image_metas = lambda: [image]
    rt.group_config = Model(group)
    stream_group = deepcopy(group)
    if not new_style:
        for repo in stream_group['repos'].values():
            if isinstance(repo['conf']['baseurl'], dict):
                for arch, url in repo['conf']['baseurl'].items():
                    repo['conf']['baseurl'][arch] = url.replace('art27474', 'stream')
    rt._build_data_loader = SimpleNamespace(load_group_config=Mock(return_value=stream_group))
    plan = OverlayPlan(rt)
    if missing_public:
        with pytest.raises(ValueError, match='no public stream plashet sibling|no repo with that name exists'):
            plan.use_public_stream_repos()
        return
    plan.use_public_stream_repos()
    for arch in rt.arches:
        assert rt.repos['rhel'].baseurl('unsigned', arch) == 'https://example.com/rhel'
        actual = rt.repos[private_name].baseurl('unsigned', arch)
        assert actual == rt.repos[public_name].baseurl('unsigned', arch)
        assert f'/stream/{slug}/latest/' in actual
        assert 'embargoed' not in actual
    assert 'unused-embargoed' not in rt.repos.repo_file('unsigned', enabled_repos=[public_name, private_name])
    assert rt.assembly == 'art27474'
    rt._build_data_loader.load_group_config.assert_called_once_with(
        'stream', plan.releases, additional_vars={'runtime_assembly': 'stream'}
    )


@pytest.mark.parametrize('parent_participates', [False, True])
def test_filtered_overlay_resolves_unselected_parent_metadata_without_adding_builds(parent_participates):
    from doozerlib.runtime import Runtime

    rt = Runtime()
    rt._logger = Mock()
    rt.assembly = 'art27474'
    rt.group_config = runtime().group_config
    rt.releases_config = runtime().releases_config
    rt.clone_source = True
    rt.prevent_cloning = False
    rt.get_replace_vars = Mock(return_value={})
    child = component('child')
    child.config['from'] = {'member': 'base', 'builder': [{'member': 'builder'}]}
    base, builder, root = component('base'), component('builder'), component('root')
    base.config['from'] = {'member': 'root'}
    root.get_component_name = lambda: 'root-container'
    base.get_component_name = lambda: 'base-container'
    builder.get_component_name = lambda: 'builder-container'
    entries = {name: SimpleNamespace(key=name, data=Model({})) for name in ('base', 'builder', 'root')}
    rt.gitdata = SimpleNamespace(load_data=Mock(side_effect=lambda **kw: entries[kw['key']]))
    rt.image_map = {'child': child}
    rt.image_order = ['child']
    plan = OverlayPlan(rt)
    plan.source = Mock(
        side_effect=lambda meta: SimpleNamespace(assembly='art27474') if parent_participates and meta is base else None
    )
    parents = {'base': base, 'builder': builder, 'root': root}
    with patch(
        'doozerlib.runtime.ImageMetadata', side_effect=lambda reader, entry, *args, **kw: parents[entry.key]
    ) as metadata:
        assert plan.owner(child) == ('art27474' if parent_participates else None)
        assert plan.owner(child) == ('art27474' if parent_participates else None)
    assert rt.image_metas() == [child]
    assert rt.ordered_image_metas() == [child]
    assert metadata.call_count == 3
    for call in metadata.call_args_list:
        reader = call.args[0]
        assert reader is not rt
        assert reader.clone_source is False
        assert reader.prevent_cloning is True
        assert call.kwargs == {'clone_source': False, 'prevent_cloning': True, 'process_dependents': False}
    assert rt.clone_source is True and rt.prevent_cloning is False


@pytest.mark.parametrize('parent_in_build', [False, True])
@pytest.mark.parametrize('resolve_repos', [False, True])
def test_payload_parent_validation_uses_unselected_metadata(parent_in_build, resolve_repos):
    rt = runtime()
    child, parent = component('child'), component('parent')
    child.config['from'] = {'member': 'parent'}
    child.get_assembly_rpm_package_dependencies = lambda _: ({}, {})
    rt.image_metas = lambda: [child]
    rt.late_resolve_image = Mock(return_value=parent)
    plan = OverlayPlan(rt)
    plan.source = Mock(return_value=SimpleNamespace(assembly='art27474'))
    child_build = SimpleNamespace(
        nvr='child-1-1.p3', installed_packages=[], parent_images=['parent-1-1.p3'] if parent_in_build else []
    )
    parent_build = SimpleNamespace(nvr='parent-1-1.p3')
    plan.get_build = AsyncMock(side_effect=lambda meta: child_build if meta is child else parent_build)
    if parent_in_build:
        asyncio.run(plan.prepare(hold_missing=True, resolve_repos=resolve_repos))
    else:
        with pytest.raises(ValueError, match='waiting for rebuild with selected overlay parent'):
            asyncio.run(plan.prepare(hold_missing=True, resolve_repos=resolve_repos))
    rt.late_resolve_image.assert_called_once_with('parent', add=False)
    assert rt.image_metas() == [child]


def test_unselected_missing_parent_is_still_fatal():
    from doozerlib.exceptions import DoozerFatalError

    rt = runtime()
    rt.late_resolve_image = Mock(side_effect=DoozerFatalError('Unable to resolve image metadata for missing'))
    plan = OverlayPlan(rt)
    child = component('child')
    child.config['from'] = {'member': 'missing'}
    plan.source = Mock(return_value=None)
    with pytest.raises(DoozerFatalError, match='Unable to resolve image metadata'):
        plan.owner(child)


@pytest.mark.parametrize('pin', [None, 'parent-1-1.p2', 'parent-2-1.p3'])
@pytest.mark.parametrize('builder', [False, True])
def test_pinned_parent_selection_reaches_filtered_descendants(pin, builder):
    rt = runtime()
    parent, child, grandchild = map(component, ('parent', 'child', 'grandchild'))
    child.config['from'] = {'builder': [{'member': 'parent'}]} if builder else {'member': 'parent'}
    grandchild.config['from'] = {'member': 'child'}
    rt.image_metas = lambda: [grandchild]
    rt.late_resolve_image = lambda name, **kwargs: {'parent': parent, 'child': child}[name]
    rt.releases_config.releases.art27474.assembly['basis'] = {'assembly': 'art123'}
    members = [{'distgit_key': 'parent', 'metadata': {'is': {'nvr': pin}}}] if pin else []
    rt.releases_config.releases['art123'] = {
        'assembly': {'type': 'overlay', 'basis': {'assembly': 'stream'}, 'members': {'images': members}}
    }
    plan = OverlayPlan(rt)
    plan.source = Mock(return_value=None)
    bases = {
        'parent': SimpleNamespace(nvr='parent-1-1.p2'),
        'child': SimpleNamespace(nvr='child-1-1.p2', parent_images=['parent-1-1.p2']),
    }
    plan.basis_build = AsyncMock(side_effect=lambda meta, **kwargs: bases[meta.distgit_key])
    rt.konflux_db.get_build_record_by_nvr.return_value = SimpleNamespace(nvr=pin)
    asyncio.run(plan.prepare_images([grandchild]))

    changed = pin == 'parent-2-1.p3'
    assert plan.owner(parent) is None
    assert plan.owner(child) == (rt.assembly if changed else None)
    assert plan.owner(grandchild) == (rt.assembly if changed else None)
    if changed:
        stale = SimpleNamespace(parent_images=['parent-1-1.p2'])
        assert asyncio.run(plan.parent_build_changed(child, stale))
        assert not asyncio.run(plan.parent_build_changed(child, SimpleNamespace(parent_images=[pin])))
    assert rt.image_metas() == [grandchild]


@pytest.mark.parametrize('reverted', [True, False])
def test_scan_rebase_and_build_search_share_basis_commit(reverted):
    from doozerlib.cli.scan_sources_konflux import ConfigScanSources

    rt = runtime()
    plan = rt.overlay_plan = OverlayPlan(rt)
    meta = component()
    meta.is_payload = True
    plan.pin_rebuilds.add(meta.distgit_key)
    plan.source = Mock(return_value=None)
    tip = SimpleNamespace(nvr='component-2-1.p2', commitish='r2')
    plan.basis_metadata = Mock(return_value=SimpleNamespace(get_latest_konflux_build=AsyncMock(return_value=tip)))
    record = SimpleNamespace(nvr='component-1-1.p2', commitish='r1') if reverted else tip
    plan.apply_stream_revert = AsyncMock(return_value=record)

    asyncio.run(plan.get_build(meta))
    plan.configure_source(meta)
    scan_commit = ConfigScanSources.find_upstream_commit_hash(SimpleNamespace(runtime=rt), meta)

    assert meta.commitish == scan_commit == record.commitish
    assert rt.konflux_db.get_latest_build.await_args.kwargs['extra_patterns']['commitish'] == record.commitish
    plan.apply_stream_revert.assert_awaited_once_with(meta, tip)


@pytest.mark.parametrize(
    'tag,disabled,exclude,package,expected',
    [
        ('delivery', False, [], 'a', True),
        ('unrelated', False, [], 'a', False),
        ('delivery', True, [], 'a', False),
        ('delivery', False, ['a'], 'a', False),
        ('delivery', False, [], 'unknown-package', None),
    ],
)
def test_overlay_private_plashet_must_match_package_delivery(tag, disabled, exclude, package, expected):
    rt = runtime()
    rt.group_config['all_repos'] = []
    rt.group_config['rpm_deliveries'] = [
        {'packages': ['a'], 'integration_tag': 'integration', 'stop_ship_tag': 'stop', 'target_tag': 'delivery'}
    ]
    plashet = SimpleNamespace(
        include_embargoed=True,
        include_packages=[],
        exclude_packages=exclude,
        source=SimpleNamespace(type='brew', from_tags=[SimpleNamespace(name=tag)]),
    )
    repo = SimpleNamespace(name='private', disabled=disabled, plashet=plashet)
    rt._get_repos_config = lambda: SimpleNamespace(root=[repo])
    meta = component()
    meta.config['enabled_repos'] = ['private']
    assert OverlayPlan(rt).can_deliver(meta, package) is expected


def test_delivery_check_ignores_pins_already_installed_in_basis():
    rt = runtime()
    meta = component()
    meta.get_assembly_rpm_package_dependencies = lambda _: ({}, {'a': 'a-1-1', 'b': 'b-2-1'})
    plan = OverlayPlan(rt)
    plan.basis_build = AsyncMock(return_value=SimpleNamespace(installed_packages=['a-1-1', 'b-1-1']))
    plan.can_deliver = Mock(side_effect=lambda _, package: package == 'b')

    asyncio.run(plan.prepare_images([meta]))

    plan.can_deliver.assert_called_once_with(meta, 'b')
    assert meta.distgit_key in plan.pin_rebuilds
