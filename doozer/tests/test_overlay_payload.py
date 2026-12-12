import copy
from datetime import datetime, timedelta, timezone

import pytest
from doozerlib.overlay_payload import overlay_history, release_controller_config


def template():
    return {
        'name': 'private-nightly',
        'as': 'Stable',
        'referenceMode': 'Source',
        'pullSecretName': 'private-pull-secret',
        'expires': '72h',
        'maxUnreadyReleases': 1,
        'minCreationIntervalSeconds': 21600,
        'overrideCLIImage': 'private-cli',
        'publish': {'public': {}},
        'verify': {'install': {'prowJob': {'name': 'private-install'}}},
    }


def test_private_template_is_copied_and_publication_is_removed():
    original = template()
    result = release_controller_config(original, '4.12', 'art27474', 'stream')
    assert 'publish' not in result and 'publish' in original
    assert result['name'] == '4.12.0-0.nightly-art27474-multi-priv'
    assert result['mirrorPrefix'] == '4.12-art-assembly-art27474-multi-priv'
    for field in (
        'as',
        'referenceMode',
        'pullSecretName',
        'expires',
        'maxUnreadyReleases',
        'minCreationIntervalSeconds',
        'overrideCLIImage',
    ):
        assert result[field] == original[field]


def test_verification_overrides_are_applied_last_and_public_jobs_are_rejected():
    overrides = {'release_controller': {'verify': {'install': {'optional': True}}}}
    assert release_controller_config(template(), '4.12', 'art27474', 'stream', overrides)['verify']['install'][
        'optional'
    ]
    overrides['release_controller']['verify']['install']['prowJob'] = {'name': 'public-install'}
    with pytest.raises(ValueError, match='private template'):
        release_controller_config(template(), '4.12', 'art27474', 'stream', overrides)


def test_verify_merge_removal_and_unknown_fields():
    overrides = {'release_controller': {'verify': {'install-': {}}}}
    assert release_controller_config(template(), '4.12', 'art27474', 'stream', overrides)['verify'] == {}
    overrides = {'release_controller': {'verify': {'install': {'typo': True}}}}
    with pytest.raises(ValueError, match='unsupported'):
        release_controller_config(template(), '4.12', 'art27474', 'stream', overrides)


def test_permanent_release_repository_cannot_be_pruned():
    value = template()
    value['alternateImageRepository'] = 'quay.io/openshift-release-dev/ocp-release-priv'
    with pytest.raises(ValueError, match='permanent'):
        release_controller_config(value, '4.12', 'art27474', 'stream')


def test_history_cadence_and_accepted_retention():
    now = datetime(2026, 12, 11, tzinfo=timezone.utc)
    tags = []
    for index in range(9):
        when = now - timedelta(hours=6 * (10 - index))
        tags.append(
            {
                'name': '4.12.0-0.nightly-art27474-multi-priv-' + when.strftime('%Y-%m-%d-%H%M%S'),
                'annotations': {'release.openshift.io/phase': 'Accepted' if index < 2 else 'Rejected'},
            }
        )
    original = copy.deepcopy(tags)
    retained, due = overlay_history(tags, now)
    assert due and len(retained) == 6
    assert tags == original
    assert sum(tag['annotations']['release.openshift.io/phase'] == 'Accepted' for tag in retained) == 2
    assert overlay_history(tags, now - timedelta(hours=11))[1] is False


def test_overlay_component_markers_follow_real_issues_without_the_five_message_cap():
    import json

    from artcommonlib.assembly import AssemblyIssue, AssemblyIssueCode
    from doozerlib.cli.release_gen_payload import PayloadGenerator

    markers = [AssemblyIssue(f'marker-{index}', str(index), AssemblyIssueCode.OVERLAID_COMPONENT) for index in range(8)]
    issues = [AssemblyIssue('real consistency failure', 'component'), *markers]
    result = PayloadGenerator.build_inconsistency_annotations(iter(issues))
    messages = json.loads(result['release.openshift.io/inconsistency'])
    assert messages[0] == 'real consistency failure' and len(messages) == 9


def test_imagestream_tag_and_top_level_markers_are_updated_atomically(tmp_path):
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import Mock, patch

    import openshift_client as oc
    from doozerlib.cli.release_gen_payload import GenPayloadCli

    cli = object.__new__(GenPayloadCli)
    obj = oc.APIObject(
        dict_to_model={
            'apiVersion': 'image.openshift.io/v1',
            'kind': 'ImageStream',
            'metadata': {'name': 'overlay', 'annotations': {}},
            'spec': {'tags': []},
        }
    )
    cli.ensure_imagestream_apiobj = lambda _: obj
    cli.is_imagestream_locked = lambda _: False
    cli.overlay_rc_config = lambda: {'name': 'private-overlay'}
    cli.payload_generator = SimpleNamespace(
        build_imagestream_annotations=lambda _: {'release.openshift.io/inconsistency': '["component"]'}
    )
    cli.assembly_issues = []
    cli.output_path = tmp_path
    cli.moist_run = False
    cli.apply = True
    cli.apply_multi_arch = True
    cli.logger = Mock()

    async def update(stream, callback, path, dry_run):
        assert stream is obj and not dry_run
        callback(obj)

    with patch('doozerlib.cli.release_gen_payload.modify_and_replace_api_object', side_effect=update):
        asyncio.run(
            cli.apply_overlay_imagestream_update(
                'private@sha256:abc', 'overlay', '4.12.0-0.nightly-art27474-multi-priv-2026-01-01-000000'
            )
        )
    result = obj.as_dict()
    top = result['metadata']['annotations']
    tag = result['spec']['tags'][-1]['annotations']
    assert top['release.openshift.io/inconsistency'] == tag['release.openshift.io/inconsistency']


def test_private_payload_sync_cannot_emit_public_components_or_single_arch_streams():
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock, patch

    from artcommonlib.assembly import AssemblyTypes
    from doozerlib.cli.release_gen_payload import GenPayloadCli

    cli = object.__new__(GenPayloadCli)
    cli.runtime = SimpleNamespace(
        assembly_type=AssemblyTypes.OVERLAY,
        build_system='konflux',
        group_config=SimpleNamespace(
            multi_arch=SimpleNamespace(enabled=False), konflux=SimpleNamespace(arches=['x86_64'])
        ),
    )
    cli.base_imagestream = ('ocp', '4.12-art-assembly-art27474')
    cli.payload_permitted = True
    cli.mismatched_siblings = []
    cli.payload_entries_for_arch = {}
    cvo = Mock()
    cvo.image_meta.get_payload_tag_info.return_value = 'cluster-version-operator'
    cli.private_payload_entries_for_arch = {'x86_64': {'cluster-version-operator': cvo}}
    cli.apply = True
    cli.apply_multi_arch = True
    cli.multi_model = None
    cli.logger = Mock()
    cli.full_component_repo = lambda repo_type=None: 'private-components'
    cli._login_konflux_registry = AsyncMock()
    cli.mirror_payload_content = AsyncMock()
    cli.generate_specific_payload_imagestreams = AsyncMock()
    cli.sync_heterogeneous_payloads = AsyncMock()
    selector = Mock()
    selector.object.return_value = None
    with (
        patch('doozerlib.cli.release_gen_payload.oc.selector', return_value=selector),
        patch('doozerlib.cli.release_gen_payload.asyncio.sleep', new_callable=AsyncMock),
    ):
        asyncio.run(cli.sync_payloads())
    cli.generate_specific_payload_imagestreams.assert_not_awaited()
    cli.mirror_payload_content.assert_awaited_once()
    assert cli.mirror_payload_content.call_args.kwargs['private'] is True
    cli.sync_heterogeneous_payloads.assert_awaited_once()


def test_iteration_upgrade_source_is_preserved_with_basis_override():
    value = template()
    value['verify']['install'].update(upgrade=True, upgradeFrom='Previous')
    override = {'upgrade_from': {'release': {'version': '4.12', 'channel': 'stable', 'architecture': 'multi'}}}
    result = release_controller_config(value, '4.12', 'art27474', 'stream', override)
    assert result['verify']['install']['upgradeFrom'] == 'Previous'


def test_overlay_fbc_cannot_fall_back_to_public_source_or_output():
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import Mock

    from artcommonlib.assembly import AssemblyTypes
    from artcommonlib.constants import KONFLUX_PRIVATE_FBC_REPO
    from artcommonlib.model import Model
    from doozerlib.cli.fbc import FbcRebaseAndBuildCli

    cli = object.__new__(FbcRebaseAndBuildCli)
    cli._logger = Mock()
    cli.skip_rebase = False
    cli.runtime = SimpleNamespace(
        initialize=Mock(), assembly='art27474', assembly_type=AssemblyTypes.OVERLAY, group_config=Model({'konflux': {}})
    )
    with pytest.raises(ValueError, match='private_fixes_git_repo'):
        asyncio.run(cli.run())
    assert cli.private_fixes is True and cli.image_repo == KONFLUX_PRIVATE_FBC_REPO


def test_history_ignores_prefixed_overlay_lookalike_tags():
    tag = {'name': 'backup.4.12.0-0.nightly-art27474-multi-priv-2099-12-11-000000'}
    assert overlay_history([tag], datetime(2026, 12, 11, tzinfo=timezone.utc)) == ([tag], True)


def test_due_update_clears_previous_top_level_inconsistency(tmp_path):
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import Mock, patch

    import openshift_client as oc
    from doozerlib.cli.release_gen_payload import GenPayloadCli

    cli = object.__new__(GenPayloadCli)
    obj = oc.APIObject(
        dict_to_model={
            'metadata': {'annotations': {'release.openshift.io/inconsistency': '["old"]'}},
            'spec': {'tags': []},
        }
    )
    cli.ensure_imagestream_apiobj = lambda _: obj
    cli.is_imagestream_locked = lambda _: False
    cli.overlay_rc_config = lambda: {'name': 'overlay'}
    cli.payload_generator = SimpleNamespace(build_imagestream_annotations=lambda _: {})
    cli.assembly_issues, cli.output_path, cli.moist_run = [], tmp_path, False
    cli.apply, cli.apply_multi_arch, cli.logger = True, True, Mock()

    async def update(stream, callback, path, dry_run):
        callback(stream)

    with patch('doozerlib.cli.release_gen_payload.modify_and_replace_api_object', side_effect=update):
        asyncio.run(cli.apply_overlay_imagestream_update('private@sha256:new', 'overlay', 'new'))
    assert 'release.openshift.io/inconsistency' not in obj.as_dict()['metadata']['annotations']
    assert 'release.openshift.io/inconsistency' not in obj.as_dict()['spec']['tags'][0]['annotations']
