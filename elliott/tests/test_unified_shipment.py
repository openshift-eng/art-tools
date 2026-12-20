"""Contract tests for group-less unified shipments and effective input comparison."""

from copy import deepcopy

import pytest
from elliottlib.shipment_model import ShipmentConfig
from elliottlib.unified_shipment import effective_inputs
from pydantic import ValidationError


@pytest.fixture
def shipment():
    return {
        'shipment': {
            'metadata': {'product': 'mta', 'application': 'mta-fbc-unified', 'fbc': True, 'unified': True},
            'environments': {
                'stage': {'releasePlan': 'mta-fbc-stage-unified'},
                'prod': {'releasePlan': 'mta-fbc-prod-unified'},
            },
            'snapshot': {
                'spec': {
                    'application': 'mta-fbc-unified',
                    'components': [
                        {
                            'name': 'mta-fbc-unified-4-18',
                            'containerImage': 'quay.io/example/fbc@sha256:' + 'a' * 64,
                            'source': {
                                'git': {'url': 'https://github.com/openshift-priv/art-fbc', 'revision': 'b' * 40}
                            },
                        }
                    ],
                },
                'nvrs': ['mta-fbc-unified-4.18-20261123.ocp4.18'],
            },
            'unified': {
                'assemblies': [
                    {
                        'group': 'mta-8.2',
                        'assembly': '8.2.3',
                        'revision': 'c' * 40,
                        'imageShipmentMR': 'https://gitlab.example/art/shipments/-/merge_requests/1',
                    }
                ]
            },
        },
    }


def test_unified_has_no_execution_assembly_or_extra_provenance_locator(shipment):
    parsed = ShipmentConfig.model_validate(shipment)
    assert parsed.shipment.metadata.group is None
    assert parsed.shipment.metadata.assembly is None
    assert parsed.model_dump(exclude_none=True)['shipment']['unified'] == shipment['shipment']['unified']


@pytest.mark.parametrize('field,value', [('group', 'mta-8.2'), ('assembly', '8.2.3'), ('fbc', False)])
def test_reject_single_execution_context(shipment, field, value):
    shipment['shipment']['metadata'][field] = value
    with pytest.raises(ValidationError):
        ShipmentConfig.model_validate(shipment)


@pytest.mark.parametrize('field', ['generation', 'fingerprint'])
def test_no_obsolete_shipment_fields(shipment, field):
    shipment['shipment']['unified']['assemblies'][0][field] = 'old'
    with pytest.raises(ValidationError):
        ShipmentConfig.model_validate(shipment)


def test_ordinary_shipments_still_require_context(shipment):
    shipment['shipment']['metadata'].pop('unified')
    shipment['shipment'].pop('unified')
    with pytest.raises(ValidationError):
        ShipmentConfig.model_validate(shipment)
    shipment['shipment']['metadata'].update(group='mta-8.2', assembly='8.2.3')
    assert ShipmentConfig.model_validate(shipment).shipment.metadata.assembly == '8.2.3'


def test_effective_inputs_detect_manual_pin_change_ignore_bookkeeping():
    nvr = 'operator-container-8.2.3-1'
    releases = {
        'releases': {
            '8.2.3': {
                'assembly': {
                    'members': {'images': [{'distgit_key': 'operator', 'metadata': {'is': {'nvr': nvr}}}]},
                    'group': {
                        'fbc_builds': {
                            '4.18': {
                                'operator': {
                                    'nvr': 'operator-fbc-8.2.3-1.ocp4.18',
                                    'pullspec': 'quay.io/example/fbc@sha256:' + 'a' * 64,
                                    'operand_nvrs': [nvr],
                                }
                            }
                        }
                    },
                }
            }
        }
    }
    original = effective_inputs(releases, '8.2.3', '4.18')
    changed = deepcopy(releases)
    changed['releases']['8.2.3']['assembly']['group']['shipment'] = {'mr': 'another pointer'}
    assert effective_inputs(changed, '8.2.3', '4.18') == original
    changed['releases']['8.2.3']['assembly']['members']['images'][0]['metadata']['is']['nvr'] = 'other-8.2.3-2'
    with pytest.raises(ValueError, match='stale FBC pins'):
        effective_inputs(changed, '8.2.3', '4.18')


def test_provenance_comparison_uses_content_not_branch_commit(shipment):
    from elliottlib.unified_shipment import validate_contributor_inputs

    contributors = ShipmentConfig.model_validate(shipment).shipment.unified.assemblies
    nvr = 'operator-container-8.2.3-1'
    assembly = {
        'members': {'images': [{'distgit_key': 'operator', 'metadata': {'is': {'nvr': nvr}}}]},
        'group': {
            'shipment': {'mr': contributors[0].imageShipmentMR},
            'fbc_builds': {
                '4.18': {
                    'operator': {
                        'nvr': 'operator-fbc-8.2.3-1.ocp4.18',
                        'pullspec': 'quay.io/example/fbc@sha256:' + 'a' * 64,
                        'operand_nvrs': [nvr],
                    }
                }
            },
        },
    }
    releases = {'releases': {'8.2.3': {'assembly': assembly}}}
    provenance = {
        'ocp_target_version': '4.18',
        'inputs': [
            {
                'group': 'mta-8.2',
                'assembly': '8.2.3',
                'assembly_group_revision': 'c' * 40,
                'nvr': 'operator-fbc-8.2.3-1.ocp4.18',
                'pullspec': 'quay.io/example/fbc@sha256:' + 'a' * 64,
            }
        ],
    }
    current = deepcopy(releases)
    current['releases']['unrelated'] = {'assembly': {'type': 'stream'}}

    def load(group, revision):
        return releases if revision else current

    validate_contributor_inputs(provenance, contributors, load)
    current['releases']['8.2.3']['assembly']['group']['fbc_builds']['4.18']['operator']['pullspec'] = (
        'quay.io/example/fbc@sha256:' + 'd' * 64
    )
    with pytest.raises(ValueError, match='changed since unified'):
        validate_contributor_inputs(provenance, contributors, load)


def test_effective_inputs_include_inherited_pins():
    nvr = 'operator-container-8.2.3-1'
    releases = {
        'releases': {
            'parent': {
                'assembly': {
                    'members': {'images': [{'distgit_key': 'operator', 'metadata': {'is': {'nvr': nvr}}}]},
                }
            },
            '8.2.3': {
                'assembly': {
                    'basis': {'assembly': 'parent'},
                    'group': {
                        'fbc_builds': {
                            '4.18': {
                                'operator': {
                                    'nvr': 'operator-fbc-8.2.3-1.ocp4.18',
                                    'pullspec': 'quay.io/example/fbc@sha256:' + 'a' * 64,
                                    'operand_nvrs': [nvr],
                                }
                            }
                        }
                    },
                }
            },
        }
    }
    assert effective_inputs(releases, '8.2.3', '4.18')['image_nvrs'] == [nvr]
    releases['releases']['parent']['assembly']['members']['images'][0]['metadata']['is']['nvr'] = 'changed-8.2.3-2'
    with pytest.raises(ValueError, match='stale FBC pins'):
        effective_inputs(releases, '8.2.3', '4.18')


def test_json_schema_preserves_ordinary_context_requirement(shipment):
    from jsonschema import Draft202012Validator
    from jsonschema.exceptions import ValidationError as SchemaValidationError

    validator = Draft202012Validator(ShipmentConfig.model_json_schema())
    validator.validate(shipment)
    ordinary = deepcopy(shipment)
    ordinary['shipment']['metadata'].pop('unified')
    ordinary['shipment'].pop('unified')
    with pytest.raises(SchemaValidationError):
        validator.validate(ordinary)
    ordinary['shipment']['metadata'].update(group='mta-8.2', assembly='8.2.3')
    validator.validate(ordinary)


@pytest.mark.parametrize('mode', ['unchanged', 'bookkeeping', 'catalog_changed'])
def test_production_freeze_preserves_content_allows_results(shipment, mode):
    from types import SimpleNamespace
    from unittest.mock import Mock, patch

    from elliottlib.unified_shipment import validate_production_freeze

    config = ShipmentConfig.model_validate(shipment).shipment
    old = deepcopy(shipment['shipment'])
    if mode == 'bookkeeping':
        old['environments']['stage']['result'] = {'pipeline': 'https://example/old-stage'}
    if mode == 'catalog_changed':
        old['snapshot']['spec']['components'][0]['containerImage'] = 'quay.io/example/fbc@sha256:' + 'd' * 64
    client = Mock()
    client._parse_mr_url.return_value = ('art/shipments', '1')
    client.get_mr_from_url.return_value = SimpleNamespace(sha='current')
    with (
        patch(
            'elliottlib.unified_shipment.production_pipelines',
            return_value=[(SimpleNamespace(sha='old', ref='refs/merge-requests/1/head'), None)],
        ),
        patch(
            'elliottlib.unified_shipment.revision_shipment_files',
            side_effect=lambda project, mr, ref, **kwargs: [
                ('shipment/test.yaml', old if ref == 'old' else shipment['shipment'])
            ],
        ),
    ):
        if mode == 'catalog_changed':
            with pytest.raises(RuntimeError, match='content changed after production'):
                validate_production_freeze(
                    config, 'shipment/test.yaml', client, 'https://gitlab.example/art/shipments/-/merge_requests/1'
                )
        else:
            validate_production_freeze(
                config, 'shipment/test.yaml', client, 'https://gitlab.example/art/shipments/-/merge_requests/1'
            )


@pytest.mark.parametrize(
    'status,historic_matches,swap_digest',
    [
        ('success', True, False),
        ('failed', True, False),
        ('pending', True, False),
        ('success', False, False),
        ('success', True, True),
    ],
)
@pytest.mark.parametrize('older_attempt', [False, True])
def test_image_prod_requires_successful_matching_watch_job(
    shipment, status, historic_matches, swap_digest, older_attempt
):
    import json
    from types import SimpleNamespace
    from unittest.mock import Mock, patch

    from elliottlib.unified_shipment import validate_image_production

    config = ShipmentConfig.model_validate(shipment).shipment
    pin, bundle = 'operator-container-8.2.3-1', 'operator-bundle-8.2.3-1'
    image_digest = 'sha256:' + 'a' * 64
    bundle_digest = 'sha256:' + 'b' * 64
    shipped_image_digest = 'sha256:' + 'c' * 64 if swap_digest else image_digest
    records = {
        'releases': {
            '8.2.3': {
                'assembly': {
                    'members': {'images': [{'distgit_key': 'operator', 'metadata': {'is': {'nvr': pin}}}]},
                    'group': {
                        'fbc_builds': {
                            '4.18': {
                                'operator': {
                                    'nvr': 'operator-fbc-8.2.3-1.ocp4.18',
                                    'pullspec': 'quay.io/example/fbc@sha256:' + 'a' * 64,
                                    'operand_nvrs': [pin],
                                }
                            }
                        }
                    },
                }
            }
        }
    }
    image = {
        'metadata': {'product': 'mta', 'group': 'mta-8.2', 'assembly': '8.2.3', 'fbc': False},
        'snapshot': {
            'nvrs': [pin, bundle],
            'spec': {
                'components': [
                    {'containerImage': f'quay.io/example/image@{shipped_image_digest}'},
                    {'containerImage': f'quay.io/example/bundle@{bundle_digest}'},
                ],
            },
        },
    }
    historic = deepcopy(image)
    if not historic_matches:
        historic['snapshot']['nvrs'] = ['different-content']
    client = Mock()
    client._parse_mr_url.return_value = ('art/shipments', '1')
    client.get_mr_from_url.return_value = SimpleNamespace(sha='current')
    child = Mock()
    child.jobs.list.return_value = [SimpleNamespace(name='image-watch-prod', status=status)]
    provenance = {
        'inputs': [{'group': 'mta-8.2', 'assembly': '8.2.3', 'bundle_nvr': bundle}],
        'image_digests': {'mta-8.2': {pin: image_digest, bundle: bundle_digest}},
    }
    attempts = [(SimpleNamespace(sha='shipped', ref='refs/merge-requests/1/head'), child)]
    older = SimpleNamespace(sha='before-file', ref='refs/merge-requests/1/head')
    if older_attempt:
        attempts += [(older, child)]

    with (
        patch('elliottlib.unified_shipment.get_github_client_for_org') as github,
        patch('elliottlib.unified_shipment.production_pipelines', return_value=attempts),
        patch(
            'elliottlib.unified_shipment.shipment_files',
            return_value=[('shipment/image.yaml', image)],
        ) as current_files,
        patch(
            'elliottlib.unified_shipment.revision_shipment_files',
            side_effect=lambda project, mr, ref, **kwargs: (
                [('shipment/image.yaml', historic)] if ref == 'shipped' else []
            ),
        ) as historical_files,
    ):
        github.return_value.get_repo.return_value.get_contents.return_value.decoded_content = json.dumps(
            records
        ).encode()
        if swap_digest:
            with pytest.raises(RuntimeError, match=f'production snapshot is missing pinned digests:.*{pin}'):
                validate_image_production(config, provenance, client)
        elif status == 'success' and historic_matches:
            validate_image_production(config, provenance, client)
        else:
            with pytest.raises(RuntimeError, match='production incomplete'):
                validate_image_production(config, provenance, client)
        assert current_files.call_count == 1
        if status == 'success' and historic_matches:
            assert [call.args[2] for call in historical_files.call_args_list] == ['shipped']


@pytest.mark.parametrize('environment', ['stage', 'prod'])
def test_stage_can_precede_image_prod_but_prod_checks_readiness(shipment, environment):
    import asyncio
    from unittest.mock import AsyncMock, Mock, patch

    from elliottlib.unified_shipment import validate_unified_release

    config = ShipmentConfig.model_validate(shipment).shipment
    provenance = {'ocp_target_version': '4.18'}
    labels = {'com.redhat.art.nvr': config.snapshot.nvrs[0], 'org.opencontainers.image.revision': 'b' * 40}

    async def inline(fn, *args, **kwargs):
        return fn(*args, **kwargs)

    with (
        patch('elliottlib.unified_shipment.load_pinned_provenance', return_value=provenance),
        patch('elliottlib.unified_shipment.validate_current_inputs') as current,
        patch('elliottlib.unified_shipment.validate_image_production') as images,
        patch('elliottlib.unified_shipment.validate_production_freeze') as freeze,
        patch('artcommonlib.exectools.to_thread', side_effect=inline),
        patch(
            'elliottlib.unified_shipment.oc_image_info_for_arch_async',
            new_callable=AsyncMock,
            return_value={'config': {'config': {'Labels': labels}}},
        ),
    ):
        asyncio.run(
            validate_unified_release(
                config,
                environment,
                gitlab_client=Mock(),
                mr_url='https://gitlab.example/art/shipments/-/merge_requests/1',
                config_path='shipment/unified.yaml',
            )
        )
    current.assert_called_once()
    freeze.assert_called_once()
    assert images.call_count == (1 if environment == 'prod' else 0)


@pytest.mark.parametrize('absolute', [True, False])
def test_unified_release_checks_freeze_with_checkout_relative_path(shipment, tmp_path, monkeypatch, absolute):
    import asyncio
    from types import SimpleNamespace
    from unittest.mock import AsyncMock, Mock, patch

    from elliottlib.cli.konflux_release_cli import CreateReleaseCli

    monkeypatch.delenv('SHIPMENT_MR_URL', raising=False)
    path = 'shipment/mta/unified/mta-fbc-unified/prod/mta.fbc.ocp4.18.test.yaml'
    checkout = tmp_path / 'shipment-data'
    runtime = SimpleNamespace(
        initialized=True,
        product='mta',
        shipment_gitdata=SimpleNamespace(data_dir=checkout, load_yaml_file=Mock(return_value=shipment)),
    )
    with (
        patch('elliottlib.cli.konflux_release_cli.KonfluxClient.from_kubeconfig'),
        patch(
            'elliottlib.unified_shipment.validate_unified_release',
            new_callable=AsyncMock,
            side_effect=RuntimeError('stop after validation'),
        ) as validate,
    ):
        cli = CreateReleaseCli(
            runtime,
            str(checkout / path) if absolute else path,
            'prod',
            {'namespace': 'art-mta-tenant', 'context': None, 'kubeconfig': None},
            None,
            True,
            'fbc',
        )
        with pytest.raises(RuntimeError, match='stop after validation'):
            asyncio.run(cli.run())
    assert validate.await_args.kwargs['config_path'] == path


def test_unified_runtime_has_no_single_assembly(shipment):
    from unittest.mock import Mock

    from elliottlib.cli.konflux_release_cli import initialize_release_runtime

    runtime = Mock(group=None)
    runtime.shipment_gitdata.load_yaml_file.return_value = shipment
    initialize_release_runtime(runtime, 'shipment/test.yaml')
    runtime.initialize.assert_called_once_with(no_group=True, build_system='konflux')
    assert runtime.product == 'mta'
    assert runtime.assembly is None


def test_malformed_unified_json_schema_is_rejected(shipment):
    from jsonschema import Draft202012Validator
    from jsonschema.exceptions import ValidationError as SchemaValidationError

    shipment['shipment'].pop('unified')
    with pytest.raises(SchemaValidationError):
        Draft202012Validator(ShipmentConfig.model_json_schema()).validate(shipment)


@pytest.mark.parametrize('change', ['no_components', 'two_components', 'no_nvrs', 'two_nvrs', 'tag', 'branch'])
def test_generated_schema_matches_unified_snapshot_constraints(shipment, change):
    from jsonschema import Draft202012Validator
    from jsonschema.exceptions import ValidationError as SchemaValidationError

    snapshot = shipment['shipment']['snapshot']
    if change == 'no_components':
        snapshot['spec']['components'] = []
    elif change == 'two_components':
        snapshot['spec']['components'] *= 2
    elif change == 'no_nvrs':
        snapshot['nvrs'] = []
    elif change == 'two_nvrs':
        snapshot['nvrs'] *= 2
    elif change == 'tag':
        snapshot['spec']['components'][0]['containerImage'] = 'quay.io/example/fbc:latest'
    else:
        snapshot['spec']['components'][0]['source']['git']['revision'] = 'main'
    with pytest.raises(SchemaValidationError):
        Draft202012Validator(ShipmentConfig.model_json_schema()).validate(shipment)
    with pytest.raises(ValidationError):
        ShipmentConfig.model_validate(shipment)


def test_schema_allows_null_unified_only_for_ordinary_shipments(shipment):
    from jsonschema import Draft202012Validator
    from jsonschema.exceptions import ValidationError as SchemaValidationError

    validator = Draft202012Validator(ShipmentConfig.model_json_schema())
    ordinary = deepcopy(shipment)
    ordinary['shipment']['metadata'].update(unified=False, group='mta-8.2', assembly='8.2.3')
    ordinary['shipment']['unified'] = None
    validator.validate(ordinary)
    ShipmentConfig.model_validate(ordinary)
    ordinary['shipment']['unified'] = shipment['shipment']['unified']
    with pytest.raises(SchemaValidationError):
        validator.validate(ordinary)
    shipment['shipment']['unified'] = None
    with pytest.raises(SchemaValidationError):
        validator.validate(shipment)


def test_production_freeze_detects_removed_file_missing_from_current_mr_diff(shipment):
    import json
    from types import SimpleNamespace
    from unittest.mock import Mock, patch

    from elliottlib.unified_shipment import validate_production_freeze

    project, client = Mock(), Mock()
    client._parse_mr_url.return_value = ('art/shipments', '1')
    client.get_project.return_value = project
    mr = Mock(sha='current', diff_refs={'base_sha': 'base'}, web_url='MR1')
    mr.changes.return_value = {'changes': [{'new_path': 'shipment/A.yaml'}]}
    client.get_mr_from_url.return_value = mr
    project.repository_compare.side_effect = lambda base, ref, straight: {
        'diffs': [{'new_path': 'shipment/A.yaml'}] + ([{'new_path': 'shipment/B.yaml'}] if ref == 'old' else [])
    }
    project.files.raw.return_value = json.dumps(shipment).encode()
    with patch(
        'elliottlib.unified_shipment.production_pipelines',
        return_value=[(SimpleNamespace(sha='old', ref='refs/merge-requests/1/head'), None)],
    ):
        with pytest.raises(RuntimeError, match='content changed after production'):
            validate_production_freeze(
                ShipmentConfig.model_validate(shipment).shipment,
                'shipment/A.yaml',
                client,
                'https://gitlab.example/art/shipments/-/merge_requests/1',
            )
    assert project.repository_compare.call_count == 2
    mr.changes.assert_not_called()


@pytest.mark.parametrize(
    'flags', [{}, {'collapsed': True}, {'too_large': True}, {'collapsed': True, 'too_large': True}]
)
def test_revision_shipment_files_reads_raw_contents_at_requested_commit(shipment, flags):
    import json
    from types import SimpleNamespace
    from unittest.mock import Mock

    from elliottlib.unified_shipment import revision_shipment_files

    project = Mock()
    mr = SimpleNamespace(diff_refs={'base_sha': 'base'}, web_url='MR1')
    path, revision = 'shipment/image.yaml', 'a' * 40
    project.repository_compare.return_value = {
        'diffs': [
            {'new_path': 'README.md', 'collapsed': True},
            {'new_path': 'shipment/deleted.yaml', 'deleted_file': True, 'too_large': True},
            {'new_path': 'shipment/notes.txt', 'collapsed': True},
            {'new_path': path, 'diff': '', **flags},
        ]
    }
    project.files.raw.return_value = json.dumps(shipment).encode()

    assert list(revision_shipment_files(project, mr, revision)) == [(path, shipment['shipment'])]
    project.repository_compare.assert_called_once_with('base', revision, straight=False)
    project.files.raw.assert_called_once_with(file_path=path, ref=revision)
    project.files.get.assert_not_called()


@pytest.mark.parametrize('flag', ['compare_timeout', 'overflow'])
def test_revision_shipment_files_rejects_incomplete_membership(flag):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from elliottlib.unified_shipment import revision_shipment_files

    project = Mock()
    mr = SimpleNamespace(diff_refs={'base_sha': 'base'}, web_url='MR1')
    project.repository_compare.return_value = {flag: True, 'diffs': [{'new_path': 'shipment/image.yaml'}]}

    with pytest.raises(RuntimeError, match='Cannot inspect complete historical shipment membership'):
        list(revision_shipment_files(project, mr, 'production-sha'))
    project.files.raw.assert_not_called()


def test_revision_shipment_files_fails_when_raw_file_cannot_be_read():
    from types import SimpleNamespace
    from unittest.mock import Mock

    from elliottlib.unified_shipment import revision_shipment_files
    from gitlab.exceptions import GitlabGetError

    project = Mock()
    mr = SimpleNamespace(diff_refs={'base_sha': 'base'}, web_url='MR1')
    project.repository_compare.return_value = {'diffs': [{'new_path': 'shipment/image.yaml', 'collapsed': True}]}
    project.files.raw.side_effect = GitlabGetError('File Not Found', 404)

    with pytest.raises(GitlabGetError):
        list(revision_shipment_files(project, mr, 'production-sha'))


@pytest.mark.parametrize('change', ['unchanged', 'bookkeeping', 'catalog', 'added', 'removed', 'renamed'])
def test_production_freeze_uses_merged_pipeline_target_parent(shipment, change):
    import json
    from types import SimpleNamespace
    from unittest.mock import Mock, patch

    from elliottlib.unified_shipment import validate_production_freeze

    path = 'shipment/A.yaml'
    current = {path: deepcopy(shipment), 'shipment/B.yaml': deepcopy(shipment)}
    historical = deepcopy(current)
    historical[path]['shipment']['environments']['prod']['result'] = {'pipeline': 'https://example/old-prod'}
    if change == 'bookkeeping':
        current[path]['shipment']['environments']['stage']['result'] = {'pipeline': 'https://example/new-stage'}
    elif change == 'catalog':
        current[path]['shipment']['snapshot']['spec']['components'][0]['containerImage'] = (
            'quay.io/example/fbc@sha256:' + 'd' * 64
        )
    elif change == 'added':
        current['shipment/C.yaml'] = deepcopy(shipment)
    elif change == 'removed':
        del current['shipment/B.yaml']
    elif change == 'renamed':
        current['shipment/C.yaml'] = current.pop('shipment/B.yaml')
    project, client = Mock(), Mock()
    client._parse_mr_url.return_value = ('art/shipments', '1')
    client.get_project.return_value = project
    client.get_mr_from_url.return_value = SimpleNamespace(sha='current', diff_refs={'base_sha': 'base'}, web_url='MR1')
    parent = SimpleNamespace(sha='merged', ref='refs/merge-requests/1/merge')
    project.commits.get.return_value = SimpleNamespace(parent_ids=['target', 'source'])
    files = {'current': current, 'merged': historical}

    def compare(base, revision, straight):
        paths = list(files[revision])
        # Comparing the merged commit with the old MR base also includes target-branch shipments.
        if revision == 'merged' and base == 'base':
            paths.append('shipment/unrelated.yaml')
        return {'diffs': [{'new_path': p} for p in paths]}

    project.repository_compare.side_effect = compare
    project.files.raw.side_effect = lambda file_path, ref: json.dumps(files[ref].get(file_path, shipment)).encode()
    with patch('elliottlib.unified_shipment.production_pipelines', return_value=[(parent, None)]):
        config = ShipmentConfig.model_validate(current[path]).shipment
        if change in ('unchanged', 'bookkeeping'):
            validate_production_freeze(config, path, client, 'https://gitlab.example/art/shipments/-/merge_requests/1')
        else:
            with pytest.raises(RuntimeError, match='content changed after production'):
                validate_production_freeze(
                    config, path, client, 'https://gitlab.example/art/shipments/-/merge_requests/1'
                )
    project.repository_compare.assert_any_call('target', 'merged', straight=False)
    project.files.raw.assert_any_call(file_path=path, ref='merged')


@pytest.mark.parametrize('parents', [[], ['source'], ['target', 'source', 'extra']])
def test_revision_shipment_files_rejects_invalid_merged_result_parents(parents):
    from types import SimpleNamespace
    from unittest.mock import Mock

    from elliottlib.unified_shipment import revision_shipment_files

    project = Mock()
    mr = SimpleNamespace(diff_refs={'base_sha': 'base'}, web_url='MR1')
    project.commits.get.return_value = SimpleNamespace(parent_ids=parents)
    with pytest.raises(RuntimeError, match='merged-result shipment membership.*expected two parents'):
        list(revision_shipment_files(project, mr, 'merged', pipeline_ref='refs/merge-requests/1/merge'))
    project.repository_compare.assert_not_called()
    project.files.raw.assert_not_called()
