"""Exercise LP release preparation with real orchestration and mocked external services."""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from pyartcd.fbc_build import FbcBuildResult
from pyartcd.pipelines.prepare_release_lp import PrepareReleaseLPPipeline


@pytest.mark.parametrize('policy', ['nvr', 'timestamp'])
def test_fixed_version_pins_reach_release_shipments(tmp_path, monkeypatch, policy):
    """A z-stream assembly ships exact .0 pins, selected bundles, and every target FBC."""
    operator = 'ose-cluster-logging-operator-container-6.5.0-202612051611.p2.gabc.assembly.stream.el9'
    operand = 'logging-loki-container-6.5.0-202612051610.p2.gdef.assembly.stream.el9'
    historical = operator.replace('6.5.0-', '6.5.6-').replace('20261205', '20261204')
    bundle = 'cluster-logging-metadata-container-6.5.0.202612051611.p2.gabc.assembly.stream.el9-1'
    assembly = {
        'assembly': {
            'type': 'standard',
            'members': {
                'images': [
                    {'distgit_key': 'cluster-logging-operator', 'metadata': {'is': {'nvr': operator}}},
                    {'distgit_key': 'logging-loki', 'metadata': {'is': {'nvr': operand}}},
                ]
            },
        }
    }
    targets = ['4.21', '4.22']
    results = [
        FbcBuildResult(
            target,
            (operator,),
            (f'cluster-logging-operator-fbc-6.5.0-202612051612.ocp{target}',),
            ('quay.io/test/fbc@sha256:' + str(index) * 64,),
            (),
        )
        for index, target in enumerate(targets, 1)
    ]
    runtime = Mock(dry_run=False, working_dir=tmp_path, config={})
    pipeline = PrepareReleaseLPPipeline(runtime, group='logging-6.5', assembly='6.5.7')
    for name in ('_check_env_vars', '_setup_working_dir'):
        monkeypatch.setattr(pipeline, name, Mock())
    monkeypatch.setattr(pipeline, '_load_release_notes_template', Mock(return_value=None))
    monkeypatch.setattr(pipeline, '_load_assembly', AsyncMock(return_value=assembly))
    monkeypatch.setattr(pipeline, '_load_ocp_target_versions', AsyncMock(return_value=targets))
    monkeypatch.setattr(
        pipeline,
        '_find_existing_bundles',
        AsyncMock(
            return_value={
                'metadata': [bundle],
                'olm_operator_nvrs': [historical],
                'olm_builds_not_found': [],
                'olm_builds_detail': {bundle: {'operator_nvr': operator, 'operand_nvrs': [operator, operand]}},
            }
        ),
    )
    monkeypatch.setattr(
        'pyartcd.pipelines.prepare_release_lp.load_group_config',
        AsyncMock(return_value={'version': 'auto', 'image_build_ordering': policy, 'product': 'openshift-logging'}),
    )
    build_fbc = AsyncMock(return_value=results)
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.build_fbc_catalogs', build_fbc)
    catalogs = [SimpleNamespace(nvr=result.nvrs[0], bundle_nvrs=[bundle]) for result in results]
    bundle_record = SimpleNamespace(nvr=bundle, operator_nvr=operator, operand_nvrs=[operator, operand])
    db = Mock(get_build_records_by_nvrs=AsyncMock(side_effect=[catalogs, [bundle_record]]))
    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.KonfluxDb', Mock(return_value=db))
    monkeypatch.setattr(
        'pyartcd.fbc_util.extract_fbc_labels',
        AsyncMock(return_value={'doozer_key': 'cluster-logging-operator'}),
    )

    async def extract_selected(fbc, product, **kwargs):
        # The assembly is 6.5.7; image and FBC NVRs are 6.5.0. Select recorded
        # bundle provenance rather than guessing a CSV version from either.
        assert kwargs['ignore_patch_version'] is True
        assert kwargs['assembly'] == '6.5.7'
        return [operator, operand, bundle]

    extract = AsyncMock(side_effect=extract_selected)
    monkeypatch.setattr('pyartcd.fbc_util.extract_nvrs_from_fbc', extract)
    snapshot_inputs = []

    def snapshot_command(cmd):
        builds_file = next(arg.split('=', 1)[1] for arg in cmd if arg.startswith('--builds-file='))
        snapshot_inputs.append(Path(builds_file).read_text().splitlines())
        return json.dumps({'spec': {'application': 'logging-6-5', 'components': []}}), ''

    monkeypatch.setattr('pyartcd.pipelines.prepare_release_lp.exectools.cmd_assert', Mock(side_effect=snapshot_command))
    write = AsyncMock()
    monkeypatch.setattr(pipeline, '_write_shipment_file', write)

    asyncio.run(pipeline.run())

    assert build_fbc.await_args.kwargs['operator_nvrs_by_target'] == {target: [operator] for target in targets}
    assert build_fbc.await_args.kwargs['assembly'] == '6.5.7'
    assert snapshot_inputs == [[operator, operand, bundle], *[[result.nvrs[0]] for result in results]]
    assert extract.await_count == 2
    image = write.await_args_list[0].args[1].shipment
    assert image.metadata.assembly == '6.5.7'
    assert set(image.snapshot.nvrs) == {operator, operand, bundle}
    assert historical not in image.snapshot.nvrs
    assert 'v{{ assembly }}' in image.data.mapping.defaults.tags
    assert [call.args[0] for call in write.await_args_list] == ['image', 'fbc01', 'fbc02']
