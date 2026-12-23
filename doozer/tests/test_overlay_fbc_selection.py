"""Overlay FBC selection must use eligible assembly and operand provenance."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from artcommonlib.assembly import AssemblyTypes
from artcommonlib.konflux.konflux_build_record import KonfluxBundleBuildRecord
from doozerlib.cli.fbc import FbcRebaseAndBuildCli
from doozerlib.overlay import OverlayPlan


def setup_selection(private=True):
    suffix = '1.p3.assembly.art27474.el9' if private else '1.p2.assembly.stream.el9'
    operator = SimpleNamespace(name='operator', nvr='operator-v4.14.0-' + suffix)
    operand = SimpleNamespace(nvr='operand-v4.14.0-' + suffix)
    metas = {
        'operator': SimpleNamespace(
            get_latest_konflux_build=AsyncMock(return_value=operator),
            get_olm_bundle_short_name=lambda: 'operator-bundle',
        ),
        'operand': SimpleNamespace(get_latest_konflux_build=AsyncMock(return_value=operand)),
    }
    cli = object.__new__(FbcRebaseAndBuildCli)
    cli.runtime = SimpleNamespace(
        assembly='art27474',
        assembly_type=AssemblyTypes.OVERLAY,
        group='openshift-4.14',
        overlay_plan=SimpleNamespace(chain=['art27474', 'art123'], basis='stream', prepare_images=AsyncMock()),
        image_map={'operator': metas['operator']},
    )
    plan = cli.runtime.overlay_plan
    plan.bundle_is_eligible = lambda bundle: OverlayPlan.bundle_is_eligible(plan, bundle)
    cli.bundle_nvrs = {}
    cli.private_fixes = True
    bundle = Mock(spec=KonfluxBundleBuildRecord)
    bundle.assembly = 'art27474' if private else 'stream'
    bundle.nvr = 'operator-bundle-v4.14.0-' + suffix
    bundle.operator_nvr, bundle.operand_nvrs = operator.nvr, [operand.nvr]
    return cli, operator, bundle, metas


def test_automatic_bundle_selection_ignores_an_unrelated_assembly():
    cli, operator, bundle, metas = setup_selection()
    foreign = Mock(spec=KonfluxBundleBuildRecord)
    foreign.assembly = 'art999'

    async def candidates(**kwargs):
        yield foreign
        yield bundle

    cli._db_for_bundles = SimpleNamespace(search_builds_by_fields=candidates)
    with patch(
        'doozerlib.backend.konflux_olm_bundler.KonfluxOlmBundleRebaser._build_component_to_meta_map', return_value=metas
    ):
        assert asyncio.run(cli.get_bundle_build_for(operator)) is bundle


def test_foreign_bundle_only_is_reported_as_missing():
    cli, operator, bundle, metas = setup_selection()
    bundle.assembly = 'art999'

    async def candidates(**kwargs):
        yield bundle

    cli._db_for_bundles = SimpleNamespace(search_builds_by_fields=candidates)
    with patch(
        'doozerlib.backend.konflux_olm_bundler.KonfluxOlmBundleRebaser._build_component_to_meta_map', return_value=metas
    ):
        assert asyncio.run(cli.get_bundle_build_for(operator, strict=False)) is None


def test_basis_bundle_is_reusable_only_when_its_inputs_are_still_selected():
    cli, operator, bundle, metas = setup_selection(private=False)
    with patch(
        'doozerlib.backend.konflux_olm_bundler.KonfluxOlmBundleRebaser._build_component_to_meta_map', return_value=metas
    ):
        assert asyncio.run(cli._overlay_bundle_matches(bundle, operator))
        prepared = cli.runtime.overlay_plan.prepare_images.await_args.args[0]
        assert list(prepared) == list(metas.values())
        metas['operand'].get_latest_konflux_build.return_value = SimpleNamespace(
            nvr='operand-v4.14.0-2.p3.assembly.art27474.el9'
        )
        assert not asyncio.run(cli._overlay_bundle_matches(bundle, operator))


@pytest.mark.parametrize('private', [False, True])
def test_named_basis_does_not_bypass_stream_bundle_visibility(private):
    cli, operator, bundle, metas = setup_selection(private=private)
    cli.runtime.overlay_plan.basis = '4.14.1'
    bundle.assembly = 'stream'
    with patch(
        'doozerlib.backend.konflux_olm_bundler.KonfluxOlmBundleRebaser._build_component_to_meta_map', return_value=metas
    ):
        assert asyncio.run(cli._overlay_bundle_matches(bundle, operator)) is (not private)


def test_overlay_fbc_rejects_skip_rebase_before_preparing_sources():
    cli = object.__new__(FbcRebaseAndBuildCli)
    cli._logger = Mock()
    cli.skip_rebase = True
    cli.runtime = SimpleNamespace(initialize=Mock(), assembly='art27474', assembly_type=AssemblyTypes.OVERLAY)
    with pytest.raises(ValueError, match='require rebasing the selected private bundle inputs'):
        asyncio.run(cli.run())
