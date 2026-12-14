import asyncio
import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from artcommonlib.constants import KONFLUX_DEFAULT_FBC_REPO, KONFLUX_DEFAULT_IMAGE_REPO
from artcommonlib.konflux.konflux_build_record import (
    KonfluxBuildRecord,
    KonfluxBundleBuildRecord,
    KonfluxFbcBuildRecord,
)
from artcommonlib.model import Model
from doozerlib.cli.fbc import FbcRebaseAndBuildCli
from elliottlib.cli.find_builds_cli import find_builds_konflux_all_types
from pyartcd.pipelines.prepare_release_lp import PrepareReleaseLPPipeline


@pytest.mark.parametrize("unified", [False, True], ids=["individual-fbc", "unified-fbc"])
@pytest.mark.parametrize("older_public_exists", [False, True], ids=["private-only", "public-and-private"])
@pytest.mark.parametrize("bundle_visibility", ["p2", "p3"], ids=["named-bundle", "private-stream-bundle"])
def test_named_assembly_reuses_embargo_bundle_consistently(tmp_path, unified, older_public_exists, bundle_visibility):
    """Discovery, preparation, and FBC selection agree for a public operator with a private operand."""
    group, assembly = "quay-3.18", "3.18.3"
    operator = KonfluxBuildRecord(name="quay-operator", nvr="quay-operator-container-3.18.2-1.p2")
    operand = KonfluxBuildRecord(name="quay-quay", nvr="quay-quay-container-3.18.2-2.p3", embargoed=True)
    bundle = KonfluxBundleBuildRecord(
        name="quay-operator-bundle",
        group=group,
        assembly="stream" if bundle_visibility == "p3" else assembly,
        nvr=f"quay-operator-bundle-3.18.2.1.{bundle_visibility}-2",
        operator_nvr=operator.nvr,
        operand_nvrs=[operator.nvr, operand.nvr],
        image_pullspec=f"{KONFLUX_DEFAULT_IMAGE_REPO}@sha256:private",
    )
    public = KonfluxBundleBuildRecord(
        name=bundle.name,
        group=group,
        assembly="stream",
        nvr="quay-operator-bundle-3.18.2.1.p2-1",
        operator_nvr=operator.nvr,
        operand_nvrs=[operator.nvr, operand.nvr.replace("p3", "p2")],
        image_pullspec=f"{KONFLUX_DEFAULT_IMAGE_REPO}@sha256:public",
    )
    catalog = KonfluxFbcBuildRecord(
        nvr=f"quay-operator-fbc-{assembly}-1.ocp4.22",
        image_pullspec=f"{KONFLUX_DEFAULT_FBC_REPO}@sha256:" + "a" * 64,
        bundle_nvrs=[bundle.nvr],
    )
    bundles = [bundle, public] if older_public_exists else [bundle]

    async def search(where, limit=None):
        matches = [b for b in bundles if all(str(getattr(b, key)) == str(value) for key, value in where.items())]
        for build in matches if limit is None else matches[:limit]:
            yield build

    async def records(nvrs, **kwargs):
        by_nvr = {b.nvr: b for b in [*bundles, catalog]}
        return [by_nvr[nvr] for nvr in nvrs]

    db = MagicMock(
        search_builds_by_fields=MagicMock(side_effect=search), get_build_records_by_nvrs=AsyncMock(side_effect=records)
    )
    members = [{"distgit_key": build.name, "metadata": {"is": {"nvr": build.nvr}}} for build in (operator, operand)]
    definition = {"assembly": {"type": "standard", "members": {"images": members}}}
    releases = Model({"releases": {assembly: definition}})
    runtime = MagicMock(dry_run=False, working_dir=tmp_path, config={}, group=group, assembly=assembly)
    runtime.konflux_db = db
    runtime.get_releases_config.return_value = releases
    metas = []
    for build in (operator, operand):
        meta = MagicMock(base_only=False, is_release=True, is_payload=False, is_olm_operator=build is operator)
        meta.distgit_key = build.name
        meta.get_latest_build = AsyncMock(return_value=build)
        meta.get_olm_bundle_short_name.return_value = bundle.name
        metas.append(meta)
    runtime.image_metas.return_value = metas
    runtime.image_map = {build.name: meta for build, meta in zip((operator, operand), metas)}

    async def run():
        discovered = await find_builds_konflux_all_types(runtime, include_shipped=True)
        assert discovered["olm_builds"] == [bundle.nvr]
        with patch("doozerlib.cli.fbc.KonfluxDb", return_value=db):
            fbc = FbcRebaseAndBuildCli(
                runtime=runtime,
                version=assembly,
                release="1",
                commit_message="test",
                fbc_repo="https://github.com/example/builds",
                operator_nvrs=(operator.nvr,),
                konflux_kubeconfig=None,
                konflux_context=None,
                konflux_namespace="test",
                image_repo=KONFLUX_DEFAULT_FBC_REPO,
                skip_checks=False,
                plr_template="test",
                dry_run=False,
                force=False,
                output="json",
                reset_to_prod=True,
            )

        async def build_fbc(operators):
            assert operators == [operator.nvr]
            selected = await fbc.get_bundle_build_for(operator)
            assert selected.nvr == bundle.nvr
            catalog.bundle_nvrs = [selected.nvr]
            return [catalog.nvr], [catalog.image_pullspec]

        pipeline = PrepareReleaseLPPipeline(runtime, group, assembly, unified_fbc=unified)
        pipeline._check_env_vars = MagicMock()
        pipeline._setup_working_dir = MagicMock()
        pipeline._load_product_from_group_config = AsyncMock(return_value="quay")
        pipeline._load_assembly = AsyncMock(return_value=definition)
        pipeline._trigger_fbc_build = AsyncMock(side_effect=build_fbc)
        pipeline._record_assembly_fbcs = AsyncMock()
        pipeline._generate_release_notes = MagicMock(return_value=None)
        pipeline._load_release_notes_template = MagicMock(return_value=None)
        pipeline._create_snapshot = AsyncMock(return_value=[MagicMock()])
        pipeline._create_shipment_config = MagicMock(return_value=MagicMock())
        pipeline._write_shipment_file = AsyncMock()
        with (
            patch(
                "pyartcd.pipelines.prepare_release_lp.exectools.cmd_assert", return_value=(json.dumps(discovered), "")
            ),
            patch(
                "pyartcd.pipelines.prepare_release_lp.exectools.cmd_gather_async", new_callable=AsyncMock
            ) as build_bundle,
            patch("pyartcd.pipelines.prepare_release_lp.KonfluxDb", return_value=db),
            patch("pyartcd.pipelines.prepare_release_lp.validate_fbc_related_images", new_callable=AsyncMock),
        ):
            await pipeline.run()

        build_bundle.assert_not_awaited()
        pins = [operator.nvr, operand.nvr]
        assert pipeline._create_snapshot.await_args_list[0].args[0] == pins + [bundle.nvr]
        if unified:
            pipeline._record_assembly_fbcs.assert_awaited_once_with([catalog.nvr], [catalog.image_pullspec], pins)
            assert pipeline._create_snapshot.await_count == 1
        else:
            assert pipeline._create_snapshot.await_args_list[1].args[0] == [catalog.nvr]

    asyncio.run(run())
