import asyncio
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import click
from click.testing import CliRunner
from pyartcd.pipelines.gen_assembly_lp import GenAssemblyLPPipeline, gen_assembly_lp
from pyartcd.runtime import Runtime


class TestGenAssemblyLPPipeline(unittest.TestCase):
    def _make_pipeline(self, **overrides):
        runtime = MagicMock()
        runtime.dry_run = overrides.pop('dry_run', True)
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {"build_config": {"ocp_build_data_repo_push_url": "https://github.com/test/ocp-build-data"}}

        kwargs = dict(
            runtime=runtime,
            group="acm-2.17",
            assembly="2.17.3",
            fbc_pullspecs=["quay.io/test/acm-fbc@sha256:abc"],
        )
        kwargs.update(overrides)
        pipeline = GenAssemblyLPPipeline(**kwargs)
        pipeline.product = "rhacm2"
        pipeline._component_to_distgit_key = {
            name: name
            for name in (
                'search-v2-api-container',
                'console-container',
                'extra-operand-container',
            )
        }
        return pipeline

    def test_init_requires_fbc_or_basis(self):
        """Constructor raises when neither fbc_pullspecs nor basis_assembly is provided."""
        runtime = MagicMock()
        runtime.dry_run = True
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {}

        with self.assertRaises(ValueError):
            GenAssemblyLPPipeline(
                runtime=runtime,
                group="acm-2.17",
                assembly="2.17.3",
                fbc_pullspecs=[],
                basis_assembly=None,
            )

    def test_init_accepts_fbc_only(self):
        pipeline = self._make_pipeline()
        self.assertEqual(pipeline.fbc_pullspecs, ["quay.io/test/acm-fbc@sha256:abc"])
        self.assertIsNone(pipeline.basis_assembly)

    def test_init_accepts_basis_only(self):
        pipeline = self._make_pipeline(fbc_pullspecs=[], basis_assembly="2.17.2")
        self.assertEqual(pipeline.basis_assembly, "2.17.2")
        self.assertEqual(pipeline.fbc_pullspecs, [])

    def test_categorize_nvrs(self):
        pipeline = self._make_pipeline()
        nvrs = [
            "search-v2-api-container-2.17.3-1",
            "console-container-2.17.3-1",
            "acm-operator-fbc-2.17.3-1",
            "ose-cluster-logging-operator-metadata-container-2.17.3-1",
            "kube-rbac-proxy-v4.20.0-1",
        ]
        result = pipeline._categorize_nvrs(nvrs)
        self.assertEqual(len(result["image"]), 2)
        self.assertEqual(len(result["bundle"]), 1)
        self.assertEqual(len(result["fbc"]), 1)
        self.assertEqual(len(result["external"]), 1)
        self.assertIn("search-v2-api-container-2.17.3-1", result["image"])
        self.assertIn("console-container-2.17.3-1", result["image"])
        self.assertIn("ose-cluster-logging-operator-metadata-container-2.17.3-1", result["bundle"])
        self.assertIn("acm-operator-fbc-2.17.3-1", result["fbc"])
        self.assertIn("kube-rbac-proxy-v4.20.0-1", result["external"])

    def test_nvrs_to_distgit_map(self):
        pipeline = self._make_pipeline()
        nvrs = ["search-v2-api-container-2.17.3-1", "console-container-2.17.3-1"]
        result = pipeline._nvrs_to_distgit_map(nvrs)
        self.assertEqual(result["search-v2-api-container"], "search-v2-api-container-2.17.3-1")
        self.assertEqual(result["console-container"], "console-container-2.17.3-1")

    def test_conflicting_builds_for_same_component_fail(self):
        pipeline = self._make_pipeline()
        with self.assertRaisesRegex(click.ClickException, 'Conflicting builds'):
            pipeline._nvrs_to_distgit_map(['console-container-1.0.0-1', 'console-container-2.0.0-1'])

    def test_apply_includes_swaps_existing(self):
        pipeline = self._make_pipeline(include=["search-v2-api-container=search-v2-api-container-2.17.3-2"])
        operand_map = {
            "search-v2-api-container": "search-v2-api-container-2.17.3-1",
            "console-container": "console-container-2.17.3-1",
        }
        result = pipeline._apply_includes(operand_map)
        self.assertEqual(result["search-v2-api-container"], "search-v2-api-container-2.17.3-2")
        self.assertEqual(result["console-container"], "console-container-2.17.3-1")

    def test_apply_includes_rejects_unknown_key(self):
        pipeline = self._make_pipeline(include=["nonexistent=some-nvr-1.0-1"])
        operand_map = {"search-v2-api-container": "search-v2-api-container-2.17.3-1"}
        with self.assertRaises(click.ClickException):
            pipeline._apply_includes(operand_map)

    def test_apply_includes_rejects_bad_format(self):
        pipeline = self._make_pipeline(include=["bad-format-no-equals"])
        operand_map = {"search-v2-api-container": "search-v2-api-container-2.17.3-1"}
        with self.assertRaises(click.ClickException):
            pipeline._apply_includes(operand_map)

    def test_apply_extra_image_nvrs_adds_new(self):
        pipeline = self._make_pipeline(extra_image_nvrs=["extra-operand-container-2.17.3-1"])
        operand_map = {"search-v2-api-container": "search-v2-api-container-2.17.3-1"}
        result = pipeline._apply_extra_image_nvrs(operand_map)
        self.assertIn("extra-operand-container", result)
        self.assertEqual(result["extra-operand-container"], "extra-operand-container-2.17.3-1")

    def test_extra_images_accept_other_versions_for_known_components(self):
        pipeline = self._make_pipeline(extra_image_nvrs=["extra-operand-container-3.1.0-1"])
        result = pipeline._apply_extra_image_nvrs({})
        self.assertEqual(result, {"extra-operand-container": "extra-operand-container-3.1.0-1"})

    def test_categorization_uses_component_identity(self):
        pipeline = self._make_pipeline()
        result = pipeline._categorize_nvrs(["console-container-1.0.0-1", "external-container-2.17.3-1"])
        self.assertEqual(result['image'], ["console-container-1.0.0-1"])
        self.assertEqual(result['external'], ["external-container-2.17.3-1"])

    def test_generate_assembly_definition_fresh(self):
        pipeline = self._make_pipeline()
        operand_map = {
            "search-v2-api-container": "search-v2-api-container-2.17.3-1",
            "console-container": "console-container-2.17.3-1",
        }

        result = pipeline._generate_assembly_definition(operand_map)

        assembly = result['releases']['2.17.3']['assembly']
        self.assertEqual(assembly['type'], 'standard')
        self.assertIn('fbc_pullspecs', assembly['basis'])
        self.assertEqual(len(assembly['members']['images']), 2)
        self.assertTrue(all(member.get('why') for member in assembly['members']['images']))

        nvrs = {e['distgit_key']: e['metadata']['is']['nvr'] for e in assembly['members']['images']}
        self.assertEqual(nvrs['console-container'], 'console-container-2.17.3-1')
        self.assertEqual(nvrs['search-v2-api-container'], 'search-v2-api-container-2.17.3-1')

    def test_generate_assembly_definition_with_fbc_pullspecs_map_single_operator(self):
        """Single operator per version: basis.fbc_pullspecs values should be strings."""
        pipeline = self._make_pipeline(
            fbc_pullspecs=[
                "quay.io/test/fbc@sha256:abc",
                "quay.io/test/fbc@sha256:def",
            ]
        )
        operand_map = {
            "search-v2-api-container": "search-v2-api-container-2.17.3-1",
        }
        fbc_pullspecs_map = {
            "4.18": ["quay.io/test/fbc@sha256:abc"],
            "4.19": ["quay.io/test/fbc@sha256:def"],
        }

        result = pipeline._generate_assembly_definition(operand_map, fbc_pullspecs_map=fbc_pullspecs_map)

        assembly = result['releases']['2.17.3']['assembly']
        self.assertIsInstance(assembly['basis']['fbc_pullspecs'], dict)
        self.assertEqual(assembly['basis']['fbc_pullspecs']['4.18'], "quay.io/test/fbc@sha256:abc")
        self.assertEqual(assembly['basis']['fbc_pullspecs']['4.19'], "quay.io/test/fbc@sha256:def")

    def test_generate_assembly_definition_with_fbc_pullspecs_map_multi_operator(self):
        """Multiple operators per version: basis.fbc_pullspecs values should be lists."""
        pipeline = self._make_pipeline(
            fbc_pullspecs=[
                "quay.io/test/op-a@sha256:418",
                "quay.io/test/op-b@sha256:418",
                "quay.io/test/op-a@sha256:419",
                "quay.io/test/op-b@sha256:419",
            ]
        )
        operand_map = {"some-container": "some-container-2.17.3-1"}
        fbc_pullspecs_map = {
            "4.18": ["quay.io/test/op-a@sha256:418", "quay.io/test/op-b@sha256:418"],
            "4.19": ["quay.io/test/op-a@sha256:419", "quay.io/test/op-b@sha256:419"],
        }

        result = pipeline._generate_assembly_definition(operand_map, fbc_pullspecs_map=fbc_pullspecs_map)

        assembly = result['releases']['2.17.3']['assembly']
        self.assertIsInstance(assembly['basis']['fbc_pullspecs']['4.18'], list)
        self.assertEqual(len(assembly['basis']['fbc_pullspecs']['4.18']), 2)

    def test_generate_assembly_definition_without_fbc_pullspecs_map_falls_back_to_list(self):
        """When no fbc_pullspecs_map (or empty), basis.fbc_pullspecs should be a flat list."""
        pipeline = self._make_pipeline()
        operand_map = {
            "search-v2-api-container": "search-v2-api-container-2.17.3-1",
        }

        result = pipeline._generate_assembly_definition(operand_map, fbc_pullspecs_map=None)

        assembly = result['releases']['2.17.3']['assembly']
        self.assertIsInstance(assembly['basis']['fbc_pullspecs'], list)

    def test_generate_assembly_definition_inherited_with_diff(self):
        """Inherited assembly should only include changed entries with '!' merge operator."""
        pipeline = self._make_pipeline(
            fbc_pullspecs=[],
            basis_assembly="2.17.2",
        )
        operand_map = {
            "search-v2-api-container": "search-v2-api-container-2.17.3-2",
            "console-container": "console-container-2.17.3-1",
        }
        parent_operand_map = {
            "search-v2-api-container": "search-v2-api-container-2.17.2-1",
            "console-container": "console-container-2.17.3-1",
        }

        result = pipeline._generate_assembly_definition(operand_map, parent_operand_map)

        assembly = result['releases']['2.17.3']['assembly']
        self.assertEqual(assembly['basis']['assembly'], '2.17.2')
        self.assertEqual(len(assembly['members']['images']), 1)

        changed_entry = assembly['members']['images'][0]
        self.assertTrue(changed_entry.get('why'))
        self.assertEqual(changed_entry['distgit_key'], 'search-v2-api-container')
        self.assertEqual(changed_entry['metadata']['is']['nvr!'], 'search-v2-api-container-2.17.3-2')

    def test_generate_assembly_definition_inherited_no_diff(self):
        """Inherited assembly with no changes should have empty members.images."""
        pipeline = self._make_pipeline(
            fbc_pullspecs=[],
            basis_assembly="2.17.2",
        )
        operand_map = {
            "search-v2-api-container": "search-v2-api-container-2.17.3-1",
        }
        parent_operand_map = {
            "search-v2-api-container": "search-v2-api-container-2.17.3-1",
        }

        result = pipeline._generate_assembly_definition(operand_map, parent_operand_map)

        assembly = result['releases']['2.17.3']['assembly']
        self.assertEqual(assembly['basis']['assembly'], '2.17.2')
        self.assertEqual(assembly['members']['images'], [])


class TestGenAssemblyLPMultiFBC(unittest.TestCase):
    """Tests for multi-FBC (multi-OCP-version) validation in gen-assembly-lp."""

    def _make_pipeline(self, **overrides):
        runtime = MagicMock()
        runtime.dry_run = True
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {"build_config": {"ocp_build_data_repo_push_url": "https://github.com/test/ocp-build-data"}}

        kwargs = dict(
            runtime=runtime,
            group="logging-6.4",
            assembly="6.4.1",
            fbc_pullspecs=[
                "quay.io/test/fbc@sha256:ocp418",
                "quay.io/test/fbc@sha256:ocp419",
            ],
        )
        kwargs.update(overrides)
        pipeline = GenAssemblyLPPipeline(**kwargs)
        pipeline.product = "openshift-logging"
        pipeline._component_to_distgit_key = {
            name: name
            for name in (
                'cluster-logging-operator',
                'log-file-metric-exporter',
            )
        }
        return pipeline

    @patch('pyartcd.pipelines.gen_assembly_lp.validate_fbc_related_images', new_callable=AsyncMock)
    def test_extract_nvrs_calls_validation_for_multiple_pullspecs(self, mock_validate):
        """When multiple FBC pullspecs are provided, validation should be called."""
        mock_validate.return_value = [
            "cluster-logging-operator-6.4.1-1",
            "log-file-metric-exporter-6.4.1-1",
        ]
        pipeline = self._make_pipeline()

        result = asyncio.run(pipeline._extract_nvrs_from_fbc())

        mock_validate.assert_called_once_with(
            ["quay.io/test/fbc@sha256:ocp418", "quay.io/test/fbc@sha256:ocp419"],
            "openshift-logging",
            assembly="6.4.1",
            use_source_bundle=True,
            image_components=set(pipeline._component_to_distgit_key),
            image_overrides={},
        )
        self.assertIn("cluster-logging-operator", result)

    @patch('pyartcd.pipelines.gen_assembly_lp.validate_fbc_related_images', new_callable=AsyncMock)
    def test_extract_nvrs_uses_shared_source_resolution_for_single_pullspec(self, mock_validate):
        """Single-FBC inputs use the actual source bundle and final overrides too."""
        mock_validate.return_value = [
            "cluster-logging-operator-6.4.1-1",
            "log-file-metric-exporter-6.4.1-1",
        ]
        pipeline = self._make_pipeline(
            fbc_pullspecs=["quay.io/test/fbc@sha256:single"],
        )

        result = asyncio.run(pipeline._extract_nvrs_from_fbc())

        mock_validate.assert_called_once_with(
            ["quay.io/test/fbc@sha256:single"],
            "openshift-logging",
            assembly="6.4.1",
            use_source_bundle=True,
            image_components=set(pipeline._component_to_distgit_key),
            image_overrides={},
        )
        self.assertIn("cluster-logging-operator", result)
        self.assertIn("log-file-metric-exporter", result)

    @patch('pyartcd.pipelines.gen_assembly_lp.extract_fbc_labels', new_callable=AsyncMock)
    def test_build_fbc_pullspecs_map(self, mock_labels):
        """Should map pullspecs to OCP versions from NVR labels."""
        mock_labels.side_effect = [
            {'nvr': 'logging-fbc-6.4.1-1234.ocp4.18', 'doozer_key': 'cluster-logging-operator'},
            {'nvr': 'logging-fbc-6.4.1-1234.ocp4.19', 'doozer_key': 'cluster-logging-operator'},
        ]
        pipeline = self._make_pipeline()

        result = asyncio.run(pipeline._build_fbc_pullspecs_map())

        self.assertEqual(
            result,
            {
                "4.18": ["quay.io/test/fbc@sha256:ocp418"],
                "4.19": ["quay.io/test/fbc@sha256:ocp419"],
            },
        )

    @patch('pyartcd.pipelines.gen_assembly_lp.extract_fbc_labels', new_callable=AsyncMock)
    def test_build_fbc_pullspecs_map_falls_back_on_missing_version(self, mock_labels):
        """Should return empty dict if OCP version cannot be determined."""
        mock_labels.return_value = {'nvr': 'some-fbc-6.4.1-1234', 'doozer_key': 'some-operator'}
        pipeline = self._make_pipeline()

        result = asyncio.run(pipeline._build_fbc_pullspecs_map())

        self.assertEqual(result, {})


class TestGenAssemblyLPRun(unittest.TestCase):
    """Integration-level tests for the run() method with mocked externals."""

    def _make_pipeline(self, **overrides):
        runtime = MagicMock()
        runtime.dry_run = True
        runtime.working_dir = MagicMock()
        runtime.working_dir.absolute.return_value = MagicMock()
        runtime.config = {"build_config": {"ocp_build_data_repo_push_url": "https://github.com/test/ocp-build-data"}}

        kwargs = dict(
            runtime=runtime,
            group="acm-2.17",
            assembly="2.17.3",
            fbc_pullspecs=["quay.io/test/acm-fbc@sha256:abc"],
        )
        kwargs.update(overrides)
        pipeline = GenAssemblyLPPipeline(**kwargs)
        pipeline._load_component_to_distgit_key = AsyncMock(
            return_value={
                'search-v2-api-container': 'search-v2-api-container',
                'console-container': 'console-container',
            }
        )
        return pipeline

    @patch.object(GenAssemblyLPPipeline, '_create_or_update_pull_request', new_callable=AsyncMock)
    @patch.object(GenAssemblyLPPipeline, '_build_fbc_pullspecs_map', new_callable=AsyncMock)
    @patch.object(GenAssemblyLPPipeline, '_extract_nvrs_from_fbc', new_callable=AsyncMock)
    @patch.object(GenAssemblyLPPipeline, '_load_product_from_group_config', new_callable=AsyncMock)
    def test_run_fresh_assembly(self, mock_load_product, mock_extract, mock_fbc_map, mock_pr):
        mock_load_product.return_value = "rhacm2"
        mock_extract.return_value = {
            "search-v2-api-container": "search-v2-api-container-2.17.3-1",
            "console-container": "console-container-2.17.3-1",
        }
        mock_fbc_map.return_value = {}
        mock_pr.return_value = None

        pipeline = self._make_pipeline()
        result = asyncio.run(pipeline.run())

        mock_extract.assert_called_once()
        mock_fbc_map.assert_called_once()
        mock_pr.assert_called_once()
        self.assertIn('releases', result)
        self.assertIn('2.17.3', result['releases'])

    @patch.object(GenAssemblyLPPipeline, '_create_or_update_pull_request', new_callable=AsyncMock)
    @patch.object(GenAssemblyLPPipeline, '_resolve_parent_operands', new_callable=AsyncMock)
    @patch.object(GenAssemblyLPPipeline, '_load_product_from_group_config', new_callable=AsyncMock)
    def test_run_inherited_assembly(self, mock_load_product, mock_resolve, mock_pr):
        mock_load_product.return_value = "rhacm2"
        mock_resolve.return_value = {
            "search-v2-api-container": "search-v2-api-container-2.17.2-1",
            "console-container": "console-container-2.17.2-1",
        }
        mock_pr.return_value = None

        pipeline = self._make_pipeline(
            fbc_pullspecs=[],
            basis_assembly="2.17.2",
            include=["search-v2-api-container=search-v2-api-container-2.17.3-1"],
        )
        result = asyncio.run(pipeline.run())

        mock_resolve.assert_called_once()
        mock_pr.assert_called_once()

        assembly = result['releases']['2.17.3']['assembly']
        self.assertEqual(assembly['basis']['assembly'], '2.17.2')
        self.assertEqual(len(assembly['members']['images']), 1)
        self.assertEqual(
            assembly['members']['images'][0]['metadata']['is']['nvr!'],
            'search-v2-api-container-2.17.3-1',
        )


class TestGenAssemblyLPStream(unittest.IsolatedAsyncioTestCase):
    configs = """images:
  console:
    for_release: true
  search:
    for_release: true
    distgit:
      component: search-v2-container
  internal:
    for_release: false
  unspecified: {}
  base:
    for_release: true
    base_only: true
  disabled:
    for_release: true
    mode: disabled
  wip:
    for_release: true
    mode: wip
  operator-fbc:
    for_release: true
    distgit:
      component: operator-fbc
  operator-metadata:
    for_release: true
    distgit:
      component: operator-metadata-container
"""
    console = 'console-container-2.17.3-202612160100.p2.assembly.stream.el9'
    search = 'search-v2-container-2.17.3-202612160200.p2.assembly.stream.el9'

    def make_pipeline(self, **kwargs):
        runtime = MagicMock(spec=Runtime, dry_run=True, config={})
        runtime.working_dir = Path('/tmp/gen-assembly-stream-tests')
        pipeline = GenAssemblyLPPipeline(runtime, 'acm-2.17', '2.17.3', mode='stream', **kwargs)
        pipeline._load_product_from_group_config = AsyncMock(return_value='rhacm2')
        pipeline._extract_nvrs_from_fbc = AsyncMock()
        pipeline._create_or_update_pull_request = AsyncMock()
        return pipeline

    async def test_stream_sweep_filters_metadata_and_pflags(self):
        for include_embargoed in (False, True):
            with self.subTest(include_embargoed=include_embargoed):
                pipeline = self.make_pipeline(include_embargoed=include_embargoed)
                search = self.search.replace('.p2.', '.p3.') if include_embargoed else self.search
                with (
                    patch('pyartcd.pipelines.gen_assembly_lp.exectools.cmd_gather_async') as cmd,
                    patch('pyartcd.pipelines.gen_assembly_lp.KonfluxDb') as db,
                ):
                    cmd.return_value = (0, self.configs, '')
                    db.return_value.get_latest_builds = AsyncMock(
                        return_value=[SimpleNamespace(nvr=nvr) for nvr in (self.console, search)]
                    )
                    result = await pipeline.run()

                db.return_value.get_latest_builds.assert_awaited_once_with(
                    names=['console', 'search'],
                    group='acm-2.17',
                    assembly='stream',
                    outcome='success',
                    artifact_type='image',
                    engine='konflux',
                    embargoed=None if include_embargoed else False,
                    extra_patterns={'release': r'\.p[23]\.' if include_embargoed else r'\.p2\.'},
                    exclude_large_columns=True,
                )
                assembly = result['releases']['2.17.3']['assembly']
                self.assertEqual(assembly['basis'], {})
                self.assertEqual(
                    assembly['members']['images'],
                    [
                        {
                            'distgit_key': 'console',
                            'why': 'Pin this image build for the assembly',
                            'metadata': {'is': {'nvr': self.console}},
                        },
                        {
                            'distgit_key': 'search',
                            'why': 'Pin this image build for the assembly',
                            'metadata': {'is': {'nvr': search}},
                        },
                    ],
                )
                pipeline._extract_nvrs_from_fbc.assert_not_awaited()
                pipeline._create_or_update_pull_request.assert_awaited_once_with(result)

    async def test_stream_with_parent_and_explicit_overrides(self):
        override = self.search.replace('202612160200', '202612160300')
        pipeline = self.make_pipeline(basis_assembly='2.17.2', include=[f'search={override}'])
        pipeline._resolve_parent_operands = AsyncMock(return_value={'console': self.console, 'search': self.search})
        with (
            patch('pyartcd.pipelines.gen_assembly_lp.exectools.cmd_gather_async') as cmd,
            patch('pyartcd.pipelines.gen_assembly_lp.KonfluxDb') as db,
        ):
            cmd.return_value = (0, self.configs, '')
            db.return_value.get_latest_builds = AsyncMock(
                return_value=[SimpleNamespace(nvr=nvr) for nvr in (self.console, self.search)]
            )
            result = await pipeline.run()
        assembly = result['releases']['2.17.3']['assembly']
        self.assertEqual(assembly['basis'], {'assembly': '2.17.2'})
        self.assertEqual(
            assembly['members']['images'],
            [
                {
                    'distgit_key': 'search',
                    'why': 'Pin this image build for the assembly',
                    'metadata': {'is': {'nvr!': override}},
                }
            ],
        )

    async def test_missing_stream_build_prevents_pr(self):
        pipeline = self.make_pipeline()
        with (
            patch('pyartcd.pipelines.gen_assembly_lp.exectools.cmd_gather_async') as cmd,
            patch('pyartcd.pipelines.gen_assembly_lp.KonfluxDb') as db,
        ):
            cmd.return_value = (0, self.configs, '')
            db.return_value.get_latest_builds = AsyncMock(return_value=[SimpleNamespace(nvr=self.console), None])
            with self.assertRaisesRegex(click.ClickException, 'No successful p2 stream build.*search'):
                await pipeline.run()
        pipeline._create_or_update_pull_request.assert_not_awaited()

    async def test_no_release_images_prevents_query_and_pr(self):
        pipeline = self.make_pipeline()
        with (
            patch('pyartcd.pipelines.gen_assembly_lp.exectools.cmd_gather_async') as cmd,
            patch('pyartcd.pipelines.gen_assembly_lp.KonfluxDb') as db,
        ):
            cmd.return_value = (0, 'images: {internal: {for_release: false}}', '')
            with self.assertRaisesRegex(click.ClickException, 'No enabled images with for_release: true'):
                await pipeline.run()
        db.assert_not_called()
        pipeline._create_or_update_pull_request.assert_not_awaited()

    async def test_constructor_rejects_incompatible_sources(self):
        for kwargs, error in (
            ({'fbc_pullspecs': ['quay.io/fbc']}, '--fbc-pullspecs cannot be used'),
            ({'mode': 'fbc', 'include_embargoed': True}, '--include-embargoed requires'),
        ):
            runtime = MagicMock()
            with self.subTest(kwargs=kwargs), self.assertRaisesRegex(ValueError, error):
                GenAssemblyLPPipeline(runtime, 'acm-2.17', '2.17.3', **({'mode': 'stream'} | kwargs))


class TestGenAssemblyLPCLI(unittest.TestCase):
    def setUp(self):
        self.loop = asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.addCleanup(self.loop.close)
        self.runtime = MagicMock(spec=Runtime)

    def test_stream_options_are_forwarded(self):
        with patch('pyartcd.pipelines.gen_assembly_lp.GenAssemblyLPPipeline') as pipeline:
            pipeline.return_value.run = AsyncMock()
            result = CliRunner().invoke(
                gen_assembly_lp,
                ['-g', 'acm-2.17', '--assembly', '2.17.3', '--mode', 'stream', '--include-embargoed'],
                obj=self.runtime,
            )
        self.assertEqual(result.exit_code, 0, result.output)
        self.assertEqual(pipeline.call_args.kwargs['mode'], 'stream')
        self.assertTrue(pipeline.call_args.kwargs['include_embargoed'])
        pipeline.return_value.run.assert_awaited_once()

    def test_invalid_source_options_fail_before_pipeline(self):
        for args, error in (
            ([], 'Provide --fbc-pullspecs, --basis-assembly, or --mode stream'),
            (['--include-embargoed'], '--include-embargoed requires --mode stream'),
            (['--mode', 'stream', '--fbc-pullspecs', 'quay.io/fbc'], '--fbc-pullspecs cannot be used'),
        ):
            with self.subTest(args=args), patch('pyartcd.pipelines.gen_assembly_lp.GenAssemblyLPPipeline') as pipeline:
                result = CliRunner().invoke(
                    gen_assembly_lp, ['-g', 'acm-2.17', '--assembly', '2.17.3', *args], obj=self.runtime
                )
                self.assertNotEqual(result.exit_code, 0)
                self.assertIn(error, result.output)
                pipeline.assert_not_called()


class TestCanonicalAssemblyKeys(unittest.IsolatedAsyncioTestCase):
    pin = 'quay-quay-container-3.18.2-202610201426.p3.g16cba93.assembly.stream.el9'

    def setUp(self):
        from pathlib import Path

        runtime = MagicMock(dry_run=True, config={})
        runtime.working_dir = Path('/tmp/gen-assembly-canonical-key-tests')
        self.pipeline = GenAssemblyLPPipeline(runtime, 'quay-3.18', '3.18.3', fbc_pullspecs=['quay.io/fbc'])

    async def test_doozer_metadata_resolves_defaults_and_component_overrides(self):
        configs = """images:
  quay-quay:
    distgit:
      component: quay-quay-container
  unusual-name:
    distgit:
      component: alternate-component
  default-name: {}
"""
        with patch('pyartcd.pipelines.gen_assembly_lp.exectools.cmd_gather_async', new_callable=AsyncMock) as cmd:
            cmd.return_value = (0, configs, '')
            mapping = await self.pipeline._load_component_to_distgit_key()
        self.assertEqual(
            mapping,
            {
                'quay-quay-container': 'quay-quay',
                'alternate-component': 'unusual-name',
                'default-name-container': 'default-name',
            },
        )
        self.assertIn('--data-path=https://github.com/openshift-eng/ocp-build-data', cmd.await_args.args[0])
        self.assertIn(f'--working-dir={self.pipeline._working_dir / "doozer-working"}', cmd.await_args.args[0])

    async def test_generation_skips_non_release_fbc_images_and_explicit_overrides(self):
        pipeline = self.pipeline
        base = 'base-rhel9-container-3.18.0-1'
        helper = 'custom-helper-component-3.18.0-1'
        configs = {
            'images': {
                'base-rhel9': {'for_release': False},
                'helper': {'for_release': False, 'distgit': {'component': 'custom-helper-component'}},
                'quay-quay': {'for_release': True},
                'default-name': {},
            }
        }
        pipeline._load_product_from_group_config = AsyncMock(return_value='quay')
        pipeline._extract_nvrs_from_fbc = AsyncMock(
            return_value={'base-rhel9': base, 'quay-quay': self.pin, 'default-name': 'default-name-container-3.18.0-1'}
        )
        pipeline._build_fbc_pullspecs_map = AsyncMock(return_value={})
        pipeline._create_or_update_pull_request = AsyncMock()
        pipeline.include = [f'base-rhel9={base}']
        pipeline.extra_image_nvrs = [helper]
        with patch('pyartcd.pipelines.gen_assembly_lp.exectools.cmd_gather_async', new_callable=AsyncMock) as cmd:
            cmd.return_value = (0, json.dumps(configs), '')
            result = await pipeline.run()
        images = result['releases']['3.18.3']['assembly']['members']['images']
        self.assertEqual({image['distgit_key'] for image in images}, {'quay-quay', 'default-name'})

    async def test_fbc_consistency_checks_skip_non_release_components(self):
        pipeline = self.pipeline
        pipeline._component_to_distgit_key = {'quay-quay-container': 'quay-quay', 'base-rhel9-container': 'base-rhel9'}
        pipeline._non_release_image_keys = {'base-rhel9'}
        with patch(
            'pyartcd.pipelines.gen_assembly_lp.validate_fbc_related_images',
            new_callable=AsyncMock,
            return_value=[self.pin],
        ) as validate:
            self.assertEqual(await pipeline._extract_nvrs_from_fbc(), {'quay-quay': self.pin})
        self.assertEqual(validate.await_args.kwargs['image_components'], {'quay-quay-container'})

    async def test_fbc_extraction_ignores_conflicting_non_release_builds(self):
        pipeline = self.pipeline
        pipeline.product = 'quay'
        pipeline.fbc_pullspecs = ['quay.io/test/ocp416', 'quay.io/test/ocp418']
        labels = [
            {'doozer_key': 'quay-operator', 'nvr': 'quay-operator-fbc-3.18.2-1.ocp4.16'},
            {'doozer_key': 'quay-operator', 'nvr': 'quay-operator-fbc-3.18.2-1.ocp4.18'},
        ]
        for component in ('base-rhel9-container', 'custom-base-component'):
            with self.subTest(component=component):
                pipeline._component_to_distgit_key = {'quay-quay-container': 'quay-quay', component: 'base-rhel9'}
                pipeline._non_release_image_keys = {'base-rhel9'}
                with (
                    patch('pyartcd.fbc_util.extract_fbc_labels', new_callable=AsyncMock, side_effect=labels),
                    patch(
                        'pyartcd.fbc_util._get_source_bundle_versions',
                        new_callable=AsyncMock,
                        return_value={label['nvr']: '3.18.2' for label in labels},
                    ),
                    patch(
                        'pyartcd.fbc_util.extract_nvrs_from_fbc',
                        new_callable=AsyncMock,
                        side_effect=[
                            [self.pin, f'{component}-3.18.0-1'],
                            [self.pin, f'{component}-3.18.0-2'],
                        ],
                    ),
                ):
                    self.assertEqual(await pipeline._extract_nvrs_from_fbc(), {'quay-quay': self.pin})

    async def test_generation_emits_canonical_key_and_keeps_exact_private_pin(self):
        pipeline = self.pipeline
        pipeline._load_product_from_group_config = AsyncMock(return_value='quay')
        pipeline._load_component_to_distgit_key = AsyncMock(return_value={'quay-quay-container': 'quay-quay'})
        pipeline._build_fbc_pullspecs_map = AsyncMock(return_value={})
        pipeline._create_or_update_pull_request = AsyncMock()
        pipeline.include = [f'quay-quay={self.pin}']
        with patch(
            'pyartcd.pipelines.gen_assembly_lp.validate_fbc_related_images',
            new_callable=AsyncMock,
            return_value=[self.pin],
        ):
            result = await pipeline.run()
        self.assertEqual(
            result['releases']['3.18.3']['assembly']['members']['images'],
            [
                {
                    'distgit_key': 'quay-quay',
                    'why': 'Pin this image build for the assembly',
                    'metadata': {'is': {'nvr': self.pin}},
                },
            ],
        )

    async def test_generation_from_older_digest_catalog_applies_operator_and_private_overrides(self):
        runtime = MagicMock(dry_run=True, config={})
        runtime.working_dir = Path('/tmp/gen-assembly-source-version-tests')
        operator = 'quay-operator-container-3.17.7-202610202329.p2.g015d069.assembly.stream.el9'
        quay = 'quay-quay-container-3.16.7-202610201501.p3.gcfeea14.assembly.stream.el9'
        mapping = {
            f'{key}-container': key
            for key in ('quay-operator', 'quay-quay', 'quay-clair', 'quay-builder', 'quay-builder-qemu')
        }
        catalog = '\n'.join(
            json.dumps(
                {
                    'schema': 'olm.bundle',
                    'name': f'quay-operator.v{version}',
                    'relatedImages': [
                        {'name': key, 'image': f'quay.io/test/{key}@sha256:{digest}'} for key in mapping.values()
                    ],
                }
            )
            for version, digest in [('3.16.7', 'source'), ('3.18.2', 'historical')]
        )

        async def mock_oras(cmd, cwd):
            if cmd[:2] == ['oras', 'discover']:
                return (
                    0,
                    json.dumps(
                        {
                            'referrers': [
                                {
                                    'digest': 'sha256:catalog',
                                    'artifactType': 'application/vnd.konflux-ci.attached-artifact',
                                    'annotations': {'attachedMediaType': 'rendered-catalog'},
                                }
                            ]
                        }
                    ),
                    '',
                )
            self.assertEqual(cmd[:2], ['oras', 'pull'])
            (Path(cwd) / 'catalog.json').write_text(catalog)
            return 0, '', ''

        async def mock_image_info(pullspec, *args, **kwargs):
            self.assertTrue(pullspec.endswith('@sha256:source'))
            key = pullspec.split('/')[-1].split('@')[0]
            return json.dumps(
                {
                    'config': {
                        'config': {
                            'Labels': {'com.redhat.component': f'{key}-container', 'version': '3.16.7', 'release': '1'}
                        }
                    }
                }
            )

        # Exercise both single- and multi-FBC paths through the real shared extractors.
        for count in (1, 11):
            with self.subTest(count=count):
                pipeline = GenAssemblyLPPipeline(
                    runtime,
                    'quay-3.17',
                    '3.17.7',
                    fbc_pullspecs=[f'quay.io/test/fbc@sha256:{i}' for i in range(count)],
                    include=[f'quay-operator={operator}', f'quay-quay={quay}'],
                )
                pipeline._load_product_from_group_config = AsyncMock(return_value='quay')
                pipeline._load_component_to_distgit_key = AsyncMock(return_value=mapping)
                pipeline._build_fbc_pullspecs_map = AsyncMock(return_value={})
                pipeline._create_or_update_pull_request = AsyncMock()
                with (
                    patch('pyartcd.fbc_util.extract_fbc_labels', new_callable=AsyncMock) as labels,
                    patch('pyartcd.fbc_util.KonfluxDb') as db,
                    patch('artcommonlib.util.cmd_gather_async', side_effect=mock_oras),
                    patch('elliottlib.util.oc_image_info__cached_async', side_effect=mock_image_info),
                ):
                    labels.return_value = {
                        'nvr': 'quay-operator-fbc-99.0.0-20261020173447.ocp4.18',
                        'doozer_key': 'quay-operator',
                    }
                    db.return_value.get_build_records_by_nvrs = AsyncMock(
                        side_effect=[
                            [SimpleNamespace(nvr=labels.return_value['nvr'], bundle_nvrs=['bundle-42.0.0-1'])],
                            [SimpleNamespace(nvr='bundle-42.0.0-1', bundle_csv_name='quay-operator.3.16.7')],
                        ]
                    )
                    result = await pipeline.run()
                members = result['releases']['3.17.7']['assembly']['members']['images']
                self.assertEqual(
                    {member['distgit_key']: member['metadata']['is']['nvr'] for member in members},
                    {
                        'quay-operator': operator,
                        'quay-quay': quay,
                        **{
                            key: f'{key}-container-3.16.7-1'
                            for key in ('quay-clair', 'quay-builder', 'quay-builder-qemu')
                        },
                    },
                )

    async def test_unknown_and_ambiguous_components_fail(self):
        self.pipeline._component_to_distgit_key = {'quay-quay-container': 'quay-quay'}
        with self.assertRaisesRegex(click.ClickException, 'No Doozer image configuration'):
            self.pipeline._nvrs_to_distgit_map(['unknown-container-3.18.2-1'])
        with patch('pyartcd.pipelines.gen_assembly_lp.exectools.cmd_gather_async', new_callable=AsyncMock) as cmd:
            cmd.return_value = (
                0,
                'images: {a: {distgit: {component: duplicate}}, b: {distgit: {component: duplicate}}}',
                '',
            )
            with self.assertRaisesRegex(click.ClickException, 'multiple Doozer image keys'):
                await self.pipeline._load_component_to_distgit_key()

    async def test_legacy_include_selector_and_extra_images_emit_canonical_keys(self):
        self.pipeline._component_to_distgit_key = {'quay-quay-container': 'quay-quay'}
        self.pipeline.include = [f'quay-quay-container={self.pin}']
        result = self.pipeline._apply_includes({'quay-quay': self.pin.replace('.p3.', '.p2.')})
        self.assertEqual(result, {'quay-quay': self.pin})
        self.pipeline.extra_image_nvrs = [self.pin]
        self.assertEqual(self.pipeline._apply_extra_image_nvrs({}), {'quay-quay': self.pin})


if __name__ == '__main__':
    unittest.main()
