import inspect
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

import click
from artcommonlib.model import Model
from doozerlib.cli.fbc_merge import fbc_merge_layered
from doozerlib.runtime import Runtime

from conftest import subprocess_calls_legit

pytestmark = subprocess_calls_legit(
    "exercises LayeredFbcMerger's branch validation, which shells out to real `git check-ref-format` "
    "on short fixture strings; no network"
)


class TestFbcMergeLayeredCli(unittest.IsolatedAsyncioTestCase):
    async def test_infers_missing_product_without_accepting_explicit_ocp(self):
        for configured in (None, 'ocp'):
            with self.subTest(configured=configured):
                runtime = Mock(spec=Runtime, product='ocp', group='quay-3.18', upcycle=False)
                runtime.group_config = Model({} if configured is None else {'product': configured})
                with fbc_merge_layered.make_context(
                    'beta:fbc:merge-layered', ['--major-minor=4.22', '--fbc-build=operator-fbc']
                ) as context:
                    options = context.params
                merger = Mock(prepare=AsyncMock(), merge=AsyncMock(return_value={}))
                with (
                    patch('doozerlib.cli.fbc_merge.LayeredFbcMerger', return_value=merger),
                    patch('doozerlib.cli.fbc_merge.resolve_konflux_kubeconfig_by_product', return_value=None),
                    patch('doozerlib.cli.fbc_merge.click.echo'),
                ):
                    if configured == 'ocp':
                        with self.assertRaisesRegex(click.ClickException, 'OpenShift FBCs'):
                            await inspect.unwrap(fbc_merge_layered.callback)(runtime, **options)
                        merger.prepare.assert_not_awaited()
                    else:
                        await inspect.unwrap(fbc_merge_layered.callback)(runtime, **options)
                        self.assertEqual(runtime.product, 'quay')
                        self.assertEqual(runtime.group_config.product, 'quay')
                        merger.prepare.assert_awaited_once()

    async def test_skip_rebase_bypasses_catalog_preparation(self):
        runtime = Mock(spec=Runtime)
        runtime.product = 'quay'
        runtime.group = 'quay-3.18'
        runtime.upcycle = False
        for skip_rebase, branch in ((False, None), (True, None), (False, 'codex/prod-4-22'), (True, 'codex/prod-4-22')):
            with self.subTest(skip_rebase=skip_rebase, branch=branch):
                args = ['--fbc-build=quay-operator-fbc-3.18.1-1.ocp4.20', '--major-minor=4.20']
                if skip_rebase:
                    args.append('--skip-rebase')
                if branch:
                    args.append('--fbc-branch=' + branch)
                with fbc_merge_layered.make_context('beta:fbc:merge-layered', args) as context:
                    options = context.params
                merger = Mock(prepare=AsyncMock(), merge=AsyncMock(return_value={'dry_run': False}))
                with (
                    patch('doozerlib.cli.fbc_merge.LayeredFbcMerger', return_value=merger) as factory,
                    patch('doozerlib.cli.fbc_merge.resolve_konflux_kubeconfig_by_product', return_value=None),
                    patch('doozerlib.cli.fbc_merge.click.echo'),
                ):
                    await inspect.unwrap(fbc_merge_layered.callback)(runtime, **options)
                factory.assert_called_once()
                self.assertEqual(factory.call_args.kwargs['fbc_branch'], branch)
                if skip_rebase or branch:
                    merger.prepare.assert_not_awaited()
                else:
                    merger.prepare.assert_awaited_once_with(options['builds'])
                merger.merge.assert_awaited_once_with(options['image_repo'], skip_rebase=skip_rebase or bool(branch))

    async def test_empty_build_inputs_require_custom_branch(self):
        runtime = Mock(spec=Runtime, product='quay', group='quay-3.16', upcycle=False)
        for branch in (None, 'codex/production'):
            with self.subTest(branch=branch):
                args = ['--major-minor=4.22']
                if branch:
                    args.append('--fbc-branch=' + branch)
                with fbc_merge_layered.make_context('beta:fbc:merge-layered', args) as context:
                    options = context.params
                merger = Mock(prepare=AsyncMock(), merge=AsyncMock(return_value={'dry_run': True}))
                with (
                    patch('doozerlib.cli.fbc_merge.LayeredFbcMerger', return_value=merger),
                    patch('doozerlib.cli.fbc_merge.resolve_konflux_kubeconfig_by_product', return_value=None),
                    patch('doozerlib.cli.fbc_merge.click.echo'),
                ):
                    if branch:
                        await inspect.unwrap(fbc_merge_layered.callback)(runtime, **options)
                        merger.prepare.assert_not_awaited()
                        merger.merge.assert_awaited_once_with(options['image_repo'], skip_rebase=True)
                    else:
                        with self.assertRaisesRegex(click.ClickException, 'unless --fbc-branch is set'):
                            await inspect.unwrap(fbc_merge_layered.callback)(runtime, **options)

    async def test_assembly_selection_file_is_passed_to_catalog_preparation(self):
        runtime = Mock(spec=Runtime, product='quay', group='quay-3.18', upcycle=False)
        inputs = {'fbc-nvr': {'assembly': '3.18.5', 'group_revision': 'a' * 40}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'inputs.json'
            path.write_text(json.dumps(inputs))
            with fbc_merge_layered.make_context(
                'beta:fbc:merge-layered',
                [
                    '--major-minor=4.22',
                    '--fbc-build=fbc-nvr',
                    '--assembly-inputs-file=' + str(path),
                ],
            ) as context:
                options = context.params
            merger = Mock(prepare=AsyncMock(), merge=AsyncMock(return_value={}))
            with (
                patch('doozerlib.cli.fbc_merge.LayeredFbcMerger', return_value=merger),
                patch('doozerlib.cli.fbc_merge.resolve_konflux_kubeconfig_by_product', return_value=None),
                patch('doozerlib.cli.fbc_merge.click.echo'),
            ):
                await inspect.unwrap(fbc_merge_layered.callback)(runtime, **options)
            merger.prepare.assert_awaited_once_with(('fbc-nvr',), assembly_inputs=inputs)

    async def test_unsafe_repository_or_branch_is_rejected_before_runtime_initialization(self):
        for mode in ('rebase', 'existing'):
            for invalid in (
                '--fbc-repo=https://user:dummy-secret@example.invalid/fbc.git',
                '--fbc-branch=--upload-pack=command',
            ):
                args = ['--major-minor=4.22', invalid]
                if mode == 'rebase':
                    args.append('--fbc-build=source-nvr')
                elif not invalid.startswith('--fbc-branch='):
                    args.append('--fbc-branch=codex/production')
                with self.subTest(mode=mode, invalid=invalid):
                    with fbc_merge_layered.make_context('beta:fbc:merge-layered', args) as context:
                        options = context.params
                    runtime = Mock(spec=Runtime)
                    with self.assertRaises(ValueError) as exc:
                        await inspect.unwrap(fbc_merge_layered.callback)(runtime, **options)
                    runtime.initialize.assert_not_called()
                    self.assertNotIn('dummy-secret', str(exc.exception))

    async def test_combined_catalog_source_contexts_reach_preparation(self):
        runtime = Mock(spec=Runtime, product='quay', group='quay-3.18', upcycle=False)
        contexts = {'quay-3.18': {'assembly': '3.18.5', 'revision': 'a' * 40}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'contexts.json'
            path.write_text(json.dumps(contexts))
            with fbc_merge_layered.make_context(
                'beta:fbc:merge-layered',
                ['--major-minor=4.22', '--fbc-build=source-nvr', '--source-contexts-file=' + str(path)],
            ) as context:
                options = context.params
            merger = Mock(prepare=AsyncMock(), merge=AsyncMock(return_value={}))
            with (
                patch('doozerlib.cli.fbc_merge.LayeredFbcMerger', return_value=merger),
                patch('doozerlib.cli.fbc_merge.resolve_konflux_kubeconfig_by_product', return_value=None),
                patch('doozerlib.cli.fbc_merge.click.echo'),
            ):
                await inspect.unwrap(fbc_merge_layered.callback)(runtime, **options)
            merger.prepare.assert_awaited_once_with(('source-nvr',), source_contexts=contexts)

    async def test_combined_contexts_cannot_select_assembly_shipment_or_existing_source_modes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'contexts.json'
            path.write_text('{}')
            for incompatible in ('--skip-rebase', '--fbc-branch=existing', '--assembly-inputs-file=' + str(path)):
                with fbc_merge_layered.make_context(
                    'beta:fbc:merge-layered',
                    [
                        '--major-minor=4.22',
                        '--fbc-build=source-nvr',
                        '--source-contexts-file=' + str(path),
                        incompatible,
                    ],
                ) as context:
                    options = context.params
                runtime = Mock(spec=Runtime)
                with self.assertRaises(click.ClickException):
                    await inspect.unwrap(fbc_merge_layered.callback)(runtime, **options)
                runtime.initialize.assert_not_called()
