#!/usr/bin/env python3

"""
OKD Konflux Scan Pipeline

This pipeline scans for changes in OKD images and triggers OKD builds when relevant changes are detected.
It uses doozer scan-sources-konflux with --variant=okd to filter for OKD-specific rebuild reasons.

The --variant=okd flag causes doozer to skip checks that aren't relevant for OKD

Valid OKD rebuild reasons (checked by doozer with --variant=okd):
- NO_LATEST_BUILD: No build exists yet
- LAST_BUILD_FAILED: Previous build failed
- NEW_UPSTREAM_COMMIT: New commit in upstream source
- UPSTREAM_COMMIT_MISMATCH: Commit doesn't match expected
- ANCESTOR_CHANGING: Parent image is changing
- CONFIG_CHANGE: Configuration changed
- BUILDER_CHANGING: Builder image is changing
- DEPENDENCY_NEWER: Dependencies have newer versions

Example usage:
    artcd okd-scan --version 4.21 --assembly stream
"""

import logging

import click
import yaml
from artcommonlib import exectools

from pyartcd import constants, jenkins, locks, tekton, util
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.locks import Lock
from pyartcd.pipelines.okd import OKD_ARCHES
from pyartcd.runtime import Runtime


class OkdScanPipeline:
    """
    Pipeline for scanning OKD image sources and triggering builds when changes are detected.
    """

    def __init__(
        self,
        runtime: Runtime,
        version: str,
        data_path: str,
        assembly: str,
        data_gitref: str,
        image_list: str,
        ci_kubeconfig: str | None = None,
    ):
        """
        Initialize the OKD scan pipeline.

        Arg(s):
            runtime (Runtime): Pipeline runtime context
            version (str): OCP/OKD version to scan (e.g., "4.21")
            data_path (str): Path to ocp-build-data repository
            assembly (str): Assembly name (typically "stream")
            data_gitref (str): Git reference for ocp-build-data
            image_list (str): Comma-separated list of images to scan (optional)
        """
        self.runtime = runtime
        self.version = version
        self.data_path = data_path
        self.assembly = assembly
        self.data_gitref = data_gitref
        self.image_list = image_list
        self.ci_kubeconfig = ci_kubeconfig
        self._scan_statuses = []
        self._summary_messages = []

        self.logger = logging.getLogger(__name__)
        self._doozer_working = self.runtime.working_dir / "doozer_working"
        self.report = {}

        self.skipped = True  # True by default; if not locked, run() will set it to False

        group_param = f'openshift-{self.version}'
        if self.data_gitref:
            group_param += f'@{self.data_gitref}'

        self.doozer_base_command = [
            'doozer',
            f'--working-dir={self._doozer_working}',
            f'--data-path={self.data_path}',
            f'--group={group_param}',
            f'--assembly={self.assembly}',
            '--build-system=konflux',
            '--variant=okd',
            f'--arches={",".join(OKD_ARCHES)}',
        ]

    def _update_title(self, title: str):
        if tekton.is_tekton_context():
            self._scan_statuses.append(title.strip())
            title = ' '.join(self._scan_statuses)
        util.update_run_title(title, annotation_key='art.openshift.io/scan-status')

    def _update_description(self, description: str):
        message = util.update_run_description(description)
        if message is not None:
            self._summary_messages.append(message)
            tekton.annotate_current_pipelinerun({'art.openshift.io/scan-summary': '; '.join(self._summary_messages)})

    async def run(self):
        """
        Main pipeline execution.
        """
        # If we get here, lock could be acquired
        self.skipped = False

        self._check_params()

        # Early exit if version not enabled for OKD in build-data
        if not await util.is_okd_version_enabled(self.doozer_base_command):
            self.logger.info(
                'Version %s is not enabled for OKD (set okd.enabled: true in group.yml on openshift-%s). Skipping scan.',
                self.version,
                self.version,
            )
            return

        scan_info = f'Scanning OKD for version {self.version}, assembly {self.assembly}, data path {self.data_path}'

        if self.data_gitref:
            scan_info += f'@{self.data_gitref}'
        self.logger.info(scan_info)

        # Scan for changes
        await self._scan_sources()

        # Handle image source changes
        self._handle_source_changes()

    def _check_params(self):
        """
        Validate pipeline parameters.
        Non-stream assemblies and custom data paths are only allowed in dry-run mode.
        """
        if not self.runtime.dry_run:
            if self.assembly != 'stream':
                raise ValueError('non-stream assemblies are only allowed in dry-run mode')
            if self.data_path != constants.OCP_BUILD_DATA_URL or self.data_gitref:
                raise ValueError('Custom data paths can only be used in dry-run mode')

    async def _scan_sources(self):
        """
        Scan for changes by calling doozer beta:config:konflux:scan-sources.
        Results are stored in self.report.
        """
        cmd = self.doozer_base_command.copy()
        if self.image_list:
            cmd.append(f'--images={self.image_list}')

        cmd.extend(
            [
                'beta:config:konflux:scan-sources',
                '--yaml',
            ]
        )
        if self.ci_kubeconfig:
            cmd.append(f'--ci-kubeconfig={self.ci_kubeconfig}')

        if self.runtime.dry_run:
            cmd.append('--dry-run')

        _, out, _ = await exectools.cmd_gather_async(cmd, stderr=None)
        self.logger.info('scan-sources output for OKD openshift-%s:\n%s', self.version, out)

        self.report = yaml.safe_load(out) or {}
        if not isinstance(self.report, dict):
            raise ValueError('scan-sources output did not contain a YAML mapping')

    def _handle_source_changes(self):
        """
        Check scan results and trigger OKD build if changes are detected.
        Since we use --variant=okd, only valid OKD rebuild reasons are reported.
        """
        # Collect all changed images - doozer already filtered to valid OKD rebuild reasons
        changed_okd_images = [image['name'] for image in self.report.get('images', []) if image.get('changed')]

        if not changed_okd_images:
            self.logger.info('No OKD image changes detected')
            return

        self._update_title(' [OKD SOURCE CHANGES]')
        self._update_description(f'Changed {len(changed_okd_images)} OKD images<br/>')

        if self.runtime.dry_run:
            self.logger.info(
                'Would have triggered a %s okd build with images %s', self.version, ','.join(changed_okd_images)
            )
            return

        # Trigger okd build
        self.logger.info('Triggering a %s okd build with %d images', self.version, len(changed_okd_images))
        jenkins.start_okd(
            build_version=self.version,
            assembly='stream',
            image_list=changed_okd_images,
        )


@cli.command('okd-scan')
@click.option('--version', required=True, help='OCP/OKD version to scan (e.g., 4.21)')
@click.option('--assembly', required=False, default='stream', help='Assembly to scan for')
@click.option(
    '--data-path',
    required=False,
    default=constants.OCP_BUILD_DATA_URL,
    help='ocp-build-data fork to use (e.g. assembly definition in your own fork)',
)
@click.option('--data-gitref', required=False, default='', help='Doozer data path git [branch / tag / sha] to use')
@click.option(
    '--image-list', required=False, default='', help='Comma/space-separated list of images to scan, empty to scan all'
)
@click.option('--ci-kubeconfig', envvar='KUBECONFIG', help='CI cluster credentials (defaults to KUBECONFIG)')
@pass_runtime
@click_coroutine
async def okd_scan(
    runtime: Runtime, version: str, assembly: str, data_path: str, data_gitref: str, image_list: str, ci_kubeconfig: str
):
    """
    Scan OKD image sources for changes and trigger builds when needed.
    """
    if not ci_kubeconfig:
        raise RuntimeError('--ci-kubeconfig or environment variable KUBECONFIG must be defined')

    if not runtime.dry_run or not tekton.is_tekton_context():
        jenkins.init_jenkins()

    pipeline = OkdScanPipeline(
        runtime=runtime,
        version=version,
        assembly=assembly,
        data_path=data_path,
        data_gitref=data_gitref,
        image_list=image_list,
        ci_kubeconfig=ci_kubeconfig,
    )

    if runtime.dry_run:
        await pipeline.run()

    else:
        lock = Lock.SCAN_OKD
        lock_name = lock.value.format(version=version)
        lock_identifier = locks.get_run_lock_owner()

        # Scheduled builds are already being skipped if the lock is already acquired.
        # For manual builds, we need to check if the build and scan locks are already acquired,
        # and skip the current build if that's the case.
        # Should that happen, signal it by appending a [SKIPPED][LOCKED] to the build title
        async def run_with_build_lock():
            build_lock = Lock.BUILD_OKD
            build_lock_name = build_lock.value.format(version=version)
            await locks.run_with_lock(
                coro=pipeline.run(),
                lock=build_lock,
                lock_name=build_lock_name,
                lock_id=lock_identifier,
                skip_if_locked=True,
            )

        await locks.run_with_lock(
            coro=run_with_build_lock(),
            lock=lock,
            lock_name=lock_name,
            lock_id=lock_identifier,
            skip_if_locked=True,
        )

    if pipeline.skipped:
        util.update_run_title(' [SKIPPED][LOCKED]', annotation_key='art.openshift.io/scan-status')
