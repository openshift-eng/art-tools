import logging
import os
import re

import click
import yaml
from artcommonlib import exectools
from artcommonlib.telemetry import start_as_current_span_async
from opentelemetry import trace
from opentelemetry.trace import StatusCode

from pyartcd import constants, jenkins, locks, tekton, util
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.locks import Lock
from pyartcd.runtime import Runtime
from pyartcd.util import has_layered_rhcos

TRACER = trace.get_tracer(__name__)
SCAN_STATUS_ANNOTATION = 'art.openshift.io/scan-status'


class Ocp4ScanPipeline:
    def __init__(
        self,
        runtime,
        version,
        data_path,
        assembly,
        data_gitref,
        image_list,
        skip_rpms,
        rebuild_before=None,
        ci_kubeconfig=None,
        skip_plashet_checks=False,
    ):
        self.runtime = runtime
        self.version = version
        self.data_path = data_path
        self.assembly = assembly
        self.data_gitref = data_gitref
        self.image_list = image_list
        self.is_overlay = False
        self.skip_rpms = skip_rpms
        self.skip_plashet_checks = skip_plashet_checks
        self.rebuild_before = rebuild_before
        self.ci_kubeconfig = ci_kubeconfig

        self.logger = logging.getLogger(__name__)
        self._doozer_working = self.runtime.working_dir / (
            f'doozer_working-{assembly}' if assembly not in ('stream', 'test') else 'doozer_working'
        )
        self._elliott_working = self.runtime.working_dir / "elliott_working"
        self.changes = {}
        self.report = {}
        self.issues = []
        self._scan_statuses = []
        self._summary_messages = []
        self.command_failed = False
        self.command_failure_message = ''

        self.rhcos_updated = False
        self.rhcos_outdated = False
        self.rhcos_inconsistent = False
        self.inconsistent_rhcos_rpms = None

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
        ]

    def _update_title(self, title):
        if tekton.is_tekton_context():
            self._scan_statuses.append(title.strip())
            title = ' '.join(self._scan_statuses)
        util.update_run_title(title, annotation_key=SCAN_STATUS_ANNOTATION)

    def _update_description(self, description):
        message = util.update_run_description(description)
        if message is not None:
            self._summary_messages.append(message)
            tekton.annotate_current_pipelinerun({'art.openshift.io/scan-summary': '; '.join(self._summary_messages)})

    @start_as_current_span_async(TRACER, "ocp4-scan-konflux.run", record_resources=True)
    async def run(self):
        # If we get here, lock could be acquired
        self.skipped = False
        scan_info = f'Scanning version {self.version}, assembly {self.assembly}, data path {self.data_path}'

        span = trace.get_current_span()
        span.set_attribute("version", self.version)
        span.set_attribute("assembly", self.assembly)
        span.set_attribute("skip_rpms", self.skip_rpms)

        if self.data_gitref:
            scan_info += f'@{self.data_gitref}'
        self.logger.info(scan_info)

        if self.assembly not in ('stream', 'test'):
            group_ref = f'openshift-{self.version}' + (f'@{self.data_gitref}' if self.data_gitref else '')
            releases = await util.load_releases_config(group_ref, self.data_path)
            if not isinstance(releases, dict):
                raise ValueError(f'Unable to load assembly definition from {group_ref}')
            definition = releases.get('releases', {}).get(self.assembly, {}).get('assembly', {})
            self.is_overlay = definition.get('type') == 'overlay'
        self.check_params()

        # Scan for changes and RHCOS inconsistencies
        await self.get_changes()
        if not self.is_overlay:
            await self.get_rhcos_inconsistencies()
            await self.handle_bridge_bug_mirroring()

        if self.is_overlay:
            self._report_issues()
            self._finalize()
            if any(issue.get('blocking', True) for issue in self.issues):
                raise RuntimeError('Overlay scan could not complete artifact selection. See scan-sources output.')

        # Handle image source changes
        build_dispatched = self.handle_source_changes()

        # Handle RHCOS changes or inconsistencies
        if not self.is_overlay:
            await self.handle_rhcos_changes()
        elif not build_dispatched and not self.runtime.dry_run:
            # Inherited stream content can change without any overlay source rebuilds.
            jenkins.start_build_sync_multi(
                version=self.version,
                assembly=self.assembly,
                multi_model='',
                doozer_data_path=self.data_path,
                doozer_data_gitref=self.data_gitref,
            )
            if self.report.get('overlay_pins_changed'):
                jenkins.start_olm_bundle_konflux(
                    build_version=self.version,
                    assembly=self.assembly,
                    operator_nvrs=[],
                    doozer_data_path=self.data_path,
                    doozer_data_gitref=self.data_gitref,
                    reconcile_overlay=True,
                )

        if not self.is_overlay:
            self._report_issues()
            await self._handle_scan_issues()
            self._finalize()

    def check_params(self):
        """
        Make sure non-stream assemblies, custom forks and branches are only used with dry run mode
        """

        if not self.runtime.dry_run:
            if self.assembly != 'stream' and not self.is_overlay:
                raise ValueError('non-stream assemblies are only allowed in dry-dun mode')
            pinned_overlay = self.is_overlay and bool(re.fullmatch(r'[0-9a-f]{40}', self.data_gitref or ''))
            expected_path = constants.OCP_BUILD_DATA_PRIVATE_URL if self.is_overlay else constants.OCP_BUILD_DATA_URL
            if self.data_path != expected_path or (self.data_gitref and not pinned_overlay):
                raise ValueError('Custom data paths can only be used in dry-run mode')

    @start_as_current_span_async(TRACER, "ocp4-scan-konflux.get-changes")
    async def get_changes(self):
        """
        Check for changes by calling doozer config:scan-sources
        Changed rpms, images or rhcos are recorded in self.changes
        self.rhcos_changed is also updated accordingly
        """

        cmd = self.doozer_base_command.copy()
        if self.image_list:
            cmd.append(f'--images={self.image_list}')
        cmd.extend(
            [
                'beta:config:konflux:scan-sources',
                '--yaml',
                f'--ci-kubeconfig={self.ci_kubeconfig or os.environ["KUBECONFIG"]}',
            ]
        )
        if not self.is_overlay:
            cmd.append('--rebase-priv')
        if self.skip_rpms:
            cmd.append('--skip-rpms')
        if self.skip_plashet_checks:
            cmd.append('--skip-plashet-checks')
        if self.rebuild_before is not None:
            cmd.append(f'--rebuild-before={self.rebuild_before}')
        if self.runtime.dry_run:
            cmd.append('--dry-run')

        span = trace.get_current_span()
        span.set_attribute("version", self.version)
        span.set_attribute("skip_rpms", self.skip_rpms)
        if self.image_list:
            span.set_attribute("image_list", self.image_list)

        rc, out, _ = await exectools.cmd_gather_async(cmd, stderr=None, check=False)
        self.logger.info('scan-sources output for openshift-%s:\n%s', self.version, out)

        self.command_failed = rc != 0
        if self.command_failed:
            self.command_failure_message = f'scan-sources command failed with exit code {rc}'
            self.logger.error(self.command_failure_message)
            span.set_attribute("command_failed", True)
            span.set_attribute("exit_code", rc)
            span.set_status(StatusCode.ERROR, self.command_failure_message)

        self.report = yaml.safe_load(out) or {}
        if not isinstance(self.report, dict):
            raise ValueError('scan-sources output did not contain a YAML mapping')

        self.issues = self.report.get('issues', [])
        if self.is_overlay and self.report.get('data_gitref'):
            self.data_gitref = self.report['data_gitref']
        self.changes = util.get_changes(self.report)
        if self.changes:
            self.logger.info('Detected source changes:\n%s', yaml.safe_dump(self.changes))
            span.set_attribute("changes_found", True)
            span.set_attribute("changed_rpms", len(self.changes.get("rpms", [])))
            span.set_attribute("changed_images", len(self.changes.get("images", [])))
        else:
            self.logger.info('No changes detected in RPMs, images or RHCOS')
            span.set_attribute("changes_found", False)

        # Check for RHCOS changes
        if self.changes.get('rhcos', None):
            for rhcos_change in self.changes['rhcos']:
                if rhcos_change['reason'].get('updated', None):
                    self.rhcos_updated = True
                if rhcos_change['reason'].get('outdated', None):
                    self.rhcos_outdated = True

    def _report_issues(self):
        if not self.issues:
            return

        if self.is_overlay:
            self._update_description('Overlay scan reported issues. Check scan-sources output<br/>')
            return

        image_names = sorted({issue.get('name') for issue in self.issues if issue.get('name')})

        if 1 <= len(image_names) <= 10:
            self._update_description(f'Scan failures: {", ".join(image_names)}<br/>')
        elif image_names:
            self._update_description(f'{len(image_names)} images had scan failures. Check scan-sources output<br/>')
        else:
            self._update_description('Scan failures detected. Check scan-sources output<br/>')

    async def _handle_scan_issues(self):
        """
        Post a warning to the version-specific Slack channel if scan-sources encountered issues.

        Issues may include:
        - a repo could not be rebased because it needs manual reconciliation
        - git push to openshift-priv failed even after retries

        In both cases, an alert is generated on Slack.
        Failures are logged but do not fail the pipeline.
        """

        if self.is_overlay or not self.issues:
            return

        try:
            slack_client = self.runtime.new_slack_client()
            slack_client.bind_channel(self.version)
            message = f":warning: Some issues have arisen during scan-sources for *{self.version}* :warning:"
            slack_response = await slack_client.say(message)

            slack_thread = slack_response["message"]["ts"]
            for issue in self.issues:
                await slack_client.say(f'\n- `{issue["name"]}`: {issue["issue"]}', slack_thread)
        except Exception:
            self.logger.exception('Failed to post scan issues to Slack for %s', self.version)

    def _finalize(self):
        if self.command_failed:
            raise RuntimeError(self.command_failure_message)

        if self.issues:
            self.logger.warning('scan-sources reported reconciliation issues; these are non-blocking warnings')

    @start_as_current_span_async(TRACER, "ocp4-scan-konflux.get-rhcos-inconsistencies")
    async def get_rhcos_inconsistencies(self):
        """
        Check for RHCOS inconsistencies by calling doozer inspect:stream INCONSISTENT_RHCOS_RPMS
        """

        cmd = self.doozer_base_command + [
            'inspect:stream',
            'INCONSISTENT_RHCOS_RPMS',
            '--strict',
        ]

        span = trace.get_current_span()
        span.set_attribute("version", self.version)
        try:
            _, out, _ = await exectools.cmd_gather_async(cmd, stderr=None)
            self.logger.info(out)
            self.rhcos_inconsistent = False
            span.set_attribute("rhcos_inconsistent", False)

        except ChildProcessError as e:
            self.rhcos_inconsistent = True
            self.inconsistent_rhcos_rpms = e
            span.set_attribute("rhcos_inconsistent", True)
            span.set_status(StatusCode.ERROR, str(e)[:500])

    def handle_source_changes(self) -> bool:
        if not self.changes:
            return False

        self.logger.info('Detected source changes')

        # Determine major version to call the appropriate job
        major_version = int(self.version.split('.')[0])

        # Trigger jobs based on major version
        # Note: OCP5 uses the same ocp4-konflux job as OCP4
        match major_version:
            case 5 | 4:
                return self.trigger_ocp4()
            case _:
                raise ValueError(f'Unsupported OCP major version: {major_version}')

    def trigger_ocp4(self) -> bool:
        changed_rpm = self.changes.get('rpms', [])

        # Filter out okd-only images (mode: disabled, okd.mode: enabled)
        # These are handled by the okd-scan pipeline instead
        changed_ocp_images = [
            image['name']
            for image in self.report.get('images', [])
            if image.get('changed') and not image.get('okd_only')
        ]

        if not changed_ocp_images and not changed_rpm:
            self.logger.info('No OCP images/RPMs to build')
            return False

        # Update Jenkins title and description
        self._update_title(' [SOURCE CHANGES]')
        if changed_rpm:
            self._update_description(f'Changed {len(changed_rpm)} RPMs<br/>')
        if changed_ocp_images:
            self._update_description(f'Changed {len(changed_ocp_images)} OCP images<br/>')

        if self.runtime.dry_run:
            self.logger.info('Would have triggered a %s ocp4 build for %s', self.version, ','.join(changed_ocp_images))
            return False

        # Trigger ocp4-konflux
        self.logger.info('Triggering a %s ocp4-konflux build with %d images', self.version, len(changed_ocp_images))
        jenkins.start_ocp4_konflux(
            build_version=self.version,
            assembly=self.assembly,
            image_list=changed_ocp_images,
            rpm_list=changed_rpm,
            data_path=self.data_path,
            data_gitref=self.data_gitref,
        )
        return True

    @start_as_current_span_async(TRACER, "ocp4-scan-konflux.handle-rhcos-changes")
    async def handle_rhcos_changes(self):
        span = trace.get_current_span()
        span.set_attribute("version", self.version)
        span.set_attribute("rhcos_updated", self.rhcos_updated)
        span.set_attribute("rhcos_outdated", self.rhcos_outdated)
        span.set_attribute("rhcos_inconsistent", self.rhcos_inconsistent)

        if self.rhcos_inconsistent or self.rhcos_outdated:
            # Update Jenkins title and description
            self._update_title(' [RHCOS CHANGES]')

            if self.rhcos_inconsistent:
                self.logger.info('Detected inconsistent RHCOS RPMs:\n%s', self.inconsistent_rhcos_rpms)
                self._update_description('RHCOS inconsistent<br/>')
            if self.rhcos_outdated:
                self.logger.info('Detected outdated RHCOS RPMs:\n%s', self.changes.get('rhcos', None))
                self._update_description('RHCOS outdated<br/>')

            if self.runtime.dry_run:
                self.logger.info('Would have triggered a %s RHCOS build', self.version)
                return

            # Inconsistency probably means partial failure and we would like to retry.
            # but don't kick off more if already in progress.
            self.logger.info('Triggering a %s RHCOS build for consistency', self.version)
            layered_rhcos = await has_layered_rhcos(self.doozer_base_command)
            job_name = 'build-node-image' if layered_rhcos else 'build'
            jenkins.start_rhcos(build_version=self.version, new_build=False, job_name=job_name)

        elif self.rhcos_updated:
            self.logger.info('Detected at least one updated RHCOS')

            if self.runtime.dry_run:
                self.logger.info('Would have triggered a %s build-sync build', self.version)
                return

            self.logger.info('Triggering a %s build-sync to pick up latest RHCOS', self.version)
            jenkins.start_build_sync(
                build_version=self.version,
                assembly="stream",
                build_system="konflux",
            )

    @start_as_current_span_async(TRACER, "ocp4-scan-konflux.handle-bridge-bug-mirroring")
    async def handle_bridge_bug_mirroring(self):
        """Run bridge bug mirroring for groups that enable it.

        Failures are logged and reported to Slack but do not fail the pipeline.
        """
        span = trace.get_current_span()
        span.set_attribute("version", self.version)
        group = f"openshift-{self.version}"
        group_config = await util.load_group_config(
            group=group,
            assembly=self.assembly,
            doozer_data_path=self.data_path,
            doozer_data_gitref=self.data_gitref,
        )
        bridge_release = group_config.get("bridge_release", {}) or {}
        bug_mirroring = bridge_release.get("bug_mirroring", {}) or {}
        if not bug_mirroring.get("enabled", False):
            self.logger.info("Bridge bug mirroring is disabled for %s", group)
            return

        if self.data_gitref:
            group += f"@{self.data_gitref}"
        cmd = [
            "elliott",
            f"--group={group}",
            f"--assembly={self.assembly}",
            "--build-system=konflux",
            f"--working-dir={self._elliott_working}",
            f"--data-path={self.data_path}",
            "find-bugs:bridge-mirror",
        ]
        if self.runtime.dry_run:
            cmd.append("--dry-run")

        try:
            await exectools.cmd_assert_async(cmd)
        except ChildProcessError as e:
            self.logger.error("Bridge bug mirroring failed for %s: %s", self.version, e)
            span.set_status(StatusCode.ERROR, str(e)[:500])
            if not self.runtime.dry_run:
                slack_client = self.runtime.new_slack_client()
                slack_client.bind_channel(f"openshift-{self.version}")
                await slack_client.say(f"Bridge bug mirroring failed for {self.version}. Please investigate")


@cli.command('beta:konflux:ocp4-scan')
@click.option('--version', required=True, help='OCP version to scan')
@click.option('--assembly', required=False, default='stream', help='Assembly to scan for')
@click.option(
    '--data-path',
    required=False,
    default=constants.OCP_BUILD_DATA_URL,
    help='ocp-build-data fork to use (e.g. assembly definition in your own fork)',
)
@click.option('--data-gitref', required=False, default='', help='Doozer data path git [branch / tag / sha] to use')
@click.option('--image-list', required=False, help='Comma/space-separated list to of images to scan, empty to scan all')
@click.option('--skip-rpms', is_flag=True, default=False, help='Skip RPM checks and only scan images')
@click.option('--skip-plashet-checks', is_flag=True, help='Skip image and RHCOS RPM freshness checks')
@click.option('--rebuild-before', help='Override the build invalidation cutoff used by Doozer scan-sources')
@click.option('--ci-kubeconfig', envvar='KUBECONFIG', help='CI cluster credentials (defaults to KUBECONFIG)')
@pass_runtime
@click_coroutine
async def ocp4_scan(
    runtime: Runtime,
    version: str,
    assembly: str,
    data_path: str,
    data_gitref,
    image_list: str,
    skip_rpms: bool,
    rebuild_before: str,
    ci_kubeconfig: str,
    skip_plashet_checks: bool = False,
):
    await run_scan(
        runtime=runtime,
        version=version,
        assembly=assembly,
        data_path=data_path,
        data_gitref=data_gitref,
        image_list=image_list,
        skip_rpms=skip_rpms,
        rebuild_before=rebuild_before,
        ci_kubeconfig=ci_kubeconfig,
        skip_plashet_checks=skip_plashet_checks,
    )


async def run_scan(
    runtime: Runtime,
    version: str,
    assembly: str,
    data_path: str,
    data_gitref: str,
    image_list: str,
    skip_rpms: bool,
    rebuild_before: str | None,
    ci_kubeconfig: str | None,
    skip_plashet_checks: bool = False,
):
    # Keep CI reads separate from the local artc service-account context.
    if not ci_kubeconfig:
        raise RuntimeError('--ci-kubeconfig or environment variable KUBECONFIG must be defined')

    if not runtime.dry_run or not tekton.is_tekton_context():
        jenkins.init_jenkins()

    pipeline = Ocp4ScanPipeline(
        runtime=runtime,
        version=version,
        assembly=assembly,
        data_path=data_path,
        data_gitref=data_gitref,
        image_list=image_list,
        skip_rpms=skip_rpms,
        rebuild_before=rebuild_before,
        ci_kubeconfig=ci_kubeconfig,
        skip_plashet_checks=skip_plashet_checks,
    )

    if runtime.dry_run:
        await pipeline.run()

    else:
        lock = Lock.SCAN_KONFLUX
        lock_name = lock.value.format(version=version)
        if assembly != 'stream':
            lock_name += ':' + assembly
        lock_identifier = locks.get_run_lock_owner()

        # Scheduled builds are already being skipped if the lock is already acquired.
        # For manual builds, we need to check if the build and scan locks are already acquired,
        # and skip the current build if that's the case.
        # Should that happen, signal it by appending a [SKIPPED][LOCKED] to the build title
        async def run_with_build_lock():
            build_lock = Lock.BUILD_KONFLUX
            build_lock_name = build_lock.value.format(version=version, assembly=assembly)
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
        util.update_run_title(' [SKIPPED][LOCKED]', annotation_key=SCAN_STATUS_ANNOTATION)
