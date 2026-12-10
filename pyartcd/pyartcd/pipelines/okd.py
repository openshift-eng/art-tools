import json
import logging
import os
import shutil
import sys
import tempfile
import urllib.parse
from pathlib import Path
from typing import Optional

import click
import yaml
from artcommonlib import exectools
from artcommonlib.arch_util import go_arch_for_brew_arch, go_suffix_for_arch
from artcommonlib.util import oc_image_info_for_arch_async
from artcommonlib.variants import BuildVariant
from async_lru import alru_cache
from doozerlib.cli.images_okd import OKD_DEFAULT_IMAGE_REPO
from doozerlib.state import STATE_PASS

from pyartcd import jenkins, locks, tekton, util
from pyartcd import record as record_util
from pyartcd.build_strategy import BuildStrategy
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.constants import KONFLUX_IMAGE_BUILD_PLR_TEMPLATE_URL_FORMAT, OCP_BUILD_DATA_URL
from pyartcd.counter_models import BuildFailCounterContext, RebaseCounterContext
from pyartcd.locks import Lock
from pyartcd.pipelines.ocp4_konflux import EnumEncoder
from pyartcd.runtime import Runtime
from pyartcd.util import (
    build_history_link_url,
    default_release_suffix,
    get_group_images,
    increment_fail_counter,
    reset_fail_counter,
    update_build_fail_counters,
    update_rebase_fail_counters,
)

OKD_ARCHES = ('x86_64', 'aarch64')

# Payload tag/distgit key used as a stand-in when a component has no image for a given arch.
# Mirrors the 'pod' substitution doozer's release:gen-payload does for OCP payloads.
POD_PLACEHOLDER_TAG = 'pod'


class BuildPlan:
    def __init__(self, image_build_strategy=BuildStrategy.ALL):
        self.image_build_strategy = image_build_strategy  # build all images or a subset
        self.images_included = []  # include list for images to build
        self.images_excluded = []  # exclude list for images to build
        self.active_image_count = 0  # number of images active in this version

    def __str__(self):
        return json.dumps(self.__dict__, indent=4, cls=EnumEncoder)


class KonfluxOkdPipeline:
    def __init__(
        self,
        runtime: Runtime,
        image_build_strategy: str,
        image_list: Optional[str],
        assembly: str,
        data_path: Optional[str],
        data_gitref: Optional[str],
        version: str,
        ignore_locks: bool,
        plr_template: str,
        lock_identifier: Optional[str],
        build_priority: Optional[str],
        imagestream_namespace: str,
        ci_kubeconfig: Optional[str] = None,
    ):
        self.runtime = runtime
        self.image_build_strategy = image_build_strategy
        self.image_list = [image.strip() for image in image_list.split(',')] if image_list else []
        self.assembly = assembly
        self.data_path = data_path
        self.data_gitref = data_gitref
        self.version = version
        self.release = default_release_suffix()
        self.konflux_kubeconfig = os.environ.get('KONFLUX_SA_KUBECONFIG')
        self.ignore_locks = ignore_locks
        self.plr_template = plr_template
        self.lock_identifier = lock_identifier
        self.build_priority = build_priority
        self.ci_kubeconfig = ci_kubeconfig
        self.imagestream_namespace = imagestream_namespace

        self.logger = logging.getLogger(__name__)
        self.group_images = []
        self.build_plan = BuildPlan(BuildStrategy(image_build_strategy))
        self.slack_client = runtime.new_slack_client()

        self.built_images = []
        self.embargoed_builds = []  # Track images with embargoed fixes that must not be built or released
        self.rebase_failures = []  # Track images that failed to rebase

        group_param = f'--group=openshift-{version}'
        if data_gitref:
            group_param += f'@{data_gitref}'
        self._doozer_base_command = [
            'doozer',
            f'--assembly={assembly}',
            f'--working-dir={self.runtime.doozer_working}',
            f'--data-path={data_path}',
            '--build-system=konflux',
            '--variant=okd',
            f'--arches={",".join(OKD_ARCHES)}',
            group_param,
        ]

    async def run(self):
        await self.initialize()

        # Add build history link after initialize() so users can monitor build status live
        job_url = os.getenv('BUILD_URL', '')
        build_history_url = build_history_link_url(
            group=f'okd-{self.version}',
            assembly=self.assembly,
            days_ahead=2,
            job_url=job_url,
            outcomes=['Pending', 'Success', 'Failure'],
        )
        util.update_run_description(f'<a href="{build_history_url}">Status of image builds</a><br/>')

        await self.rebase_and_build_images()
        await self.update_imagestreams()
        self.finalize()

    async def initialize(self):
        if not tekton.is_tekton_context():
            jenkins.init_jenkins()
        util.update_run_title(f' - {self.version} ')
        if self.assembly.lower() == "test":
            util.update_run_title(" [TEST]")

        await self.init_build_plan()
        self.slack_client.bind_channel(f'openshift-{self.version}')

    async def init_build_plan(self):
        # Get number of images in current group
        shutil.rmtree(self.runtime.doozer_working, ignore_errors=True)
        all_group_images = await get_group_images(
            group=f'openshift-{self.version}',
            assembly=self.assembly,
            build_system='konflux',
            working_dir=Path(self.runtime.doozer_working),
            doozer_data_path=self.data_path,
            doozer_data_gitref=self.data_gitref,
            variant='okd',
        )

        # For OKD, do NOT filter to payload-only images
        # We need to include base/parent images (like openshift-enterprise-base-rhel9)
        # even though they don't have for_payload=true, because they're needed to build payload images.
        # Doozer's images:okd rebase/build commands will process whatever images are loaded.
        self.group_images = all_group_images
        self.build_plan.active_image_count = len(self.group_images)

        # Set the image list based on the build strategies
        self.check_building_images()

        # Log the initial build plan
        self.logger.info('Initial build plan:\n%s', self.build_plan)

    def check_building_images(self):
        if self.build_plan.image_build_strategy == BuildStrategy.NONE:
            util.update_run_title('[NO IMAGES]')

        elif self.build_plan.image_build_strategy == BuildStrategy.ALL:
            self.build_plan.images_included = []
            self.build_plan.images_excluded = []
            util.update_run_description(f'Building {self.build_plan.active_image_count} images.<br>')
            util.update_run_title(f'[{self.build_plan.active_image_count}] images')

        elif self.build_plan.image_build_strategy == BuildStrategy.ONLY:
            # Filter image_list to only include images that exist in the group
            self.build_plan.images_included = [img for img in self.image_list if img in self.group_images]
            self.build_plan.images_excluded = []

            # Warn if any requested images don't exist in the group
            non_existent_requested = [img for img in self.image_list if img not in self.group_images]
            if non_existent_requested:
                self.logger.warning(
                    'Requested images do not exist in the group and will be skipped: %s',
                    ', '.join(non_existent_requested),
                )

            n_images = len(self.build_plan.images_included)
            if n_images == 0:
                util.update_run_title('[NO IMAGES]')
                util.update_run_description(
                    'No images to build (all requested images were filtered out as non-payload).<br>'
                )
            elif n_images == 1:
                util.update_run_title(f'[{self.build_plan.images_included[0]}]')
                util.update_run_description(f'Building image {self.build_plan.images_included[0]}.<br>')
            elif n_images <= 10:
                util.update_run_title(f'[{n_images} images]')
                util.update_run_description(f'Building images {", ".join(self.build_plan.images_included)}.<br>')
            else:
                util.update_run_title(f'[{n_images} images]')
                util.update_run_description(f'Building {n_images} images.<br>')

        else:  # build_plan.build_strategy == BuildStrategy.EXCEPT
            self.build_plan.images_included = []
            # Filter exclusion list to only include payload images
            self.build_plan.images_excluded = [img for img in self.image_list if img in self.group_images]

            n_images = self.build_plan.active_image_count - len(self.build_plan.images_excluded)
            util.update_run_title(f'[{n_images} images]')
            if len(self.build_plan.images_excluded) <= 10:
                util.update_run_description(
                    f'Building all images except {",".join(self.build_plan.images_excluded)}.<br>'
                )
            else:
                util.update_run_description(f'Building {n_images} images.<br>')

    async def rebase_and_build_images(self):
        await self.rebase_images(f"v{self.version}.0", self.release)
        await self.detect_embargoed_builds()
        await self.build_images()

    async def rebase_images(self, version: str, input_release: str):
        # If no images are being built, skip the rebase step
        if not self.building_images():
            self.logger.warning('No images will be rebased')
            return

        self.logger.info(f"Rebasing images for OCP {self.version} with release {self.release}")

        cmd = self._doozer_base_command.copy()
        cmd.append('--latest-parent-version')
        cmd.extend(self.include_exclude_param())
        cmd.extend(
            [
                'images:okd',
                'rebase',
                f'--version={version}',
                f'--release={input_release}',
                f"--message='Updating Dockerfile version and release {version}-{input_release}'",
                f'--image-repo={OKD_DEFAULT_IMAGE_REPO}',
            ]
        )

        if not self.runtime.dry_run:
            cmd.append('--push')

        try:
            await exectools.cmd_assert_async(cmd)

        except ChildProcessError as error:
            tekton.record_pipeline_warning(f'Rebase command failed: {error}')

        finally:
            await self.handle_rebase_failures()

    async def handle_rebase_failures(self):
        state = self.load_state_yaml()

        # Some images failed to rebase: log them, and track them in Redis
        self.rebase_failures = [
            image
            for image, image_state in state['images:okd:rebase']['images'].items()
            if image_state.get('status') == 'failure'
        ]

        if self.rebase_failures:
            tekton.record_pipeline_warning(f'Rebase failures: {", ".join(self.rebase_failures)}')
            self.logger.warning(
                f'Following images failed to rebase and won\'t be built: {",".join(self.rebase_failures)}'
            )
            if len(self.rebase_failures) <= 10:
                util.update_run_description(f'Rebase failures: {", ".join(self.rebase_failures)}<br>')
            else:
                util.update_run_description(f'Rebase failures: {len(self.rebase_failures)} images.<br>')

        # OKD disabled images have not been rebased and must not be built
        skipped_images = [
            image
            for image, image_state in state['images:okd:rebase']['images'].items()
            if image_state.get('status') == 'skipped'
        ]
        if skipped_images:
            self.logger.warning(
                f'Following images are disabled in OKD and have not been rebased: {",".join(skipped_images)}'
            )
            if len(skipped_images) <= 10:
                util.update_run_description(f'Skipped images: {", ".join(skipped_images)}<br>')
            else:
                util.update_run_description(f'Skipped {len(skipped_images)} images.<br>')

        # Update rebase fail counters in Redis
        rebase_counter_context = RebaseCounterContext(
            group=f"okd-{self.version}",
            assembly=self.assembly,
            build_variant=BuildVariant.OKD,
            jenkins_url=os.getenv("BUILD_URL"),
            image_build_strategy=self.build_plan.image_build_strategy,
            group_images=self.group_images,
            requested_images=[],
            images_excluded=self.build_plan.images_excluded,
            state_path=Path(self.runtime.doozer_working, "state.yaml"),
            rebase_state_key="images:okd:rebase",
            reset_counter=reset_fail_counter,
            increment_counter=increment_fail_counter,
            failed_images=self.rebase_failures,
        )
        await update_rebase_fail_counters(
            context=rebase_counter_context,
        )

        # Exclude images that were skipped or failed during rebase from the build step
        if self.build_plan.image_build_strategy == BuildStrategy.ALL:
            # Move from building all to excluding failed images
            self.build_plan.image_build_strategy = BuildStrategy.EXCEPT
            self.build_plan.images_excluded = self.rebase_failures + skipped_images

        elif self.build_plan.image_build_strategy == BuildStrategy.ONLY:
            # Remove failed images from included ones
            self.build_plan.images_included = [
                i for i in self.build_plan.images_included if i not in self.rebase_failures + skipped_images
            ]

        else:  # strategy = EXCLUDE
            # Append failed images to excluded ones
            self.build_plan.images_excluded.extend(self.rebase_failures + skipped_images)

    async def build_images(self):
        if not self.building_images():
            self.logger.warning('No images will be built')
            return

        embargoed_names = []

        # Exclude embargoed images from the build
        if self.embargoed_builds:
            embargoed_names = [img['name'] for img in self.embargoed_builds]
            self.logger.info(
                'Excluding %d embargoed images from build: %s', len(embargoed_names), ', '.join(embargoed_names)
            )

            # Add embargoed images to the exclusion list
            if self.build_plan.image_build_strategy == BuildStrategy.ALL:
                # Switch to EXCEPT strategy and exclude embargoed images
                self.build_plan.image_build_strategy = BuildStrategy.EXCEPT
                self.build_plan.images_excluded = embargoed_names
            elif self.build_plan.image_build_strategy == BuildStrategy.ONLY:
                # Remove embargoed images from the include list
                self.build_plan.images_included = [
                    img for img in self.build_plan.images_included if img not in embargoed_names
                ]
            elif self.build_plan.image_build_strategy == BuildStrategy.EXCEPT:
                # Add embargoed images to existing exclusion list
                self.build_plan.images_excluded.extend(embargoed_names)

        # The build plan may have contained only embargoed images. Check again after
        # removing them so an empty --images value cannot cause Doozer to build all
        # images by default.
        if not self.building_images():
            self.logger.warning('No non-embargoed images will be built')
            return

        self.logger.info(f'Building images for OCP {self.version} with release {self.release}')

        cmd = self._doozer_base_command.copy()

        cmd.append('--latest-parent-version')
        cmd.extend(self.include_exclude_param())
        if embargoed_names:
            # Doozer may add dependent images to its runtime image map while
            # processing the explicit --images list. Keep the embargoed names
            # available to the Doozer build command so those dependents can be
            # filtered after expansion too.
            cmd.append(f'--exclude={",".join(embargoed_names)}')
        cmd.extend(
            [
                'beta:images:konflux:build',
                '--network-mode=open',
                '--konflux-namespace=ocp-art-tenant',
                f'--image-repo={OKD_DEFAULT_IMAGE_REPO}',
            ]
        )

        if self.konflux_kubeconfig:
            cmd.extend(['--konflux-kubeconfig', self.konflux_kubeconfig])

        if self.plr_template:
            plr_template_owner, plr_template_branch = (
                self.plr_template.split('@') if self.plr_template else ['openshift-priv', 'main']
            )
            plr_template_url = KONFLUX_IMAGE_BUILD_PLR_TEMPLATE_URL_FORMAT.format(
                owner=plr_template_owner, branch_name=plr_template_branch
            )
            cmd.extend(['--plr-template', plr_template_url])

        if self.runtime.dry_run:
            cmd.append('--dry-run')

        # Add build priority. Can be a str between "1" (highest priority) - "10" or "auto"
        self.logger.info(f"Using build priority: {self.build_priority}")
        cmd.extend(['--build-priority', self.build_priority])

        self.logger.info('Running command: %s', ' '.join(cmd))

        try:
            await exectools.cmd_assert_async(cmd)

        except ChildProcessError as error:
            tekton.record_pipeline_warning(f'Build command failed: {error}')

        finally:
            await self.handle_built_images()

    async def handle_built_images(self):
        record_log = self.parse_record_log()
        if not record_log:
            self.logger.error('record.log not found!')
            tekton.record_pipeline_warning('record.log not found; image build results are unavailable')
            return

        self.built_images = [
            {
                'name': entry['name'],
                'nvr': entry['nvrs'],
                'image_pullspec': entry.get('image_pullspec'),
                'image_tag': entry.get('image_tag'),
            }
            for entry in record_log.get('image_build_okd', [])
            if not int(entry['status'])
        ]
        if self.built_images:
            self.logger.info('Built images: %s', self.built_images)
            if len(self.built_images) <= 10:
                util.update_run_description(
                    f'Built images: {", ".join([image["name"] for image in self.built_images])}<br>'
                )
            else:
                util.update_run_description(f'Built {len(self.built_images)} images.<br>')

        failed_images = [entry['name'] for entry in record_log.get('image_build_okd', []) if int(entry['status'])]
        if failed_images:
            tekton.record_pipeline_warning(f'Build failures: {", ".join(failed_images)}')
            if len(failed_images) <= 10:
                util.update_run_description(f'Build failures: {", ".join(failed_images)}<br>')
            else:
                util.update_run_description(f'Build failures: {len(failed_images)} images<br>')

        failed_entries = {
            entry['name']: entry for entry in record_log.get('image_build_okd', []) if int(entry['status'])
        }
        await update_build_fail_counters(
            context=BuildFailCounterContext(
                group=f"okd-{self.version}",
                assembly=self.assembly,
                build_variant=BuildVariant.OKD,
                jenkins_url=os.getenv("BUILD_URL"),
                built_images=[image['name'] for image in self.built_images],
                failed_images=failed_images,
                failed_entries=failed_entries,
                reset_counter=reset_fail_counter,
                increment_counter=increment_fail_counter,
                build_only=True,
            )
        )

    async def detect_embargoed_builds(self):
        """
        Detect embargoed builds by checking the private_fix flag set during rebase.
        Embargoed images are identified and will be excluded from the build plan.

        This prevents the accidental release of security fixes from openshift-priv repos
        that have not yet been published to the public openshift repos.

        CRITICAL: If embargo status cannot be determined, the pipeline will fail-safe and crash
        rather than risk releasing embargoed content.
        """
        # If no images are being built (filtered out or excluded), skip embargo detection
        if not self.building_images():
            self.logger.info('No images will be built; skipping embargo detection')
            return

        # Load state.yaml
        try:
            state = self.load_state_yaml()
        except FileNotFoundError:
            # This shouldn't happen if building_images() is True, but handle it gracefully
            self.logger.warning('No state.yaml found but images should be built; skipping embargo detection')
            return

        # Fail-safe: if we're building images but state.yaml has no rebase results, crash
        if 'images:okd:rebase' not in state:
            raise RuntimeError(
                'EMBARGO SAFETY: Images should be built but state.yaml has no rebase results. '
                'Cannot determine embargo status - pipeline must abort to prevent accidental release of embargoed content.'
            )

        rebase_results = state['images:okd:rebase'].get('images', {})
        if not rebase_results:
            raise RuntimeError(
                'EMBARGO SAFETY: Cannot determine embargo status - rebase results are empty. '
                'Pipeline must abort to prevent accidental release of embargoed content.'
            )

        self.logger.info('Checking %d rebased images for embargoed content...', len(rebase_results))

        embargoed_builds = []

        for image_name, image_state in rebase_results.items():
            # Skip failed or skipped images
            if image_state['status'] != 'success':
                continue

            # Check if this image contains private fixes
            if image_state['private_fix']:
                self.logger.warning(
                    'EMBARGO DETECTED: Image %s contains private fixes and will NOT be built or released to public OKD',
                    image_name,
                )
                embargoed_builds.append({'name': image_name})

        if not embargoed_builds:
            self.logger.info('No embargoed images detected; all rebased images are safe for public release')
            return

        self.embargoed_builds = embargoed_builds
        embargoed_names = [img['name'] for img in embargoed_builds]

        # Log summary
        self.logger.warning(
            'Detected %d embargoed images that will be excluded from public OKD release: %s',
            len(embargoed_builds),
            ', '.join(embargoed_names),
        )

        # Update Jenkins description
        if len(embargoed_builds) <= 10:
            warning_msg = (
                f'<span style="color:red;font-weight:bold">⚠️ EMBARGOED IMAGES EXCLUDED: '
                f'{", ".join(embargoed_names)}</span><br>'
            )

        else:
            warning_msg = f'<span style="color:red;font-weight:bold">⚠️ {len(embargoed_builds)} EMBARGOED IMAGES EXCLUDED FROM BUILD</span><br>'

        util.update_run_description(warning_msg)

    def _get_payload_tag_name(self, image_distgit_key: str, image_metadata: dict) -> str:
        """
        Get the payload tag name for an image, honoring the payload_name config.
        Checks okd.payload_name first (takes precedence), then payload_name.
        """
        # Check for okd.payload_name override (highest precedence)
        okd_payload_name = image_metadata.get('okd', {}).get('payload_name')
        if okd_payload_name:
            return okd_payload_name

        # Check for payload_name config
        payload_name = image_metadata.get('payload_name')
        if payload_name:
            return payload_name

        # Final fallback: derive from the image name
        image_name = image_metadata.get('name', '')
        if image_name:
            # Extract short name from full image name (e.g., "openshift/ose-foo" -> "ose-foo")
            image_name_short = image_name.split('/')[-1]
        else:
            # Use distgit key as fallback
            image_name_short = image_distgit_key

        # Strip "ose-" prefix if present
        if image_name_short.startswith('ose-'):
            return image_name_short[4:]
        return image_name_short

    async def _get_arch_pullspec(self, manifest_list_pullspec: str, go_arch: str) -> Optional[str]:
        """
        Resolve an architecture-specific pullspec from a multi-arch manifest list.

        Uses an empty registry config to force anonymous pull, preventing existing
        credentials (e.g. QUAY_AUTH_FILE for openshift-release-dev) from interfering
        with access to public Konflux repos.

        Arg(s):
            manifest_list_pullspec (str): Multi-arch manifest list pullspec (digest-pinned).
            go_arch (str): Go-style architecture name (e.g. 'arm64', 'amd64').
        Return Value(s):
            str: Architecture-specific pullspec, or None if resolution fails.
        """
        try:
            with tempfile.NamedTemporaryFile(mode='w', suffix='.json') as f:
                f.write('{}')
                f.flush()
                image_info = await oc_image_info_for_arch_async(
                    manifest_list_pullspec, go_arch=go_arch, registry_config=f.name
                )
            arch_digest = image_info.get('digest')
            if not arch_digest:
                self.logger.warning('No %s digest found in manifest list %s', go_arch, manifest_list_pullspec)
                return None
            # Construct arch-specific pullspec: keep registry/repo, replace digest
            base = manifest_list_pullspec.split('@')[0]
            return f'{base}@{arch_digest}'
        except Exception as e:
            self.logger.warning('Failed to resolve %s pullspec from %s: %s', go_arch, manifest_list_pullspec, e)
            return None

    @alru_cache
    async def _get_current_pod_pullspec(self, namespace: str, is_name: str) -> Optional[str]:
        """
        Look up the pullspec currently tagged as 'pod' in an imagestream. Used to find
        the last-known-good 'pod' image to serve as a placeholder when a component has
        no image for a given arch.

        Cached per pipeline instance: every missing-arch image in a run would
        otherwise trigger the same 'oc get istag' call.
        """
        cmd = self._ci_oc_command() + [
            'get',
            'istag',
            '-n',
            namespace,
            f'{is_name}:{POD_PLACEHOLDER_TAG}',
            '-o',
            'jsonpath={.image.dockerImageReference}',
        ]
        rc, out, _ = await exectools.cmd_gather_async(cmd, check=False)
        if rc != 0 or not out.strip():
            return None
        return out.strip()

    async def update_imagestreams(self):
        """
        Update static OKD imagestreams with successfully built images:
          scos-{version}-art            - amd64-specific pullspecs (x86_64)
          scos-{version}-art-{suffix}   - arch-specific pullspecs for each non-x86 arch
        """

        if self.assembly != 'stream':
            self.logger.info('Assembly is not "stream"; skipping imagestream updates')
            return

        if not self.built_images:
            self.logger.warning('No images were successfully built; skipping imagestream updates')
            return

        # Derive the arch-specific imagestream names
        is_base_name = f'scos-{self.version}-art'
        non_x86_arches = [arch for arch in OKD_ARCHES if arch != 'x86_64']
        arch_imagestreams = {}
        for arch in non_x86_arches:
            suffix = go_suffix_for_arch(arch)
            go_arch = go_arch_for_brew_arch(arch)
            arch_namespace = f'{self.imagestream_namespace}{suffix}'
            arch_is_name = f'{is_base_name}{suffix}'
            arch_imagestreams[arch] = {
                'go_arch': go_arch,
                'namespace': arch_namespace,
                'is_name': arch_is_name,
            }

        if self.runtime.dry_run:
            arch_is_names = [info['is_name'] for info in arch_imagestreams.values()]
            all_is_names = [is_base_name] + arch_is_names
            self.logger.info(
                '[DRY RUN] Would update imagestreams %s',
                ', '.join(
                    f'{self.imagestream_namespace}/{n}' if n == is_base_name else f'{info["namespace"]}/{n}'
                    for n, info in zip(
                        [is_base_name] + arch_is_names,
                        [{'namespace': self.imagestream_namespace}] + list(arch_imagestreams.values()),
                    )
                ),
            )
            self.logger.info('[DRY RUN] Would tag %d images into %s', len(self.built_images), ', '.join(all_is_names))
            return

        # Load image metadata from ocp-build-data to get payload tag names
        self.logger.info('Loading image metadata to resolve payload tag names')
        # Derive the data directory name from the data_path URL, matching
        # the logic in artcommonlib/gitdata.py GitData.clone_data().
        data_url = urllib.parse.urlparse(self.data_path)
        data_name = os.path.splitext(os.path.basename(data_url.path))[0]
        ocp_build_data_path = Path(self.runtime.doozer_working) / data_name / 'images'

        env = os.environ.copy()
        successful_tags = []
        failed_tags = []
        updated_imagestreams = set()

        for image in self.built_images:
            # Load image metadata file
            image_name = image['name']
            yaml_file = ocp_build_data_path / f'{image_name}.yml'

            try:
                with open(yaml_file) as f:
                    image_metadata = yaml.safe_load(f)

            except Exception as e:
                self.logger.warning('Failed to load metadata for %s: %s. Using image name as tag.', image_name, e)
                failed_tags.append(image_name)
                continue

            # Determine payload tag name
            # Tag payload images and base_only images (which other images depend on)
            is_payload = image_metadata.get('for_payload', False)
            is_base_only = image_metadata.get('base_only', False)
            if not (is_payload or is_base_only):
                self.logger.debug('Skipping non-payload, non-base image %s from imagestream tagging', image_name)
                continue

            payload_tag = self._get_payload_tag_name(image_name, image_metadata)
            image_pullspec = image.get('image_pullspec')
            image_tag = image.get('image_tag')

            if not image_pullspec or not image_tag:
                self.logger.warning('Image %s missing pullspec or tag; skipping', image_name)
                failed_tags.append(image_name)
                continue

            # Resolve amd64-specific pullspec from manifest list and tag into primary imagestream
            amd64_pullspec = await self._get_arch_pullspec(image_pullspec, go_arch_for_brew_arch('x86_64'))
            if not amd64_pullspec:
                self.logger.warning('Could not resolve amd64 pullspec for %s; skipping', image_name)
                failed_tags.append(image_name)
                continue

            target = f'{self.imagestream_namespace}/{is_base_name}:{payload_tag}'
            try:
                await self._tag_image_to_stream(source_pullspec=amd64_pullspec, target_tag=target, env=env)
                self.logger.info('Tagged %s amd64 into %s', image_name, target)
                successful_tags.append(image_name)
                updated_imagestreams.add(f'{self.imagestream_namespace}/{is_base_name}')
            except Exception as e:
                self.logger.warning('Failed to tag %s into imagestream: %s', image_name, e)
                failed_tags.append(image_name)
                continue

            # Tag arch-specific pullspecs into per-arch imagestreams
            for arch, info in arch_imagestreams.items():
                arch_pullspec = await self._get_arch_pullspec(image_pullspec, info['go_arch'])
                if not arch_pullspec and payload_tag != POD_PLACEHOLDER_TAG:
                    # No image for this arch (e.g. not built for it): fall back to whatever
                    # 'pod' image is already tagged here, so the imagestream still carries
                    # a complete set of tags for this arch.
                    arch_pullspec = await self._get_current_pod_pullspec(info['namespace'], info['is_name'])
                    if arch_pullspec:
                        self.logger.warning(
                            'No %s image for %s; using existing pod placeholder for this tag',
                            info['go_arch'],
                            image_name,
                        )

                if arch_pullspec:
                    arch_target = f'{info["namespace"]}/{info["is_name"]}:{payload_tag}'
                    try:
                        await self._tag_image_to_stream(source_pullspec=arch_pullspec, target_tag=arch_target, env=env)
                        self.logger.info('Tagged %s %s into %s', image_name, info['go_arch'], arch_target)
                        updated_imagestreams.add(f'{info["namespace"]}/{info["is_name"]}')
                    except Exception as e:
                        failed_tags.append(f"{image_name} ({info['go_arch']})")
                        self.logger.warning('Failed to tag %s %s into imagestream: %s', image_name, info['go_arch'], e)
                else:
                    failed_tags.append(f"{image_name} ({info['go_arch']})")
                    self.logger.warning(
                        'Skipping %s imagestream tag for %s: could not resolve %s pullspec and no pod placeholder available',
                        info['go_arch'],
                        image_name,
                        info['go_arch'],
                    )

        # Update Jenkins description with results — only report imagestreams actually updated
        if successful_tags and updated_imagestreams:
            is_list = ', '.join(sorted(updated_imagestreams))
            success_msg = f'Updated {is_list} with {len(successful_tags)} images'
            util.update_run_description(f'{success_msg}<br>')
            self.logger.info(success_msg)

        if failed_tags:
            failure_msg = f'Imagestream update failures: {", ".join(failed_tags)}'
            tekton.record_pipeline_warning(failure_msg)
            util.update_run_description(f'{failure_msg}<br>')
            self.logger.warning(failure_msg)

    def _ci_oc_command(self) -> list[str]:
        command = ['oc']
        if self.ci_kubeconfig:
            command.extend(['--kubeconfig', self.ci_kubeconfig])
        return command

    async def _tag_image_to_stream(self, source_pullspec: str, target_tag: str, env: dict):
        """
        Helper method to tag an image into an imagestream.

        Arg(s):
            source_pullspec (str): Full pullspec of source image
            target_tag (str): Target in format 'namespace/imagestream:tag'
            env (dict): Environment variables for oc command
        """
        cmd = self._ci_oc_command() + [
            'tag',
            '--import-mode=PreserveOriginal',
            '--',
            source_pullspec,
            target_tag,
        ]

        self.logger.debug('Running: %s', ' '.join(cmd))
        await exectools.cmd_assert_async(cmd, env=env, stdout=sys.stderr)

    def parse_record_log(self) -> Optional[dict]:
        record_log_path = Path(self.runtime.doozer_working, 'record.log')
        if not record_log_path.exists():
            return None

        with record_log_path.open('r') as file:
            record_log: dict = record_util.parse_record_log(file)
            return record_log

    def building_images(self):
        """
        Returns True if images are being built, False otherwise.
        """

        # If no payload images exist in the group, no images will be built
        if not self.group_images:
            return False

        # If the build strategy is NONE, no images will be built
        if self.build_plan.image_build_strategy == BuildStrategy.NONE:
            return False

        # If the build strategy is ONLY but no images are included, no images will be built
        if self.build_plan.image_build_strategy == BuildStrategy.ONLY and not self.build_plan.images_included:
            return False

        # If the build strategy is EXCEPT and all images are excluded, no images will be built
        if self.build_plan.image_build_strategy == BuildStrategy.EXCEPT:
            images_to_build = [img for img in self.group_images if img not in self.build_plan.images_excluded]
            if not images_to_build:
                return False

        # Otherwise, images will be built
        return True

    def include_exclude_param(self):
        """
        Returns the include/exclude parameters for the Doozer command based on the image build strategy.
        Note: self.group_images contains all enabled OKD images (including base/parent images).
        images_included/images_excluded have already been filtered in check_building_images()
        to only contain images that exist in the group.
        """

        build_strategy = self.build_plan.image_build_strategy
        includes = self.build_plan.images_included
        excludes = self.build_plan.images_excluded

        if build_strategy == BuildStrategy.ALL:
            # Must explicitly pass filtered payload images to doozer
            return [f'--images={",".join(self.group_images)}']

        elif build_strategy == BuildStrategy.ONLY:
            # images_included already filtered to payload-only in check_building_images()
            if not includes:
                # No images to build
                return []
            return [f'--images={",".join(includes)}']

        elif build_strategy == BuildStrategy.EXCEPT:
            # Calculate: payload images minus excluded ones
            images_to_build = [img for img in self.group_images if img not in excludes]
            if not images_to_build:
                # All images excluded
                return []
            return [f'--images={",".join(images_to_build)}']

        else:  # BuildStrategy.NONE
            raise ValueError(f'Invalid build strategy: {build_strategy}')

    def finalize(self):

        state = self.load_state_yaml()
        if state.get('status') != STATE_PASS:
            if tekton.is_tekton_context():
                tekton.record_pipeline_warning(f"OKD execution finished with status {state.get('status', 'unknown')}")
                return
            sys.exit(1)

        # Keep Jenkins' nonzero exit behavior; Tekton has already recorded the warning.
        if self.rebase_failures:
            self.logger.warning(f'Pipeline completed but {len(self.rebase_failures)} image(s) failed to rebase')
            if tekton.is_tekton_context():
                tekton.record_pipeline_warning(f'Rebase failures: {", ".join(self.rebase_failures)}')
                return
            sys.exit(1)

    def load_state_yaml(self) -> dict:
        with open(f'{self.runtime.doozer_working}/state.yaml') as state_yaml:
            return yaml.safe_load(state_yaml)


@cli.command("okd", help="A pipeline to build images with Konflux for OKD")
@click.option(
    '--image-build-strategy',
    required=True,
    type=click.Choice(['all', 'none', 'only', 'except'], case_sensitive=False),
    help='Which images are candidates for building? "only/except" refer to the --image-list param',
)
@click.option(
    '--image-list',
    required=True,
    help='Comma/space-separated list to include/exclude per --image-build-strategy (e.g. logging-kibana5,openshift-jenkins-2)',
)
@click.option('--assembly', required=True, help='The name of an assembly to rebase & build for')
@click.option(
    '--data-path',
    required=False,
    default=OCP_BUILD_DATA_URL,
    help='ocp-build-data fork to use (e.g. assembly definition in your own fork)',
)
@click.option('--data-gitref', required=False, default='', help='Doozer data path git [branch / tag / sha] to use')
@click.option('--version', required=True, help='OCP version to build, e.g. 4.21')
@click.option(
    '--ignore-locks',
    is_flag=True,
    default=False,
    help='Do not wait for other builds in this version to complete (use only if you know they will not conflict)',
)
@click.option(
    '--plr-template',
    required=False,
    default='',
    help='Override the Pipeline Run template commit from openshift-priv/art-konflux-template; format: <owner>@<branch>',
)
@click.option(
    '--build-priority',
    type=str,
    metavar='PRIORITY',
    default='10',
    required=False,
    help='Kueue build priority. Use "auto" for automatic resolution from image/group config, or specify a number 1-10 (where 1 is highest priority). Takes precedence over group and image config settings.',
)
@click.option(
    '--imagestream-namespace',
    required=False,
    default='origin',
    help='Namespace for OKD imagestream updates (default: origin)',
)
@click.option('--ci-kubeconfig', default=None, help='Kubeconfig for app.ci imagestream operations only')
@pass_runtime
@click_coroutine
@tekton.with_pipeline_warnings("art.openshift.io/okd-warning")
async def okd(
    runtime: Runtime,
    image_build_strategy: str,
    image_list: Optional[str],
    assembly: str,
    data_path: Optional[str],
    data_gitref: Optional[str],
    version: str,
    ignore_locks: bool,
    plr_template: str,
    build_priority: Optional[str],
    imagestream_namespace: str,
    ci_kubeconfig: Optional[str],
):
    if tekton.is_tekton_context() and not ci_kubeconfig:
        raise click.UsageError("--ci-kubeconfig is required for OKD builds in Tekton")

    lock_identifier = locks.get_run_lock_owner()

    pipeline = KonfluxOkdPipeline(
        runtime=runtime,
        image_build_strategy=image_build_strategy,
        image_list=image_list,
        assembly=assembly,
        data_path=data_path,
        data_gitref=data_gitref,
        version=version,
        ignore_locks=ignore_locks,
        plr_template=plr_template,
        lock_identifier=lock_identifier,
        build_priority=build_priority,
        imagestream_namespace=imagestream_namespace,
        ci_kubeconfig=ci_kubeconfig,
    )

    if ignore_locks:
        await pipeline.run()
    else:
        await locks.run_with_lock(
            coro=pipeline.run(),
            lock=Lock.BUILD_OKD,
            lock_name=Lock.BUILD_OKD.value.format(version=version),
            lock_id=lock_identifier,
        )
