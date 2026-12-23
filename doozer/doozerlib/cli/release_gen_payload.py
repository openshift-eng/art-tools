import asyncio
import hashlib
import json
import logging
import os
import re
import sys
import traceback
from datetime import datetime, timedelta, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, NamedTuple, Optional, Set, Tuple, cast
from unittest.mock import MagicMock

import aiofiles
import aiohttp
import click
import nest_asyncio
import openshift_client as oc
import yaml
from artcommonlib import exectools, rhcos
from artcommonlib.arch_util import brew_arch_for_go_arch, go_arch_for_brew_arch, go_suffix_for_arch
from artcommonlib.assembly import (
    AssemblyIssue,
    AssemblyIssueCode,
    AssemblyTypes,
    assembly_basis,
    assembly_basis_event,
    assembly_is_private,
)
from artcommonlib.constants import (
    COREOS_RHEL10_STREAMS,
    PRIVATE_RELEASE_IMAGE_REPO,
)
from artcommonlib.exectools import manifest_tool
from artcommonlib.format_util import red_print
from artcommonlib.konflux.package_rpm_finder import PackageRpmFinder
from artcommonlib.model import Model
from artcommonlib.rhcos import RhcosMissingContainerException
from artcommonlib.rpm_utils import parse_nvr
from artcommonlib.telemetry import start_as_current_span_async
from artcommonlib.util import (
    convert_remote_git_to_https,
    get_art_prod_image_repo_for_version,
    oc_image_info_for_arch,
    uses_konflux_imagestream_override,
)
from elliottlib.util import chunk
from opentelemetry import trace
from tenacity import retry, stop_after_attempt, wait_exponential, wait_fixed

from doozerlib.assembly_inspector import AssemblyInspector
from doozerlib.brew import KojiWrapperMetaReturn
from doozerlib.build_info import (
    BuildRecordInspector,
    ImageInspector,
    KonfluxBuildRecordInspector,
)
from doozerlib.cli import cli, click_coroutine, pass_runtime
from doozerlib.cli.release_gen_assembly import GenAssemblyCli
from doozerlib.exceptions import DoozerFatalError
from doozerlib.image import ImageMetadata
from doozerlib.rhcos import RHCOSBuildInspector
from doozerlib.runtime import Runtime
from doozerlib.util import (
    check_nightly_exists,
    extract_version_fields,
    find_manifest_list_sha,
    get_nightly_pullspec,
    isolate_git_commit_in_release,
    isolate_nightly_name_components,
    what_is_in_master,
)

TRACER = trace.get_tracer(__name__)
logger = logging.getLogger(__name__)


async def check_multi_nightly_exists_for_model(model_nightly_name: str) -> bool:
    """
    Check if a multi-arch nightly payload already exists that corresponds to a model nightly.

    This function constructs the expected multi nightly name from a model (e.g., amd64) nightly
    and checks if it already exists in the multi release controller.

    :param model_nightly_name: Source nightly name (e.g., '4.21.0-0.nightly-2025-11-12-194750')
    :return: True if the corresponding multi payload already exists, False otherwise
    """
    # Extract version from model nightly
    major_minor, _, _ = isolate_nightly_name_components(model_nightly_name)

    # Extract timestamp from model nightly (last 4 parts: YYYY-MM-DD-HHMMSS)
    parts = model_nightly_name.split('-')
    if len(parts) >= 6:
        multi_ts = '-'.join(parts[-4:])
    else:
        return False

    # Construct expected multi nightly name
    target_multi_name = f"{major_minor}.0-0.nightly-multi-{multi_ts}"

    # Check if it exists using the generalized function
    return await check_nightly_exists(target_multi_name, private_nightly=False)


class RepositoryType(Enum):
    PRIVATE = 0
    PUBLIC = 1


@cli.command("release:gen-payload", short_help="Mirror release images to quay and release-controller")
@click.option(
    "--is-name", metavar="NAME", required=False, help="ImageStream .metadata.name value. For example '4.2-art-latest'"
)
@click.option(
    "--is-namespace",
    metavar="NAMESPACE",
    required=False,
    help="ImageStream .metadata.namespace value. For example 'ocp'",
)
@click.option(
    "--organization",
    metavar="ORGANIZATION",
    required=False,
    default="openshift-release-dev",
    help="Quay ORGANIZATION to mirror into.\ndefault=openshift-release-dev",
)
@click.option(
    "--repository",
    metavar="REPO",
    required=False,
    default=None,
    help="Quay REPOSITORY in ORGANIZATION to mirror into. If not specified, computed from OCP version (e.g., ocp-v5.0-art-dev for OCP 5.x)",
)
@click.option(
    "--private-repository",
    metavar="REPO",
    required=False,
    default=None,
    help="Private Quay REPOSITORY in ORGANIZATION to mirror into. If not specified, computed from OCP version (e.g., ocp-v5.0-art-dev-priv for OCP 5.x)",
)
@click.option(
    "--release-repository",
    metavar="REPO",
    required=False,
    default="ocp-release-nightly",
    help="Quay REPOSITORY in ORGANIZATION to push release payloads (used for multi-arch)\ndefault=ocp-release-nightly",
)
@click.option(
    "--output-dir",
    metavar="DIR",
    required=False,
    default=".",
    help="Directory into which the mirroring/imagestream artifacts should be written",
)
@click.option(
    "--skip-gc-tagging",
    default=False,
    is_flag=True,
    help="By default, for a named assembly, images will be tagged to prevent garbage collection",
)
@click.option(
    "--exclude-arch",
    metavar="ARCH",
    required=False,
    multiple=True,
    help="Architecture (brew nomenclature) to exclude from payload generation",
)
@click.option(
    "--emergency-ignore-issues",
    default=False,
    is_flag=True,
    help="If you must get this command to permit an assembly despite issues. Only supported for type: stream. Do not use without approval.",
)
@click.option("--apply", default=False, is_flag=True, help="Perform mirroring and imagestream updates.")
@click.option(
    "--apply-multi-arch",
    default=False,
    is_flag=True,
    help="Also create a release payload for multi-arch/heterogeneous clusters.",
)
@click.option(
    "--moist-run",
    default=False,
    is_flag=True,
    help="Mirror and determine tags but do not actually update imagestreams.",
)
@click.option(
    "--embargo-permit-ack",
    default=False,
    is_flag=True,
    help="Allow embargoed builds to sync publicly in named assemblies",
)
@click.option(
    "--multi-model",
    metavar="SPEC",
    required=False,
    help="Model nightly to introspect and create multi-arch payload from. "
    "Accepts either a direct nightly name (e.g., '4.21.0-0.nightly-2025-11-12-194750') "
    "or an architecture with offset (e.g., 'amd64:0' for latest amd64 nightly, 'amd64:1' for previous). "
    "Supported architectures: amd64, s390x, ppc64le, arm64.",
)
@click_coroutine
@pass_runtime
async def release_gen_payload(
    runtime: Runtime,
    is_name: str,
    is_namespace: str,
    organization: str,
    repository: str,
    private_repository: str,
    release_repository: str,
    output_dir: str,
    exclude_arch: Tuple[str, ...],
    skip_gc_tagging: bool,
    emergency_ignore_issues: bool,
    apply: bool,
    apply_multi_arch: bool,
    moist_run: bool,
    embargo_permit_ack: bool,
    multi_model: str,
):
    """
Computes a set of imagestream tags which can be assembled into an OpenShift release for this
assembly. The tags may not be valid unless --apply or --moist-run triggers mirroring.

Applying the change will cause the OSBS images to be mirrored into the OpenShift release
repositories on quay.

Applying will also directly update the imagestreams relevant to assembly (e.g. updating
4.9-art-latest for 4.9's stream assembly).

You may provide the namespace and base name for the image streams, or defaults will be used.

The ORGANIZATION and REPOSITORY options are combined into ORGANIZATION/REPOSITORY when preparing for
mirroring.

Generate files for mirroring from registry-proxy (OSBS storage) to our quay registry:

\b
    $ doozer --group=openshift-4.12 release:gen-payload \\
        --is-name=4.12-art-latest

Note that if you use -i to include specific images, you should also include openshift-enterprise-pod
to supply the 'pod' tag. The 'pod' image is used automatically as a payload stand-in for images that
do not build on all arches.

## Validation ##

Additionally we want to check that the following conditions are true for each imagestream being
updated:

* For all architectures built, RHCOS builds must have matching versions of any unshipped RPM they
  include (per-entry os metadata - the set of RPMs may differ between arches, but versions should
  not).
* Any RPMs present in images (including RHCOS) from unshipped RPM builds included in one of our
  candidate tags must exactly version-match the latest RPM builds in those candidate tags (ONLY; we
  never flag what we don't directly ship.)

These checks (and likely more in the future) should run and any failures should
be listed in brief via a "release.openshift.io/inconsistency" annotation on the
relevant image istag (these are publicly visible; ref. https://bit.ly/37cseC1)
and in more detail in state.yaml. The release-controller, per ART-2195, will
read and propagate/expose this annotation in its display of the release image.
    """

    # This will let us make asyncio event loops reentrant; it is useful whenever we need to call asynchronous code
    # from a synchronous function, and there's a chance that another even loop is already running.
    # This has to be done once, so do it right after entering the CLI command
    nest_asyncio.apply()

    # Initialize group config: we need this to determine the canonical builders behavior
    runtime.initialize(config_only=True)

    # For multi-model mode, we don't need to clone sources - just introspect an existing nightly
    if multi_model:
        runtime.initialize(
            mode="both", clone_distgits=False, clone_source=False, prevent_cloning=True, build_system='konflux'
        )
    elif runtime.group_config.canonical_builders_from_upstream and runtime.build_system == 'brew':
        runtime.initialize(mode="both", clone_distgits=True, clone_source=False, prevent_cloning=False)
    else:
        runtime.initialize(mode="both", clone_distgits=False, clone_source=False, prevent_cloning=True)

    # Compute repository names if not specified
    if repository is None:
        major_version = int(runtime.group_config.vars['MAJOR'])
        repository = get_art_prod_image_repo_for_version(major_version, "dev").split("/")[-1]
        runtime.logger.info(f"Repository not specified, using computed value: {repository}")

    if private_repository is None:
        major_version = int(runtime.group_config.vars['MAJOR'])
        private_repository = get_art_prod_image_repo_for_version(major_version, "dev-priv").split("/")[-1]
        runtime.logger.info(f"Private repository not specified, using computed value: {private_repository}")

    await GenPayloadCli(
        runtime,
        is_name or assembly_imagestream_base_name(runtime),
        is_namespace or default_imagestream_namespace_base_name(),
        organization,
        repository,
        private_repository,
        release_repository,
        output_dir,
        exclude_arch,
        skip_gc_tagging,
        emergency_ignore_issues,
        apply,
        apply_multi_arch,
        moist_run,
        embargo_permit_ack,
        multi_model,
    ).run()


def default_imagestream_base_name(version: str, runtime: Runtime) -> str:
    return default_imagestream_base_name_generic(version, runtime.build_system)


def default_imagestream_base_name_generic(version: str, build_system) -> str:
    if uses_konflux_imagestream_override(version) or build_system == 'brew':
        return f"{version}-art-latest"
    else:  # konflux
        return f"{version}-konflux-art-latest"


def assembly_imagestream_base_name(runtime: Runtime) -> str:
    version = runtime.get_minor_version()
    return assembly_imagestream_base_name_generic(
        version, runtime.assembly, runtime.assembly_type, runtime.build_system
    )


def assembly_imagestream_base_name_generic(version, assembly_name, assembly_type, build_system):
    if assembly_name == 'stream' and assembly_type is AssemblyTypes.STREAM:
        return default_imagestream_base_name_generic(version, build_system)
    elif uses_konflux_imagestream_override(version) or build_system == 'brew':
        return f"{version}-art-assembly-{assembly_name}"
    else:  # konflux
        return f"{version}-konflux-art-assembly-{assembly_name}"


def default_imagestream_namespace_base_name() -> str:
    return "ocp"


def payload_imagestream_namespace_and_name(
    base_namespace: str, base_imagestream_name: str, brew_arch: str, private: bool
) -> Tuple[str, str]:
    """
    :return: Returns the imagestream name and namespace to which images
             for the specified CPU arch and privacy mode should be synced.
    """

    arch_suffix = go_suffix_for_arch(brew_arch)
    priv_suffix = "-priv" if private else ""
    namespace = f"{base_namespace}{arch_suffix}{priv_suffix}"
    name = f"{base_imagestream_name}{arch_suffix}{priv_suffix}"
    return namespace, name


async def modify_and_replace_api_object(
    api_obj: oc.APIObject, modifier_func: Callable[[oc.APIObject], Any], backup_file_path: Path, dry_run: bool
):
    """
    Receives an APIObject, archives the current state of that object, runs a modifying method on it,
    archives the new state of the object, and then tries to replace the object on the
    cluster API server.
    :param api_obj: The openshift client APIObject to work with.
    :param modifier_func: A function that will accept the api_obj as its first parameter and make
                          any desired change to that object.
    :param backup_file_path: A Path object that can be used to archive pre & post modification
                             states of the object before triggering the update.
    :param dry_run: Write archive files but do not actually update the imagestream.
    """

    filepath = backup_file_path.joinpath(
        f"replacing-{api_obj.kind()}.{api_obj.namespace()}.{api_obj.name()}.before-modify.json"
    )
    async with aiofiles.open(filepath, mode='w+') as backup_file:
        await backup_file.write(api_obj.as_json(indent=4))

    modifier_func(api_obj)
    api_obj_model = api_obj.model

    # Before replacing api objects on the server, make sure to remove aspects that can
    # confuse subsequent CLI interactions with the object.
    if api_obj_model.metadata.annotations["kubectl.kubernetes.io/last-applied-configuration"]:
        api_obj_model.metadata.annotations.pop("kubectl.kubernetes.io/last-applied-configuration")

    # If server-side metadata is being passed in, remove it before we try to replace the object.
    if api_obj_model.metadata:
        for md in ["creationTimestamp", "generation", "uid"]:
            api_obj_model.metadata.pop(md)

    api_obj_model.pop("status")

    filepath = backup_file_path.joinpath(
        f"replacing-{api_obj.kind()}.{api_obj.namespace()}.{api_obj.name()}.after-modify.json"
    )
    async with aiofiles.open(filepath, mode="w+") as backup_file:
        await backup_file.write(api_obj.as_json(indent=4))

    if not dry_run:
        api_obj.replace()


class PayloadEntry(NamedTuple):
    # Append any issues for the assembly
    issues: List[AssemblyIssue]

    # The final quay.io destination for the single-arch pullspec
    dest_pullspec: str

    # The final quay.io destination for the manifest list the single arch image
    # might belong to. Most images built in brew will have been part of a
    # manifest list, but not all release components (e.g. RHCOS)
    # will be. We reuse manifest lists where possible for heterogeneous
    # release payloads to save time vs building them ourselves.
    dest_manifest_list_pullspec: str = None

    # If the entry is for an image in this doozer group, these values will be set.
    # The image metadata which associated with the payload
    image_meta: Optional[ImageMetadata] = None
    # An inspector associated with the overall brew build (manifest list) found for the release
    build_record_inspector: Optional[BuildRecordInspector] = None
    # The brew build archive (arch specific image) that should be tagged into the payload
    image_inspector: Optional[ImageInspector] = None

    # If the entry is for RHCOS, this value will be set
    rhcos_build: Optional[RHCOSBuildInspector] = None


def exchange_pullspec_tag_for_shasum(tag_pullspec: str, digest: str) -> str:
    """
    Create pullspec with the repo from the (tag-specifying) pullspec plus the given digest.
    """

    # extract repo e.g. quay.io/openshift-release-dev/ocp-v4.0-art-dev:sha256-b056..84b-ml
    #                -> quay.io/openshift-release-dev/ocp-v4.0-art-dev
    output_pullspec: str = tag_pullspec.rsplit(":", 1)[0]
    # return a sha-based pullspec
    return output_pullspec + "@" + digest


_SHA256_TAG_RE = re.compile(r"^sha256-([0-9a-f]{64})$")
_MIRROR_CHUNK_CONCURRENCY = 4


def _same_registry_org(repo_a: str, repo_b: str) -> bool:
    """Return True if two registry repos are distinct repos in the same registry/org."""
    if not repo_a or not repo_b or repo_a == repo_b:
        return False
    parts_a = repo_a.split("/")
    parts_b = repo_b.split("/")
    return len(parts_a) >= 3 and len(parts_b) >= 3 and parts_a[:-1] == parts_b[:-1]


def _to_digest_pullspec(repo: str, tag: str) -> str:
    """Convert a sha256-<hex> pseudo-tag into an immutable @sha256:<hex> pullspec."""
    match = _SHA256_TAG_RE.match(tag)
    if match:
        return f"{repo}@sha256:{match.group(1)}"
    return f"{repo}:{tag}"


class GenPayloadCli:
    """
    An object to encapsulate the CLI inputs, methods, and state for the release:gen-payload command.
    """

    def __init__(
        self,
        # leave these all optional to make testing easier
        runtime: Runtime = None,
        is_name: str = None,
        is_namespace: str = None,
        organization: str = None,
        repository: str = None,
        private_repository: str = None,
        release_repository: str = None,
        output_dir: str = None,
        exclude_arch: Tuple[str] = None,
        skip_gc_tagging: bool = False,
        emergency_ignore_issues: bool = False,
        apply: bool = False,
        apply_multi_arch: bool = False,
        moist_run: bool = False,
        embargo_permit_ack: bool = False,
        multi_model: str = None,
    ):
        self.runtime = runtime
        self.package_rpm_finder = PackageRpmFinder(runtime)
        self.payload_generator = PayloadGenerator(runtime, self.package_rpm_finder)
        self.logger = runtime.logger if runtime else MagicMock()  # in tests, blackhole logs by default
        # release-controller IS to update (modified per arch, privacy)
        self.base_imagestream = (is_namespace, is_name)
        # where in the registry to publish/reference component images and release images
        self.component_repo = (organization, repository)
        self.private_component_repo = (organization, private_repository)
        self.release_repo = (organization, release_repository)

        if output_dir:  # where to output yaml report and backed up IS
            self.output_path = Path(output_dir).absolute()
            self.output_path.mkdir(parents=True, exist_ok=True)

        self.exclude_arch = exclude_arch
        self.skip_gc_tagging = skip_gc_tagging  # do not re-tag custom builds in brew
        self.emergency_ignore_issues = emergency_ignore_issues  # permit any inconsistency
        self.apply = apply  # actually update the IS
        self.apply_multi_arch = apply_multi_arch  # update the "multi" IS as well
        self.moist_run = moist_run  # mirror the images but do not update the IS
        self.multi_model = multi_model  # multi-model spec (e.g., "amd64:0" or full nightly name)
        self.resolved_multi_model_nightly = None  # resolved nightly name after processing multi_model spec

        # store generated payload entries: {arch -> dict of payload entries}
        self.payload_entries_for_arch: Dict[str, Dict[str, PayloadEntry]] = {}
        self.private_payload_entries_for_arch: Dict[str, Dict[str, PayloadEntry]] = {}
        # for gathering issues that are found while evaluating the payload:
        self.assembly_issues: List[AssemblyIssue] = list()
        self._payload_issue_entries: Dict[AssemblyIssue, List[PayloadEntry]] = {}
        self.private_only = False
        self.privacy_modes: List[bool] = [False]
        # do we proceed with this payload after weighing issues against permits?
        self.payload_permitted = False
        # Allows embargoed builds to be released
        self.embargo_permit_ack = embargo_permit_ack
        # Track mismatched siblings.
        # This will be used to prevent syncing out mismatched siblings for development releases per ART-13996
        self.mismatched_siblings = []

    @start_as_current_span_async(TRACER, "releases:gen-payload", record_resources=True)
    async def run(self):
        """
        Main entry point once instantiated with CLI inputs.
        """
        rt = self.runtime
        span = trace.get_current_span()
        span.set_attributes(
            {
                "doozer.group": rt.group,
                "doozer.assembly": str(rt.assembly) if rt.assembly else "",
                "doozer.assembly_type": str(rt.assembly_type),
                "doozer.brew_event": int(rt.brew_event) if rt.brew_event else 0,
                "doozer.arches": sorted(rt.arches),
            }
        )

        self.validate_parameters()
        if rt.assembly_type is AssemblyTypes.OVERLAY:
            # Payloads select existing builds; they do not consume build-time download repositories.
            await rt.overlay_plan.prepare(hold_missing=True, resolve_repos=False)

        # Multi-model mode: use gen-assembly to create assembly definition, then build multi-arch payload
        if self.multi_model:
            # Resolve the multi-model specification (could be 'arch:offset' or direct nightly name)
            resolved_nightly = await self._resolve_multi_model_spec(self.multi_model)
            self.logger.info(f"Resolved multi-model spec '{self.multi_model}' to nightly: {resolved_nightly}")

            # Store the resolved nightly for later use
            self.resolved_multi_model_nightly = resolved_nightly

            # Check if the target multi-arch payload already exists
            if await check_multi_nightly_exists_for_model(resolved_nightly):
                self.logger.info(f"Multi-arch payload for {resolved_nightly} already exists. Exiting successfully.")
                exit(0)

            self.logger.info(f"Multi-model mode: generating assembly definition from {resolved_nightly}")
            assembly_def = await self._create_assembly_from_model(resolved_nightly)

            # Apply the assembly definition to runtime
            self._apply_multi_model_assembly(assembly_def)

            # Automatically permit all issues in multi-model mode since we're modeling an existing tested nightly
            self.emergency_ignore_issues = True
            self.logger.info("Multi-model mode: automatically permitting all issues (emergency_ignore_issues=True)")

            # Now proceed with normal assembly-based multi-arch payload generation
            # Fall through to normal flow below

        # Normal mode: proceed with assembly inspection and validation
        self.logger.info(f"Collecting latest information associated with the assembly: {rt.assembly}")
        with TRACER.start_as_current_span("Calls AssemblyInspector.__init__"):
            assembly_inspector = AssemblyInspector(rt, rt.build_retrying_koji_client())
            await assembly_inspector.initialize(
                lookup_mode='both', rhcos_from_payload=rhcos.is_rhcos_from_art(rt.group_config)
            )

        self.payload_entries_for_arch, self.private_payload_entries_for_arch = await self.generate_payload_entries(
            assembly_inspector
        )

        if rt.assembly_type is AssemblyTypes.OVERLAY:
            self.assembly_issues.extend(rt.overlay_plan.markers())

        if self.multi_model:
            # The model nightly already passed consistency checks in regular build-sync;
            # re-running them here is expensive and can flake without adding value.
            self.payload_permitted = True
            assembly_report: Dict = dict(
                non_release_images=[m.distgit_key for m in rt.get_non_release_image_metas()],
                release_images=[m.distgit_key for m in rt.get_for_release_image_metas()],
                missing_image_builds=[],
                viable=True,
                assembly_issues={},
            )
            self.logger.info("Multi-model mode: skipping assembly consistency checks")
        else:
            assembly_report: Dict = await self.generate_assembly_report(assembly_inspector)

        self.logger.info('\n%s', yaml.dump(assembly_report, default_flow_style=False, indent=2))
        with self.output_path.joinpath("assembly-report.yaml").open(mode="w") as report_file:
            yaml.dump(assembly_report, stream=report_file, default_flow_style=False, indent=2)
        span.set_attribute("doozer.result.report", assembly_report)

        self.assess_assembly_viability()
        await self.sync_payloads()  # even when not permitted, produce what we _would have_ synced

        if self.payload_permitted or self.emergency_ignore_issues:
            exit(0)

        red_print(
            "DO NOT PROCEED WITH THIS ASSEMBLY PAYLOAD -- not all detected issues are permitted.", file=sys.stderr
        )
        exit(1)

    async def _create_assembly_from_model(self, multi_model_nightly: str) -> Dict:
        """
        Use gen-assembly logic to create an assembly definition from a multi-model nightly.
        This reuses all of gen-assembly's proven logic for extracting brew_event,
        RHCOS images, and image overrides.

        :param multi_model_nightly: Nightly name to model
        :return: Assembly definition dict
        """
        rt = self.runtime

        # Multi-model mode only supports Konflux
        if rt.build_system != 'konflux':
            self.logger.warning(
                f"Multi-model mode requires Konflux build system, but runtime is set to '{rt.build_system}'. "
                f"Overriding to 'konflux' for multi-model processing."
            )
            # Override for multi-model processing (not restored - keep as 'konflux' for entire payload generation)
            rt.build_system = 'konflux'

        # Create a temporary assembly name for the multi-model
        # Use a simple name that won't be parsed as a SemVer version
        # Extract just the timestamp part to keep it unique
        parts = multi_model_nightly.split('-')
        timestamp_suffix = '-'.join(parts[-4:]) if len(parts) >= 4 else multi_model_nightly
        multi_model_assembly_name = f"multi_model.{timestamp_suffix}"

        # Create GenAssemblyCli instance to generate the assembly definition
        # Use a dummy release_date to prevent gen-assembly from querying the release schedule
        dummy_release_date = datetime.now(tz=timezone.utc).strftime("%Y-%b-%d")

        gen_assembly = GenAssemblyCli(
            runtime=rt,
            gen_assembly_name=multi_model_assembly_name,
            nightlies=(multi_model_nightly,),  # Single nightly to model from
            standards=(),
            custom=False,  # Not a custom assembly
            in_flight=None,
            previous_list=(),
            auto_previous=False,
            graph_url=None,
            suggestions_url=None,
            gen_microshift=False,
            release_date=dummy_release_date,  # Prevent release schedule lookup
        )

        # Run gen-assembly logic to create the assembly definition
        self.logger.info(f"Running gen-assembly logic to analyze {multi_model_nightly}")
        assembly_def = await gen_assembly.run()

        self.logger.info("Generated assembly definition from multi-model nightly")

        # Don't restore build_system - keep it as 'konflux' for the rest of payload generation
        return assembly_def

    def _apply_multi_model_assembly(self, assembly_def: Dict):
        """
        Apply the multi-model-generated assembly definition to runtime so gen-payload
        can use its normal assembly-based logic.

        :param assembly_def: Assembly definition generated from multi-model nightly
        """
        rt = self.runtime

        # Extract the assembly name from the definition
        multi_model_assembly_name = list(assembly_def['releases'].keys())[0]

        # Fix basis.time format if it's a datetime object (convert to ISO 8601 string)
        assembly_config = assembly_def['releases'][multi_model_assembly_name]['assembly']
        if 'basis' in assembly_config and 'time' in assembly_config['basis']:
            basis_time = assembly_config['basis']['time']
            if isinstance(basis_time, datetime):
                # Convert to ISO 8601 format string
                assembly_config['basis']['time'] = basis_time.isoformat()
                self.logger.info(f"Converted basis.time to ISO format: {assembly_config['basis']['time']}")

        # Update runtime's releases_config with the new assembly
        rt.releases_config.releases[multi_model_assembly_name] = assembly_def['releases'][multi_model_assembly_name]

        # Update runtime to use this assembly
        rt.assembly = multi_model_assembly_name
        # Keep assembly_type as STREAM to avoid SemVer parsing issues
        rt.assembly_type = AssemblyTypes.STREAM

        # CRITICAL: Recalculate assembly_basis_event after changing the assembly
        # Without this, get_latest_build() won't filter to the basis time and will
        # return the absolute latest Konflux builds instead of the builds from the nightly
        rt.assembly_basis_event = assembly_basis_event(
            rt.get_releases_config(), rt.assembly, strict=False, build_system=rt.build_system
        )
        self.logger.info(f"Recalculated assembly_basis_event: {rt.assembly_basis_event}")

        self.logger.info(f"Applied multi-model assembly '{multi_model_assembly_name}' to runtime (as STREAM type)")

    async def _resolve_multi_model_spec(self, multi_model_spec: str) -> str:
        """
        Resolve a multi-model specification to an actual nightly release name.

        Supports two formats:
        1. Direct nightly name: '4.22.0-0.nightly-2025-12-05-101036'
        2. Architecture with offset: 'amd64:0', 's390x:1', 'ppc64le:2', 'arm64:0'

        For format 2, queries the release controller API to find the Nth nightly in the stream.

        :param multi_model_spec: Either a nightly name or 'arch:offset' format
        :return: Resolved nightly name
        """
        # Check if this is an arch:offset specification
        if ':' in multi_model_spec and not multi_model_spec.startswith('4.'):
            parts = multi_model_spec.split(':', 1)
            if len(parts) != 2:
                raise DoozerFatalError(
                    f"Invalid multi-model specification: {multi_model_spec}. Expected 'arch:offset' or nightly name."
                )

            arch, offset_str = parts

            # Validate architecture
            valid_arches = ['amd64', 's390x', 'ppc64le', 'arm64']
            if arch not in valid_arches:
                raise DoozerFatalError(f"Invalid architecture '{arch}'. Must be one of: {valid_arches}")

            # Validate offset
            try:
                offset = int(offset_str)
                if offset < 0:
                    raise ValueError("Offset must be non-negative")
            except ValueError as e:
                raise DoozerFatalError(f"Invalid offset '{offset_str}'. Must be a non-negative integer: {e}")

            # Query release controller to resolve the nightly
            return await self._query_release_controller_for_nightly(arch, offset)
        else:
            # Direct nightly name - return as is
            return multi_model_spec

    async def _query_release_controller_for_nightly(self, arch: str, offset: int) -> str:
        """
        Query the release controller API to find the Nth nightly in a stream.

        :param arch: Architecture (amd64, s390x, ppc64le, arm64)
        :param offset: Index in the nightly stream (0 = latest, 1 = previous, etc.)
        :return: Nightly release name
        """
        minor_version = self.runtime.get_minor_version()
        stream_name = f"{minor_version}.0-0.nightly"
        tags_url = f"https://{arch}.ocp.releases.ci.openshift.org/api/v1/releasestream/{stream_name}/tags"

        try:
            async with aiohttp.ClientSession() as session:
                self.logger.info(f"Querying release stream tags: {tags_url}")

                async with session.get(tags_url) as resp:
                    if resp.status != 200:
                        raise DoozerFatalError(f"Failed to query release stream tags at {tags_url}: HTTP {resp.status}")
                    stream_data = await resp.json()

                # Get the tags list (releases are called "tags" in this API)
                releases = stream_data.get('tags', [])
                if not releases:
                    raise DoozerFatalError(f"No releases found in stream '{stream_name}' for {arch}")

                if offset >= len(releases):
                    raise DoozerFatalError(
                        f"Offset {offset} is out of range. Stream '{stream_name}' only has {len(releases)} releases."
                    )

                nightly_name = releases[offset]['name']
                self.logger.info(f"Resolved {arch}:{offset} to nightly: {nightly_name}")
                return nightly_name

        except aiohttp.ClientError as e:
            raise DoozerFatalError(f"HTTP client error querying release controller for {arch}:{offset}: {e}")
        except json.JSONDecodeError as e:
            raise DoozerFatalError(f"Failed to parse JSON response from release controller: {e}")
        except DoozerFatalError:
            raise
        except Exception as e:
            raise DoozerFatalError(f"Error querying release controller for {arch}:{offset}: {e}")

    def validate_parameters(self):
        """
        Sanity check the assembly requested and adjust state accordingly.
        """

        rt = self.runtime

        if rt.assembly_type is AssemblyTypes.OVERLAY:
            if self.multi_model or self.embargo_permit_ack or self.emergency_ignore_issues:
                raise DoozerFatalError('Overlay payloads cannot model stream, bypass checks, or publish publicly')
            self.apply_multi_arch = self.apply_multi_arch or self.apply
            if set(rt.arches) != set(rt.group_config.konflux.arches):
                raise DoozerFatalError('Overlay payloads require all configured Konflux architectures')

        # Validate --multi-model parameter
        if self.multi_model:
            if rt.assembly != "stream":
                raise DoozerFatalError("--multi-model is only supported with assembly 'stream'")
            if rt.images or rt.exclude:
                raise DoozerFatalError("--multi-model is incompatible with -i (include) or -x (exclude) image filters")
            # For multi-model mode, always create multi-arch payload regardless of --arches
            self.apply_multi_arch = True
            self.logger.info("Multi-model mode: will generate multi-arch payload regardless of --arches parameter")

        if rt.assembly not in {None, "stream", "test"} and rt.assembly not in rt.releases_config.releases:
            raise DoozerFatalError(f"Assembly '{rt.assembly}' is not explicitly defined.")

        if rt.assembly and rt.assembly != "stream" and "art-latest" in self.base_imagestream[1]:
            raise ValueError('"art-latest" imagestreams should only be used for the "stream" assembly')

        self.private_only = assembly_is_private(rt.releases_config, rt.assembly)
        if self.private_only:
            if rt.build_system != "konflux":
                raise DoozerFatalError("Private assembly mirroring requires Konflux")
            if self.embargo_permit_ack:
                raise DoozerFatalError("--embargo-permit-ack is incompatible with visibility: private")
            private_repo = get_art_prod_image_repo_for_version(int(rt.group_config.vars["MAJOR"]), "dev-priv")
            if self.full_component_repo(RepositoryType.PRIVATE) != private_repo:
                raise DoozerFatalError(f"A private assembly must mirror to {private_repo}")
            if self.base_imagestream[0] != default_imagestream_namespace_base_name():
                raise DoozerFatalError("A private assembly must use the default base ImageStream namespace")
            self.privacy_modes = [True]
        elif rt.assembly_type is AssemblyTypes.STREAM:
            self.privacy_modes = [False, True]

        if rt.assembly_type is not AssemblyTypes.STREAM and self.emergency_ignore_issues:
            raise DoozerFatalError(
                "Assemblies of type other than 'stream' need to have their permits listed "
                "in the assembly definitions. `EMERGENCY_IGNORE_ISSUES` is not a valid option"
            )

        # check that we can produce a full multi nightly if requested
        if self.apply_multi_arch and (rt.images or rt.exclude or self.exclude_arch) and not self.multi_model:
            raise DoozerFatalError(
                "Cannot create a multi nightly without including the full set of images. "
                "Either include all images/arches or omit --apply-multi-arch"
            )

    async def generate_assembly_report(self, assembly_inspector: AssemblyInspector) -> Dict:
        """
        Generate a status report of the search for inconsistencies across all payloads generated.
        """
        rt = self.runtime
        report = dict(
            non_release_images=[image_meta.distgit_key for image_meta in rt.get_non_release_image_metas()],
            release_images=[image_meta.distgit_key for image_meta in rt.get_for_release_image_metas()],
            missing_image_builds=(
                assembly_inspector.get_missing_image_builds()
                if rhcos.is_rhcos_from_art(rt.group_config)
                else [dgk for (dgk, ii) in assembly_inspector.get_group_release_images().items() if ii is None]
            ),
        )
        # Only named stream-type assemblies can use this fast path. Keep these checks for
        # the "stream" assembly even when emergency_ignore_issues is set (which overrides
        # viability to True in assess_assembly_viability). The results are recorded as
        # release.openshift.io/inconsistency annotations on imagestream tags, which are
        # publicly visible and propagated by the release controller.

        if self.emergency_ignore_issues and rt.assembly_type is AssemblyTypes.STREAM and rt.assembly != "stream":
            self.logger.warning("Skipping assembly consistency checks because --emergency-ignore-issues was specified")
            report.update(viable=True, assembly_issues={})
            self.payload_permitted = True
            return report

        report["viable"], report["assembly_issues"] = await self.generate_assembly_issues_report(assembly_inspector)
        self.payload_permitted = report["viable"]

        return report

    @start_as_current_span_async(TRACER, "GenPayloadCli.generate_assembly_issues_report")
    async def generate_assembly_issues_report(self, assembly_inspector: AssemblyInspector) -> (bool, Dict[str, Dict]):
        """
        Populate self.assembly_issues and payload entries with inconsistencies found.
        """
        span = trace.get_current_span()
        rt = self.runtime
        self.logger.info("Checking assembly content for inconsistencies.")
        span.add_event("Checking assembly content for inconsistencies")

        rhcos_from_art = rhcos.is_rhcos_from_art(rt.group_config)
        if rhcos_from_art:
            # ART RHCOS consistency checks can replace DTK entries. Validate
            # the selected image builds after those replacements are finalized.
            await self.detect_extend_payload_entry_issues(assembly_inspector)
        self.detect_mismatched_siblings(assembly_inspector)
        self.detect_rpm_image_sibling_mismatch(assembly_inspector)

        if self.runtime.build_system == 'brew':
            with rt.shared_build_status_detector() as bsd:
                # Use the list of builds associated with the group/assembly to warm up BSD caches
                assembly_build_ids: Set[int] = self.collect_assembly_build_ids(assembly_inspector)
                assembly_brew_build_ids = list(filter(lambda build_id: str(build_id).isdigit(), assembly_build_ids))
                bsd.populate_archive_lists(assembly_brew_build_ids)
                bsd.find_shipped_builds(assembly_brew_build_ids)

        # check that RPMs belonging to this assembly/group are consistent with the assembly definition.
        for rpm_meta in rt.rpm_metas():
            self.assembly_issues.extend(assembly_inspector.check_group_rpm_package_consistency(rpm_meta))

        # check that RPMs belonging to this assembly/group are the latest
        if rt.assembly_type is AssemblyTypes.STREAM:
            await self.detect_non_latest_rpms(assembly_inspector)

        # check that images for this assembly/group are consistent with the assembly definition.
        await self.detect_inconsistent_images(assembly_inspector)

        # check that images for this assembly/group have installed rpms that are not allowed to assemble.
        self.detect_installed_rpms_issues(assembly_inspector)

        self.detect_hermetic_mismatches(assembly_inspector)

        if not rhcos_from_art:
            # update issues found for payload images and check RPM consistency
            await self.detect_extend_payload_entry_issues(assembly_inspector)

        # If the assembly claims to have reference nightlies, assert that our payload matches them exactly.
        self.assembly_issues.extend(await self.payload_generator.check_nightlies_consistency(assembly_inspector))

        if rhcos_from_art:
            for _, entries in self._iter_payload_entry_sets():
                for tag, entry in entries.items():
                    component = entry.image_meta.distgit_key if entry.image_meta else self._rhcos_image_component(tag)
                    entry.issues.extend(
                        issue
                        for issue in self.assembly_issues
                        if issue.component == component
                        and issue not in entry.issues
                        and (
                            issue not in self._payload_issue_entries
                            or any(entry is target for target in self._payload_issue_entries[issue])
                        )
                    )

        span.add_event("Summarizing assembly issue permits")
        return self.summarize_issue_permits(assembly_inspector)

    def _iter_payload_entry_sets(self) -> Iterable[Tuple[str, Dict[str, PayloadEntry]]]:
        """
        Yield each selected payload independently by architecture and privacy mode.
        """
        for private in self.privacy_modes:
            entries_for_arch = self.private_payload_entries_for_arch if private else self.payload_entries_for_arch
            yield from entries_for_arch.items()

    def _rhcos_image_component(self, tag: str) -> str:
        """
        Resolve a RHCOS payload tag to the same component used by other image checks.
        """
        return next(
            (
                meta.distgit_key
                for meta in self.runtime.get_for_release_image_metas()
                if meta.is_payload and meta.get_payload_tag_info() == tag
            ),
            tag,
        )

    def _record_art_rhcos_issue(
        self, message: str, code: AssemblyIssueCode, tagged_entries: Iterable[Tuple[str, PayloadEntry]]
    ):
        """
        Report a shared inconsistency separately for each affected selected image.
        """
        configs = {config.name: config for config in rhcos.get_container_configs(self.runtime)}
        for tag, entry in tagged_entries:
            nvr = entry.rhcos_build.for_image(configs[tag], entry.dest_pullspec).get_nvr()
            issue = AssemblyIssue(
                f'Image build {nvr} ({entry.rhcos_build.brew_arch}): {message}',
                component=self._rhcos_image_component(tag),
                code=code,
            )
            self.assembly_issues.append(issue)
            self._scope_payload_issues([issue], [entry])

    def _get_payload_build_inspectors(self) -> List[BuildRecordInspector]:
        """
        Return distinct builds actually selected for the generated payloads.

        RHCOS entries carry their resolved pullspec and RHCOS inspector instead
        of an ART build record. Public fallbacks may select a different build
        from the private payload, so retain both versions for validation.
        """
        builds = {}
        for _, entries in self._iter_payload_entry_sets():
            for entry in entries.values():
                build = entry.build_record_inspector
                if build:
                    builds[(build.get_image_meta().distgit_key, build.get_nvr())] = build
        return list(builds.values())

    def _scope_payload_issues(self, issues: Iterable[AssemblyIssue], entries: Iterable[PayloadEntry]):
        """
        Keep payload-specific issues from annotating other selections of the same component.
        """
        entries = list(entries)
        for issue in issues:
            self._payload_issue_entries.setdefault(issue, []).extend(entries)

    def _add_image_issues(self, build: BuildRecordInspector, issues: List[AssemblyIssue], arch: Optional[str] = None):
        """
        Record image issues and associate them with the selected build and architecture.
        """
        self.assembly_issues.extend(issues)
        if not self.runtime or not rhcos.is_rhcos_from_art(self.runtime.group_config):
            return
        self._scope_payload_issues(
            issues,
            (
                entry
                for selected_arch, entries in self._iter_payload_entry_sets()
                if arch is None or selected_arch == arch
                for entry in entries.values()
                if entry.build_record_inspector
                and entry.image_meta.distgit_key == build.get_image_meta().distgit_key
                and entry.build_record_inspector.get_nvr() == build.get_nvr()
            ),
        )

    def _get_image_build_inspectors(
        self, assembly_inspector: AssemblyInspector, payload_only: bool = False
    ) -> List[Tuple[str, BuildRecordInspector]]:
        """
        Use selected payload builds and non-payload group builds for ART RHCOS releases.
        Retain the original group builds otherwise.
        """
        if self.runtime and rhcos.is_rhcos_from_art(self.runtime.group_config):
            images = [(build.get_image_meta().distgit_key, build) for build in self._get_payload_build_inspectors()]
            if not payload_only:
                images.extend(
                    (dgk, build)
                    for dgk, build in assembly_inspector.get_group_release_images().items()
                    if build and not isinstance(build, RHCOSBuildInspector) and not build.get_image_meta().is_payload
                )
            return images
        return [
            (dgk, build)
            for dgk, build in assembly_inspector.get_group_release_images().items()
            if build and (not payload_only or build.get_image_meta().is_payload)
        ]

    @TRACER.start_as_current_span("GenPayloadCli.detect_mismatched_siblings")
    def detect_mismatched_siblings(self, assembly_inspector: AssemblyInspector):
        """
        Mismatched siblings are built from the same repo but at a different commit
        """
        span = trace.get_current_span()
        self.logger.debug("Checking for mismatched sibling sources...")
        issues = []
        rhcos_from_art = rhcos.is_rhcos_from_art(self.runtime.group_config)
        mismatch_entries = {}
        if rhcos_from_art:
            mismatches = {}
            for _, entries in self._iter_payload_entry_sets():
                builds = [entry.build_record_inspector for entry in entries.values() if entry.build_record_inspector]
                for mismatched, sibling in self.payload_generator.find_mismatched_siblings(builds):
                    key = (mismatched.get_nvr(), sibling.get_nvr())
                    mismatches[key] = (mismatched, sibling)
                    mismatch_entries.setdefault(key, []).extend(entries.values())
            mismatched_siblings = mismatches.values()
        else:
            group_images = [
                build for _, build in self._get_image_build_inspectors(assembly_inspector, payload_only=True)
            ]
            mismatched_siblings = self.payload_generator.find_mismatched_siblings(group_images)
        for mismatched, sibling in mismatched_siblings:
            component = mismatched.get_image_meta().distgit_key
            sibling_component = sibling.get_image_meta().distgit_key

            issue = AssemblyIssue(
                f"{mismatched.get_nvr()} was built from a different upstream "
                f"source commit ({mismatched.get_source_git_commit()[:7]}) "
                f"than one of its siblings {sibling.get_nvr()} "
                f"from {sibling.get_source_git_commit()[:7]}",
                component=component,
                code=AssemblyIssueCode.MISMATCHED_SIBLINGS,
            )
            issues.append(issue)
            if rhcos_from_art:
                self._scope_payload_issues([issue], mismatch_entries[mismatched.get_nvr(), sibling.get_nvr()])

            if assembly_inspector.does_permit(issue):
                # If mismatched siblings are permitted, exclude them from the payload update
                # We need to skip both the mismatched component and its sibling to ensure
                # all siblings from the same repo are excluded when there are mismatches
                self.logger.warning(f"Ignoring {mismatched.get_nvr()} mismatch due to configured permit")
                if component not in self.mismatched_siblings:
                    self.mismatched_siblings.append(component)
                if sibling_component not in self.mismatched_siblings:
                    self.mismatched_siblings.append(sibling_component)
                    self.logger.warning(f"Also excluding sibling {sibling.get_nvr()} due to mismatch")

        self.assembly_issues.extend(issues)
        self._detect_rhcos_mismatched_siblings()
        span.set_attribute("doozer.result.issues", list(map(lambda it: it.to_dict(), issues)))

    def _detect_rhcos_mismatched_siblings(self):
        """
        Compare ART RHCOS siblings using the images selected for each payload.

        Read the digest references already resolved from rhcos.payload_tags,
        including assembly pins, so a floating tag moving during validation
        cannot change the images being checked. RHEL streams are independent.
        """
        if not rhcos.is_rhcos_from_art(self.runtime.group_config):
            return

        configs = {container.name: container for container in rhcos.get_container_configs(self.runtime)}
        labels_by_image = {}
        reported = {}
        for arch, entries in self._iter_payload_entry_sets():
            siblings = {}
            for tag, entry in entries.items():
                if not entry.rhcos_build:
                    continue
                key = (arch, entry.dest_pullspec)
                if key not in labels_by_image:
                    image_info = oc_image_info_for_arch(
                        entry.dest_pullspec,
                        go_arch_for_brew_arch(arch),
                        registry_config=self.runtime.registry_config,
                    )
                    labels_by_image[key] = image_info['config']['config'].get('Labels') or {}
                labels = labels_by_image[key]
                commit = labels.get('io.openshift.build.commit.id')
                if not commit:
                    raise DoozerFatalError(
                        f'RHCOS payload image {tag} ({arch}, {entry.dest_pullspec}) '
                        'has no io.openshift.build.commit.id label'
                    )
                config = configs[tag]
                if config.rhel_version:
                    rhel_version = str(config.rhel_version)
                else:
                    image = entry.rhcos_build.for_image(config, entry.dest_pullspec)
                    major = str(image.get_rhel_base_version())
                    versions = {
                        str(c.rhel_version)
                        for c in configs.values()
                        if c.rhel_version and str(c.rhel_version).split('.')[0] == major
                    }
                    if len(versions) > 1:
                        raise DoozerFatalError(f'Ambiguous RHEL {major} version for ART RHCOS payload tag {tag}')
                    rhel_version = next(iter(versions), major)
                if rhel_version not in siblings:
                    siblings[rhel_version] = (tag, entry, commit)
                    continue
                sibling_tag, sibling_entry, sibling_commit = siblings[rhel_version]
                mismatch = (arch, entry.dest_pullspec, sibling_entry.dest_pullspec)
                if commit == sibling_commit:
                    continue
                if mismatch not in reported:
                    nvr = '-'.join(labels[key] for key in ('com.redhat.component', 'version', 'release'))
                    sibling_labels = labels_by_image[arch, sibling_entry.dest_pullspec]
                    sibling_nvr = '-'.join(
                        sibling_labels[key] for key in ('com.redhat.component', 'version', 'release')
                    )
                    issue = AssemblyIssue(
                        f'Image build {nvr} was built from '
                        f'a different upstream source commit ({commit}) than its sibling '
                        f'{sibling_nvr} from {sibling_commit}',
                        component=self._rhcos_image_component(tag),
                        code=AssemblyIssueCode.MISMATCHED_SIBLINGS,
                    )
                    reported[mismatch] = issue
                    self.assembly_issues.append(issue)
                self._scope_payload_issues([reported[mismatch]], [entry])

    @TRACER.start_as_current_span("GenPayloadCli.detect_rpm_image_sibling_mismatch")
    def detect_rpm_image_sibling_mismatch(self, assembly_inspector: AssemblyInspector):
        """
        Detect when an RPM and a container image are built from the same upstream
        repo but at different source commits. This catches version skew like kubelet
        (from the openshift RPM) running v1.33.11 while kube-apiserver (from the
        hyperkube image) is at v1.33.10.
        """
        span = trace.get_current_span()
        self.logger.debug("Checking for RPM/image sibling source mismatches...")

        # Build a map of normalized source URL -> list of (distgit_key, source_commit) from payload images.
        # Multiple images can share the same upstream repo, so we store all of them.
        image_source_commits: Dict[str, List[Tuple[str, str]]] = {}
        for _, img in self._get_image_build_inspectors(assembly_inspector, payload_only=True):
            raw_source = img.get_image_meta().raw_config.content.source
            source_url = raw_source.git.url
            source_commit = img.get_source_git_commit()
            if not source_url or not source_commit:
                continue
            normalized_url = convert_remote_git_to_https(source_url)
            image_source_commits.setdefault(normalized_url, []).append(
                (img.get_image_meta().distgit_key, source_commit)
            )

        # Check each RPM's source against the image map
        issues = []
        rt = self.runtime
        for rpm_meta in rt.rpm_metas():
            rpm_source_url = rpm_meta.raw_config.content.source.git.url
            if not rpm_source_url:
                continue
            normalized_rpm_url = convert_remote_git_to_https(rpm_source_url)

            image_entries = image_source_commits.get(normalized_rpm_url)
            if not image_entries:
                continue

            # Get the RPM build and extract its source commit from the NVR
            rpm_commit = None
            rpm_nvr = None
            for el_ver in rpm_meta.determine_rhel_targets():
                rpm_build = assembly_inspector.get_group_rpm_build_dicts(el_ver).get(rpm_meta.distgit_key)
                if not rpm_build:
                    continue
                rpm_commit = isolate_git_commit_in_release(rpm_build["release"])
                rpm_nvr = rpm_build["nvr"]
                if rpm_commit:
                    break

            if not rpm_commit:
                continue

            # Compare against every sibling image from the same repo
            for image_dgk, image_commit in image_entries:
                min_len = min(len(rpm_commit), len(image_commit))
                if rpm_commit[:min_len] == image_commit[:min_len]:
                    continue

                issue = AssemblyIssue(
                    f"RPM {rpm_nvr} (commit {rpm_commit}) and image {image_dgk} "
                    f"(commit {image_commit[:7]}) are built from the same upstream repo "
                    f"({normalized_rpm_url}) but at different source commits. "
                    f"This causes version skew between RPM binaries on nodes and "
                    f"image binaries in the payload.",
                    component=rpm_meta.distgit_key,
                    code=AssemblyIssueCode.MISMATCHED_RPM_IMAGE_SIBLINGS,
                )
                issues.append(issue)

        self.assembly_issues.extend(issues)
        span.set_attribute("doozer.result.rpm_image_sibling_issues", list(map(lambda it: it.to_dict(), issues)))

    def generate_id_tags_list(self, assembly_inspector: AssemblyInspector) -> List[Tuple[int, str]]:
        """
        Construct a list of builds and desired tags (we use "hotfix" tags for this)
        """

        id_tags = [
            (bbii.get_build_id(), bbii.get_image_meta().hotfix_brew_tag())
            for _, bbii in self._get_image_build_inspectors(assembly_inspector)
            if not isinstance(bbii, RHCOSBuildInspector)
        ]
        return list(dict.fromkeys(id_tags))

    @TRACER.start_as_current_span("GenPayloadCli.collect_assembly_build_ids")
    def collect_assembly_build_ids(self, assembly_inspector: AssemblyInspector) -> Set[int]:
        """
        Collect a list of brew builds (images and RPMs) included in the assembly.

        To prevent garbage collection for custom assemblies (which don't have errata tool releases
        that normally prevent), we must tag these builds explicitly. We want to ensure these builds
        persist so that later we can build custom releases based on previous custom releases. If we
        lose images and builds for custom releases in brew due to GC, we will not be able to
        construct derivative release payloads.

        We do not, however, want to preserve every build destined for a nightly (which is why we do
        not tag for "stream" assemblies).
        """

        self.logger.debug("Finding all builds in the assembly...")
        id_tags: List[Tuple[int, str]] = self.generate_id_tags_list(assembly_inspector)

        # For each RHEL version targeted by any of our RPMs, find RPM
        # builds with respect to the group/assembly. (Even single RPMs
        # can build for multiple versions of RHEL.)
        rhel_version_seen: Set[int] = set()  # set of rhel versions we have processed
        for rpm_meta in self.runtime.rpm_metas():
            for el_ver in rpm_meta.determine_rhel_targets():
                if el_ver not in rhel_version_seen:
                    # not processed yet, query the assembly for this rhel version now.
                    rhel_version_seen.add(el_ver)
                    hotfix_tag = self.runtime.get_default_hotfix_brew_tag(el_target=el_ver)
                    id_tags.extend(
                        [
                            (rpm_build_dict["id"], hotfix_tag)
                            for rpm_build_dict in assembly_inspector.get_group_rpm_build_dicts(el_ver=el_ver).values()
                            if rpm_build_dict
                        ]
                    )

        # Tag builds for custom assemblies unless we have been told not to from the command line.
        if self.runtime.assembly_type != AssemblyTypes.STREAM and not self.skip_gc_tagging:
            self.tag_missing_gc_tags(id_tags)

        # we should now in good conscience be able to put these in a payload
        return set(build_id for build_id, _ in id_tags)

    def tag_missing_gc_tags(self, id_tags: Tuple[int, str]):
        """
        Ensure that each build is tagged in brew with its GC-preventing tag
        """

        self.logger.debug("ensuring assembly contents are tagged to avoid brew GC...")
        # first, find the tags that each build currently has.
        # construct a list of builds and brew listTags tasks (which run as a multicall at loop/context exit)
        id_tag_tasks: List[Tuple[int, str, KojiWrapperMetaReturn]] = list()
        # [(build_id, non-GC tag, multicall task to list tags)]
        with self.runtime.pooled_koji_client_session() as pooled_kcs:
            with pooled_kcs.multicall(strict=True) as m:
                for build_id, desired_tag in id_tags:
                    id_tag_tasks.append((build_id, desired_tag, m.listTags(build=build_id)))

        # Tasks should now contain tag list information for all builds associated with this assembly.
        # Now see if the hotfix tag we want is already present, and if not, add it.
        # Note: shared_koji_client_session authenticates by default (needed for tagging)
        with self.runtime.shared_koji_client_session() as koji_client:
            with koji_client.multicall() as m:
                for build_id, desired_tag, list_tag_task in id_tag_tasks:
                    current_tags = [tag_entry["name"] for tag_entry in list_tag_task.result]
                    if desired_tag not in current_tags:
                        # The hotfix tag is missing, so apply it.
                        self.logger.info(
                            'Adding tag %s to build: %s to prevent garbage collection.', desired_tag, build_id
                        )
                        m.tagBuild(desired_tag, build_id)

    @start_as_current_span_async(TRACER, "GenPayloadCli.detect_non_latest_rpms")
    async def detect_non_latest_rpms(self, assembly_inspector: AssemblyInspector):
        """
        If this is a stream assembly, images which are not using the latest rpm builds should not reach
        the release controller. Other assemblies may be deliberately constructed from non-latest.
        """
        if assembly_inspector.does_permit_all(AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD):
            self.logger.info(
                "Skipping non-latest RPMs check because %s is permitted for all components",
                AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD.name,
            )
            return

        self.logger.debug("detecting images with group RPMs installed that are not the latest builds...")
        images = self._get_image_build_inspectors(assembly_inspector)

        if self.runtime.build_system == 'brew':
            results = [await inspector.find_non_latest_rpms() for _, inspector in images]
        else:  # konflux
            results = await asyncio.gather(
                *(inspector.find_non_latest_rpms(self.package_rpm_finder) for _, inspector in images)
            )

        for (dgk, build_inspector), non_latest_rpms in zip(images, results):
            image_meta = build_inspector.get_image_meta()
            for arch, arch_non_latest_rpms in non_latest_rpms.items():
                # This could indicate an issue with scan-sources or that an image is no longer successfully building
                # It could also mean that images are pinning content, which may be expected, so allow permits.
                for installed_nevra, newest_nevra, repo in arch_non_latest_rpms:
                    nevr, _ = installed_nevra.rsplit(".", maxsplit=1)
                    rpm_name = parse_nvr(nevr)['name']
                    is_exempt, pattern = image_meta.is_rpm_exempt(rpm_name)
                    if is_exempt:
                        self.logger.warning("%s is exempt from rpm change detection by '%s'", installed_nevra, pattern)
                        continue
                    self._add_image_issues(
                        build_inspector,
                        [
                            AssemblyIssue(
                                f"Found outdated RPM ({installed_nevra}) installed in {build_inspector.get_nvr()} ({arch})"
                                f" when {newest_nevra} was available in repo {repo}",
                                component=dgk,
                                code=AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD,
                            )
                        ],
                        arch=arch,
                    )

    @start_as_current_span_async(TRACER, "GenPayloadCli.detect_inconsistent_images")
    async def detect_inconsistent_images(self, assembly_inspector: AssemblyInspector):
        """
        Create issues for image builds selected by this assembly/group
        that are inconsistent with the assembly definition.
        """

        self.logger.debug("detecting images inconsistent with the assembly definition ...")
        for _, bbii in self._get_image_build_inspectors(assembly_inspector):
            self._add_image_issues(
                bbii, await assembly_inspector.check_group_image_consistency(bbii, self.package_rpm_finder)
            )

    @TRACER.start_as_current_span("GenPayloadCli.detect_installed_rpms_issues")
    def detect_installed_rpms_issues(self, assembly_inspector: AssemblyInspector):
        """
        Create issues for image builds with installed rpms
        """
        self.logger.debug("Detecting issues with installed rpms...")
        for dg_key, bbii in self._get_image_build_inspectors(assembly_inspector):
            self._add_image_issues(
                bbii, assembly_inspector.check_installed_rpms_in_image(dg_key, bbii, self.package_rpm_finder)
            )

    @TRACER.start_as_current_span("GenPayloadCli.detect_hermetic_mismatches")
    def detect_hermetic_mismatches(self, assembly_inspector: AssemblyInspector):
        """
        For Konflux builds, check that images configured as hermetic were
        actually built hermetically. Only flags the case where the config
        requires hermetic but the build was non-hermetic.
        """
        if self.runtime.build_system != 'konflux':
            return

        self.logger.debug("Detecting hermetic mode mismatches...")
        for dg_key, bbii in self._get_image_build_inspectors(assembly_inspector):
            image_meta = bbii.get_image_meta()
            configured_mode = image_meta.get_konflux_network_mode()

            if configured_mode == "hermetic" and not bbii.get_build_obj().hermetic:
                self._add_image_issues(
                    bbii,
                    [
                        AssemblyIssue(
                            f"Image {dg_key} build {bbii.get_nvr()} was built non-hermetically "
                            f"but configured network mode is 'hermetic'",
                            component=dg_key,
                            code=AssemblyIssueCode.MISMATCHED_NETWORK_MODE,
                        )
                    ],
                )

    def full_component_repo(self, repo_type: RepositoryType = RepositoryType.PUBLIC) -> str:
        """
        Full pullspec for the component repo
        """
        org, repo = self.private_component_repo if repo_type == RepositoryType.PRIVATE else self.component_repo

        return f"quay.io/{org}/{repo}"

    @TRACER.start_as_current_span("GenPayloadCli.generate_payload_entries")
    async def generate_payload_entries(
        self, assembly_inspector: AssemblyInspector
    ) -> (Dict[str, Dict[str, PayloadEntry]], Dict[str, Dict[str, PayloadEntry]]):
        """
        Generate single-arch PayloadEntries for the assembly payload.
        Payload generation may uncover assembly issues, which are added to the assembly_issues list.
        Returns a dict of dicts, keyed by architecture, then by payload component name.
        """

        public_entries_for_arch: Dict[str, Dict[str, PayloadEntry]] = dict()  # arch => img tag => PayloadEntry
        private_entries_for_arch: Dict[str, Dict[str, PayloadEntry]] = dict()  # arch => img tag => PayloadEntry
        registry_config = self.runtime.registry_config

        arches = (
            self.runtime.group_config.konflux.arches if self.runtime.build_system == 'konflux' else self.runtime.arches
        )

        for arch in arches:
            if arch in self.exclude_arch:
                self.logger.info(f"Excluding payload files architecture: {arch}")
                continue
            private_entries, private_payload_issues = self.payload_generator.find_payload_entries(
                assembly_inspector,
                arch,
                self.full_component_repo(repo_type=RepositoryType.PRIVATE),
                registry_config=registry_config,
            )
            private_entries_for_arch[arch] = private_entries
            if self.private_only:
                self.assembly_issues.extend(private_payload_issues)
                continue

            entries: Dict[str, PayloadEntry]  # Key of this dict is release payload tag name
            payload_issues: List[AssemblyIssue]
            public_repo = self.full_component_repo(repo_type=RepositoryType.PUBLIC)
            entries, payload_issues = self.payload_generator.find_payload_entries(
                assembly_inspector, arch, public_repo, registry_config=registry_config
            )

            public_entries: Dict[str, PayloadEntry] = dict()
            for k, v in entries.items():
                if not v.build_record_inspector:
                    # Its RHCOS, since it doesn't have a build inspector. Put it in for now, but change once RHCOS
                    # supports private nightlies
                    public_entries[k] = v
                    continue

                if v.build_record_inspector.is_under_embargo() and self.runtime.assembly_type == AssemblyTypes.STREAM:
                    if self.runtime.build_system == 'brew':
                        public_build = v.image_meta.get_latest_brew_build(
                            default=None, el_target=v.image_meta.branch_el_target(), extra_pattern='*.p0.*'
                        )
                    else:
                        public_build = await v.image_meta.get_latest_konflux_build(
                            default=None, el_target=v.image_meta.branch_el_target(), embargoed=False
                        )

                    if not public_build:
                        raise IOError(f'Unable to find last public build for {v.image_meta.distgit_key}')

                    public_bbi = BuildRecordInspector.get_build_record_inspector(
                        runtime=self.runtime, build_obj=public_build
                    )
                    public_image_inspector = public_bbi.get_image_inspector(arch)

                    dest_pullspec = self.payload_generator.get_mirroring_destination(
                        public_image_inspector.get_digest(), public_repo
                    )
                    dest_manifest_list_pullspec = self.payload_generator.get_mirroring_destination(
                        public_image_inspector.get_manifest_list_digest(), public_repo
                    )
                    public_entry = PayloadEntry(
                        image_meta=v.image_meta,
                        build_record_inspector=public_bbi,
                        image_inspector=public_image_inspector,
                        dest_pullspec=dest_pullspec,
                        dest_manifest_list_pullspec=dest_manifest_list_pullspec,
                        issues=list(),
                    )

                    self.logger.info(
                        f'Replacing embargoed image {v.build_record_inspector.get_nvr()} with public image {public_bbi.get_nvr()} for public imagestream'
                    )
                    public_entries[k] = public_entry
                    # It's an embargoed build. Filter it out if its stream
                    continue

                public_entries[k] = v

            public_entries_for_arch[arch] = public_entries
            self.assembly_issues.extend(payload_issues)

            # Report issues for any embargoed content being made public.
            # If releasing after embargo lift, these can be permitted using 'EMBARGOED_CONTENT' code
            embargo_issues = self.payload_generator.embargo_issues_for_payload(public_entries, arch)
            self.assembly_issues.extend(embargo_issues)

            # Check to see if there are private only issues, and add them to the list of assembly issues
            private_only_issues = set(private_payload_issues) - set(payload_issues)

            self.assembly_issues.extend(list(private_only_issues))

        if rhcos.is_rhcos_from_art(self.runtime.group_config):
            assembly_inspector.set_payload_entries(
                private_entries_for_arch if self.private_only else public_entries_for_arch
            )
        return public_entries_for_arch, private_entries_for_arch

    @start_as_current_span_async(TRACER, "GenPayloadCli.detect_extend_payload_entry_issues")
    async def detect_extend_payload_entry_issues(self, assembly_inspector: AssemblyInspector):
        """
        Associate assembly issues with related payload entries if any.
        Also look for additional issues related to RHCOS container(s) across
        the single-arch payloads.
        """

        primary_container_name = rhcos.get_primary_container_name(self.runtime)
        cross_payload_requirements = self.runtime.group_config.rhcos.require_consistency
        if not cross_payload_requirements:
            self.runtime.logger.debug("No cross-payload consistency requirements defined in group.yml")
        # Structure to record rhcos builds we use so that they can be analyzed for inconsistencies
        targeted_rhcos_builds: Dict[bool, List[RHCOSBuildInspector]] = {
            False: [],
            True: [],
        }  # privacy mode: list of BuildInspector
        rhcos_from_art = rhcos.is_rhcos_from_art(self.runtime.group_config)
        privacy_modes = self.privacy_modes if rhcos_from_art else [self.private_only]
        for private in privacy_modes:
            entries_for_arch = self.private_payload_entries_for_arch if private else self.payload_entries_for_arch
            for arch, entries in entries_for_arch.items():
                for tag, payload_entry in entries.items():
                    if payload_entry.image_meta:
                        # Record the issues previously found for this image in corresponding payload_entry
                        if not rhcos_from_art:
                            payload_entry.issues.extend(
                                ai
                                for ai in self.assembly_issues
                                if ai.component == payload_entry.image_meta.distgit_key
                            )
                    elif payload_entry.rhcos_build:
                        if rhcos_from_art:
                            await self.detect_rhcos_issues(payload_entry, assembly_inspector, tag=tag)
                        if tag != primary_container_name:
                            continue  # RHCOS is one build, only analyze once (for primary container)

                        if not rhcos_from_art:
                            await self.detect_rhcos_issues(payload_entry, assembly_inspector)
                        # Record the build to enable later consistency checks between all RHCOS builds.
                        targeted_rhcos_builds[private].append(payload_entry.rhcos_build)

                        if cross_payload_requirements:
                            if rhcos_from_art:
                                payload_builds = {
                                    entry.image_meta.distgit_key: entry.build_record_inspector
                                    for entry in entries.values()
                                    if entry.build_record_inspector
                                }
                            else:
                                payload_builds = assembly_inspector.get_group_release_images()
                            consistency_issues = self.payload_generator.find_rhcos_payload_rpm_inconsistencies(
                                payload_entry.rhcos_build,
                                payload_builds,
                                cross_payload_requirements,
                                self.package_rpm_finder,
                            )

                            # For stream assemblies on the Konflux path, attempt to resolve
                            # DTK/RHCOS kernel mismatches by finding an older DTK build whose
                            # kernel-devel RPM matches what RHCOS ships.
                            if (
                                consistency_issues
                                and self.runtime.assembly_type is AssemblyTypes.STREAM
                                and self.runtime.build_system == 'konflux'
                            ):
                                consistency_issues = await self._try_resolve_dtk_mismatch(
                                    consistency_issues,
                                    payload_entry.rhcos_build,
                                    payload_builds,
                                    cross_payload_requirements,
                                    **({'payload': (arch, private)} if rhcos_from_art else {}),
                                )

                            self.assembly_issues.extend(consistency_issues)
                            if rhcos_from_art:
                                self._scope_payload_issues(consistency_issues, entries.values())
                    else:
                        raise DoozerFatalError(f"Unsupported PayloadEntry: {payload_entry}")

        self.detect_rhcos_kernel_inconsistencies(targeted_rhcos_builds)
        self.detect_rhcos_inconsistent_rpms(targeted_rhcos_builds)  # across all arches

    async def detect_rhcos_issues(
        self, payload_entry: PayloadEntry, assembly_inspector: AssemblyInspector, *, tag: Optional[str] = None
    ):
        """
        Associate relevant assembly issues with an RHCOS PayloadEntry.
        Use assembly inspector to detect assembly issues like RPMs installed in
        the PayloadEntry that are not what the assembly specifies.
        """

        # record issues found in assembly list and per payload entry
        rhcos_build = cast(RHCOSBuildInspector, payload_entry.rhcos_build)
        if rhcos.is_rhcos_from_art(self.runtime.group_config):
            config = next(config for config in rhcos.get_container_configs(self.runtime) if config.name == tag)
            image = rhcos_build.for_image(config, payload_entry.dest_pullspec)
            issues = await assembly_inspector.check_rhcos_issues(
                image, component=self._rhcos_image_component(tag), image_nvr=image.get_nvr()
            )
            self._scope_payload_issues(issues, [payload_entry])
        else:
            issues = await assembly_inspector.check_rhcos_issues(rhcos_build)
        self.assembly_issues.extend(issues)
        if rhcos.is_rhcos_from_art(self.runtime.group_config):
            payload_entry.issues.extend(issues)
        else:
            payload_entry.issues.extend(ai for ai in self.assembly_issues if ai.component == "rhcos")

    def detect_rhcos_inconsistent_rpms(self, targeted_rhcos_builds: Dict[bool, List[RHCOSBuildInspector]]):
        """
        Generate assembly issue(s) if RHCOS builds do not contain consistent RPMs across arches.
        """

        if self.runtime and rhcos.is_rhcos_from_art(self.runtime.group_config):
            configs = {config.name: config for config in rhcos.get_container_configs(self.runtime)}
            for private in self.privacy_modes:
                payloads = self.private_payload_entries_for_arch if private else self.payload_entries_for_arch
                for tag, config in configs.items():
                    entries = {arch: payload[tag] for arch, payload in payloads.items() if tag in payload}
                    images = [entry.rhcos_build.for_image(config, entry.dest_pullspec) for entry in entries.values()]
                    inconsistencies = self.payload_generator.find_rhcos_build_rpm_inconsistencies(
                        images, include_rhel10=True
                    )
                    if inconsistencies:
                        affected_arches = {
                            arch
                            for versions in inconsistencies.values()
                            for arches in versions.values()
                            for arch in arches
                        }
                        self._record_art_rhcos_issue(
                            f'Inconsistent RPMs across architectures (private={private}): {inconsistencies}',
                            AssemblyIssueCode.INCONSISTENT_RHCOS_RPMS,
                            [(tag, entry) for arch, entry in entries.items() if arch in affected_arches],
                        )
            return

        for privacy_mode in self.privacy_modes:  # only for relevant modes
            rhcos_builds = targeted_rhcos_builds[privacy_mode]
            rhcos_inconsistencies = self.payload_generator.find_rhcos_build_rpm_inconsistencies(rhcos_builds)
            if rhcos_inconsistencies:
                issue = AssemblyIssue(
                    f"Found RHCOS inconsistencies in builds {rhcos_builds} "
                    f"(private={privacy_mode}): {rhcos_inconsistencies}",
                    component="rhcos",
                    code=AssemblyIssueCode.INCONSISTENT_RHCOS_RPMS,
                )
                self.assembly_issues.append(issue)

    def detect_rhcos_kernel_inconsistencies(self, targeted_rhcos_builds: Dict[bool, List[RHCOSBuildInspector]]):
        for privacy_mode in self.privacy_modes:  # only for relevant modes
            rhcos_builds = targeted_rhcos_builds[privacy_mode]
            for rhcos_build in rhcos_builds:
                inconsistencies = self.payload_generator.find_rhcos_build_kernel_inconsistencies(rhcos_build)
                if inconsistencies:
                    if self.runtime and rhcos.is_rhcos_from_art(self.runtime.group_config):
                        payloads = (
                            self.private_payload_entries_for_arch if privacy_mode else self.payload_entries_for_arch
                        )
                        configs = {config.name: config for config in rhcos.get_container_configs(self.runtime)}
                        affected_nvrs = {nvr for mismatch in inconsistencies for nvr in mismatch.values()}
                        self._record_art_rhcos_issue(
                            f'Kernel inconsistencies (private={privacy_mode}): {inconsistencies}',
                            AssemblyIssueCode.FAILED_CROSS_RPM_VERSIONS_REQUIREMENT,
                            [
                                (tag, entry)
                                for entries in payloads.values()
                                for tag, entry in entries.items()
                                if entry.rhcos_build is rhcos_build
                                and any(
                                    f'{rpm[0]}-{rpm[2]}-{rpm[3]}' in affected_nvrs
                                    for rpm in rhcos_build.for_image(
                                        configs[tag], entry.dest_pullspec
                                    ).get_os_metadata_rpm_list()
                                )
                            ],
                        )
                        continue
                    issue = AssemblyIssue(
                        f"Found kernel inconsistencies in RHCOS build {rhcos_build} "
                        f"(private={privacy_mode}): {inconsistencies}",
                        component="rhcos",
                        code=AssemblyIssueCode.FAILED_CROSS_RPM_VERSIONS_REQUIREMENT,
                    )
                    self.assembly_issues.append(issue)

    async def _try_resolve_dtk_mismatch(
        self,
        consistency_issues: List[AssemblyIssue],
        rhcos_build: RHCOSBuildInspector,
        payload_bri: Dict[str, BuildRecordInspector],
        cross_payload_requirements: Dict[str, Any],
        payload: Optional[Tuple[str, bool]] = None,
    ) -> List[AssemblyIssue]:
        """
        For stream assemblies on the Konflux build path, attempt to resolve DTK/RHCOS
        kernel mismatches by searching KonfluxDB for a DTK build in the same
        assembly with the development RPMs required by the kernels shipped by RHCOS.

        :param consistency_issues: Issues found by find_rhcos_payload_rpm_inconsistencies
        :param rhcos_build: The RHCOS build inspector for the current payload
        :param payload_bri: Build records used for payload consistency checks; updated when DTK is replaced.
        :param cross_payload_requirements: The rhcos.require_consistency config
        :param payload: Limit ART RHCOS replacements to this (architecture, private) payload.
            None preserves the legacy replacement across all payloads.
        :return: Updated list of consistency issues (DTK issues removed if resolved)
        """
        from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxBuildRecord
        from artcommonlib.konflux.konflux_db import KonfluxDb

        # Identify DTK-related consistency failures.
        # The consistency config maps distgit_key -> [package_names]. Only distgit
        # keys whose name contains "driver-toolkit" are candidates for DTK matching.
        normalized = PayloadGenerator.normalize_rhcos_consistency_config(cross_payload_requirements)
        dtk_distgit_keys: Set[str] = set()
        for _stream_name, stream_config in normalized.items():
            for distgit_key, packages in stream_config.items():
                if "driver-toolkit" in distgit_key and {"kernel", "kernel-rt"}.intersection(packages):
                    dtk_distgit_keys.add(distgit_key)

        if not dtk_distgit_keys:
            return consistency_issues

        # Separate DTK issues from non-DTK issues
        dtk_issues = [
            issue
            for issue in consistency_issues
            if issue.code == AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT and issue.component in dtk_distgit_keys
        ]
        if not dtk_issues:
            return consistency_issues

        non_dtk_issues = [issue for issue in consistency_issues if issue not in dtk_issues]

        rhcos_rpms = rhcos_build.get_os_metadata_rpm_list()

        # Search for a DTK with the development RPMs needed by this RHCOS build.
        group = f"openshift-{self.runtime.group_config.vars.MAJOR}.{self.runtime.group_config.vars.MINOR}"
        konflux_db = KonfluxDb()
        konflux_db.bind(KonfluxBuildRecord)

        # Only attempt resolution for DTK keys that actually have mismatch
        # issues — not every DTK key in the consistency config.
        dtk_keys_with_issues: Set[str] = {issue.component for issue in dtk_issues}

        resolved_keys: Set[str] = set()
        for dtk_key in dtk_keys_with_issues:
            requirements = [
                pair
                for stream, stream_config in normalized.items()
                for pair in PayloadGenerator.dtk_kernel_requirements(
                    (rpm for rpm in rhcos_rpms if PayloadGenerator.rhcos_rpm_stream(rpm[-1]) == stream),
                    stream_config.get(dtk_key, []),
                )
            ]
            if not requirements:
                continue

            # BigQuery can search for one array value. Check all variants and
            # versions before choosing a candidate or changing the payload.
            kernel_devel_nvr = requirements[0][1]
            # Derive the el_target from the image metadata so we match the
            # correct RHEL version (e.g. el9 vs el10 for driver-toolkit-rhel10).
            dtk_image_meta = self.runtime.image_map.get(dtk_key)
            el_target = f"el{dtk_image_meta.branch_el_target()}" if dtk_image_meta else ""

            logger.info(
                "DTK mismatch detected for '%s' (el_target=%s): searching KonfluxDB for a DTK build with %s",
                dtk_key,
                el_target,
                kernel_devel_nvr,
            )

            # Build the query filter.  Only string/enum columns belong in
            # the ``where`` dict — search_builds_by_fields wraps every value
            # with ``Column(name, String) == value``, which crashes on Python
            # booleans (the ``embargoed`` column is BOOL in BigQuery, not
            # STRING).  We therefore filter embargoed builds post-query.
            where_filter: Dict[str, Any] = {
                "name": dtk_key,
                "group": group,
                "assembly": self.runtime.assembly,
                "outcome": str(KonfluxBuildOutcome.SUCCESS),
            }
            if el_target:
                where_filter["el_target"] = el_target

            matching_record: Optional[KonfluxBuildRecord] = None
            async for record in konflux_db.search_builds_by_fields(
                where=where_filter,
                array_contains={"installed_rpms": kernel_devel_nvr},
                limit=5,  # fetch a few so we can skip embargoed ones
            ):
                if record.embargoed:
                    logger.debug("Skipping embargoed DTK build %s", record.nvr)
                    continue
                if PayloadGenerator.dtk_kernel_mismatch(requirements, record.installed_rpms or []):
                    continue
                matching_record = record
                break

            if not matching_record:
                logger.warning(
                    "No DTK build found in KonfluxDB for '%s' with %s; the original mismatch issue will remain",
                    dtk_key,
                    kernel_devel_nvr,
                )
                continue

            # Found a matching DTK build — prepare the swap across all arches.
            old_bri = payload_bri.get(dtk_key)
            old_nvr = old_bri.get_nvr() if old_bri else "unknown"
            new_bri = KonfluxBuildRecordInspector(self.runtime, matching_record)
            logger.info(
                "Swapping DTK build for '%s': %s -> %s (includes %s)",
                dtk_key,
                old_nvr,
                matching_record.nvr,
                kernel_devel_nvr,
            )

            # Prepare replacements before mutating state. Legacy callers replace
            # every payload atomically; ART callers replace only the selected
            # architecture and privacy mode so other validated selections stay intact.
            # pending: list of (entries_dict, tag, new_PayloadEntry)
            pending: List[Tuple[Dict[str, PayloadEntry], str, PayloadEntry]] = []
            swap_failed = False

            for repo_type, entries_for_arch in [
                (RepositoryType.PUBLIC, self.payload_entries_for_arch),
                (RepositoryType.PRIVATE, self.private_payload_entries_for_arch),
            ]:
                if payload is not None and (repo_type == RepositoryType.PRIVATE) != payload[1]:
                    continue
                dest_repo = self.full_component_repo(repo_type=repo_type)
                for arch, entries in entries_for_arch.items():
                    if payload is not None and arch != payload[0]:
                        continue
                    for tag, entry in entries.items():
                        if entry.image_meta and entry.image_meta.distgit_key == dtk_key:
                            try:
                                new_image_inspector = new_bri.get_image_inspector(arch)
                            except Exception:
                                logger.warning(
                                    "Could not obtain image inspector for '%s' arch=%s from %s; "
                                    "aborting DTK swap for this key",
                                    dtk_key,
                                    arch,
                                    matching_record.nvr,
                                )
                                swap_failed = True
                                break

                            if not new_image_inspector:
                                logger.warning(
                                    "No arch-specific image found for '%s' arch=%s in %s; "
                                    "aborting DTK swap for this key",
                                    dtk_key,
                                    arch,
                                    matching_record.nvr,
                                )
                                swap_failed = True
                                break

                            new_dest_pullspec = PayloadGenerator.get_mirroring_destination(
                                new_image_inspector.get_digest(), dest_repo
                            )
                            new_ml_pullspec = PayloadGenerator.get_mirroring_destination(
                                new_image_inspector.get_manifest_list_digest(), dest_repo
                            )

                            pending.append(
                                (
                                    entries,
                                    tag,
                                    PayloadEntry(
                                        issues=entry.issues,
                                        dest_pullspec=new_dest_pullspec,
                                        dest_manifest_list_pullspec=new_ml_pullspec,
                                        image_meta=entry.image_meta,
                                        build_record_inspector=new_bri,
                                        image_inspector=new_image_inspector,
                                        rhcos_build=entry.rhcos_build,
                                    ),
                                )
                            )
                    if swap_failed:
                        break
                if swap_failed:
                    break

            if swap_failed:
                # Do NOT mark this key as resolved — payload_bri is untouched
                # and all arch entries still reference the original build.
                logger.warning(
                    "DTK swap aborted for '%s' — not all arches could be resolved; "
                    "the original mismatch issue will remain",
                    dtk_key,
                )
                continue

            # All arches resolved successfully — apply the swap atomically.
            payload_bri[dtk_key] = new_bri
            for target_entries, tag, new_entry in pending:
                target_entries[tag] = new_entry

            resolved_keys.add(dtk_key)

        # Collect issues for DTK keys that were never resolved (no matching
        # build found, swap aborted, etc.) — these must be preserved.
        unresolved_dtk_issues = [issue for issue in dtk_issues if issue.component not in resolved_keys]

        if not resolved_keys:
            return consistency_issues

        # Re-run consistency checks for the resolved DTK keys to confirm the fix
        recheck_issues = self.payload_generator.find_rhcos_payload_rpm_inconsistencies(
            rhcos_build,
            payload_bri,
            cross_payload_requirements,
            self.package_rpm_finder,
        )

        # Keep only issues for resolved DTK keys from the re-check
        remaining_dtk_issues = [issue for issue in recheck_issues if issue.component in resolved_keys]

        if remaining_dtk_issues:
            logger.warning(
                "DTK mismatch persists after swap for %s; issues will be reported",
                [i.component for i in remaining_dtk_issues],
            )

        return non_dtk_issues + unresolved_dtk_issues + remaining_dtk_issues

    def summarize_issue_permits(self, assembly_inspector: AssemblyInspector) -> (bool, Dict[str, Dict]):
        """
        Check whether the issues found are permitted,
        and collect issues per component into a serializable report
        """
        permitted_non_acknowledged_embargoed_issues = []
        payload_permitted = True
        assembly_issues_report: Dict[str, List[Dict]] = dict()
        reported_issues = {}
        for ai in self.assembly_issues:
            permitted = assembly_inspector.does_permit(ai)

            if (
                self.runtime.assembly_type is not AssemblyTypes.STREAM
                and ai.code == AssemblyIssueCode.EMBARGOED_CONTENT
                and permitted
            ):
                # If this is not a STREAM run, check to see if there are any permitted embargoed content
                # If there is, --embargo-permit-ack must be specified in build-sync params, as the second and final gate
                # before letting embargoed builds from being synced to public quay
                if not self.embargo_permit_ack:
                    permitted_non_acknowledged_embargoed_issues.append(ai.component)

            payload_permitted &= permitted  # If anything not permitted, payload not permitted
            # Public and private payloads can report the same issue independently.
            # Collapse identical report rows while retaining each payload's issues.
            issue_key = (ai.component, ai.code, ai.msg, permitted)
            arches = reported_issues.setdefault(issue_key, set())
            if ai.code == AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED:
                arches.update(
                    entry.rhcos_build.brew_arch
                    for entry in self._payload_issue_entries.get(ai, [])
                    if entry.rhcos_build
                )

        payload_arches = {arch for arch, _ in self._iter_payload_entry_sets()}
        for (component, code, msg, permitted), arches in reported_issues.items():
            # Keep matching conflicts compact, but identify the affected subset when they differ.
            if arches and arches != payload_arches:
                msg = f"{msg} ({', '.join(sorted(arches))})"
            assembly_issues_report.setdefault(component, []).append(dict(code=code.name, msg=msg, permitted=permitted))

        if permitted_non_acknowledged_embargoed_issues:
            raise IOError(
                f"Embargoed components found: {set(permitted_non_acknowledged_embargoed_issues)}; "
                "must specify --embargo-permit-ack flag to publish private content"
            )

        return payload_permitted, assembly_issues_report

    @TRACER.start_as_current_span("GenPayloadCli.assess_assembly_viability")
    def assess_assembly_viability(self):
        """
        Adjust assembly viability if needed per emergency_ignore_issues.
        """

        if not self.payload_permitted:
            if self.emergency_ignore_issues:
                self.logger.warning("Permitting issues only because --emergency-ignore-issues was specified")
                self.payload_permitted = True
            else:
                self.logger.error("Assembly is not permitted. Will not apply changes to imagestreams.")
                self.apply = False
                self.apply_multi_arch = False

        span = trace.get_current_span()
        span.set_attributes(
            {
                "doozer.param.emergency_ignore_issues": self.emergency_ignore_issues,
                "doozer.result.viability": self.payload_permitted,
                "doozer.result.apply": self.apply,
                "doozer.result.apply_multi_arch": self.apply_multi_arch,
            }
        )

    @start_as_current_span_async(TRACER, "GenPayloadCli.sync_payloads")
    async def sync_payloads(self):
        """
        Use the payload entries that have been generated across the arches to mirror the images
        out to quay and create the imagestream definitions that will update the release-controller.

        Also re-organize the entries into a hierarchy suitable for creating the heterogeneous
        "multi" payloads, and create those.
        """

        if self.runtime.assembly_type is AssemblyTypes.OVERLAY:
            if not self.payload_permitted:
                return
            expected_arches = set(self.runtime.group_config.konflux.arches)
            if self.mismatched_siblings:
                raise DoozerFatalError('Overlay sync cannot include mismatched sibling builds')
            if (
                self.payload_entries_for_arch
                or set(self.private_payload_entries_for_arch) != expected_arches
                or any(
                    not entries.get('cluster-version-operator')
                    or not entries['cluster-version-operator'].image_meta
                    or entries['cluster-version-operator'].image_meta.get_payload_tag_info()
                    != 'cluster-version-operator'
                    for entries in self.private_payload_entries_for_arch.values()
                )
            ):
                raise DoozerFatalError(
                    'Overlay sync requires private payloads with CVO for every configured architecture'
                )
            from doozerlib.overlay_payload import overlay_history

            namespace, name = payload_imagestream_namespace_and_name(*self.base_imagestream, 'multi', True)
            with oc.project(namespace):
                stream = oc.selector('is/' + name).object(ignore_not_found=True)
                if stream:
                    if self.is_imagestream_locked(stream):
                        return
                    _, due = overlay_history(stream.as_dict().get('spec', {}).get('tags', []))
                    if not due:
                        # This path refreshes the test template but preserves all existing payload tags.
                        await self.apply_overlay_imagestream_update('', name, '', config_only=True)
                        return

        # When we are building a heterogeneous / multiarch payload, we need to
        # keep track of images that are going into each single-arch
        # imagestream. Maps [is_private] -> [tag_name] -> [arch] -> PayloadEntry
        multi_specs: Dict[bool, Dict[str, Dict[str, PayloadEntry]]] = {
            True: dict(),
            False: dict(),
        }

        # Ensure that all payload images have been mirrored before updating
        # the imagestream. Otherwise, the imagestream will fail to import the
        # image.
        # Mirror public first so non-embargoed images in the private repository
        # can mount blobs server-side within the same Quay organization.
        public_repo = self.full_component_repo(repo_type=RepositoryType.PUBLIC)
        private_repo = self.full_component_repo(repo_type=RepositoryType.PRIVATE)
        public_dest_to_src: Dict[str, str] = {}

        if self.runtime.build_system == 'konflux' and (self.apply or self.apply_multi_arch):
            if self.payload_entries_for_arch or self.private_payload_entries_for_arch:
                await self._login_konflux_registry()

        if self.payload_entries_for_arch:
            public_dest_to_src = await self.mirror_payload_content(
                self.payload_entries_for_arch, public_repo, private=False
            )

        if self.private_payload_entries_for_arch:
            reuse_from = (public_repo, public_dest_to_src) if public_dest_to_src else None
            await self.mirror_payload_content(
                self.private_payload_entries_for_arch,
                private_repo,
                private=True,
                reuse_from_repo=reuse_from,
            )

        if self.apply or self.apply_multi_arch:
            await asyncio.sleep(120)

        # Updating public and private image streams
        # Skip single-arch imagestream updates in multi-model mode - only create multi-arch payload
        if not self.multi_model and self.runtime.assembly_type is not AssemblyTypes.OVERLAY:
            for private_mode, payload_entries_for_each_arch_iter in [
                (False, self.payload_entries_for_arch),
                (True, self.private_payload_entries_for_arch),
            ]:
                tasks = []
                for arch, payload_entries in payload_entries_for_each_arch_iter.items():
                    self.logger.info(f"Building payload files for architecture: {arch}; private: {private_mode}")
                    tasks.append(
                        self.generate_specific_payload_imagestreams(arch, private_mode, payload_entries, multi_specs)
                    )
                await asyncio.gather(*tasks)
        else:
            # In multi-model mode, still populate multi_specs for multi-arch creation
            # but don't write/update single-arch imagestreams
            self.logger.info(
                "Skipping single-architecture ImageStream updates; generating multi-architecture payload specifications"
            )
            for private_mode, payload_entries_for_each_arch_iter in [
                (False, self.payload_entries_for_arch),
                (True, self.private_payload_entries_for_arch),
            ]:
                for arch, payload_entries in payload_entries_for_each_arch_iter.items():
                    for payload_tag_name, payload_entry in payload_entries.items():
                        multi_specs[private_mode].setdefault(payload_tag_name, dict())
                        multi_specs[private_mode][payload_tag_name][arch] = payload_entry

        if self.apply_multi_arch:
            if self.runtime.group_config.multi_arch.enabled or self.runtime.assembly_type is AssemblyTypes.OVERLAY:
                await self.sync_heterogeneous_payloads(multi_specs)
            else:
                self.logger.info(
                    "--apply-multi-arch is enabled but the group config / assembly does "
                    "not have group.multi_arch.enabled==true"
                )

    async def _login_konflux_registry(self):
        cmd = [
            'oc',
            'registry',
            'login',
            '--registry',
            'quay.io/redhat-user-workloads',
        ]
        if self.runtime.registry_config:
            cmd.append(f'--registry-config={self.runtime.registry_config}')
        await exectools.cmd_assert_async(cmd)

    async def mirror_payload_content(
        self,
        entries_for_arch: Dict[str, Dict[str, PayloadEntry]],
        dest_repo: str,
        private: bool = False,
        reuse_from_repo: Optional[Tuple[str, Dict[str, str]]] = None,
    ) -> Dict[str, str]:
        """
        Mirror all architectures' payload entries for a destination repository.

        Deduplicates destinations across architectures, mirrors manifest lists
        (and standalone images) in Phase 1 before child single-arch tags in Phase 2,
        and mounts non-embargoed private images server-side from the public repository
        when both share the same registry organization.
        """
        # Phase 1: manifest lists and images without a manifest list (e.g. RHCOS).
        # Phase 2: single-arch tags whose parent manifest list is mirrored in Phase 1.
        ml_and_standalone: Dict[str, str] = {}
        single_arch_with_ml: Dict[str, str] = {}

        mirror_rhcos = self.runtime.group_config.get('rhcos', {}).get('mirror_to_release_dev', False)
        warned_mismatched: Set[str] = set()

        for payload_entries in entries_for_arch.values():
            for tag_name, payload_entry in payload_entries.items():
                if payload_entry.image_meta and payload_entry.image_meta.distgit_key in self.mismatched_siblings:
                    dgk = payload_entry.image_meta.distgit_key
                    if dgk not in warned_mismatched:
                        warned_mismatched.add(dgk)
                        self.logger.warning(f"Skipping mirroring of {dgk} due to mismatched sibling source commits.")
                    continue

                if not payload_entry.image_inspector:
                    if payload_entry.rhcos_build and mirror_rhcos:
                        # Mirror RHCOS images from their source registry to openshift-release-dev
                        src = payload_entry.dest_pullspec
                        sha256 = src.split('@')[-1]
                        mirror_dest = PayloadGenerator.get_mirroring_destination(sha256, dest_repo)
                        ml_and_standalone[mirror_dest] = src
                        # Use digest reference for IS spec entry so it survives status stripping
                        # in the .ci reference release path (oc adm release new --from-image-stream-file)
                        is_dest = f"{dest_repo}@{sha256}"
                        payload_entries[tag_name] = payload_entry._replace(dest_pullspec=is_dest)
                    continue

                src_pullspec = payload_entry.image_inspector.get_pullspec()
                if payload_entry.dest_manifest_list_pullspec:
                    # For heterogeneous release payloads, if a component builds for all arches
                    # (without using -alt images), we can use the manifest list for the images directly from OSBS.
                    # This saves a significant amount of time compared to building the manifest list again.
                    ml_and_standalone[payload_entry.dest_manifest_list_pullspec] = (
                        payload_entry.build_record_inspector.get_build_pullspec()
                    )
                    if payload_entry.dest_pullspec != payload_entry.dest_manifest_list_pullspec:
                        single_arch_with_ml[payload_entry.dest_pullspec] = src_pullspec
                else:
                    ml_and_standalone[payload_entry.dest_pullspec] = src_pullspec

        # Ensure no destination appears in both phases.
        for dest in ml_and_standalone:
            single_arch_with_ml.pop(dest, None)

        all_dest_to_src: Dict[str, str] = {**ml_and_standalone, **single_arch_with_ml}

        # When mirroring the private repo after the public repo in the same Quay org,
        # rewrite non-embargoed entries whose exact source was already mirrored publicly
        # so Quay performs a zero-byte server-side cross-repo blob mount.
        if reuse_from_repo:
            source_repo, source_dest_to_src = reuse_from_repo
            if _same_registry_org(source_repo, dest_repo):
                dest_prefix = f"{dest_repo}:"
                reused_count = 0
                for phase_map in (ml_and_standalone, single_arch_with_ml):
                    for dest_pullspec, orig_src in list(phase_map.items()):
                        if not dest_pullspec.startswith(dest_prefix):
                            continue
                        tag = dest_pullspec[len(dest_prefix) :]
                        if source_dest_to_src.get(f"{source_repo}:{tag}") == orig_src:
                            phase_map[dest_pullspec] = _to_digest_pullspec(source_repo, tag)
                            reused_count += 1
                if reused_count:
                    self.logger.info(
                        "Reusing %d already-public image(s) from %s for same-org mount into %s",
                        reused_count,
                        source_repo,
                        dest_repo,
                    )

        should_mirror = bool(self.apply or self.apply_multi_arch)
        label = 'private' if private else 'public'
        image_chunk_size = 50
        chunk_idx = 0
        semaphore = asyncio.Semaphore(_MIRROR_CHUNK_CONCURRENCY)

        async def _mirror_chunk(file_path: Path, dest_src_pullspecs: List[Tuple[str, str]]):
            @retry(reraise=True, stop=stop_after_attempt(10), wait=wait_exponential(multiplier=2, min=5, max=30))
            async def _run_with_retry():
                # Save the default SRC=DEST input to a file for syncing by 'oc image mirror'
                async with aiofiles.open(file_path, mode="w+", encoding="utf-8") as out_file:
                    for dest_pullspec, src_pullspec in dest_src_pullspecs:
                        await out_file.write(f"{src_pullspec}={dest_pullspec}\n")

                if should_mirror:
                    self.logger.info("Mirroring %d image(s) from %s", len(dest_src_pullspecs), file_path)
                    cmd = [
                        'oc',
                        'image',
                        'mirror',
                        '--keep-manifest-list',
                        '--continue-on-error',
                        f'--filename={str(file_path)}',
                    ]
                    if self.runtime.build_system == 'konflux' and self.runtime.registry_config:
                        cmd.append(f'--registry-config={self.runtime.registry_config}')
                    await asyncio.wait_for(exectools.cmd_assert_async(cmd), timeout=7200)

            async with semaphore:
                await _run_with_retry()

        for phase_map in (ml_and_standalone, single_arch_with_ml):
            if not phase_map:
                continue
            phase_tasks = []
            for pullspec_pair_chunk in chunk(list(phase_map.items()), image_chunk_size):
                src_dest_path = self.output_path.joinpath(f"src_dest.{label}-{chunk_idx}.txt")
                chunk_idx += 1
                phase_tasks.append(_mirror_chunk(src_dest_path, pullspec_pair_chunk))
            await asyncio.gather(*phase_tasks)

        return all_dest_to_src

    async def generate_specific_payload_imagestreams(
        self,
        arch: str,
        private_mode: bool,
        payload_entries: Dict[str, PayloadEntry],
        # Map [is_private] -> [tag_name] -> [arch] -> PayloadEntry
        multi_specs: Dict[bool, Dict[str, Dict[str, PayloadEntry]]],
    ):
        """
        For the specific arch, -priv, and payload entries, generate the imagestreams.
        Populate multi_specs with the single-arch images that need composing into the multi-arch imagestream.
        """

        # Generate arch/privacy-specific imagestream tags for the payload
        istags: List[Dict] = []
        # Typically for a stream update, we want to prune unused imagestream
        # tags. But setting this flag indicates we don't expect to have all the
        # tags for a payload, so tags will only be updated, and none removed.
        incomplete_payload_update: bool = False

        # The complete set of expected payload tag names BEFORE filtering out
        # embargoed/mismatched images.  When we know the full picture (no
        # --images/--exclude CLI filter), tags present in the existing
        # imagestream but absent from this set are genuinely deprecated (e.g.
        # for_payload was changed to false) and should be pruned even during
        # an incomplete_payload_update.  Set to None when the CLI filter is
        # active, because payload_entries is already filtered and we cannot
        # distinguish deprecated tags from simply-not-selected ones.
        full_payload_tag_names: Optional[Set[str]] = set(payload_entries.keys())

        if self.runtime.images or self.runtime.exclude:
            # If images are being explicitly included or excluded, assume we will not be
            # performing a full replacement of the imagestream content.
            incomplete_payload_update = True
            # payload_entries is already filtered — we can't tell deprecated
            # from simply-not-selected, so disable deprecated-tag detection.
            full_payload_tag_names = None

        for payload_tag_name, payload_entry in payload_entries.items():
            # Skip mismatched siblings - they were not mirrored and should not be in the imagestream
            if (
                payload_entry.image_meta
                and payload_entry.image_meta.distgit_key in self.mismatched_siblings
                and (self.runtime.assembly_type == AssemblyTypes.STREAM or self.private_only)
            ):
                self.logger.warning(
                    f"Skipping imagestream tag for {payload_entry.image_meta.distgit_key} "
                    f"due to mismatched sibling source commits."
                )
                incomplete_payload_update = True
                continue

            if (
                private_mode is False
                and payload_entry.build_record_inspector
                and payload_entry.build_record_inspector.is_under_embargo()
                and self.runtime.assembly_type == AssemblyTypes.STREAM
            ):
                # No embargoed images for assembly stream
                # should go to the public release controller, so we will not have
                # a complete payload.
                incomplete_payload_update = True
                continue

            # Only add to multi_specs after we've passed all the skip checks
            multi_specs[private_mode].setdefault(payload_tag_name, dict())
            istags.append(self.payload_generator.build_payload_istag(payload_tag_name, payload_entry))
            multi_specs[private_mode][payload_tag_name][arch] = payload_entry

        imagestream_namespace, imagestream_name = payload_imagestream_namespace_and_name(
            *self.base_imagestream, arch, private_mode
        )

        await self.write_imagestream_artifact_file(
            imagestream_namespace, imagestream_name, istags, incomplete_payload_update
        )
        if self.apply:
            await self.apply_arch_imagestream(
                imagestream_namespace,
                imagestream_name,
                istags,
                incomplete_payload_update,
                full_payload_tag_names,
            )

    async def write_imagestream_artifact_file(
        self, imagestream_namespace: str, imagestream_name: str, istags: List[Dict], incomplete_payload_update
    ):
        """
        Write out an artifact showing the entries we expect to add/update in the target
        integration imagestream.
        """

        filename = (
            f"updated-tags-for.{imagestream_namespace}.{imagestream_name}"
            f"{'-partial' if incomplete_payload_update else ''}.yaml"
        )
        async with aiofiles.open(self.output_path.joinpath(filename), mode="w+", encoding="utf-8") as out_file:
            istream_spec = self.payload_generator.build_payload_imagestream(
                imagestream_name,
                imagestream_namespace,
                istags,
                self.assembly_issues,
            )
            await out_file.write(yaml.safe_dump(istream_spec, indent=2, default_flow_style=False))

    async def apply_arch_imagestream(
        self,
        imagestream_namespace: str,
        imagestream_name: str,
        istags: List[Dict],
        incomplete_payload_update: bool,
        full_payload_tag_names: Optional[Set[str]] = None,
    ):
        """
        Orchestrate the update and tag removal for one arch imagestream in the OCP cluster.
        """

        with oc.project(imagestream_namespace):
            istream_apiobj = self.ensure_imagestream_apiobj(imagestream_name)

            if self.is_imagestream_locked(istream_apiobj):
                self.logger.warning(f'The {imagestream_name} imagestream is currently locked by TRT. Skipping updates.')
                return

            pruning_tags, adding_tags = await self.apply_imagestream_update(
                istream_apiobj, istags, incomplete_payload_update, full_payload_tag_names
            )

            if pruning_tags:
                self.logger.warning(
                    'The following tag names are no longer part of the release and will be pruned in %s:%s: %s',
                    imagestream_namespace,
                    imagestream_name,
                    pruning_tags,
                )

                if not self.moist_run:
                    for old_tag in pruning_tags:
                        # Even though we have replaced the .spec on the imagestream, the old tag will still
                        # be reflected in .status. The release controller considers this a legit declaration,
                        # so we must remove it explicitly using `oc delete istag`.
                        # We use a direct subprocess call instead of the openshift-client-python wrapper
                        # because oc.selector().delete() silently fails to remove tags that only exist
                        # in .status.tags (not in .spec.tags).
                        try:
                            await exectools.cmd_assert_async(
                                [
                                    'oc',
                                    'delete',
                                    f'istag/{imagestream_name}:{old_tag}',
                                    '-n',
                                    imagestream_namespace,
                                    '--ignore-not-found',
                                ]
                            )
                        except Exception:
                            # This is not a fatal error, but failure to delete may leave issues being
                            # displayed on the release controller page.
                            self.logger.error(
                                'Unable to delete %s tag fully from %s imagestream in %s:\n%s',
                                old_tag,
                                imagestream_name,
                                imagestream_namespace,
                                traceback.format_exc(),
                            )

            if adding_tags:
                self.logger.warning(
                    'The following tag names are net new to %s:%s: %s',
                    imagestream_namespace,
                    imagestream_name,
                    adding_tags,
                )

    @staticmethod
    def ensure_imagestream_apiobj(imagestream_name) -> oc.APIObject:
        """
        Create the imagestream if it does not exist, and return the api object.
        """

        istream_apiobj = oc.selector(f"imagestream/{imagestream_name}").object(ignore_not_found=True)
        if istream_apiobj:
            return istream_apiobj

        # The imagestream has not been bootstrapped; create it.
        oc.create(
            {
                "apiVersion": "image.openshift.io/v1",
                "kind": "ImageStream",
                "metadata": {
                    "name": imagestream_name,
                },
            }
        )
        return oc.selector(f"imagestream/{imagestream_name}").object()

    @staticmethod
    def is_imagestream_locked(imagestream_obj: oc.APIObject) -> bool:
        """
        Via the CRT "release-tool", TRT can "lock" nightly imagestream, which requests
        that ART stop making updates to the stream for period of time, until the lock
        is removed.
        https://github.com/openshift/release-controller/blob/master/hack/release-tool.py
        """
        imagestream_mode = imagestream_obj.get_annotation('release.openshift.io/mode')
        return imagestream_mode == 'locked'

    async def apply_imagestream_update(
        self,
        istream_apiobj,
        istags: List[Dict],
        incomplete_payload_update: bool,
        full_payload_tag_names: Optional[Set[str]] = None,
    ) -> Tuple[Set[str], Set[str]]:
        """
        Apply changes for one integration imagestream object on the app.ci cluster.
        """

        # gather diffs between old and new, indicating removal or addition
        pruning_tags: Set[str] = set()
        adding_tags: Set[str] = set()

        # create a closure to be applied below against the api object
        def update_single_arch_istags(apiobj: oc.APIObject):
            nonlocal pruning_tags
            nonlocal adding_tags

            new_annotations = dict()
            if apiobj.model.metadata.annotations is not oc.Missing:
                # We must preserve annotations as they contain release controller configuration information
                new_annotations = apiobj.model.metadata.annotations._primitive()

                # Remove old inconsistency information if it exists
                new_annotations.pop("release.openshift.io/inconsistency", None)

            new_annotations.update(self.payload_generator.build_imagestream_annotations(self.assembly_issues))

            apiobj.model.metadata["annotations"] = new_annotations

            incoming_tag_lookup = {istag["name"]: istag for istag in istags}
            incoming_tag_names = set(incoming_tag_lookup.keys())
            existing_tag_names = set([istag["name"] for istag in apiobj.model.spec.tags])
            adding_tags = incoming_tag_names - existing_tag_names

            for existing_istag in apiobj.model.spec.tags:
                # When TRT reverts an image using release-tool (https://github.com/openshift/release-controller/blob/master/hack/release-tool.py)
                # it means they are setting a tag pointing to image X to use an older image Y.
                # Since there is something wrong with X, they don't want to unstick
                # from Y until a new image Z supersedes X.
                # To accomplish this, the 'revert' verb adds an annotation to the
                # istag being reverted with the value "reverted-from: X".
                # Thus, we should not update the annotated tag UNTIL our
                # target image is something other than X.
                # Note that existing_istag.annotations may be None (vs model.Missing) if
                # "annotations: null" is specified in the istag, so take care before
                # assuming it is dict-like.
                if existing_istag.annotations and 'reverted-from' in existing_istag.annotations:
                    revereted_tag_name = existing_istag.name
                    reverted_from_image = existing_istag.annotations['reverted-from']
                    reverted_to_image = existing_istag['from'].name
                    if revereted_tag_name not in incoming_tag_lookup:
                        if not incomplete_payload_update:
                            self.logger.warning(
                                f'The tag {revereted_tag_name} was reverted by TRT from {reverted_from_image} to {reverted_to_image} HOWEVER, the reverted tag is not in the incoming tags (which suggests it should be pruned). That is an unlikely series of events.'
                            )
                    else:
                        target_image = incoming_tag_lookup[revereted_tag_name]['from'].name
                        self.logger.warning(
                            f'The tag {revereted_tag_name} was reverted by TRT from {reverted_from_image} to {reverted_to_image}. Incoming update wants to set target image {target_image}.'
                        )
                        if target_image == reverted_from_image:
                            self.logger.warning(
                                f'The target image matches the reverted image; ART will persist the image TRT reverted to: {reverted_to_image}'
                            )
                            incoming_tag_lookup[revereted_tag_name]['from'].name = reverted_to_image
                            # We must also preserve the annotation to persist the revert for the next update
                            incoming_tag_lookup[revereted_tag_name]['annotations'] = (
                                existing_istag.annotations.primitive()
                            )
                        else:
                            self.logger.warning(
                                f'The target image DOES NOT match the reverted image; ART will remove the revert and update to {target_image}'
                            )

            new_istags = list(istags)  # copy, don't update/embed list parameter
            if incomplete_payload_update:
                # If our incoming `istags` don't necessarily include everything in the release,
                # we need to preserve existing tag values that were not updated.
                for istag in apiobj.model.spec.tags:
                    if istag.name not in incoming_tag_names:
                        if full_payload_tag_names is not None and istag.name not in full_payload_tag_names:
                            # Tag is not expected in the full payload — it was deprecated
                            # (e.g. for_payload changed from true to false in ocp-build-data)
                            self.logger.info(
                                'Tag %s is not in the full set of expected payload tags; '
                                'marking as deprecated for pruning.',
                                istag.name,
                            )
                            pruning_tags.add(istag.name)
                        else:
                            # Legitimately missing from incoming set (embargoed/mismatched/filtered) — preserve
                            new_istags.append(istag)
            else:
                # Else, we believe the assembled tags are canonical. Declare
                # old tags to prune.
                pruning_tags = existing_tag_names - incoming_tag_names

            # Also detect stale tags in .status.tags that are no longer in the payload.
            # When build-sync replaces .spec.tags, removed tags persist in .status.tags
            # as "Pushed image" entries maintained by the OpenShift image registry
            # controller. The release controller reads .status.tags too, so stale entries
            # cause deprecated images to appear in nightlies. The only way to clean them
            # up is `oc delete istag`, which is handled by apply_arch_imagestream() for
            # every tag in pruning_tags.
            status_tags = apiobj.model.status.tags
            if status_tags is not oc.Missing and status_tags:
                status_tag_names = {tag.tag for tag in status_tags}
                status_only_stale = status_tag_names - incoming_tag_names - pruning_tags
                if status_only_stale:
                    if full_payload_tag_names is not None:
                        # We know the full expected set — only prune status tags not in it
                        status_deprecated = status_only_stale - full_payload_tag_names
                    else:
                        # When filtered (--images/--exclude), we can't determine what's deprecated
                        status_deprecated = set()
                    pruning_tags |= status_deprecated
                    if status_deprecated:
                        self.logger.info("Detected stale tags in .status.tags that need cleanup: %s", status_deprecated)

            apiobj.model.spec.tags = new_istags

        await modify_and_replace_api_object(istream_apiobj, update_single_arch_istags, self.output_path, self.moist_run)
        return pruning_tags, adding_tags

    async def sync_heterogeneous_payloads(self, multi_specs: Dict[bool, Dict[str, Dict[str, PayloadEntry]]]):
        """
        We now generate the artifacts to create heterogeneous release payloads (suitable for
        clusters with multiple arches present). A heterogeneous or 'multi' release payload is a
        manifest list (i.e. it consists of N release payload manifests, one for each arch).

        The release payload images referenced in the multi-release payload manifest list are
        themselves somewhat standard release payloads (i.e. they are based on CVO images for their
        arch) BUT, each component image they reference is a manifest list. For example, the `cli`
        image in the s390x release payload will point to a manifest list composed of cli image
        manifests for each architecture.

        So the top-level release payload pullspec is a manifest list, referencing release payload
        images for each arch, and these arch specific payload images reference manifest list based
        components pullspecs.

        The outcome is that this method creates/updates:
        1. A component imagestream containing a tag per image component, similar to what we do for
           single-arch assemblies, but written to a file rather than applied to the cluster.
        2. For each arch, a payload image based on its CVO, built with references to the (multi-arch)
           components in this imagestream and stored in
           * the selected public payload repository for public payloads or
           * quay.io/openshift-release-dev/ocp-release-priv for private custom assemblies.
        3. A multi payload image, which is a manifest list built from the arch-specific release
           payload images and stored in the same quay.io repos as above.
        4. A _release_ imagestream per assembly to record tag(s) for multi-arch payload image(s)
           created in step 3, e.g. `4.11-art-latest-multi` for `stream` assembly or
           `4.11-art-assembly-4.11.4-multi` for other assemblies.
        """

        for private_mode in self.privacy_modes:
            if private_mode and not self.private_only:
                self.logger.info("Multi-arch staging for private nightlies is disabled")
                continue

            imagestream_namespace, imagestream_name = payload_imagestream_namespace_and_name(
                *self.base_imagestream, "multi", private_mode
            )

            multi_release_istag: str  # The tag to record the multi release payload image
            multi_release_manifest_list_tag: str  # The quay.io tag to preserve the multi payload
            multi_release_istag, multi_release_manifest_list_tag = self.get_multi_release_names(private_mode)

            tasks = []
            for tag_name, arch_to_payload_entry in multi_specs[private_mode].items():
                tasks.append(self.build_multi_istag(tag_name, arch_to_payload_entry, imagestream_namespace))
            multi_istags: List[Dict] = await asyncio.gather(*tasks)

            # now multi_istags contains istags which all point to component manifest lists. We must
            # run oc adm release new on this set of tags -- once for each arch - to create the arch
            # specific release payloads.
            multi_release_is = self.payload_generator.build_payload_imagestream(
                imagestream_name,
                imagestream_namespace,
                multi_istags,
                assembly_wide_inconsistencies=self.assembly_issues,
            )

            # We will then stitch those arch specific payload images together into a release payload
            # manifest list.
            release_repo = PRIVATE_RELEASE_IMAGE_REPO if private_mode else f"quay.io/{'/'.join(self.release_repo)}"
            multi_release_dest = f"{release_repo}:{multi_release_manifest_list_tag}"
            final_multi_pullspec: str = await self.create_multi_release_image(
                imagestream_name, multi_release_is, multi_release_dest, multi_release_istag, multi_specs, private_mode
            )
            self.logger.info(f"The final pull_spec for the multi release payload is: {final_multi_pullspec}")

            with oc.project(imagestream_namespace):
                await self.apply_multi_imagestream_update(final_multi_pullspec, imagestream_name, multi_release_istag)

    def get_multi_release_names(self, private_mode: bool) -> Tuple[str, str]:
        """
        Determine a unique name for the multi release (recorded in the imagestream for the assembly) and a
        quay.io tag to prevent garbage collection of the image -- as of 2022-09-09, both tags are
        the same.
        """

        # For multi-model mode, extract timestamp from the resolved multi-model nightly name
        if self.multi_model:
            # Multi-model nightly format: 4.21.0-0.nightly-2025-11-12-194750
            # Extract the timestamp: 2025-11-12-194750 (skip the "nightly" part)
            # Use the resolved nightly name, not the original spec
            nightly_name = self.resolved_multi_model_nightly or self.multi_model
            parts = nightly_name.split('-')
            if len(parts) >= 6:
                # Last 4 parts are: YYYY, MM, DD, HHMMSS (skip "nightly" which is 5th from last)
                multi_ts = '-'.join(parts[-4:])
            else:
                raise DoozerFatalError(f"Could not extract timestamp from multi-model nightly {nightly_name}")
        else:
            multi_ts = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d-%H%M%S")

        if self.runtime.assembly_type is AssemblyTypes.OVERLAY:
            if not private_mode:
                raise DoozerFatalError('Overlay payloads may only use private repositories')
            name = f'{self.runtime.get_minor_version()}.0-0.nightly-{self.runtime.assembly}-multi-priv-{multi_ts}'
            return name, name

        if self.runtime.assembly_type is AssemblyTypes.STREAM:
            # We are publicizing a nightly. Unlike single-arch payloads, the release controller does
            # not react to 4.x-art-latest updates and create a timestamp-based name. We create the
            # nightly name in doozer.
            multi_release_istag = (
                f"{self.runtime.get_minor_version()}.0-0.nightly{go_suffix_for_arch('multi', private_mode)}-{multi_ts}"
            )
            # Tag the release image with same name as release displayed in the release controller
            multi_release_manifest_list_tag = multi_release_istag
        else:
            # Tag the release image in quay with anything unique; we just don't want it garbage
            # collected. It will not show up in the release controller. The only purpose of this
            # image is to provide inputs to the promotion job, which looks at the imagestream
            # and not for this tag.
            multi_release_manifest_list_tag = (
                f"{self.runtime.get_minor_version()}.0-0.art-assembly-"
                f"{self.runtime.assembly}{go_suffix_for_arch('multi', private_mode)}-"
                f"{multi_ts}"
            )
            # This will be the singular tag we create in an imagestream on app.ci. The actual name
            # does not matter, because it will not be visible in the release controller and will not
            # be the ultimate name used to promote the release. It must be unique, however, because
            # Cincinnati chokes if multiple images exist in the repo with the same release name.
            multi_release_istag = multi_release_manifest_list_tag
        return multi_release_istag, multi_release_manifest_list_tag

    async def build_multi_istag(
        self, tag_name: str, arch_to_payload_entry: Dict[str, PayloadEntry], imagestream_namespace: str
    ) -> Dict:
        """
        Build a single imagestream tag for a component in a multi-arch payload.
        """

        # There are two flows:
        # 1. The images for ALL arches were part of the same brew built manifest list. In this case,
        #    we want to reuse the manifest list (it was already mirrored during the mirroring step).
        # 2. At least one arch for this component does not have the same manifest list as the
        #    other images. This will always be true for RHCOS, but also applies
        #    to -alt images. In this case, we must stitch a manifest list together ourselves.
        entries: List[PayloadEntry] = list(arch_to_payload_entry.values())
        # Determine which flow applies by checking whether all entries have the same manifest list
        manifest_list_dests: Set[str] = set(entry.dest_manifest_list_pullspec for entry in entries)
        if len(manifest_list_dests) == 1 and set(manifest_list_dests).pop():  # only one, and not None
            # Flow 1: Just reuse the manifest list built in brew and synced to a tag in quay.
            output_digest_pullspec = exchange_pullspec_tag_for_shasum(
                manifest_list_dests.pop(), entries[0].image_inspector.get_manifest_list_digest()
            )
            self.logger.info(f"Reusing brew manifest-list {output_digest_pullspec} for component {tag_name}")
        else:
            # Flow 2: Build a new manifest list and push it to quay.
            output_digest_pullspec = await self.create_multi_manifest_list(
                tag_name, arch_to_payload_entry, imagestream_namespace
            )

        issues = list(
            issue  # collect issues from each payload entry.
            for payload_entry in entries
            for issue in payload_entry.issues or []
        )
        return self.payload_generator.build_payload_istag(
            tag_name,
            PayloadEntry(
                dest_pullspec=output_digest_pullspec,
                issues=issues,
            ),
        )

    async def create_multi_manifest_list(
        self, tag_name: str, arch_to_payload_entry: Dict[str, PayloadEntry], imagestream_namespace: str
    ) -> str:
        """
        Create and publish a manifest list for a component in a multi-arch payload.
        """

        # podman on rhel7.9 (like buildvm) does not support manifest lists. Instead we use a tool
        # named manifest-list which is available through epel for rhel7 and can be installed
        # directly on fedora. The format for input is https://github.com/estesp/manifest-tool
        # Let's create some yaml input files.
        component_manifest_path: Path = self.output_path.joinpath(
            f"{imagestream_namespace}.{tag_name}.manifest-list.yaml"
        )
        self.logger.info(f"Stitching {component_manifest_path} manifest-list spec for component {tag_name}")
        manifests: List[Dict] = []
        # Ensure we create a new tag for each manifest list. Unlike images, if we push a manifest
        # list that seems to contain the same content (i.e. references the exact same manifests), it
        # will still have a different digest. This means pushing a seemingly identical manifest list
        # to the same tag will cause the original to lose the tag and be garbage collected.
        manifest_list_hash = hashlib.sha256(self.runtime.uuid.encode("utf-8"))
        for arch, payload_entry in arch_to_payload_entry.items():
            manifests.append(
                {
                    "image": payload_entry.dest_pullspec,
                    "platform": {
                        "os": "linux",
                        "architecture": go_arch_for_brew_arch(arch),
                    },
                }
            )
            manifest_list_hash.update(payload_entry.dest_pullspec.encode("utf-8"))

        # We need a unique tag for the manifest list image so that it does not get garbage collected.
        # To calculate a tag that will vary depending on the individual manifests being added,
        # we've calculated a sha256 of all the manifests being added.
        repository_type = RepositoryType.PRIVATE if self.private_only else RepositoryType.PUBLIC
        output_pullspec = f"{self.full_component_repo(repository_type)}:sha256-{manifest_list_hash.hexdigest()}"

        # write the manifest list to a file and push it to the registry.
        async with aiofiles.open(component_manifest_path, mode="w+") as ml:
            await ml.write(yaml.safe_dump(dict(image=output_pullspec, manifests=manifests), default_flow_style=False))
        await manifest_tool(f'push from-spec {str(component_manifest_path)}', auth_file=self.runtime.registry_config)

        # we are pushing a new manifest list, so return its sha256 based pullspec
        sha = await find_manifest_list_sha(output_pullspec, registry_config=self.runtime.registry_config)
        return exchange_pullspec_tag_for_shasum(output_pullspec, sha)

    async def create_multi_release_image(
        self,
        imagestream_name: str,
        multi_release_is: Dict,
        multi_release_dest: str,
        multi_release_name: str,
        multi_specs: Dict[bool, Dict[str, Dict[str, PayloadEntry]]],
        private_mode: bool,
    ) -> str:
        """
        Create and publish a "multi" release image for each arch. These all have the same content,
        just the release image itself is arch-specific (based on arch CVO). Then stitch them
        together into a manifest list.
        Returns: a pullspec for the manifest list of release images.
        """

        # Write the imagestream to a file ("oc adm release new" can read from a file instead of
        # openshift cluster API)
        multi_release_is_path: Path = self.output_path.joinpath(f"{imagestream_name}-release-imagestream.yaml")
        async with aiofiles.open(multi_release_is_path, mode="w+") as mf:
            await mf.write(yaml.safe_dump(multi_release_is))

        @retry(reraise=True, stop=stop_after_attempt(10), wait=wait_fixed(60))
        async def _run(to_image, to_image_base):
            cmd = [
                "oc",
                "adm",
                "release",
                "new",
                f"--name={multi_release_name}",
                "--reference-mode=source",
                "--keep-manifest-list",
                f"--from-image-stream-file={str(multi_release_is_path)}",
                f"--to-image-base={to_image_base}",
                f"--to-image={to_image}",
                "--metadata",
                json.dumps({"release.openshift.io/architecture": "multi"}),
            ]
            if self.runtime.registry_config:
                cmd.append(f"--registry-config={self.runtime.registry_config}")
            return await exectools.cmd_assert_async(cmd)

        # This will map arch names to a release payload pullspec we create for that arch
        # (i.e. based on the arch's CVO image)
        arch_release_dests: Dict[str, str] = dict()

        # CVO is required for multi-arch releases - if it's missing (e.g., due to embargo),
        # we cannot build a release payload
        if "cluster-version-operator" not in multi_specs[private_mode]:
            raise DoozerFatalError(
                "cluster-version-operator is missing from multi-arch payload specs. "
                "Cannot build multi-arch release without CVO. "
                f"This may be due to embargo (for {'public' if not private_mode else 'private'} payload), "
                "or other filtering."
            )

        for arch, cvo_entry in multi_specs[private_mode]["cluster-version-operator"].items():
            arch_release_dests[arch] = f"{multi_release_dest}-{arch}"
            # Create the arch specific release payload containing tags pointing to manifest list
            # component images.
            # Note: Do not use asyncio.gather here because it can result in a large number of
            # concurrent requests to the registry, which can cause unexpected EOFs/fails
            await _run(to_image=arch_release_dests[arch], to_image_base=cvo_entry.dest_pullspec)

        return await self.create_multi_release_manifest_list(arch_release_dests, imagestream_name, multi_release_dest)

    async def create_multi_release_manifest_list(
        self, arch_release_dests: Dict[str, str], imagestream_name: str, multi_release_dest: str
    ) -> str:
        """
        Create a manifest list spec containing references to the arch specific release payloads
        created. Return sha-based pullspec.
        """

        ml_dict = {
            "image": f"{multi_release_dest}",
            "manifests": [
                {
                    "image": arch_release_payload,
                    "platform": {
                        "os": "linux",
                        "architecture": go_arch_for_brew_arch(arch),
                    },
                }
                for arch, arch_release_payload in arch_release_dests.items()
            ],
        }

        release_payload_ml_path = self.output_path.joinpath(f"{imagestream_name}.manifest-list.yaml")
        async with aiofiles.open(release_payload_ml_path, mode="w+") as ml:
            await ml.write(yaml.safe_dump(ml_dict, default_flow_style=False))

        await manifest_tool(f'push from-spec {str(release_payload_ml_path)}', auth_file=self.runtime.registry_config)

        # if we are actually pushing a manifest list, then we should derive a sha256 based pullspec
        sha = await find_manifest_list_sha(multi_release_dest, registry_config=self.runtime.registry_config)
        return exchange_pullspec_tag_for_shasum(multi_release_dest, sha)

    def overlay_rc_config(self):
        from doozerlib.overlay_payload import release_controller_config

        return release_controller_config(
            self.runtime.get_minor_version(), self.runtime.assembly, self.runtime.overlay_plan.basis
        )

    async def apply_overlay_imagestream_update(self, pullspec, name, tag_name, config_only=False):
        from doozerlib.overlay_payload import overlay_history

        stream = self.ensure_imagestream_apiobj(name)
        if self.is_imagestream_locked(stream):
            self.logger.warning('Overlay ImageStream is locked by TRT; preserving the current payload')
            return
        config = self.overlay_rc_config()
        annotations = self.payload_generator.build_imagestream_annotations(self.assembly_issues)
        annotations['release.openshift.io/config'] = json.dumps(config)

        def update(obj):
            current = obj.as_dict()
            history, due = overlay_history(current.get('spec', {}).get('tags', []))
            # Refresh RC configuration on every run. Payload markers change only with a new tag.
            existing = current.get('metadata', {}).get('annotations', {})
            if config_only or not due:
                obj.model.metadata.annotations = {**existing, 'release.openshift.io/config': json.dumps(config)}
                return True
            existing = {key: value for key, value in existing.items() if key != 'release.openshift.io/inconsistency'}
            obj.model.metadata.annotations = {**existing, **annotations}
            obj.model.spec.tags = history + [
                {
                    'name': tag_name,
                    'from': {'kind': 'DockerImage', 'name': pullspec},
                    'referencePolicy': {'type': 'Source'},
                    'importPolicy': {'importMode': 'PreserveOriginal'},
                    'annotations': {**annotations, 'release.openshift.io/rewrite': 'false'},
                }
            ]
            return True

        await modify_and_replace_api_object(
            stream, update, self.output_path, self.moist_run or not (self.apply or self.apply_multi_arch)
        )

    async def apply_multi_imagestream_update(
        self, final_multi_pullspec: str, imagestream_name: str, multi_release_istag: str
    ):
        """
        If running with assembly==stream, updates release imagestream with a new imagestream tag for the nightly. Older
        nightlies are pruned from the release imagestream.
        When running for non-stream, creates 4.x-art-assembly-$name with the pullspec to contain the newly created
        pullspec.
        """

        if self.runtime.assembly_type is AssemblyTypes.OVERLAY:
            return await self.apply_overlay_imagestream_update(
                final_multi_pullspec, imagestream_name, multi_release_istag
            )

        multi_art_latest_is = self.ensure_imagestream_apiobj(imagestream_name)

        if self.is_imagestream_locked(multi_art_latest_is):
            self.logger.warning(f'The {imagestream_name} imagestream is currently locked by TRT. Skipping updates.')
            return

        # For nightlies, these will be set as annotations on the release imagestream tag.
        # For non-nightlies, the new 4.x-art-assembly-$name the annotations will also be
        # applied at the top level annotations for the imagestream.
        pipeline_metadata_annotations = {
            'release.openshift.io/build-url': os.getenv('BUILD_URL', ''),
            'release.openshift.io/runtime-brew-event': str(self.runtime.brew_event),
        }

        def add_multi_nightly_release(obj: oc.APIObject):
            obj_model = obj.model
            if obj_model.spec.tags is oc.Missing:
                obj_model.spec["tags"] = oc.ListModel([])

            if self.runtime.assembly_type is AssemblyTypes.STREAM:
                # For normal 4.x-art-latest, we update the imagestream with individual component images
                # and the release controller formulates the nightly. For multi-arch, this is not
                # possible (notably, the CI internal registry does not support manifest lists). Instead,
                # in the ocp-multi namespace, the 4.x-art-latest imagestreams are configured
                # `as: Stable`: https://github.com/openshift/release/pull/24130
                # This means the release controller treats entries in these imagestreams the same way it
                # treats it when ART tags into is/release; i.e. it treats it as an official release.
                # With this comes the responsibility to prune nightlies ourselves.
                # The goal is to keep the list short, but to ensure that at least two accepted nightlies
                # remain in the list, if there are at least two to begin with. Having at least one
                # accepted nightly in the list is necessary to trigger upgrade tests from an old accepted
                # nightly to a new one.
                def is_accepted(tag):
                    # Returns true if the imagestream tag has been accepted.
                    annotations = tag.get('annotations') or {}  # Handle `annotations: null`
                    return annotations.get('release.openshift.io/phase', 'Unknown') == 'Accepted'

                imagestream_tags: List = obj_model.spec["tags"]._primitive()

                # Filter out only nightly tags, other (i.e. non-nightly) tags like "tickle" are preserved
                release_tags = []
                other_tags = []
                for tag in imagestream_tags:
                    if 'nightly-multi' in tag.get('name', ''):
                        release_tags.append(tag)
                    else:
                        other_tags.append(tag)

                new_release_tags = release_tags[-5:]  # Preserve the most recent five

                latest_accepted = list(filter(is_accepted, new_release_tags))
                if len(latest_accepted) < 2:
                    remaining_tags = release_tags[:-5]
                    remaining_accepted = list(filter(is_accepted, remaining_tags))
                    new_release_tags = (
                        remaining_accepted[-2:] + new_release_tags
                    )  # Keep the newest accepted of the payloads we were going to otherwise prune

                if release_tags:
                    last_nightly_tagname = release_tags[-1].get('name', None)
                    if last_nightly_tagname:
                        date_str = last_nightly_tagname.split('-multi-')[
                            -1
                        ]  # 4.18.0-0.nightly-multi-2024-10-10-163835 => "2024-10-10-163835"
                        last_nightly_time = datetime.strptime(date_str, "%Y-%m-%d-%H%M%S")
                        current_time = datetime.utcnow()

                        major = self.runtime.group_config.vars['MAJOR']
                        minor = self.runtime.group_config.vars['MINOR']

                        master_major, master_minor = extract_version_fields(what_is_in_master(), at_least=2)
                        if major != master_major or minor != master_minor:
                            next_nightly_delay = timedelta(hours=6)
                        else:
                            # More frequent nightlies for master
                            next_nightly_delay = timedelta(hours=6)

                        # In multi-model mode, skip rate-limiting to allow on-demand multi-arch payload generation
                        if not self.multi_model and current_time < last_nightly_time + next_nightly_delay:
                            self.logger.info(
                                f'The last nightly {last_nightly_tagname} is less than {next_nightly_delay}h old; skipping release controller update'
                            )
                            return

                obj_model.spec["tags"] = other_tags + new_release_tags

                # When spec tags are removed, their entry under the imagestream.status field should also
                # be removed by the imagestream controller. The release controller will delete the
                # mirror imagestream that was created for the payload.

            else:
                # For non-stream 4.x-art-assembly-$name, old imagestreamtags should be removed.
                obj_model.spec["tags"].clear()
                obj_model.metadata.annotations = pipeline_metadata_annotations

            # Now append a tag for our new nightly.
            obj_model.spec["tags"].append(
                {
                    "from": {
                        "kind": "DockerImage",
                        "name": final_multi_pullspec,
                    },
                    "referencePolicy": {
                        "type": "Source",
                    },
                    "importPolicy": {
                        "importMode": "PreserveOriginal",
                    },
                    "name": multi_release_istag,
                    "annotations": dict(
                        **{
                            # Prevents the release controller from trying to create a local registry release payload
                            # with oc adm release new.
                            "release.openshift.io/rewrite": "false",
                        },
                        **pipeline_metadata_annotations,
                    ),
                }
            )
            return True

        await modify_and_replace_api_object(
            multi_art_latest_is, add_multi_nightly_release, self.output_path, self.moist_run
        )


class PayloadGenerator:
    def __init__(self, runtime: Runtime = None, package_rpm_finder=None):
        self.runtime = runtime
        self.package_rpm_finder = package_rpm_finder

    @staticmethod
    def find_mismatched_siblings(
        build_record_inspectors: Iterable[Optional[BuildRecordInspector]],
    ) -> List[Tuple[BuildRecordInspector, BuildRecordInspector]]:
        """
        Sibling images are those built from the same repository. We need to throw an error
        if there are sibling built from different commits.
        :return: Returns a list of (BuildRecordInspector,BuildRecordInspector)
                 where the first item is a mismatched sibling of the second
        """

        class RepoBuildRecord(NamedTuple):
            build_record_inspector: BuildRecordInspector
            source_git_commit: str

        # Maps (SOURCE_GIT_URL, EL_TARGET) -> RepoBuildRecord(SOURCE_GIT_COMMIT, DISTGIT_KEY, NVR).
        # Where the Tuple is the first build encountered claiming it is sourced from the SOURCE_GIT_URL
        # for that RHEL target. Keying on the RHEL target in addition to the URL prevents images that
        # share an upstream repo but target different RHEL versions (e.g. an el9 and an el10 variant)
        # from being flagged as mismatched siblings when they are built from different commits.
        repo_builds: Dict[Tuple[str, int], RepoBuildRecord] = dict()

        mismatched_siblings: List[Tuple[BuildRecordInspector, BuildRecordInspector]] = []
        for build_record_inspector in build_record_inspectors:
            if not build_record_inspector:
                # No build for this component at present.
                continue

            image_meta = build_record_inspector.get_image_meta()
            if image_meta.config.content.source.allow_mismatched_siblings:
                logger.info(
                    "Skipping sibling check for %s (allow_mismatched_siblings is set)",
                    image_meta.distgit_key,
                )
                continue

            # Group siblings by their original repository, even when an assembly overrides the URL.
            source_url = image_meta.raw_config.content.source.git.url
            source_git_commit = build_record_inspector.get_source_git_commit()
            if not source_url or not source_git_commit:
                # This is true for distgit only components.
                continue

            # Make sure URLs are comparable regardless of git: or https:
            source_url = convert_remote_git_to_https(source_url)

            # Images sharing an upstream repo but targeting different RHEL versions are not siblings.
            el_target = image_meta.branch_el_target()
            repo_key = (source_url, el_target)

            potential_conflict: RepoBuildRecord = repo_builds.get(repo_key, None)
            if potential_conflict:
                # Another component has build from this repo before. Make
                # sure it built from the same commit.
                if potential_conflict.source_git_commit != source_git_commit:
                    mismatched_siblings.append((build_record_inspector, potential_conflict.build_record_inspector))
                    red_print(
                        "The following NVRs are siblings but built from different commits: "
                        f"{potential_conflict.build_record_inspector.get_nvr()} and "
                        f"{build_record_inspector.get_nvr()}",
                        file=sys.stderr,
                    )
            else:
                # No conflict, so this is our first encounter for this repo; add it to our tracking dict.
                repo_builds[repo_key] = RepoBuildRecord(
                    build_record_inspector=build_record_inspector, source_git_commit=source_git_commit
                )

        return mismatched_siblings

    @staticmethod
    def find_rhcos_build_rpm_inconsistencies(
        rhcos_builds: List[RHCOSBuildInspector], *, include_rhel10: bool = False
    ) -> Dict[str, Dict[str, List[str]]]:
        """
        Looks through a set of RHCOS builds and finds if any of those builds contains a package version that
        is inconsistent with the same package in another RHCOS build.
        :return: Maps each inconsistent RPM name to its NVRs and the architectures installing each NVR.
        """

        rpm_uses: Dict[str, Dict[str, List[str]]] = {}

        for rhcos_build in rhcos_builds:
            for name, epoch, version, release, arch, repo_name in rhcos_build.get_os_metadata_rpm_list():
                if not include_rhel10 and repo_name in COREOS_RHEL10_STREAMS:
                    continue
                rpm_name = name
                nvr = f"{name}-{version}-{release}"
                if rpm_name not in rpm_uses:
                    rpm_uses[rpm_name] = dict()
                if nvr not in rpm_uses[rpm_name]:
                    rpm_uses[rpm_name][nvr] = []
                rpm_uses[rpm_name][nvr].append(rhcos_build.brew_arch)

        # Report back rpm name keys which were associated with more than one NVR in the set of RHCOS builds.
        return {rpm_name: nvr_dict for rpm_name, nvr_dict in rpm_uses.items() if len(nvr_dict) > 1}

    @staticmethod
    def find_rhcos_build_kernel_inconsistencies(rhcos_build: RHCOSBuildInspector) -> List[Dict[str, str]]:
        """
        Looks through a RHCOS build and finds if any of those builds contains a kernel-rt version that
        is inconsistent with kernel.

        e.g. kernel-4.18.0-372.43.1.el8_6 and kernel-rt-4.18.0-372.43.1.rt7.200.el8_6 are consistent,
        while kernel-4.18.0-372.43.1.el8_6 and kernel-rt-4.18.0-372.41.1.rt7.198.el8_6 are not.
        :return: Returns List[Dict[inconsistent_rpm_name, rpm_nvra]] The List will be empty
                 if there are no inconsistencies detected.
        """
        inconsistencies = []
        # rpm_list will be a list of rpms.
        # Each entry is another list in the format of [name, epoch, version, release, arch].
        rpm_list = rhcos_build.get_os_metadata_rpm_list()
        rpms_dict = {entry[0]: entry[:-1] for entry in rpm_list if entry[-1] not in COREOS_RHEL10_STREAMS}

        def _to_nvr(nevra):
            return f'{nevra[0]}-{nevra[2]}-{nevra[3]}'

        if {"kernel-core", "kernel-rt-core"} <= rpms_dict.keys():
            kernel_entry = rpms_dict["kernel-core"]
            kernel_rt_entry = rpms_dict["kernel-rt-core"]

            # ["kernel-core", 0, "4.18.0", "372.43.1.el8_6", "x86_64"] => ["4.18.0", "372.43.1.el8_6"]
            kernel_v, kernel_r = kernel_entry[2:4]
            # ["kernel-rt-core", 0, "4.18.0", "4.18.0-372.41.1.rt7.198.el8_6", "x86_64"] => ["4.18.0", "4.18.0-372.41.1.rt7.198.el8_6"]
            kernel_rt_v, kernel_rt_r = kernel_rt_entry[2:4]
            inconsistency = False
            if kernel_v != kernel_rt_v:
                inconsistency = True
            elif kernel_r != kernel_rt_r:
                # 372.43.1.el8_6 => 372.43.1
                kernel_r = kernel_r.rsplit('.', 1)[0]
                # 372.41.1.rt7.198.el8_6 => 372.41.1
                kernel_rt_r = kernel_rt_r.rsplit('.', 3)[0]
                if kernel_r != kernel_rt_r:
                    inconsistency = True
            if inconsistency:
                inconsistencies.append(
                    {
                        "kernel-core": _to_nvr(kernel_entry[:-1]),
                        "kernel-rt-core": _to_nvr(kernel_rt_entry[:-1]),
                    }
                )
        return inconsistencies

    RHCOS_DEFAULT_STREAM = "rhel-coreos"
    DTK_KERNEL_FLAVORS = {
        f"{flavor}-{suffix}": flavor
        for flavor in ("kernel", "kernel-rt")
        for suffix in ("core", "modules", "modules-core", "modules-extra")
    }

    @classmethod
    def rhcos_rpm_stream(cls, repo_name: str) -> str:
        return "rhel-coreos-10" if repo_name in COREOS_RHEL10_STREAMS else cls.RHCOS_DEFAULT_STREAM

    @classmethod
    def dtk_kernel_requirements(
        cls, rhcos_rpms: Iterable[list], configured_packages: Iterable[str]
    ) -> List[Tuple[str, str]]:
        """Pair RHCOS kernel and module RPMs with the DTK development RPM they need."""
        configured_packages = set(configured_packages)
        if not configured_packages.intersection({"kernel", "kernel-rt"}):
            return []

        requirements = set()
        for name, _, version, release, arch, repo_name in rhcos_rpms:
            flavor = cls.DTK_KERNEL_FLAVORS.get(name)
            if not flavor:
                continue
            if flavor == "kernel-rt":
                # DTK supplies RT development RPMs on x86_64. Older releases
                # with a separately versioned .rt build opt in via kernel-rt.
                if arch != "x86_64" or (".rt" in release and "kernel-rt" not in configured_packages):
                    continue
            elif "kernel" not in configured_packages or (name == "kernel-core" and "extensions" in repo_name):
                # The base OS determines the standard boot kernel.
                continue

            requirements.add((f"{name}-{version}-{release}", f"{flavor}-devel-{version}-{release}"))

        return sorted(requirements)

    @staticmethod
    def dtk_kernel_mismatch(
        requirements: Iterable[Tuple[str, str]], installed_rpms: Iterable[str]
    ) -> Optional[Tuple[str, str, Set[str]]]:
        """Return the first RHCOS RPM whose matching DTK development RPM is missing or ambiguous."""
        installed_by_name: Dict[str, Set[str]] = {}
        for nvr in installed_rpms:
            installed_by_name.setdefault(nvr.rsplit("-", 2)[0], set()).add(nvr)
        for rhcos_nvr, required_nvr in requirements:
            found = installed_by_name.get(required_nvr.rsplit("-", 2)[0], set())
            if found != {required_nvr}:
                return rhcos_nvr, required_nvr, found
        return None

    def validate_dtk_kernel_consistency(
        self,
        distgit_key: str,
        bri: BuildRecordInspector,
        rhcos_build: RHCOSBuildInspector,
        requirements: List[Tuple[str, str]],
    ) -> Optional[AssemblyIssue]:
        if not requirements:
            return None
        if self.runtime.build_system == "konflux":
            installed_rpms = bri.get_build_obj().installed_rpms or []
        else:
            image = bri.get_image_inspector(rhcos_build.brew_arch)
            installed_rpms = (
                [f"{rpm['name']}-{rpm['version']}-{rpm['release']}" for rpm in image.get_installed_rpm_dicts()]
                if image
                else []
            )

        mismatch = self.dtk_kernel_mismatch(requirements, installed_rpms)
        if mismatch:
            rhcos_nvr, required_nvr, found = mismatch
            actual = ", ".join(sorted(found)) if found else "no matching development RPM"
            return AssemblyIssue(
                f"{rhcos_build} has {rhcos_nvr}, which requires {required_nvr} in "
                f"'{distgit_key}' build {bri.get_nvr()}. DTK RPMs found: {actual}",
                distgit_key,
                AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
            )
        return None

    @staticmethod
    def normalize_rhcos_consistency_config(
        payload_consistency_config: Dict[str, Any],
    ) -> Dict[str, Dict[str, List[str]]]:
        """
        Normalizes rhcos.require_consistency into the stream-aware nested form:
          {stream_name: {distgit_key: [pkg_name, ...]}}

        Legacy flat form {distgit_key: [pkg_name, ...]} is treated as belonging
        entirely to the "rhel-coreos" (RHEL9) stream.
        """
        if not payload_consistency_config:
            return {}
        values = list(payload_consistency_config.values())
        all_lists = all(isinstance(v, list) for v in values)
        all_dicts = all(isinstance(v, dict) for v in values)
        if not (all_lists or all_dicts):
            raise ValueError(
                f"Unrecognized rhcos.require_consistency format — values must be uniformly "
                f"lists (flat) or dicts (stream-keyed), got mixed: {payload_consistency_config!r}"
            )
        if all_lists:
            return {PayloadGenerator.RHCOS_DEFAULT_STREAM: dict(payload_consistency_config)}
        return dict(payload_consistency_config)

    def find_rhcos_payload_rpm_inconsistencies(
        self,
        primary_rhcos_build: RHCOSBuildInspector,
        payload_bri: Dict[str, BuildRecordInspector],
        payload_consistency_config: Dict[str, Any],
        package_rpm_finder=None,
    ) -> List[AssemblyIssue]:
        """
        Compares designated brew packages installed in designated payload members with the RPMs
        in an RHCOS build, ensuring that both have the same version installed.
        For DTK and kernel packages, compare RHCOS kernel and module RPMs with
        the corresponding development RPMs actually installed in DTK.

        This is a little more tricky with RHCOS than other payload content because RHCOS metadata
        supplies only the installed RPMs, not the package NVRs that brew metadata supplies for
        containers, and the containers may install different subsets of the RPMs a package build
        provides. So we have to do a little more work to find all RPMs for the NVRs installed in the
        member and compare.

        :return: Returns a list of AssemblyIssue objects describing any inconsistencies found.
        """
        issues: List[AssemblyIssue] = []
        logger = primary_rhcos_build.runtime.logger

        stream_requirements = self.normalize_rhcos_consistency_config(payload_consistency_config)

        # Build per-stream RPM index. One RHCOSBuildInspector carries both RHEL9
        # (rhel-coreos) and RHEL10 (rhel-coreos-10) RPMs tagged by repo_name.
        rhcos_rpms_by_stream: Dict[str, List[list]] = {}
        for rpm in primary_rhcos_build.get_os_metadata_rpm_list():
            rhcos_rpms_by_stream.setdefault(self.rhcos_rpm_stream(rpm[-1]), []).append(rpm)

        logger.debug(f"Running payload consistency checks against {primary_rhcos_build}")
        for stream_name, consistency_config in stream_requirements.items():
            rhcos_rpms = rhcos_rpms_by_stream.get(stream_name)
            if rhcos_rpms is None:
                logger.debug(
                    f"RHCOS build {primary_rhcos_build} has no '{stream_name}' RPM metadata; "
                    f"skipping consistency checks for {list(consistency_config.keys())}"
                )
                continue

            rhcos_rpm_vrs = {name: f"{version}-{release}" for name, _, version, release, _, _ in rhcos_rpms}
            for distgit_key, consistent_pkgs in consistency_config.items():
                bbii = payload_bri.get(distgit_key)
                if not bbii:
                    issues.append(
                        AssemblyIssue(
                            f"RHCOS consistency configuration specifies a payload component "
                            f"'{distgit_key}' that does not exist",
                            distgit_key,
                            AssemblyIssueCode.IMPERMISSIBLE,
                        )
                    )
                    continue
                if "driver-toolkit" in distgit_key and {"kernel", "kernel-rt"}.intersection(consistent_pkgs):
                    requirements = self.dtk_kernel_requirements(rhcos_rpms, consistent_pkgs)
                    issues.append(
                        self.validate_dtk_kernel_consistency(distgit_key, bbii, primary_rhcos_build, requirements)
                    )
                    consistent_pkgs = [pkg for pkg in consistent_pkgs if pkg not in {"kernel", "kernel-rt"}]

                for pkg in consistent_pkgs:
                    issues.append(
                        self.validate_pkg_consistency_req(
                            distgit_key,
                            pkg,
                            bbii,
                            rhcos_rpm_vrs,
                            str(primary_rhcos_build),
                            package_rpm_finder or self.package_rpm_finder,
                        )
                    )

        return [issue for issue in issues if issue]

    def validate_pkg_consistency_req(
        self,
        payload_tag: str,
        pkg: str,
        bri: BuildRecordInspector,
        rhcos_rpm_vrs: Dict[str, str],
        rhcos_build_id: str,
        package_rpm_finder=None,
    ) -> Optional[AssemblyIssue]:
        """
        Check that the specified package in the member is consistent with the RHCOS build.

        For Konflux builds, this also detects when multiple versions of the same package
        are installed (e.g., two different kernel versions), which should never happen.
        """
        logger = bri.runtime.logger
        payload_tag_nvr: str = bri.get_nvr()
        logger.debug(f"Checking consistency of {pkg} for {payload_tag_nvr} against {rhcos_build_id}")

        # For Konflux, get ALL installed package NVRs to detect duplicates
        # For Brew, use the old method (only one version per package is expected)
        if self.runtime.build_system == 'konflux':
            # Access the build record directly to get all installed packages
            build_record = bri.get_build_obj()  # Returns KonfluxBuildRecord
            installed_packages = build_record.installed_packages  # List of package NVRs

            # Filter for packages matching the name we're checking
            matching_packages = [pkg_nvr for pkg_nvr in installed_packages if parse_nvr(pkg_nvr)['name'] == pkg]

            if not matching_packages:
                return AssemblyIssue(
                    f"RHCOS consistency configuration specifies that payload tag '{payload_tag}' "
                    f"should install package '{pkg}', but it does not",
                    payload_tag,
                    AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
                )

            # Check if there are multiple versions of the same package installed
            if len(matching_packages) > 1:
                return AssemblyIssue(
                    f"Payload tag '{payload_tag}' has multiple versions of package '{pkg}' installed: "
                    f"{', '.join(matching_packages)}. Only one version should be present.",
                    payload_tag,
                    AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
                )

            # Get the single package build dict
            pkg_finder = package_rpm_finder or self.package_rpm_finder
            pkg_finder._cache_packages(matching_packages)
            build = pkg_finder._packages_build_dicts[matching_packages[0]]

        else:  # Brew
            # First, check for duplicate packages in Brew builds
            # Although OSBS should enforce single versions, check to be safe
            all_rpm_dicts = bri.get_all_installed_rpm_dicts()
            matching_package_nvrs = set()
            for rpm_dict in all_rpm_dicts:
                rpm_nvr = rpm_dict['nvr']
                parsed = parse_nvr(rpm_nvr)
                if parsed['name'] == pkg:
                    # Extract package NVR from RPM NVR (RPMs have arch suffix)
                    # e.g., kernel-5.14.0-427.116.1.el9_4.x86_64 -> kernel-5.14.0-427.116.1.el9_4
                    package_nvr = f"{parsed['name']}-{parsed['version']}-{parsed['release']}"
                    matching_package_nvrs.add(package_nvr)

            if not matching_package_nvrs:
                return AssemblyIssue(
                    f"RHCOS consistency configuration specifies that payload tag '{payload_tag}' "
                    f"should install package '{pkg}', but it does not",
                    payload_tag,
                    AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
                )

            if len(matching_package_nvrs) > 1:
                return AssemblyIssue(
                    f"Payload tag '{payload_tag}' has multiple versions of package '{pkg}' installed: "
                    f"{', '.join(sorted(matching_package_nvrs))}. Only one version should be present.",
                    payload_tag,
                    AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
                )

            # Get the build dict using the old method (now we know there's only one)
            member_nvrs: Dict[str, Dict] = bri.get_all_installed_package_build_dicts(
                package_rpm_finder or self.package_rpm_finder
            )  # by name
            build = member_nvrs[pkg]  # We know this exists now

        # get names of all the actual RPMs included in this package build, because that's what we
        # have for comparison in the RHCOS metadata (not the package name).
        # For Konflux we're tracking package build NVRs as they come from the SBOM
        if self.runtime.build_system == 'brew':
            rpm_names = set(rpm["name"] for rpm in bri.get_rpms_in_pkg_build(build["build_id"]))
        else:
            rpm_names = set(rpm["name"] for rpm in bri.get_rpms_in_pkg_build(build["nvr"], self.package_rpm_finder))

        # find package RPM names in the RHCOS build and check that they have the same version
        required_vr = "-".join([build["version"], build["release"]])
        logger.debug(f"{payload_tag_nvr} {pkg} has RPMs {rpm_names} at version {required_vr}")
        for name in rpm_names:
            # The 64k kernel subpackages can come from a separate build on aarch64.
            if name.startswith("kernel") and "-64k-" in name:
                continue
            vr = rhcos_rpm_vrs.get(name)
            if vr:
                logger.debug(f"RHCOS RPM {name} version is {vr}")
            if vr and vr != required_vr:
                return AssemblyIssue(
                    f"RHCOS and '{payload_tag}' should use the same build of "
                    f"package '{pkg}', but {rhcos_build_id} has {name}-{vr} and "
                    f"{payload_tag_nvr} has {name}-{required_vr} in {build['nvr']}",
                    payload_tag,
                    AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
                )
                # no need to check other RPMs from this package build, one is enough

        return None

    @staticmethod
    def get_mirroring_destination(sha256: str, dest_repo: str) -> str:
        """
        :param sha256: The digest for the image (e.g. "sha256:6084e70110ef....70676c8ca8ee5bd5e891e74")
        :param dest_repo: A pullspec to mirror to, except for the tag. This include registry, organization, and repo.
        :return: Returns the external (quay) image location to which this image should be mirrored in order
                 to be included in an nightly release payload. These tags are meant to leak no information
                 to users watching the quay repo. The image must have a tag or it will be garbage collected.
        """

        tag = sha256.replace(":", "-")  # sha256:abcdef -> sha256-abcdef
        return f"{dest_repo}:{tag}"

    def find_payload_entries(
        self, assembly_inspector: AssemblyInspector, arch: str, dest_repo: str, registry_config: str = None
    ) -> (Dict[str, PayloadEntry], List[AssemblyIssue]):
        """
        Returns a list of images which should be included in the architecture specific release payload.
        This includes images for our group's image metadata as well as RHCOS.
        :param assembly_inspector: An analyzer for the assembly to generate entries for.
        :param arch: The brew architecture name to create the list for.
        :param dest_repo: The registry/org/repo into which the image should be mirrored.
        :param registry_config: Optional path to registry auth config file.
        :return: Map[payload_tag_name] -> PayloadEntry.
        """

        members: Dict[str, PayloadEntry] = self._find_initial_payload_entries(assembly_inspector, arch, dest_repo)
        members = self._replace_missing_payload_entries(
            members, arch, require_cvo=assembly_inspector.runtime.assembly_type is AssemblyTypes.OVERLAY
        )
        rhcos_members, issues = self._find_rhcos_payload_entries(
            assembly_inspector, arch, registry_config=registry_config
        )
        members.update(rhcos_members)
        return members, issues

    def _find_initial_payload_entries(
        self, assembly_inspector: AssemblyInspector, arch: str, dest_repo: str
    ) -> Dict[str, PayloadEntry]:
        # Maps release payload tag name to the PayloadEntry for the image.
        members: Dict[str, Optional[PayloadEntry]] = dict()
        for payload_tag, image_inspector in self.get_group_payload_tag_mapping(assembly_inspector, arch).items():
            if not image_inspector:
                # There is no build for this payload tag for this CPU arch. This
                # will be filled in later in this method for the final list.
                members[payload_tag] = None
                continue

            members[payload_tag] = PayloadEntry(
                image_meta=image_inspector.get_image_meta(),
                build_record_inspector=image_inspector.get_build_inspector(),
                image_inspector=image_inspector,
                dest_pullspec=PayloadGenerator.get_mirroring_destination(image_inspector.get_digest(), dest_repo),
                dest_manifest_list_pullspec=PayloadGenerator.get_mirroring_destination(
                    image_inspector.get_manifest_list_digest(), dest_repo
                ),
                issues=list(),
            )
        return members

    @staticmethod
    def _replace_missing_payload_entries(
        members: Dict[str, PayloadEntry], arch: str, require_cvo: bool = False
    ) -> Dict[str, PayloadEntry]:
        """
        Members contains a complete map of payload tag keys, but some values may be None, indicating that the image
        does not build for this architecture. However, all architecture-specific release payloads must contain the
        full set of tags or 'oc adm release new' will fail; while a tag may not be logically necessary on e.g. s390x,
        we still need to populate that tag with something for metadata references to resolve.

        To do this, we replace missing images with the 'pod' image for the architecture. This should
        be available for every CPU architecture. As such, we must find 'pod' to proceed.
        """

        pod_entry = members.get("pod", None)
        if not pod_entry:
            raise IOError(f"Unable to find 'pod' image archive for architecture: {arch}; unable to construct payload")

        if require_cvo and not members.get('cluster-version-operator'):
            raise IOError(f'Unable to find cluster-version-operator archive for architecture: {arch}')
        return {tag_name: entry or pod_entry for tag_name, entry in members.items()}

    @staticmethod
    @TRACER.start_as_current_span("PayloadGenerator._find_rhcos_payload_entries")
    def _find_rhcos_payload_entries(
        assembly_inspector: AssemblyInspector, arch: str, registry_config: str = None
    ) -> Tuple[Dict[str, PayloadEntry], List[AssemblyIssue]]:
        span = trace.get_current_span()
        span.set_attributes(
            {
                "doozer.param.arch": arch,
            }
        )
        members: Dict[str, PayloadEntry] = dict()
        issues: List[AssemblyIssue] = list()
        rhcos_build: RHCOSBuildInspector = assembly_inspector.get_rhcos_build(arch, registry_config=registry_config)
        for container_config in rhcos.get_container_configs(assembly_inspector.runtime):
            try:
                members[container_config.name] = PayloadEntry(
                    dest_pullspec=rhcos_build.get_container_pullspec(container_config),
                    rhcos_build=rhcos_build,
                    issues=list(),
                )
            except RhcosMissingContainerException as ex:
                if container_config.primary:
                    # Impermissible, need to be sure of having the primary container in the payload
                    issues.append(
                        AssemblyIssue(
                            f"RHCOS build {rhcos_build} metadata lacks entry for primary container "
                            f"{container_config.name}: {ex}",
                            component=container_config.name,
                        )
                    )

                else:
                    issues.append(
                        AssemblyIssue(
                            f"RHCOS build {rhcos_build} metadata lacks entry for non-primary container "
                            f"{container_config.name}: {ex}",
                            component=container_config.name,
                            code=AssemblyIssueCode.MISSING_RHCOS_CONTAINER,
                        )
                    )

        return members, issues

    @staticmethod
    def build_payload_istag(payload_tag_name: str, payload_entry: PayloadEntry) -> Dict:
        """
        :param payload_tag_name: The name of the payload tag for which to create an istag.
        :param payload_entry: The payload entry to serialize into an imagestreamtag.
        :return: Returns an imagestreamtag dict for a release payload imagestream.
        """

        return {
            "annotations": PayloadGenerator.build_inconsistency_annotations(payload_entry.issues),
            "name": payload_tag_name,
            "from": {
                "kind": "DockerImage",
                "name": payload_entry.dest_pullspec,
            },
            "importPolicy": {
                "importMode": "PreserveOriginal",
            },
        }

    def build_payload_imagestream(
        self,
        imagestream_name: str,
        imagestream_namespace: str,
        payload_istags: Iterable[Dict],
        assembly_wide_inconsistencies: Iterable[AssemblyIssue],
    ) -> Dict:
        """
        Builds a definition for a release payload imagestream from a set of payload istags.
        :param runtime: The doozer Runtime.
        :param imagestream_name: The name of the imagstream to generate.
        :param imagestream_namespace: The nemspace in which the imagestream should be created.
        :param payload_istags: A list of istags generated by build_payload_istag.
        :param assembly_wide_inconsistencies: Any inconsistency information to embed in the imagestream.
        :return: Returns a definition for an imagestream for the release payload.
        """

        istream_obj = {
            "kind": "ImageStream",
            "apiVersion": "image.openshift.io/v1",
            "metadata": {
                "name": imagestream_name,
                "namespace": imagestream_namespace,
                "annotations": self.build_imagestream_annotations(assembly_wide_inconsistencies),
            },
            "spec": {
                "tags": list(payload_istags),
            },
        }

        return istream_obj

    def build_pipeline_metadata_annotations(self) -> Dict:
        """
        :return: If the metadata is available, include information like the Jenkins job URL
                 in a nightly annotation.
                 Returns a dict of pipeline metadata annotations.
        """

        pipeline_metadata = {
            'release.openshift.io/build-url': os.getenv('BUILD_URL', ''),
            'release.openshift.io/runtime-brew-event': str(self.runtime.brew_event),
        }

        return pipeline_metadata

    @staticmethod
    def build_inconsistency_annotations(inconsistencies: Iterable[AssemblyIssue]) -> Dict:
        """
        :param inconsistencies: A list of strings to report as inconsistencies within an annotation.
        :return: Returns a dict containing an inconsistency annotation out of the specified issues list.
                 Returns emtpy {} if there are no inconsistencies in the parameter.
        """

        inconsistencies = list(inconsistencies)
        # given a list of strings, build the annotation for inconsistencies
        if not inconsistencies:
            return {}

        # Some codes aren't critical to be marked as a blocking inconsistency for payloads
        exclude_assembly_issues = [AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD]

        markers = sorted(i.msg for i in inconsistencies if i.code is AssemblyIssueCode.OVERLAID_COMPONENT)
        msgs = sorted(
            i.msg
            for i in inconsistencies
            if i.code not in exclude_assembly_issues and i.code is not AssemblyIssueCode.OVERLAID_COMPONENT
        )

        if not msgs and not markers:
            return {}

        if len(msgs) > 5:
            # an exhaustive list of the problems may be too large; that goes in the state file.
            msgs[5:] = ["(...and more)"]
        return {"release.openshift.io/inconsistency": json.dumps(msgs + markers)}

    def build_imagestream_annotations(self, inconsistencies: Iterable[AssemblyIssue]) -> Dict:
        annotations = {}
        annotations.update(self.build_inconsistency_annotations(inconsistencies))
        annotations.update(self.build_pipeline_metadata_annotations())
        return annotations

    def get_group_payload_tag_mapping(
        self, assembly_inspector: AssemblyInspector, arch: str
    ) -> Dict[str, Optional[ImageInspector]]:
        """
        Each payload tag name maps to exactly one release imagemeta.
        :return: Returns a map[payload_tag_name] -> ArchiveImageInspector containing an image for the payload.
                 The value may be None if there is no arch specific build for the tag. RHCOS tags are
                 resolved separately from rhcos.payload_tags, even when their images are group members.
        """

        brew_arch = brew_arch_for_go_arch(arch)  # Make certain this is brew arch nomenclature
        members: Dict[str, Optional[ImageInspector]] = (
            dict()
        )  # Maps release payload tag name to the archive which should populate it
        rhcos_tags = rhcos.get_container_names(assembly_inspector.runtime)
        rhcos_from_art = rhcos.is_rhcos_from_art(assembly_inspector.runtime.group_config)
        group_images = (
            assembly_inspector.get_group_release_images(arch)
            if rhcos_from_art
            else assembly_inspector.get_group_release_images()
        )
        for dgk, build_inspector in group_images.items():
            if rhcos_from_art:
                image_meta = assembly_inspector.runtime.image_map.get(dgk)
                if (
                    dgk in rhcos_tags
                    or isinstance(build_inspector, RHCOSBuildInspector)
                    or (image_meta and image_meta.is_payload and image_meta.get_payload_tag_info() in rhcos_tags)
                ):
                    # ART RHCOS is populated separately through rhcos.payload_tags.
                    continue
            if build_inspector is None:
                # There was no build for this image found associated with the assembly.
                # In this case, don't put the tag_name into the imagestream. This is not good,
                # so be verbose.
                red_print(
                    f"Unable to find build for {dgk} for {assembly_inspector.get_assembly_name()}", file=sys.stderr
                )
                continue

            image_meta: ImageMetadata = assembly_inspector.runtime.image_map[dgk]

            if not image_meta.is_payload:
                # Nothing to do for images which are not in the payload
                continue

            tag_name = image_meta.get_payload_tag_info()
            if tag_name in rhcos_tags:
                # Resolve RHCOS through its configured source rather than the group's build records.
                continue

            if brew_arch not in image_meta.get_arches():
                # If this image is not meant for this architecture
                if tag_name not in members:
                    members[tag_name] = None  # We still need a placeholder in the tag mapping
                continue

            try:
                image_inspector = build_inspector.get_image_inspector(brew_arch)
            except ChildProcessError:  # raised by Konflux in case oc image info fails
                image_inspector = None

            if not image_inspector:
                # There is no build for this CPU architecture for this image_meta/build. This finding
                # conflicts with the `arch not in image_meta.get_arches()` check above.
                # Best to fail.
                raise IOError(
                    f"{dgk} claims to be built for {image_meta.get_arches()} "
                    f"but did not find {brew_arch} build for {build_inspector.get_build_webpage_url()}"
                )

            members[tag_name] = image_inspector

        return members

    async def _check_nightly_consistency(
        self, assembly_inspector: AssemblyInspector, nightly: str, arch: str
    ) -> List[AssemblyIssue]:
        runtime = assembly_inspector.runtime

        def terminal_issue(msg: str) -> List[AssemblyIssue]:
            return [AssemblyIssue(msg, component="reference-releases")]

        issues: List[str]
        runtime.logger.info(f"Processing nightly: {nightly}")

        major_minor, _, _ = isolate_nightly_name_components(nightly)
        if major_minor != runtime.get_minor_version():
            return terminal_issue(f"Specified nightly {nightly} does not match group major.minor")

        try:
            pullspec = get_nightly_pullspec(nightly, runtime.build_system)
        except ValueError as e:
            return terminal_issue(str(e))

        retries: int = 3
        release_json_str = ""
        rc = -1
        while retries > 0:
            cmd: List[str] = ["oc", "adm", "release", "info", pullspec, "-o=json"]
            if runtime.registry_config:
                cmd.append(f"--registry-config={runtime.registry_config}")
            rc, release_json_str, err = await exectools.cmd_gather_async(cmd, check=False)
            if rc == 0:
                break
            runtime.logger.warn(f"Error accessing nightly release info for {pullspec}:  {err}")
            retries -= 1

        if rc != 0:
            return terminal_issue(f"Unable to gather nightly release info details: {pullspec}; garbage collected?")

        release_info = Model(dict_to_model=json.loads(release_json_str))
        if not release_info.references.spec.tags:
            return terminal_issue(f"Could not find tags in nightly {nightly}")

        payload_entries: Dict[str, PayloadEntry]
        issues: List[AssemblyIssue]
        registry_config = runtime.registry_config
        payload_entries = (
            assembly_inspector.get_payload_entries(arch) if rhcos.is_rhcos_from_art(runtime.group_config) else None
        )
        if payload_entries is None:
            payload_entries, issues = self.find_payload_entries(
                assembly_inspector, arch, "", registry_config=registry_config
            )
        else:
            issues = []
        rhcos_container_configs = {tag.name: tag for tag in rhcos.get_container_configs(runtime)}
        for component_tag in release_info.references.spec.tags:  # For each tag in the imagestream
            payload_tag_name: str = component_tag.name  # e.g. "aws-ebs-csi-driver"
            payload_tag_pullspec: str = component_tag["from"].name  # quay pullspec
            if "@" not in payload_tag_pullspec:
                # This speaks to an invalid nightly, so raise and exception
                raise IOError(
                    f"Expected pullspec in {nightly}:{payload_tag_name} to be sha digest "
                    f"but found invalid: {payload_tag_pullspec}"
                )

            pullspec_sha = payload_tag_pullspec.rsplit("@", 1)[-1]
            entry = payload_entries.get(payload_tag_name, None)

            if not entry:
                raise IOError(f"Did not find {nightly} payload tag {payload_tag_name} in computed assembly payload")

            if entry.image_inspector:
                if entry.image_inspector.get_digest() != pullspec_sha:
                    # Impermissible because the artist should remove
                    # the reference nightlies from the assembly definition
                    issues.append(
                        AssemblyIssue(
                            f"{nightly} contains {payload_tag_name} sha {pullspec_sha} but assembly computed archive: "
                            f"{entry.image_inspector.get_pullspec()}",
                            component="reference-releases",
                        )
                    )

            elif entry.rhcos_build:
                actual_digest = entry.rhcos_build.get_container_digest(rhcos_container_configs[payload_tag_name])
                if actual_digest != pullspec_sha:
                    # Impermissible because the artist should remove the reference nightlies
                    # from the assembly definition
                    issues.append(
                        AssemblyIssue(
                            f'{nightly} contains {payload_tag_name} sha {pullspec_sha} but assembly computed rhcos:'
                            f' {entry.rhcos_build} and {actual_digest}',
                            component='reference-releases',
                        )
                    )
            else:
                raise IOError(f"Unsupported payload entry {entry}")

        return issues

    @staticmethod
    @start_as_current_span_async(TRACER, "GenPayloadCli.check_nightlies_consistency")
    async def check_nightlies_consistency(assembly_inspector: AssemblyInspector) -> List[AssemblyIssue]:
        """
        If this assembly has reference-releases, check whether the current images selected by the
        assembly are an exact match for the nightly contents.
        """

        basis = assembly_basis(assembly_inspector.runtime.get_releases_config(), assembly_inspector.runtime.assembly)
        if not basis or not basis.reference_releases:
            return []

        issues: List[AssemblyIssue] = []
        tasks = []
        generator = PayloadGenerator()
        for arch, nightly in basis.reference_releases.primitive().items():
            tasks.append(generator._check_nightly_consistency(assembly_inspector, nightly, arch))
        results = await asyncio.gather(*tasks)
        issues.extend([issue for result in results for issue in result])
        return issues

    @staticmethod
    def embargo_issues_for_payload(entries: Dict[str, PayloadEntry], arch: str) -> List[AssemblyIssue]:
        """
        Check to see if there are any embargoed builds in public image stream tags
        """
        issues = []
        for payload_tag, entry in entries.items():
            if not entry.build_record_inspector:
                # Probably RHCOS
                continue

            if entry.build_record_inspector.is_under_embargo():
                issues.append(
                    AssemblyIssue(
                        f"Found embargoed build {entry.build_record_inspector.get_nvr()} in payload entries for arch {arch}",
                        component=entry.image_meta.name,
                        code=AssemblyIssueCode.EMBARGOED_CONTENT,
                    )
                )
        return issues
