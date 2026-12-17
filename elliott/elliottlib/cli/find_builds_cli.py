import asyncio
import json
import os
import re
import sys

import click
import koji
import requests
from artcommonlib import logutil
from artcommonlib.arch_util import BREW_ARCHES
from artcommonlib.assembly import assembly_excluded_components, assembly_metadata_config, assembly_rhcos_config
from artcommonlib.build_visibility import BuildVisibility, bundle_matches_stream_visibility
from artcommonlib.exectools import cmd_gather_async
from artcommonlib.format_util import green_print, red_print, yellow_print
from artcommonlib.konflux.konflux_build_record import KonfluxBuildRecord, KonfluxBundleBuildRecord
from artcommonlib.model import Missing
from artcommonlib.release_util import isolate_el_version_in_release
from artcommonlib.rhcos import get_build_id_from_rhcos_pullspec, get_container_configs
from artcommonlib.rpm_utils import parse_nvr
from errata_tool import ErrataException

from elliottlib import Runtime, brew, errata
from elliottlib.build_finder import BuildFinder
from elliottlib.cli.common import cli, click_coroutine, find_default_advisory, use_default_advisory_option
from elliottlib.errata_async import AsyncErrataAPI
from elliottlib.exceptions import ElliottFatalError
from elliottlib.imagecfg import ImageMetadata
from elliottlib.util import (
    ensure_erratatool_auth,
    get_release_version,
    isolate_el_version_in_brew_tag,
    parallel_results_with_progress,
    pbar_header,
)

LOGGER = logutil.get_logger(__name__)
DELIVERY_IMAGE_REGISTRY = "registry.redhat.io"
REGISTRY_CHECK_CONCURRENCY = 30
REGISTRY_CHECK_TIMEOUT = 30

pass_runtime = click.make_pass_decorator(Runtime)


@cli.command('find-builds', short_help='Find or attach builds to ADVISORY')
@click.option(
    '--attach',
    '-a',
    'advisory_id',
    type=int,
    metavar='ADVISORY',
    help='Attach the builds to ADVISORY (by default only a list of builds are displayed)',
)
@use_default_advisory_option
@click.option(
    "--builds-file",
    "-f",
    "builds_file",
    help="File to read builds from, `-` to read from STDIN.",
    type=click.File("rt"),
)
@click.option(
    '--build', '-b', 'builds', multiple=True, metavar='NVR_OR_ID', help='Add build NVR_OR_ID to ADVISORY [MULTIPLE]'
)
@click.option(
    '--kind',
    '-k',
    metavar='KIND',
    required=True,
    type=click.Choice(['rpm', 'image']),
    help='Find builds of the given KIND [rpm, image]',
)
@click.option(
    '--json', 'as_json', metavar='FILE_NAME', help='Dump new builds as JSON array to a file (or "-" for stdout)'
)
@click.option(
    '--no-cdn-repos',
    required=False,
    is_flag=True,
    help='Do not configure CDN repos after attaching images (default to False)',
)
@click.option('--payload', required=False, is_flag=True, help='Only attach payload images')
@click.option('--non-payload', required=False, is_flag=True, help='Only attach non-payload images')
@click.option('--only-rhcos', required=False, is_flag=True, help='Only attach RHCOS images')
@click.option('--include-shipped', required=False, is_flag=True, help='Do not filter out shipped builds')
@click.option('--all-image-types', required=False, is_flag=True, help='Find all types of builds')
@click.option('--member-only', is_flag=True, help='(For rpms) Only sweep member rpms')
@click.option(
    '--clean',
    is_flag=True,
    help='Remove builds from advisory that were not found in build sweep. Cannot be used with -b or -f',
)
@click.option(
    '--dry-run', '--noop', is_flag=True, help='Do not attach/remove builds from advisory, only show what would be done'
)
@click_coroutine
@pass_runtime
# # # NOTE: if you change the method signature, be aware that verify_attached_operators_cli.py # # #
# # # invokes find_builds_cli so please avoid breaking it.                                     # # #
async def find_builds_cli(
    runtime: Runtime,
    advisory_id,
    default_advisory_type,
    builds_file,
    builds,
    kind,
    as_json,
    no_cdn_repos,
    payload,
    non_payload,
    only_rhcos: bool,
    include_shipped,
    all_image_types: bool,
    member_only: bool,
    clean: bool,
    dry_run: bool,
):
    """Automatically or manually find or attach viable rpm or image builds
    to ADVISORY. Default behavior searches Brew for viable builds in the
    given group. Provide builds manually by giving one or more --build
    (-b) options. Manually provided builds are verified against the Errata
    Tool API.

    \b
      * Attach the builds to ADVISORY by giving --attach
      * Specify the build type using --kind KIND

    Example: Assuming --group=openshift-3.7, then a build is a VIABLE
    BUILD IFF it meets ALL of the following criteria:

    \b
      * HAS the tag in brew: rhaos-3.7-rhel7-candidate
      * DOES NOT have the tag in brew: rhaos-3.7-rhel7
      * IS NOT attached to ANY existing RHBA, RHSA, or RHEA

    That is to say, a viable build is tagged as a "candidate", has NOT
    received the "shipped" tag yet, and is NOT attached to any PAST or
    PRESENT advisory. Here are some examples:

        SHOW the latest OSE 3.6 image builds that would be attached to a
        3.6 advisory:

        $ elliott --group openshift-3.6 find-builds -k image

        ATTACH the latest OSE 3.6 rpm builds to advisory 123456:

    \b
        $ elliott --group openshift-3.6 find-builds -k rpm --attach 123456

        VERIFY (no --attach) that the manually provided RPM NVR and build
        ID are viable builds:

        $ elliott --group openshift-3.6 find-builds -k rpm -b megafrobber-1.0.1-2.el7 -a 93170
    """

    advisory_id_provided = advisory_id is not None
    if advisory_id_provided and default_advisory_type:
        raise click.BadParameter('Use only one of --use-default-advisory or --attach')
    if sum([payload, non_payload, only_rhcos]) > 1:
        raise click.BadParameter('Use only one of --payload, --non-payload, or --rhcos.')
    if builds and builds_file:
        raise click.BadParameter('Use only one of --build or --builds-file.')
    if clean:
        if not (advisory_id_provided or default_advisory_type):
            raise click.BadParameter('Cannot use --clean without --attach or --use-default-advisory.')
        if builds or builds_file:
            raise click.BadParameter('Cannot use --clean with --build or --builds-file.')

    if builds_file:
        if builds_file == "-":
            builds_file = sys.stdin
        builds = [line.strip() for line in builds_file.readlines()]

    runtime.initialize(mode='images' if kind == 'image' else 'rpms')

    if runtime.build_system == 'konflux':
        if any(
            [
                builds,
                builds_file,
                advisory_id_provided,
                default_advisory_type,
                clean,
                no_cdn_repos,
                member_only,
            ]
        ):
            raise click.BadParameter(
                'Konflux does not support --build, --builds-file, --attach, --use-default-advisory, --clean, --no-cdn-repos, or --member-only options.'
            )
        if kind != 'image':
            raise click.BadParameter('Konflux only supports --kind image.')
        if all_image_types:
            data = await find_builds_konflux_all_types(runtime, include_shipped=include_shipped)
        else:
            data = await find_builds_konflux(runtime, payload, include_shipped=include_shipped)

        if as_json:
            _json_dump(as_json, data)
        else:
            click.echo(data)
        return

    et_data = runtime.get_errata_config()
    tag_pv_map = et_data.get('brew_tag_product_version_mapping')

    if default_advisory_type is not None:
        advisory_id = find_default_advisory(runtime, default_advisory_type)

    ensure_erratatool_auth()  # before we waste time looking up builds we can't process

    nvrps = []

    # get the builds we want to add
    brew_session = runtime.build_retrying_koji_client(caching=True)
    if builds:
        LOGGER.info("Fetching builds from Brew")
        nvrps = _fetch_nvrps_by_nvr_or_id(
            builds, tag_pv_map, include_shipped=include_shipped, brew_session=brew_session
        )
    else:
        if kind == 'image':
            if not only_rhcos:
                nvrps = await _fetch_builds_by_kind_image(
                    runtime, tag_pv_map, brew_session, payload, non_payload, include_shipped
                )
            if payload or only_rhcos:
                rhcos_nvrs = get_rhcos_nvrs_from_assembly(runtime, brew_session)
                rhcos_nvrps = _fetch_nvrps_by_nvr_or_id(
                    rhcos_nvrs, tag_pv_map, include_shipped=include_shipped, brew_session=brew_session
                )
                nvrps.extend(rhcos_nvrps)
        elif kind == 'rpm':
            nvrps = await _fetch_builds_by_kind_rpm(runtime, tag_pv_map, brew_session, include_shipped, member_only)

    LOGGER.info('Fetching info for builds from Errata')
    builds: list[brew.Build] = parallel_results_with_progress(
        nvrps,
        lambda nvrp: errata.get_brew_build(f'{nvrp[0]}-{nvrp[1]}-{nvrp[2]}', nvrp[3], session=requests.Session()),
    )

    if as_json:
        _json_dump(as_json, [build.nvr for build in builds])
        return
    canonical_nvrs = [b.nvr for b in builds]

    # if we want to attach found builds to an advisory -> filter out already attached builds
    # if we want to report on found builds -> do not filter out
    if advisory_id:
        previous = len(builds)
        builds, attached_to_advisories = _filter_out_attached_builds(builds, include_shipped)
        if len(builds) != previous:
            for attached_ad_id, nvrs in attached_to_advisories.items():
                if attached_ad_id == advisory_id:
                    LOGGER.info(f'{len(nvrs)} builds are already attached to given advisory')
                else:
                    LOGGER.warning(
                        f'Cannot attach {len(nvrs)} build(s), since they are already attached to '
                        f'ART advisory {attached_ad_id} - {sorted(nvrs)}. Remove them from the advisory '
                        'and then try again.'
                    )

    if not advisory_id:
        LOGGER.info(f'Found {len(builds)} builds')
        for b in sorted(builds):
            click.echo(' ' + b.nvr)
        return

    try:
        LOGGER.info("Fetching advisory")
        erratum = errata.Advisory(errata_id=advisory_id)

        # fetch nvrs that are already attached to the advisory
        # use errata api directly because errata_tool does not init/return all attached builds correctly
        async with AsyncErrataAPI() as errata_api:
            advisory_build_nvrs = await errata_api.get_builds_flattened(advisory_id)
        builds = [b for b in builds if b.nvr not in advisory_build_nvrs]

        if not builds:
            green_print("No new builds found for attaching to advisory", file=sys.stderr)
        elif dry_run:
            yellow_print("[dry-run] Would've moved advisory to NEW_FILES state", file=sys.stderr)
            yellow_print(f"[dry-run] Would've attached {len(builds)} builds to advisory {advisory_id}", file=sys.stderr)
        else:
            erratum.ensure_state('NEW_FILES')
            erratum.attach_builds(builds, kind)

        if clean:
            nvrs_to_remove = set(advisory_build_nvrs) - set(canonical_nvrs)

            # In ET, new nvr replaces already attached nvr for a (package, el_version) in a product version.
            # so filter out nvrs that would be replaced by canonical nvrs
            valid_package_els = set()
            for n in canonical_nvrs:
                parsed_n = parse_nvr(n)
                n_el = isolate_el_version_in_release(parsed_n['release'])
                valid_package_els.add((parsed_n['name'], n_el))

            temp = []
            for n in nvrs_to_remove:
                parsed_n = parse_nvr(n)
                n_el = isolate_el_version_in_release(parsed_n['release'])
                if (parsed_n['name'], n_el) in valid_package_els:
                    temp.append(n)

            nvrs_to_remove = nvrs_to_remove - set(temp)
            if nvrs_to_remove:
                LOGGER.info(f"Removing builds from advisory that were not found in build sweep: {len(nvrs_to_remove)}")
                for b in sorted(nvrs_to_remove):
                    click.echo(' ' + b)
                if dry_run:
                    yellow_print("[dry-run] Would've moved advisory to NEW_FILES state", file=sys.stderr)
                    yellow_print(
                        f"[dry-run] Would've removed {len(nvrs_to_remove)} builds from advisory {advisory_id}",
                        file=sys.stderr,
                    )
                else:
                    erratum.ensure_state('NEW_FILES')
                    erratum.remove_builds(list(nvrs_to_remove))

        # Skip setting cdn_repos if no canonical_nvrs are found.
        # `builds` variable is not used because it is filtered already-attached builds out above
        if not canonical_nvrs:
            return

        cdn_repos = et_data.get('cdn_repos')
        if kind == 'image':
            if dry_run:
                yellow_print("[dry-run] Would've ensured RHCOS file metadata is set", file=sys.stderr)
            else:
                ensure_rhcos_file_meta(advisory_id)
            if cdn_repos and not no_cdn_repos:
                if dry_run:
                    yellow_print(f"[dry-run] Would've enabled CDN repos: {cdn_repos}", file=sys.stderr)
                else:
                    cdn_repos = set(cdn_repos)
                    try:
                        available_repos = set([i['repo']['name'] for i in erratum.metadataCdnRepos()])
                        not_available_repos = cdn_repos - available_repos
                        repos_to_enable = cdn_repos & available_repos
                        if repos_to_enable:
                            erratum.set_cdn_repos(repos_to_enable)
                        if not_available_repos:
                            raise ValueError(
                                "These cdn repos defined in erratatool.yml are not available for the advisory "
                                f"{advisory_id}: {not_available_repos}. Please remove these or request them to "
                                "be created."
                            )
                    except ErrataException as e:
                        # FIXME: Errata Tool's API endpoints for metadataCdnRepos are not reliable.
                        # e.g. It raises an error if the advisory contains only RHCOS images.
                        # However, we do need to set CDN repos on the web UI in order to move it to QE.
                        # This should be an ET bug. Let's not fail the command on this error.
                        yellow_print(f"Failed to set CDN repos: {e}", file=sys.stderr)
    except ErrataException as e:
        red_print(f'Cannot change advisory {advisory_id}: {e}', file=sys.stderr)
        exit(1)


def get_rhcos_nvrs_from_assembly(runtime: Runtime, brew_session: koji.ClientSession = None):
    rhcos_config = assembly_rhcos_config(runtime.get_releases_config(), runtime.assembly)
    build_ids_by_arch = dict()
    nvrs = []

    # Keys under rhcos_config are not necessary payload tags. One exception is `dependencies`
    # make sure we only process payload tags
    rhcos_payload_tags = [c['name'] for c in get_container_configs(runtime) if c.get('attach_to_et_advisory', True)]
    for key, config in rhcos_config.items():
        if key not in rhcos_payload_tags:
            continue

        for arch, pullspec in config['images'].items():
            registry_config = os.getenv("QUAY_AUTH_FILE")
            build_id = get_build_id_from_rhcos_pullspec(pullspec, registry_config=registry_config)
            if arch not in build_ids_by_arch:
                build_ids_by_arch[arch] = set()
            build_ids_by_arch[arch].add(build_id)

    for arch, builds in build_ids_by_arch.items():
        for build_id in builds:
            nvr = f'rhcos-{arch}-{build_id}'
            if brew_session.getBuild(nvr):
                LOGGER.info(f'Found rhcos nvr: {nvr}')
                nvrs.append(nvr)
            else:
                LOGGER.warning(f'rhcos nvr not found: {nvr}')
    return nvrs


def ensure_rhcos_file_meta(advisory_id):
    # this assumes that the advisory is in NEW_FILES state

    file_meta = errata.get_file_meta(advisory_id)
    rhcos_file_meta = []
    for f in file_meta:
        # rhcos artifact file path is something like
        # `/mnt/redhat/brewroot/packages/rhcos-x86_64/413.92.202307260246/0/images
        # /coreos-assembler-git.tar.gz`

        # title will be None if it isn't set
        # skip if it is set
        # skip if it is not an rhcos file
        if f['title'] or 'rhcos' not in f['file']['path']:
            continue

        arch = next((a for a in BREW_ARCHES if a in f['file']['path']), None)
        if not arch:
            raise ValueError(f'Unable to determine arch from rhcos file path: {f["file"]["path"]}. Please investigate.')

        title = f'RHCOS Image metadata ({arch})'
        rhcos_file_meta.append({'file': f['file']['id'], 'title': title})
    if rhcos_file_meta:
        errata.put_file_meta(advisory_id, rhcos_file_meta)


def _fetch_nvrps_by_nvr_or_id(
    ids_or_nvrs,
    tag_pv_map,
    include_shipped=False,
    ignore_product_version=False,
    brew_session: koji.ClientSession = None,
):
    builds = brew.get_build_objects(ids_or_nvrs, brew_session)
    nonexistent_builds = list(filter(lambda b: b[1] is None, zip(ids_or_nvrs, builds)))
    if nonexistent_builds:
        raise ValueError(
            f"The following builds are not found in Brew: {' '.join(map(lambda b: b[0], nonexistent_builds))}"
        )

    _ensure_accepted_tags(builds, brew_session, tag_pv_map)
    shipped = set()
    if include_shipped:
        LOGGER.info("Do not filter out shipped builds, all builds will be attached")
    else:
        LOGGER.info("Filtering out shipped builds")
        shipped = _find_shipped_builds([b["id"] for b in builds], brew_session)
    unshipped = [b for b in builds if b["id"] not in shipped]
    LOGGER.info(f'Found {len(shipped) + len(unshipped)} builds, of which {len(unshipped)} are new.')

    nvrps = []
    if ignore_product_version:
        for build in unshipped:
            nvrps.append((build["name"], build["version"], build["release"], None))
        return nvrps
    for build in unshipped:
        product_versions = {pv for tag, pv in tag_pv_map.items() if tag in build["_tags"]}
        if not product_versions:
            raise ValueError(
                f"Build {build['nvr']} doesn't have any of the following whitelisted tags: {list(tag_pv_map.keys())}"
            )
        for pv in product_versions:
            nvrps.append((build["name"], build["version"], build["release"], pv))
    return nvrps


def _gen_nvrp_tuples(builds: list[dict], tag_pv_map: dict[str, str]):
    """Returns a list of (name, version, release, product_version) tuples of each build"""
    nvrps = [(b['name'], b['version'], b['release'], tag_pv_map[b['tag_name']]) for b in builds]
    return nvrps


def _json_dump(as_json: str, data: dict):
    """Dumps builds as JSON to a file or stdout
    :param as_json: file name to dump JSON to, or '-' for stdout
    :param data: data to dump as JSON
    """

    if as_json == '-':
        click.echo(json.dumps(data, indent=4, sort_keys=True))
    else:
        with open(as_json, 'w') as json_file:
            json.dump(data, json_file, indent=4, sort_keys=True)


def _find_shipped_builds(build_ids: list[str | int], brew_session: koji.ClientSession) -> set[str | int]:
    """Finds shipped builds
    :param builds: list of Brew build IDs or NVRs
    :param brew_session: Brew session
    :return: a set of shipped Brew build IDs or NVRs
    """
    shipped_ids = set()
    tag_lists = brew.get_builds_tags(build_ids, brew_session)
    released_tag_pattern = re.compile(r"^RH[BSE]A-.+-released$")  # https://issues.redhat.com/browse/ART-3277
    for build_id, tags in zip(build_ids, tag_lists):
        # a shipped build with OCP Errata should have a Brew tag ending with `-released`, like `RHBA-2020:2713-released`
        shipped = any(map(lambda tag: released_tag_pattern.match(tag["name"]), tags))
        if shipped:
            shipped_ids.add(build_id)
    return shipped_ids


async def _fetch_builds_by_kind_image(
    runtime: Runtime,
    tag_pv_map: dict[str, str],
    brew_session: koji.ClientSession,
    payload_only: bool,
    non_payload_only: bool,
    include_shipped: bool,
):
    excluded = assembly_excluded_components(runtime.get_releases_config(), runtime.assembly, 'image')
    image_metas: list[ImageMetadata] = []
    for image in runtime.image_metas():
        if image.base_only or not image.is_release:
            continue
        if image.distgit_key in excluded:
            if image.is_payload:
                raise ElliottFatalError(f'Payload image {image.distgit_key} cannot be excluded in assembly definition')
            LOGGER.info(f'Excluding image {image.distgit_key} per assembly definition')
            continue
        if (payload_only and not image.is_payload) or (non_payload_only and image.is_payload):
            continue
        image_metas.append(image)

    pbar_header(
        'Generating list of images: ', f'Hold on a moment, fetching Brew builds for {len(image_metas)} components...'
    )

    tasks = [
        image.get_latest_build(el_target=image.branch_el_target(), exclude_large_columns=True) for image in image_metas
    ]
    brew_latest_builds: list[dict] = list(await asyncio.gather(*tasks))
    _ensure_accepted_tags(brew_latest_builds, brew_session, tag_pv_map)
    shipped = set()
    if include_shipped:
        click.echo("Do not filter out shipped builds, all builds will be attached")
    else:
        click.echo("Filtering out shipped builds...")
        shipped = _find_shipped_builds([b["id"] for b in brew_latest_builds], brew_session)
    unshipped = [b for b in brew_latest_builds if b["id"] not in shipped]
    click.echo(f'Found {len(shipped) + len(unshipped)} builds, of which {len(unshipped)} are new.')
    nvrps = _gen_nvrp_tuples(unshipped, tag_pv_map)
    return nvrps


def _ensure_accepted_tags(
    builds: list[dict], brew_session: koji.ClientSession, tag_pv_map: dict[str, str], raise_exception: bool = True
):
    """
    Build dicts returned by koji.listTagged API have their tag names, however other APIs don't set that field.
    Tag names are required because they are associated with Errata product versions.
    For those build dicts whose tags are unknown, we need to query from Brew.
    """
    builds = [b for b in builds if "tag_name" not in b]  # filters out builds whose accepted tag is already set
    unknown_tags_builds = [b for b in builds if "_tags" not in b]  # finds builds whose tags are not cached
    build_tag_lists = brew.get_builds_tags([b['nvr'] for b in unknown_tags_builds], brew_session)
    for build, tags in zip(unknown_tags_builds, build_tag_lists):
        build["_tags"] = {tag['name'] for tag in tags}
    # Finds and sets the accepted tag (rhaos-x.y-rhel-z-[candidate|hotfix]) for each build
    for build in builds:
        accepted_tag = next(filter(lambda tag: tag in tag_pv_map, build["_tags"]), None)
        if not accepted_tag:
            msg = f"Build {build['nvr']} has Brew tags {build['_tags']}, but none of them has an associated Errata product version. Available tag_pv_map keys: {list(tag_pv_map.keys())}"
            if raise_exception:
                raise IOError(msg)
            else:
                LOGGER.warning(msg)
                continue
        build["tag_name"] = accepted_tag


async def _fetch_builds_by_kind_rpm(
    runtime: Runtime,
    tag_pv_map: dict[str, str],
    brew_session: koji.ClientSession,
    include_shipped: bool,
    member_only: bool,
):
    assembly = runtime.assembly
    if runtime.assembly_basis_event:
        LOGGER.info(
            f'Constraining rpm search to stream assembly due to assembly basis event {runtime.assembly_basis_event}'
        )
        # If an assembly has a basis event, its latest rpms can only be sourced from
        # "is:" or the stream assembly.
        assembly = 'stream'

        # ensures the runtime assembly doesn't include any image member specific or rhcos specific dependencies
        image_configs = [
            assembly_metadata_config(
                runtime.get_releases_config(), runtime.assembly, 'image', image.distgit_key, image.config
            )
            for _, image in runtime.image_map.items()
        ]
        if any(
            nvr for image_config in image_configs for dep in image_config.dependencies.rpms for _, nvr in dep.items()
        ):
            raise ElliottFatalError(
                f"Assembly {runtime.assembly} is not appliable for build sweep because it contains image member specific dependencies for a custom release."
            )
        rhcos_config = assembly_rhcos_config(runtime.get_releases_config(), runtime.assembly)
        if any(nvr for dep in rhcos_config.dependencies.rpms for _, nvr in dep.items()):
            raise ElliottFatalError(
                f"Assembly {runtime.assembly} is not appliable for build sweep because it contains RHCOS specific dependencies for a custom release."
            )

    excluded = assembly_excluded_components(runtime.get_releases_config(), runtime.assembly, 'rpm')
    excluded_component_names: set[str] = set()
    for dk in excluded:
        rpm_meta = runtime.rpm_map.get(dk)
        if rpm_meta:
            excluded_component_names.add(rpm_meta.get_component_name())
            LOGGER.info(f'Excluding rpm {dk} per assembly definition')

    builds: list[dict] = []

    pinned_nvrs = set()
    if member_only:  # Sweep only member rpms
        rpm_targets = [
            (rpm, [target for target in rpm.determine_targets() if isinstance(target, str)])
            for rpm in runtime.rpm_metas()
            if rpm.distgit_key not in excluded
        ]
        all_targets = {target for _, targets in rpm_targets for target in targets}
        # Resolve current target routing even when the assembly pins build selection to an older Brew event.
        with brew_session.multicall(strict=True) as m:
            target_tasks = {target: m.getBuildTarget(target, event=None) for target in all_targets}
        destination_tags = {}
        for target, task in target_tasks.items():
            target_info = task.result
            # Some RPM metadata lists a tag directly without a corresponding build target.
            destination_tags[target] = target_info["dest_tag_name"] if target_info else target

        for tag in tag_pv_map:
            tasks = [
                rpm.get_latest_build(default=None, el_target=tag, exclude_large_columns=True)
                for rpm, targets in rpm_targets
                if any(destination_tags[target] == tag for target in targets)
            ]
            builds_for_tag = await asyncio.gather(*tasks)
            builds.extend(filter(lambda b: b is not None, builds_for_tag))

    else:  # Sweep all tagged rpms
        builder = BuildFinder(brew_session, logger=LOGGER)
        for tag in tag_pv_map:
            # keys are rpm component names, values are nvres
            component_builds: dict[str, dict] = builder.from_tag(
                "rpm", tag, inherit=False, assembly=assembly, event=runtime.brew_event
            )
            # Remove "tag_name" field from the build dict because it may be outdated. _ensure_accepted_tags() will update it.
            for build in component_builds.values():
                build.pop("tag_name", None)
            if runtime.assembly_basis_event:
                # If an assembly has a basis event, rpms pinned by "is" and group dependencies should take precedence over every build from the tag
                el_version = isolate_el_version_in_brew_tag(tag)
                if not el_version:
                    continue  # Only honor pinned rpms if this tag is relevant to a RHEL version

                # Honors pinned NVRs by "is"
                pinned_by_is = builder.from_pinned_by_is(
                    el_version, runtime.assembly, runtime.get_releases_config(), runtime.rpm_map
                )
                if pinned_by_is:
                    _ensure_accepted_tags(pinned_by_is.values(), brew_session, tag_pv_map)
                    pinned_nvrs.update([b['nvr'] for b in pinned_by_is.values()])

                    # Builds pinned by "is" should take precedence over every build from tag
                    for component, pinned_build in pinned_by_is.items():
                        if component in component_builds and pinned_build["id"] != component_builds[component]["id"]:
                            LOGGER.warning(
                                "Swapping stream nvr %s for pinned nvr %s...",
                                component_builds[component]["nvr"],
                                pinned_build["nvr"],
                            )

                    component_builds.update(pinned_by_is)  # pinned rpms take precedence over those from tags

                # Honors group dependencies
                group_deps = builder.from_group_deps(
                    el_version, runtime.group_config, runtime.rpm_map
                )  # the return value doesn't include any ART managed rpms
                # Group dependencies should take precedence over anything previously determined except those pinned by "is".
                for component, dep_build in group_deps.items():
                    if component in component_builds and dep_build["id"] != component_builds[component]["id"]:
                        LOGGER.warning(
                            "Swapping stream nvr %s for group dependency nvr %s...",
                            component_builds[component]["nvr"],
                            dep_build["nvr"],
                        )
                component_builds.update(group_deps)
                pinned_nvrs.update([b['nvr'] for b in group_deps.values()])
            for name in excluded_component_names:
                component_builds.pop(name, None)
            builds.extend(component_builds.values())

    LOGGER.info(f"Found {len(builds)} qualified rpm builds")
    if not builds:
        return []

    _ensure_accepted_tags(builds, brew_session, tag_pv_map, raise_exception=False)
    qualified_builds = [b for b in builds if "tag_name" in b and b["tag_name"] in tag_pv_map]
    not_attachable_nvrs = [b["nvr"] for b in builds if "tag_name" not in b or b["tag_name"] not in tag_pv_map]

    if not_attachable_nvrs:
        LOGGER.warning(
            f"The following NVRs will not be swept because they don't have allowed tags"
            f" {list(tag_pv_map.keys())}: {not_attachable_nvrs}"
        )

    shipped = set()
    if include_shipped:
        LOGGER.info("Including all builds that may have been shipped previously")
    else:
        LOGGER.info("Filtering out shipped builds - except the ones that have been pinned in the assembly")
        shipped = _find_shipped_builds([b["id"] for b in qualified_builds if b["nvr"] not in pinned_nvrs], brew_session)
    unshipped = [b for b in qualified_builds if b["id"] not in shipped]
    LOGGER.info(f'Found {len(shipped) + len(unshipped)} builds, of which {len(unshipped)} are qualified.')
    nvrps = _gen_nvrp_tuples(unshipped, tag_pv_map)
    nvrps = sorted(set(nvrps))  # remove duplicates
    return nvrps


def _filter_out_attached_builds(
    build_objects: list[brew.Build], include_shipped: bool = False
) -> tuple[list[brew.Build], dict[int, set[str]]]:
    """
    Filter out builds that are already attached to an ART advisory
    """
    unattached_builds: list[brew.Build] = []
    errata_version_cache = {}  # avoid reloading the same errata for multiple builds
    attached_to_advisories: dict[int, set[str]] = dict()
    for b in build_objects:
        # check if build is attached to any existing advisory for this version
        in_same_version = False
        for errata_info in b.all_errata:
            eid = errata_info['id']
            if eid not in errata_version_cache:
                release = errata.get_art_release_from_erratum(eid)
                if not release:
                    # Does not contain ART metadata; consider it unversioned
                    LOGGER.warning("Errata {} Does not contain ART metadata\n".format(eid))
                    errata_version_cache[eid] = ''
                    continue
                errata_version_cache[eid] = release
            if errata_version_cache[eid] == get_release_version(b.product_version):
                # We ship 2 different versions of operator builds, first in preGA advisory
                # and second in GA advisory. We use include_shipped to indicate that we still want to include
                # builds that have shipped before in preGA advisory, in the GA advisory.
                # Errata does not allow attaching a build to 2 pending advisories at the same time
                # So filter if advisory is pending otherwise skip if advisory is shipped
                if include_shipped and errata_info['status'] == "SHIPPED_LIVE":
                    continue
                in_same_version = True
                if eid not in attached_to_advisories:
                    attached_to_advisories[eid] = set()
                attached_to_advisories[eid].add(b.nvr)
                break
        if not in_same_version:
            unattached_builds.append(b)
    return unattached_builds, attached_to_advisories


async def _is_image_released(
    delivery_repo: str, version: str, release: str, registry_config: str | None = None
) -> bool:
    """
    Check if an image tag exists on registry.redhat.io (already released).

    Arg(s):
        delivery_repo (str): Delivery repository name (e.g. "openshift4/ose-cli-rhel9").
        version (str): Build version (e.g. "4.19.0" or "v5.0.0").
        release (str): Build release (e.g. "202505210330.p0.g8f1c8b5.assembly.stream.el9").
        registry_config (str | None): Path to Docker auth config file for registry auth.

    Return Value(s):
        bool: True if image tag exists on registry.redhat.io, False otherwise.
    """
    version_tag = version if version.startswith("v") else f"v{version}"
    tag = f"{version_tag}-{release}"
    pullspec = f"{DELIVERY_IMAGE_REGISTRY}/{delivery_repo}:{tag}"
    try:
        cmd = ["skopeo", "inspect", "--raw"]
        if registry_config:
            cmd.extend(["--authfile", registry_config])
        cmd.append(f"docker://{pullspec}")

        rc, _, stderr = await cmd_gather_async(
            cmd,
            check=False,
            timeout=REGISTRY_CHECK_TIMEOUT,
        )
    except Exception:
        LOGGER.warning("skopeo inspect failed for %s, assuming not released", pullspec, exc_info=True)
        return False
    if rc == 0:
        return True

    lower_stderr = stderr.lower()
    if "manifest unknown" in lower_stderr or "not found" in lower_stderr:
        LOGGER.debug("Image not found on registry: %s", pullspec)
    else:
        LOGGER.warning("skopeo inspect failed for %s (rc=%d): %s", pullspec, rc, stderr.strip())
    return False


async def _filter_shipped_konflux_builds(
    image_metas: list[ImageMetadata],
    records: list[KonfluxBuildRecord],
    registry_config: str | None = None,
) -> tuple[list[KonfluxBuildRecord], set[int]]:
    """
    Filter out Konflux builds that are already released on registry.redhat.io.

    For each (image_meta, record) pair, checks if the build's tag exists on
    registry.redhat.io under the image's delivery repository. Builds found
    on registry.redhat.io are considered already shipped and are excluded.

    Arg(s):
        image_metas (list[ImageMetadata]): Image metadata objects with delivery repo config.
        records (list[KonfluxBuildRecord]): Corresponding build records from Konflux DB.

    Return Value(s):
        tuple: (filtered records not yet released, set of shipped indices).
    """
    semaphore = asyncio.Semaphore(REGISTRY_CHECK_CONCURRENCY)

    async def _check_with_limit(delivery_repo: str, version: str, release: str) -> bool:
        async with semaphore:
            return await _is_image_released(delivery_repo, version, release, registry_config=registry_config)

    async def _check_any_repo(delivery_repo_names: list, version: str, release: str) -> bool:
        for repo in delivery_repo_names:
            if await _check_with_limit(str(repo), version, release):
                return True
        return False

    check_tasks = []
    check_indices = []

    for i, (image, record) in enumerate(zip(image_metas, records)):
        delivery_repo_names = image.config.delivery.delivery_repo_names
        if delivery_repo_names is Missing or not delivery_repo_names:
            LOGGER.warning("No delivery_repo_names for %s, skipping shipped check", image.distgit_key)
            continue

        check_indices.append(i)
        check_tasks.append(_check_any_repo(delivery_repo_names, record.version, record.release))

    if not check_tasks:
        return list(records), set()

    LOGGER.info("Checking %d images against %s for shipped status...", len(check_tasks), DELIVERY_IMAGE_REGISTRY)
    released_flags = await asyncio.gather(*check_tasks)

    shipped_indices: set[int] = set()
    for idx, is_released in zip(check_indices, released_flags):
        if is_released:
            shipped_indices.add(idx)

    if shipped_indices:
        LOGGER.info("Filtered %d already-shipped Konflux builds", len(shipped_indices))

    filtered = [r for i, r in enumerate(records) if i not in shipped_indices]
    return filtered, shipped_indices


async def find_builds_konflux(runtime, payload, include_shipped: bool = False) -> list[dict]:
    """
    Find konflux builds for group/assembly.

    Arg(s):
        runtime: The runtime object providing access to image metadata and the Konflux database.
        payload: If True, only include payload images; if False, only non-payload images.
        include_shipped (bool): If True, do not filter out already-shipped builds.

    Return Value(s):
        list[dict]: List of build records for each image.
    """
    runtime.konflux_db.bind(KonfluxBuildRecord)

    excluded = assembly_excluded_components(runtime.get_releases_config(), runtime.assembly, 'image')
    image_metas: list[ImageMetadata] = []
    for image in runtime.image_metas():
        if image.base_only or not image.is_release:
            continue
        if image.distgit_key in excluded:
            if image.is_payload:
                raise ElliottFatalError(f'Payload image {image.distgit_key} cannot be excluded in assembly definition')
            LOGGER.info(f'Excluding image {image.distgit_key} per assembly definition')
            continue
        if (payload and not image.is_payload) or (not payload and image.is_payload):
            continue
        image_metas.append(image)

    LOGGER.info("Fetching NVRs from DB...")
    tasks = [
        image.get_latest_build(el_target=image.branch_el_target(), exclude_large_columns=True) for image in image_metas
    ]
    records = await asyncio.gather(*tasks)
    images_not_found: list[str] = [image_metas[i].name for i, r in enumerate(records) if r is None]
    if images_not_found:
        message = f"Failed to find Konflux builds for {len(images_not_found)} images: {images_not_found}"
        LOGGER.error(message)
        raise ElliottFatalError(message)

    if not include_shipped:
        records, _ = await _filter_shipped_konflux_builds(
            image_metas, list(records), registry_config=runtime.registry_config
        )

    return records


async def find_builds_konflux_all_types(runtime: Runtime, include_shipped: bool = False) -> dict[str, list]:
    """
    Find Konflux builds for a group/assembly, separating payload and non-payload images,
    and fetch related OLM bundle builds.

    This function:
    - Iterates over image metadata from the runtime, filtering out base-only and non-release images.
    - Honors explicit assembly pins and queries for the latest non-embargoed build for unpinned images.
    - Separates the results into payload and non-payload image builds.
    - For OLM operator images, fetches the related bundle build records from the database.
    - Returns a dictionary with four categorized lists:
        1. 'payload': Build nvrs for payload images.
        2. 'non_payload': Build nvrs for non-payload images.
        3. 'olm_builds': NVRs of OLM bundle builds found.
        4. 'olm_builds_not_found': NVRs of OLM operator builds for which no bundle build was found.

    Arg(s):
        runtime: The runtime object providing access to image metadata and the Konflux database.
        include_shipped (bool): If True, do not filter out already-shipped builds.

    Return Value(s):
        dict[str, list]: A dictionary containing four lists:
            - 'payload': List of build nvrs for payload images.
            - 'non_payload': List of build nvrs for non-payload images.
            - 'olm_builds': List of NVRs for OLM bundle builds found.
            - 'olm_builds_not_found': List of NVRs for OLM operator builds with no bundle build.
    """
    runtime.konflux_db.bind(KonfluxBuildRecord)

    excluded = assembly_excluded_components(runtime.get_releases_config(), runtime.assembly, 'image')
    image_metas: list[tuple[bool, ImageMetadata]] = []
    for image in runtime.image_metas():
        if image.base_only or not image.is_release:
            continue
        if image.distgit_key in excluded:
            if image.is_payload:
                raise ElliottFatalError(f'Payload image {image.distgit_key} cannot be excluded in assembly definition')
            LOGGER.info(f'Excluding image {image.distgit_key} per assembly definition')
            continue
        image_metas.append((image.is_payload, image))

    LOGGER.info("Fetching image NVRs from DB...")
    # find build result (is_olm_operator, build_Record, is_payload)
    olm_flags = []
    payload_flags = []
    tasks = []
    for is_payload, image in image_metas:
        olm_flags.append(image.is_olm_operator)
        payload_flags.append(is_payload)
        tasks.append(
            image.get_latest_build(el_target=image.branch_el_target(), exclude_large_columns=True, embargoed=False)
        )
    results = await asyncio.gather(*tasks)
    images_not_found: list[str] = [image_metas[i][1].name for i, r in enumerate(results) if r is None]
    if images_not_found:
        message = f"Failed to find non-embargoed Konflux builds for {len(images_not_found)} images: {images_not_found}"
        LOGGER.error(message)
        raise ElliottFatalError(message)

    if not include_shipped:
        all_images = [img for _, img in image_metas]
        _, shipped_indices = await _filter_shipped_konflux_builds(
            all_images, list(results), registry_config=runtime.registry_config
        )
        results = [r for i, r in enumerate(results) if i not in shipped_indices]
        olm_flags = [f for i, f in enumerate(olm_flags) if i not in shipped_indices]
        payload_flags = [f for i, f in enumerate(payload_flags) if i not in shipped_indices]

    # get related bundle records in KonfluxBundleBuildRecord
    LOGGER.info("Fetching bundle NVRs from DB ...")
    runtime.konflux_db.bind(KonfluxBundleBuildRecord)

    operator_builds = []
    olm_tasks = []
    records_with_olm = [(is_olm, is_payload, r) for is_olm, is_payload, r in zip(olm_flags, payload_flags, results)]
    for is_olm, is_payload, record in records_with_olm:
        if is_olm:
            operator_builds.append(record)
            olm_tasks.append(
                anext(
                    (
                        bundle
                        async for bundle in runtime.konflux_db.search_builds_by_fields(
                            where={"operator_nvr": record.nvr, "outcome": "success"},
                            limit=None if runtime.assembly == "stream" else 1,
                        )
                        if runtime.assembly != "stream"
                        or bundle_matches_stream_visibility(
                            bundle.nvr, bundle.operator_nvr, bundle.operand_nvrs, BuildVisibility.PUBLIC
                        )
                    ),
                    None,
                )
            )
    # find olm result (olm_operator build, olm build, is_payload)
    olm_records = await asyncio.gather(*[task for task in olm_tasks])
    olm_records_not_found = [operator_build for operator_build, r in zip(operator_builds, olm_records) if r is None]
    olm_records = [record for record in olm_records if record is not None]

    builds_tuple = {
        'payload': sorted([record.nvr for _, is_payload, record in records_with_olm if is_payload]),
        'non_payload': sorted([record.nvr for _, is_payload, record in records_with_olm if not is_payload]),
        'olm_builds': sorted([b.nvr for b in olm_records]),
        'olm_builds_not_found': sorted([b.nvr for b in olm_records_not_found]),
        'olm_operator_nvrs': sorted([b.nvr for b in operator_builds]),
        'olm_builds_detail': {
            b.nvr: {'operator_nvr': b.operator_nvr, 'operand_nvrs': b.operand_nvrs or []} for b in olm_records
        },
    }
    return builds_tuple
