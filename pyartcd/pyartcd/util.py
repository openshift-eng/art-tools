from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shutil
import sys
import tempfile
from collections import namedtuple
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Dict, Iterable, List, Optional, OrderedDict, Union, cast
from urllib.parse import urlparse

import aiohttp
import artcommonlib
import yaml
from artcommonlib import exectools, redis
from artcommonlib.arch_util import go_suffix_for_arch
from artcommonlib.assembly import assembly_type
from artcommonlib.constants import (
    ACTIVE_OCP_VERSIONS,
    FREEZE_AUTOMATION_NO,
    FREEZE_AUTOMATION_SCHEDULED,
    FREEZE_AUTOMATION_WEEKDAYS,
    FREEZE_AUTOMATION_YES,
    normalize_freeze_automation,
)
from artcommonlib.exectools import limit_concurrency
from artcommonlib.git_helper import gather_git_async, validate_git_branch, validate_git_remote_url
from artcommonlib.gitdata import SCHEMES
from artcommonlib.github_auth import get_github_client_for_org
from artcommonlib.image_version import resolve_build_version as resolve_build_version
from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome
from artcommonlib.model import Missing, Model
from artcommonlib.release_util import (
    SoftwareLifecyclePhase,
    isolate_assembly_in_release,
)
from artcommonlib.release_util import (
    isolate_el_version_in_release as _artcommon_isolate_el_version_in_release,
)
from artcommonlib.util import ensure_github_https_url, merge_objects, new_roundtrip_yaml_handler, split_git_url
from doozerlib import util as doozerutil
from doozerlib.constants import ART_BUILD_HISTORY_URL
from errata_tool import ErrataConnector
from redis.exceptions import RedisError as RedisClientError
from tenacity import before_sleep_log, retry, retry_if_exception_type, stop_after_attempt, wait_fixed

from pyartcd import constants, jenkins, record, tekton
from pyartcd.build_strategy import BuildStrategy
from pyartcd.counter_models import (
    BuildFailCounterContext,
    FailedImageCategories,
    FailedImageCounterContext,
    RebaseCounterContext,
)
from pyartcd.git import GitRepository
from pyartcd.jenkins import start_build_sync
from pyartcd.mail import MailService

logger = logging.getLogger(__name__)


def update_run_title(title: str, *, annotation_key: str | None = None) -> None:
    """Update the Jenkins title or log and optionally annotate a Tekton run."""
    if tekton.is_tekton_context():
        status = title.strip()
        logger.info('Run status: %s', status)
        if annotation_key is not None:
            tekton.annotate_current_pipelinerun({annotation_key: status})
    else:
        jenkins.update_title(title)


def update_run_description(description: str) -> str | None:
    """Append to the Jenkins description or log and return the Tekton text."""
    if tekton.is_tekton_context():
        message = description.replace('<br/>', '\n').strip()
        logger.info('%s', message)
        return message
    jenkins.update_description(description)
    return None


def isolate_el_version_in_release(release: str) -> Optional[int]:
    """
    Given a release field, determines whether it contains a RHEL version.
    If it does, it returns the version value as int; otherwise None.

    Delegates to artcommonlib.release_util.isolate_el_version_in_release so
    that both the canonical '.elN'/'+elN'/'.scosN' patterns and floating image
    tag '-rhelN' suffixes (e.g. 'golang-builder-v1.22-rhel9') are handled in
    one place.
    """
    return _artcommon_isolate_el_version_in_release(release)


def isolate_el_version_in_branch(branch_name: str) -> Optional[int]:
    """
    Given a distgit branch name, determines whether is contains
    a RHEL version. If it does, it returns the version value as int.
    If it is not found, None is returned.
    """
    match = re.fullmatch(r'.*rhel-(\d+).*', branch_name)
    if match:
        return int(match.group(1))

    return None


def is_greenwave_all_pass_on_advisory(advisory_id: int) -> bool:
    """
    Use /api/v1/external_tests API to check if builds on advisory have failed greenwave_cvp test
    If the tests all pass then the data field of the return value will be empty
    Return True, If all greenwave test passed on advisory
    Return False, If there are failed test on advisory
    """
    logger.info(f"Check failed greenwave tests on {advisory_id}")
    result = ErrataConnector()._get(
        f'/api/v1/external_tests?filter[test_type]=greenwave_cvp&filter[status]=FAILED&filter[active]=true&page[size]=1000&filter[errata_id]={advisory_id}'
    )
    if result.get('data', []):
        logger.warning(f"Some greenwave tests on {advisory_id} failed with {result}")
        return False
    return True


def split_build_data_repo_url(repo_url: str) -> tuple[str, str]:
    """Split a build-data URL and its optional @ref suffix."""
    url, separator, gitref = repo_url.partition("@")
    gitref = gitref.removeprefix("refs/heads/")
    if separator and not gitref:
        raise ValueError("Build-data URL is missing a ref after '@'")
    return url.rstrip("/"), gitref


def validate_release_build_data_ref(group: str, gitref: str | None = None) -> None:
    """Validate an already normalized ref against the release group branch."""
    # Prepare release and promote must run after the assembly PRs have merged,
    # rather than against the assembly PR branches. Only build syncs may run
    # against assembly PRs.
    group_branch = group.partition("@")[0]
    if "@" in group or (gitref and gitref != group_branch):
        raise ValueError(
            f"Release preparation and promotion must use the build-data group branch {group_branch!r}; "
            "custom branches, tags, and commits are not supported. "
            f"Merge the assembly definition into {group_branch!r} and remove the ref override before retrying."
        )


async def validate_build_data_branch(data_path: str, branch: str) -> None:
    """Require an unambiguous branch for live reads from remote build data."""
    validate_git_branch(branch)
    validate_git_remote_url(data_path)
    remote_url = ensure_github_https_url(data_path)
    data_url = urlparse(remote_url)
    if not (data_url.scheme in SCHEMES or (not data_url.scheme and ':' in data_url.path)):
        return

    branch_ref = f"refs/heads/{branch}"
    tag_ref = f"refs/tags/{branch}"
    _, refs, _ = await gather_git_async(
        ["ls-remote", "--refs", "--", remote_url, branch_ref, tag_ref], github_url=remote_url
    )
    remote_refs = {line.partition("\t")[2] for line in refs.splitlines()}
    if branch_ref not in remote_refs:
        raise ValueError(
            f"Build-data repository {remote_url} is missing branch {branch_ref}. Select an existing branch."
        )
    if tag_ref in remote_refs:
        raise ValueError(
            f"Build-data repository {remote_url} has both {branch_ref} and {tag_ref}. "
            "Select a branch without a same-named tag."
        )


def private_fixes_git_repo(group: str, assembly: str, group_config: dict) -> str | None:
    """Return the configured private source for layered product stream builds."""
    if assembly != "stream" or group.startswith(("openshift-", "okd-")):
        return None
    repo = (group_config.get("konflux") or {}).get("private_fixes_git_repo")
    if repo is not None and (not isinstance(repo, str) or not repo.strip()):
        raise ValueError("konflux.private_fixes_git_repo must be a private GitHub repository URL")
    return repo


async def load_group_config(
    group: str,
    assembly: str,
    env=None,
    doozer_data_path: str = constants.OCP_BUILD_DATA_URL,
    doozer_data_gitref: str = '',
    extra_vars: List = None,
) -> Dict:
    if doozer_data_gitref:
        group += f'@{doozer_data_gitref}'
    cmd = [
        "doozer",
        f"--data-path={doozer_data_path}",
        *[param for extra_var in (extra_vars or []) for param in ['--var', extra_var]],
        "--group",
        group,
        "--assembly",
        assembly,
        "config:read-group",
        "--yaml",
    ]
    if env is None:
        env = os.environ.copy()
    temp_workdir = None
    if not env.get("DOOZER_WORKING_DIR"):
        temp_workdir = tempfile.mkdtemp(prefix="doozer-working-", dir=".")
        env["DOOZER_WORKING_DIR"] = temp_workdir
    try:
        _, stdout, _ = await exectools.cmd_gather_async(cmd, stderr=None, env=env)
    finally:
        if temp_workdir:
            shutil.rmtree(temp_workdir)
    group_config = yaml.safe_load(stdout)
    if not isinstance(group_config, dict):
        raise ValueError("ocp-build-data contains invalid group config.")
    return group_config


def select_package_owner(advisory_config: dict, lifecycle_phase_str: Optional[str]) -> str:
    """Return the Errata Tool package owner for the given software_lifecycle phase.

    EUS (extended_support) streams REQUIRE ``advisory_config['package_owner_eus']``; a missing
    or empty value raises ``ValueError`` rather than falling back to ``package_owner``. Any
    recognized non-EUS phase, as well as an empty or missing phase, uses
    ``advisory_config['package_owner']``. The phase lookup is None-safe.

    An unrecognized, non-empty ``lifecycle_phase_str`` is treated as a misconfiguration and
    raises ``ValueError`` (via ``SoftwareLifecyclePhase.from_name``) rather than silently
    falling back to the default owner.
    """
    phase = SoftwareLifecyclePhase.from_name(lifecycle_phase_str) if lifecycle_phase_str else None
    if phase == SoftwareLifecyclePhase.EXTENDED_SUPPORT:
        owner = advisory_config.get('package_owner_eus')
        if not owner:
            raise ValueError("package_owner_eus must be configured for extended_support advisories")
        return owner
    return advisory_config['package_owner']


def okd_doozer_base_command(
    version: str,
    assembly: str,
    data_path: str,
    data_gitref: str,
    working_dir: Union[str, Path],
) -> list[str]:
    group_param = f'openshift-{version}'
    if data_gitref:
        group_param += f'@{data_gitref}'
    return [
        'doozer',
        f'--working-dir={working_dir}',
        f'--data-path={data_path}',
        f'--group={group_param}',
        f'--assembly={assembly}',
        '--build-system=konflux',
        '--variant=okd',
    ]


async def is_okd_version_enabled(doozer_base_command: list[str]) -> bool:
    """
    Check whether OKD is enabled for a version via merged group config.

    The doozer command must include --variant=okd so Runtime merges group.yml okd:
    into the group config (okd.enabled becomes top-level enabled), matching OKD builds.

    Arg(s):
        doozer_base_command (list[str]): Base doozer invocation for the target version.
    Return Value(s):
        bool: True when merged group config has enabled=true.
    """
    cmd = [*doozer_base_command, 'config:read-group', 'enabled', '--default=False']
    _, out, _ = await exectools.cmd_gather_async(cmd, stderr=None)
    return out.strip() == 'True'


async def get_okd_enabled_versions(
    assembly: str = 'stream',
    data_path: str = constants.OCP_BUILD_DATA_URL,
    data_gitref: str = '',
    working_dir: Union[str, Path] = '.',
    candidates: Optional[List[str]] = None,
) -> List[str]:
    """
    Return OCP versions with okd.enabled in merged group config.

    Probes each candidate via doozer --variant=okd (same gate as okd-scan).
    """
    versions_to_check = candidates if candidates is not None else ACTIVE_OCP_VERSIONS
    enabled_versions: List[str] = []

    async def check_version(version: str) -> Optional[str]:
        version_working_dir = Path(f'{working_dir}-{version}')
        base_cmd = okd_doozer_base_command(version, assembly, data_path, data_gitref, version_working_dir)
        if await is_okd_version_enabled(base_cmd):
            return version
        logger.info(
            'Version %s is not enabled for OKD (set okd.enabled: true in group.yml on openshift-%s)',
            version,
            version,
        )
        return None

    results = await asyncio.gather(*[check_version(version) for version in versions_to_check])
    enabled_versions.extend(v for v in results if v)
    return enabled_versions


async def load_releases_config(group: str, data_path: str = constants.OCP_BUILD_DATA_URL) -> Optional[Dict]:
    cmd = [
        'doozer',
        f'--data-path={data_path}',
        f'--group={group}',
        'config:read-releases',
        '--yaml',
    ]

    try:
        _, out, _ = await exectools.cmd_gather_async(cmd)
        return yaml.safe_load(out.strip())

    except ChildProcessError as e:
        logger.error('Command "%s" failed: %s', ' '.join(cmd), e)
        return None


async def load_assembly(
    group: str, assembly: str, key: str = '', data_path: str = constants.OCP_BUILD_DATA_URL
) -> Optional[Dict]:
    cmd = [
        'doozer',
        f'--data-path={data_path}',
        f'--group={group}',
        f'--assembly={assembly}',
        'config:read-assembly',
        '--yaml',
        key,
    ]

    try:
        _, out, _ = await exectools.cmd_gather_async(cmd)
        return yaml.safe_load(out.strip())

    except ChildProcessError as e:
        logger.error('Command "%s" failed: %s', ' '.join(cmd), e)
        return None


def get_assembly_type(releases_config: Dict, assembly_name: str):
    return assembly_type(Model(releases_config), assembly_name)


def get_assembly_basis(releases_config: Dict, assembly_name: str):
    return artcommonlib.assembly.assembly_basis(Model(releases_config), assembly_name)


def get_assembly_promotion_permits(releases_config: Dict, assembly_name: str):
    return artcommonlib.assembly.assembly_config_struct(Model(releases_config), assembly_name, 'promotion_permits', [])


def get_release_name_for_assembly(group_name: str, releases_config: Dict, assembly_name: str):
    return doozerutil.get_release_name_for_assembly(group_name, Model(releases_config), assembly_name)


def get_rpm_if_pinned_directly(releases_config: Dict, assembly_name: str, rpm_name: str) -> dict:
    # this does not consider inherited assemblies
    # use with caution
    pinned_rpms = Model(releases_config).releases[assembly_name].assembly.members.rpms
    return next((rpm['metadata']['is'] for rpm in pinned_rpms if rpm['distgit_key'] == rpm_name), dict())


def get_image_if_pinned_directly(releases_config: Dict, assembly_name: str, image_name: str) -> str:
    # this does not consider inherited assemblies
    # use with caution
    try:
        pinned_images = Model(releases_config).releases[assembly_name].assembly.members.images
    except (KeyError, AttributeError):
        # Assembly structure doesn't exist
        return ""

    image_metadata = next(
        (image['metadata']['is'] for image in pinned_images if image['distgit_key'] == image_name), None
    )
    if image_metadata:
        return image_metadata['nvr']  # Let it fail if 'nvr' key isn't found
    return ""


async def kinit():
    logger.info('Initializing ocp-build kerberos credentials')

    keytab_file = os.getenv('DISTGIT_KEYTAB_FILE', None)
    keytab_user = os.getenv('DISTGIT_KEYTAB_USER', 'exd-ocp-buildvm-bot-prod@IPA.REDHAT.COM')
    if keytab_file:
        # The '-f' ensures that the ticket is forwarded to remote hosts
        # when using SSH. This is required for when we build signed
        # puddles.
        cmd = [
            'kinit',
            '-f',
            '-k',
            '-t',
            keytab_file,
            keytab_user,
        ]
        await exectools.cmd_assert_async(cmd)
    else:
        logger.warning('DISTGIT_KEYTAB_FILE is not set. Using any existing kerberos credential.')


async def branch_arches(
    group: str,
    assembly: str,
    ga_only: bool = False,
    build_system: str = 'brew',
    data_path: str = constants.OCP_BUILD_DATA_URL,
    doozer_data_gitref: str = '',
) -> list:
    """
    Find the supported arches for a specific release
    :param str group: The name of the branch to get configs for. For example: 'openshift-4.12
    :param str assembly: The name of the assembly. For example: 'stream'
    :param bool ga_only: If you only want group arches and do not care about arches_override.
    :param str build_system: 'brew' | 'konflux'
    :param str data_path: Path to ocp-build-data repository
    :param str doozer_data_gitref: Git ref for ocp-build-data
    :return: A list of the arches built for this branch
    """

    logger.info('Fetching group config for %s', group)
    group_config = Model(
        await load_group_config(
            group=group, assembly=assembly, doozer_data_path=data_path, doozer_data_gitref=doozer_data_gitref
        )
    )

    # Check if arches_override has been specified. This is used in group.yaml
    # when we temporarily want to build for CPU architectures that are not yet GA.
    arches_override = group_config.get('arches_override', None)
    if arches_override and ga_only:
        return arches_override

    # Otherwise, read supported arches from group config
    if build_system == 'brew':
        return group_config.arches
    elif build_system == 'konflux':
        if group_config.konflux.arches is not Missing:
            return group_config.konflux.arches
        return group_config.arches
    else:
        raise ValueError(f'Invalid build system: {build_system}')


def get_changes(yaml_data: dict) -> dict:
    """
    Scans data outputted by config:scan-sources yaml and records changed
    elements in the object it returns.
    The return dict has optional .rpms, .images and .rhcos fields,
    that are omitted if no change was detected.
    """

    changes = {}

    rpms = [rpm['name'] for rpm in yaml_data.get('rpms', []) if rpm['changed']]
    if rpms:
        changes['rpms'] = rpms

    images = [image['name'] for image in yaml_data.get('images', []) if image['changed']]
    if images:
        changes['images'] = images

    rhcos = [{'name': rhcos['name'], 'reason': rhcos} for rhcos in yaml_data.get('rhcos', []) if rhcos['changed']]
    if rhcos:
        changes['rhcos'] = rhcos

    return changes


@retry(
    reraise=True,
    stop=stop_after_attempt(3),
    wait=wait_fixed(5),
    retry=retry_if_exception_type((aiohttp.ClientError, asyncio.TimeoutError)),
    before_sleep=before_sleep_log(logger, logging.WARNING),
)
async def get_global_freeze_automation() -> str:
    """Read the global master switch from canonical build-data main and return its normalized state.

    Returns one of artcommonlib.constants.VALID_FREEZE_AUTOMATION_VALUES
    ('yes'/'scheduled'/'weekdays'/'no'). The config may set freeze_automation as a
    YAML boolean (true -> 'yes', false -> 'no') or any of the valid string
    constants. A missing config file (404) is treated as not frozen ('no') so
    this code can be deployed before the config is merged. Genuinely unknown or
    malformed config raises ValueError (or a YAML error).
    """
    url = 'https://raw.githubusercontent.com/openshift-eng/ocp-build-data/main/config/automation.yml'
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
        async with session.get(url) as response:
            # Allow the automation change to be deployed before the new config is merged.
            if response.status == 404:
                return FREEZE_AUTOMATION_NO
            response.raise_for_status()
            config = yaml.safe_load(await response.text())

    if not isinstance(config, dict) or 'freeze_automation' not in config:
        raise ValueError(f'{url} must define freeze_automation')
    return normalize_freeze_automation(config['freeze_automation'])


async def is_global_automation_frozen() -> bool:
    """Whether the global master switch hard-freezes all automation (global 'yes'/true).

    Preserved for existing binary callers. Note that 'scheduled' and 'weekdays'
    are NOT hard freezes and return False here; use is_build_permitted() or
    get_freeze_automation() to honor those in a manual-aware way.
    """
    return (await get_global_freeze_automation()) == FREEZE_AUTOMATION_YES


async def get_freeze_automation(
    group: str,
    doozer_data_path: str = constants.OCP_BUILD_DATA_URL,
    doozer_working: str = '',
    doozer_data_gitref: str = '',
    extra_vars: list = None,
) -> str:
    """
    Return the effective freeze flag, with the global master switch taking precedence over the group.

    The global state is read once; if it is anything other than 'no', that state
    is returned so 'yes'/'scheduled'/'weekdays' all override the group. Otherwise
    the group's own freeze_automation value is read via doozer config:read-group
    and normalized. Invalid values raise ValueError instead of permitting builds.
    """
    global_state = await get_global_freeze_automation()
    if global_state != FREEZE_AUTOMATION_NO:
        logger.warning(
            'Global freeze_automation in ocp-build-data main/config/automation.yml is set to "%s"; '
            'overriding group policy for %s',
            global_state,
            group,
        )
        return global_state

    group_param = f'--group={group}'
    if doozer_data_gitref:
        group_param += f'@{doozer_data_gitref}'

    cmd = [
        'doozer',
        f'--working-dir={doozer_working}' if doozer_working else '',
        '--assembly=stream',
        f'--data-path={doozer_data_path}',
        *[param for extra_var in (extra_vars or []) for param in ['--var', extra_var]],
        group_param,
        'config:read-group',
        '--default=no',
        'freeze_automation',
    ]
    _, out, _ = await exectools.cmd_gather_async(cmd)
    return normalize_freeze_automation(out)


async def has_layered_rhcos(doozer_base_command: list) -> bool:
    """
    Check if the current version uses layered RHCOS
    """

    cmd = doozer_base_command + [
        'config:read-group',
        'rhcos.layered_rhcos',
        '--default=False',
    ]
    _, out, _ = await exectools.cmd_gather_async(cmd)
    layered_rhcos = out.strip() == 'True'
    logger.info('Layered RHCOS %s enabled', 'NOT' if not layered_rhcos else '')
    return layered_rhcos


def is_manual_build() -> bool:
    """
    Builds that are triggered manually by a Jenkins user carry a BUILD_USER_EMAIL environment variable.
    If this var is not defined, we can infer that the build was triggered by a timer.

    Be aware that Jenkins pipeline need to pass this var by enclosing the code in a wrap([$class: 'BuildUser']) {} block
    """

    build_user_email = os.getenv('BUILD_USER_EMAIL')
    logger.info('Found BUILD_USER_EMAIL=%s', build_user_email)

    if build_user_email is not None:
        logger.info('Considering this a manual build')
        return True

    logger.info('Considering this a scheduled build')
    return False


def get_weekday() -> str:
    """
    Returns the current day of the week as a string
    """

    return datetime.today().strftime("%A")


def is_freeze_state_build_permitted(freeze_automation: str) -> bool:
    """
    Decide whether build-producing work is permitted right now given an already
    resolved freeze_automation state, honoring manual vs scheduled runs and the
    current day of the week.

    This is the single source of truth for interpreting a freeze_automation
    value and is shared by is_build_permitted and build_plashets'
    is_compose_build_permitted so the two cannot drift apart. Semantics:
        - 'yes'/'True'  -> never permitted (hard freeze, including manual runs)
        - 'scheduled'   -> permitted only for manual runs
        - 'weekdays'    -> manual runs always permitted; non-manual runs permitted
                           only on weekends (plus the images-health Monday exception)
        - 'no'/'False'  -> permitted
        - invalid values raise ValueError
    """
    freeze_automation = normalize_freeze_automation(freeze_automation)

    # Hard freeze: nothing is permitted, not even manual runs.
    if freeze_automation == FREEZE_AUTOMATION_YES:
        logger.info('Automation is disabled by the global or group freeze_automation setting.')
        return False

    # Only manual runs are permitted.
    if freeze_automation == FREEZE_AUTOMATION_SCHEDULED and not is_manual_build():
        logger.info(
            'Only manual runs are permitted according to freeze_automation and this run appears to be non-manual.'
        )
        return False

    # Automated runs are permitted only on weekends; manual runs are always permitted.
    if freeze_automation == FREEZE_AUTOMATION_WEEKDAYS:
        # Manual builds are always permitted
        if is_manual_build():
            logger.info('Current build is permitted as it has been triggered manually')
            return True

        # Check current day of the week
        weekday = get_weekday()
        if weekday in ['Saturday', 'Sunday']:
            logger.info(f'Automation is permitted during weekends, and today is {weekday}')
            return True

        if weekday in ['Monday'] and os.environ.get('JOB_BASE_NAME', '') in ['images-health']:
            logger.info(f"Permitting automated run of {os.environ['JOB_BASE_NAME']} on Monday")
            return True

        logger.info('Scheduled builds are permitted only on weekends, and today is %s', weekday)
        return False

    # Fallback to default
    return True


async def is_build_permitted(
    version: str = '',
    group: str = '',
    data_path: str = constants.OCP_BUILD_DATA_URL,
    doozer_working: str = '',
    doozer_data_gitref: str = '',
) -> bool:
    """
    Check whether the group should be built right now.
    This depends on:
        - global master switch on ocp-build-data main
        - group config 'freeze_automation'
        - manual/scheduled run
        - current day of the week

    Args:
        version: OCP version (e.g., '4.17'). If provided, group is constructed as 'openshift-{version}'.
        group: Full group name (e.g., 'openshift-4.17'). One of version or group must be provided.
        data_path: Path to ocp-build-data
        doozer_working: Doozer working directory
        doozer_data_gitref: Git ref for ocp-build-data
    """
    if not version and not group:
        raise ValueError("Either version or group must be provided")
    if not group:
        group = f'openshift-{version}'
    # Get 'freeze_automation' flag
    # get_freeze_automation now expects a full group name like 'openshift-4.15'
    freeze_automation = await get_freeze_automation(
        group=group,
        doozer_data_path=data_path,
        doozer_working=doozer_working,
        doozer_data_gitref=doozer_data_gitref,
    )
    logger.info('Group freeze automation flag is set to: "%s"', freeze_automation)

    return is_freeze_state_build_permitted(freeze_automation)


def log_dir_tree(path_to_dir):
    logger.info(f"Printing dir tree of {path_to_dir}")
    for child in os.listdir(path_to_dir):
        child_path = os.path.join(path_to_dir, child)
        logger.info(child_path)


def log_file_content(path_to_file):
    logger.info(f"Printing file content of {path_to_file}")
    with open(path_to_file, 'r') as f:
        logger.info(f.read())


def default_release_suffix():
    """
    Returns a release suffix based on current timestamp
    E.g. "202312311112.p?"
    """

    return f'{datetime.strftime(datetime.now(tz=timezone.utc), "%Y%m%d%H%M")}.p?'


def build_history_link_url(
    group: str,
    assembly: str,
    days_ahead: int = 2,
    job_url: str = '',
    outcomes: Optional[List[str]] = None,
) -> str:
    """
    Construct a URL for art-build-history with proper encoding.
    Shows both successful and failed builds from a specific job.

    Arg(s):
        group (str): Group name (e.g., 'openshift-4.17' or 'okd-5.0')
        assembly (str): Assembly name (e.g., 'stream')
        days_ahead (int): Number of days ahead of today to extend the date range
            (default: 2). Long-running jobs produce builds after this URL is
            generated, so the end date must reach forward to avoid an empty dashboard.
        job_url (str): Jenkins BUILD_URL to filter builds (default: '')
        outcomes (Optional[List[str]]): List of outcome filters to include
            (e.g., ['Success', 'Failure', 'Pending']). Defaults to ['Success', 'Failure'].

    Return Value(s):
        str: Complete art-build-history URL with all parameters
    """
    if outcomes is None:
        outcomes = ['Success', 'Failure']

    now = datetime.now(timezone.utc)
    start_date = now.strftime('%Y-%m-%d')
    end_date = (now + timedelta(days=days_ahead)).strftime('%Y-%m-%d')

    outcome_params = ''.join(f'&outcome={o}' for o in outcomes)

    # Build URL with parameters in correct order and include empty parameters
    build_history_url = (
        f'{ART_BUILD_HISTORY_URL}/?name=&group={group}&assembly={assembly}'
        f'{outcome_params}&engine=konflux'
        f'&dateRange={start_date}+to+{end_date}'
        f'&nvr=&record_id=&image_sha_tag=&source_repo=&commitish='
    )

    if job_url:
        # Jenkins BUILD_URL has single-encoded job paths (build%2Fokd).
        # Art-build-history needs double-encoded paths (build%252Fokd) after URL decoding.
        # To achieve this:
        # 1. Replace %2F with %252F to get build%252Fokd
        # 2. URL-encode the entire string so %252F becomes %25252F in the parameter
        # 3. When art-build-history decodes, %25252F becomes %252F, giving us build%252Fokd
        job_url = job_url.replace('%2F', '%252F')
        # Manually encode to ensure % is encoded as %25
        encoded_job_url = job_url.replace('%', '%25').replace('/', '%2F').replace(':', '%3A')
        build_history_url += f'&art-job-url={encoded_job_url}'

    return build_history_url


async def notify_branch_protection_missing(version: str, doozer_working: str, mail_client: MailService):
    """
    Notify component owners when their upstream branch does not have branch protection enabled.
    Uses Redis to throttle notifications: owners are only emailed once per 7 days per repo/branch.
    ART-14540: Builds from unprotected branches are not allowed.
    """
    with open(Path(doozer_working) / "record.log", "r") as file:
        record_log: dict = record.parse_record_log(file)

    entries = record.get_branch_protection_notify(record_log)
    for entry in entries:
        owners = entry.get("owners", "")
        if not owners:
            continue

        source_url = entry.get("source_url", "unknown")
        branch = entry.get("branch", "unknown")
        distgit = entry.get("distgit", "unknown")

        # Throttle: only notify once per 7 days per repo/branch
        # Use owner/repo instead of full URL to avoid colons in Redis keys
        _, repo_owner, repo_name = artcommonlib.util.split_git_url(source_url)
        redis_key = f"appdata:branch-protection-notified:{version}:{repo_owner}/{repo_name}:{branch}"
        already_notified = await redis.get_value(redis_key)
        if already_notified:
            logger.info(
                "Skipping branch protection notification for %s branch %s (already notified)",
                source_url,
                branch,
            )
            continue

        email_subject = f"[ACTION REQUIRED] Branch protection missing for {distgit} in OCP v{version}"
        explanation_body = f"""Why am I receiving this?
------------------------
You are receiving this message because you are listed as an owner for an
OpenShift related image or RPM, and the upstream source branch used to build
it does not have branch protection enabled.

Per Red Hat internal audit requirements, all branches contributing to released
code must have branch protection enabled.

What needs to happen?
---------------------
Branch protection must be enabled for:
  Repository: {source_url}
  Branch: {branch}

Please enable branch protection on this branch. Until branch protection is
enabled, builds for {distgit} will fail.

If this is a temporary situation (onboarding, hotfix, emergency), the ART team
can set 'allow_unprotected_branch: true' in the image/RPM metadata as a
short-term override.

Please direct any questions to the Automated Release Tooling team (#forum-ocp-art on slack).
"""

        mail_client.send_mail(
            to=owners,
            subject=email_subject,
            content=explanation_body,
        )

        # Mark as notified with 1-day TTL
        await redis.set_value(redis_key, "1", expiry=86400)


async def invalidate_cloudfront_cache(invalidation_path):
    """
    Invalidate s3 Cloudfront cache
    """
    cmd = f"aws cloudfront create-invalidation --distribution-id E3RAW1IMLSZJW3 --paths {invalidation_path}"

    await exectools.cmd_assert_async(cmd, env=os.environ.copy(), stdout=sys.stderr)


async def mirror_to_s3(
    source: Union[str, Path],
    dest: str,
    exclude: Optional[str] = None,
    include: Optional[str] = None,
    dry_run: bool = False,
    delete: bool = False,
):
    """
    Copy to AWS S3
    """
    cmd = ["aws", "s3", "sync", "--no-progress", "--exact-timestamps"]
    if delete:
        cmd.append("--delete")
    paths = ['--', f'{source}', f'{dest}']
    if exclude is not None:
        cmd.append(f"--exclude={exclude}")
    if include is not None:
        cmd.append(f"--include={include}")
    if dry_run:
        cmd.append("--dryrun")
    await exectools.cmd_assert_async(cmd + paths, env=os.environ.copy(), stdout=sys.stderr)

    # Mirror to Cloudflare as well
    await exectools.cmd_assert_async(
        cmd + ["--profile", "cloudflare", "--endpoint-url", os.environ["CLOUDFLARE_ENDPOINT"]] + paths,
        env=os.environ.copy(),
        stdout=sys.stderr,
    )


async def mirror_to_google_cloud(source: Union[str, Path], dest: str, dry_run=False):
    """
    Copy to Google Cloud
    """
    # -n - no clobber/overwrite; -v - print url of item; -L - write to log for auto re-processing; -r - recursive
    cmd = ["gsutil", "cp", "-n", "-v", "-r", "--", f"{source}", f"{dest}"]
    if dry_run:
        logger.warning("[DRY RUN] Would have run %s", cmd)
        return
    await exectools.cmd_assert_async(cmd, env=os.environ.copy(), stdout=sys.stderr)


async def get_signing_mode(
    group: str = None,
    assembly: str = None,
    group_config: dict = None,
    doozer_data_path: str = constants.OCP_BUILD_DATA_URL,
    doozer_data_gitref: str = '',
) -> str:
    """
    If any arch is GA, use signed mode for everything
    This also includes EOL ones, that might be triggered manually
    Versions that are still in pre-release state will not be signed
    """

    if not group_config:
        assert group, 'Group must be specified in order to load group config'
        assert assembly, 'Assembly must be specified in order to load group config'
        group_config = await load_group_config(
            group=group, assembly=assembly, doozer_data_path=doozer_data_path, doozer_data_gitref=doozer_data_gitref
        )

    # For non-OpenShift groups, always use signed repos regardless of phase
    if group and not group.startswith('openshift-'):
        return 'signed'

    phase = SoftwareLifecyclePhase.from_name(group_config['software_lifecycle']['phase'])
    return 'signed' if phase >= SoftwareLifecyclePhase.SIGNING else 'unsigned'


def nightlies_with_pullspecs(nightly_tags: Iterable[str]) -> Dict[str, str]:
    """
    Parse nightly tags and return a dict of arch:nightly_pullspecs
    """
    arch_nightlies = {}
    for nightly in nightly_tags:
        if "s390x" in nightly:
            arch = "s390x"
        elif "ppc64le" in nightly:
            arch = "ppc64le"
        elif "arm64" in nightly:
            arch = "aarch64"
        else:
            arch = "x86_64"
        if ":" not in nightly:
            # prepend pullspec URL to nightly name
            arch_suffix = go_suffix_for_arch(arch, "priv" in nightly)
            nightly = f"registry.ci.openshift.org/ocp{arch_suffix}/release{arch_suffix}:{nightly}"
        arch_nightlies[arch] = nightly
    return arch_nightlies


async def get_microshift_builds(group, assembly, env):
    cmd = [
        "elliott",
        "--group",
        group,
        "--assembly",
        assembly,
        "-r",
        "microshift",
        "find-builds",
        "-k",
        "rpm",
        "--member-only",
        "--include-shipped",
    ]
    with TemporaryDirectory() as tmpdir:
        path = f"{tmpdir}/out.json"
        cmd.append(f"--json={path}")
        await exectools.cmd_assert_async(cmd, env=env)
        with open(path) as f:
            result = json.load(f)

    nvrs = cast(List[str], result)

    # microshift builds are special in that they build for each assembly after payload is promoted
    # and they include the assembly name in its build name
    # so make sure found nvrs are related to assembly
    return [n for n in nvrs if isolate_assembly_in_release(n) == assembly]


def mass_rebuild_score(version: str, okd: bool = False) -> int:
    """
    For the ocp_version (e.g. `4.16`) return an integer score value
    Higher the score, higher the priority.
    For OKD, the score is half that of OCP for the same version.
    """

    if okd:
        return round(float(version) * 50)  # '4.16' -> 208

    return round(float(version) * 100)  # '4.16' -> 416


async def get_group_images(
    group: str,
    assembly: str,
    build_system: str,
    working_dir: Path,
    doozer_data_path: str = constants.OCP_BUILD_DATA_URL,
    doozer_data_gitref: str = '',
    variant: str = None,
) -> List[str]:
    """
    Get the list of images for a given group and assembly.

    :param group: The group name (e.g. 'openshift-4.21')
    :param assembly: The assembly name (e.g. 'stream', 'rc.1')
    :param build_system: Build system to use ('brew' or 'konflux'). If empty string, doozer will use its default.
    :param working_dir: Working directory for doozer
    :param doozer_data_path: Path to ocp-build-data repository
    :param doozer_data_gitref: Git reference to use in ocp-build-data
    :param variant: Build variant value (for example, "ocp", "okd", or "oadp"). If None, uses doozer's default
        (runtime.variant, which defaults to "ocp").
    :return: List of image distgit keys
    """

    working_dir.mkdir(parents=True, exist_ok=True)
    group_param = f'--group={group}'
    if doozer_data_gitref:
        group_param += f'@{doozer_data_gitref}'
    command = [
        'doozer',
        f'--working-dir={working_dir}',
        f'--data-path={doozer_data_path}',
    ]
    if variant:
        command.append(f'--variant={variant}')
    if build_system:
        command.append(f'--build-system={build_system}')
    command.extend(
        [
            group_param,
            '--assembly',
            assembly,
            'images:list',
            '--json',
        ]
    )
    _, out, _ = await exectools.cmd_gather_async(command)
    return json.loads(out)['images']


async def can_reuse_stream_plashets(group, assembly, working_dir, data_path, data_gitref):
    """Use Doozer's overlay RPM selection policy for the build handoff."""
    command = [
        'doozer',
        f'--working-dir={working_dir}',
        f'--data-path={data_path}',
        f'--group={group}' + (f'@{data_gitref}' if data_gitref else ''),
        f'--assembly={assembly}',
        '--build-system=konflux',
        'config:plashet-plan',
    ]
    _, output, _ = await exectools.cmd_gather_async(command)
    result = yaml.safe_load(output)
    if not isinstance(result, dict) or type(result.get('reuse_stream_plashets')) is not bool:
        raise ValueError('Invalid plashet reuse plan from Doozer')
    return result['reuse_stream_plashets']


async def get_group_rpms(
    group: str,
    assembly: str,
    working_dir: Path,
    doozer_data_path: str = constants.OCP_BUILD_DATA_URL,
    doozer_data_gitref: str = '',
    build_system: Optional[str] = None,
) -> List[str]:
    """
    Get the list of RPMs for a given group and assembly.
    """

    working_dir.mkdir(parents=True, exist_ok=True)
    rpms_file = working_dir / 'rpms.txt'
    group_param = f'--group={group}'
    if doozer_data_gitref:
        group_param += f'@{doozer_data_gitref}'
    command = [
        'doozer',
        f'--working-dir={working_dir}',
        f'--data-path={doozer_data_path}',
        group_param,
        f'--assembly={assembly}',
    ]
    if build_system:
        command.append(f'--build-system={build_system}')
    command.extend(['rpms:print', f'--output={rpms_file}'])
    await exectools.cmd_assert_async(command)
    with open(rpms_file, 'r') as f:
        out = f.read()
    return out.splitlines()


@limit_concurrency(50)
async def increment_fail_counter(branch: str, **kwargs: object) -> None:
    """
    Increment a failure counter and store optional metadata.

    Arg(s):
        branch (str): Full Redis key prefix for the failure counter.
        **kwargs (object): Optional metadata fields stored under the counter.
    """
    failure_key = f"{branch}:failure"
    await redis.call("incr", failure_key)

    for key, value in kwargs.items():
        if value is not None:
            await redis.set_value(key=f"{branch}:{key}", value=value)


@limit_concurrency(50)
async def reset_fail_counter(branch: str) -> None:
    """
    Remove all keys under a failure-counter branch.

    Arg(s):
        branch (str): Full Redis key prefix for the failure counter.
    """
    await redis.delete_keys_by_pattern(f"{branch}:*")


def _surface_counter_results(results: list, group: str, action: str) -> None:
    """
    Inspect gathered counter results: log Redis errors and re-raise any non-Redis error.

    Redis errors (artcommonlib or redis-py) are best-effort telemetry and are logged as a
    WARNING (by type, never raw text) so the build continues. Non-Redis exceptions stay fatal.
    """
    redis_error = None
    for result in results:
        if isinstance(result, (redis.RedisError, RedisClientError)):
            redis_error = redis_error or result
        elif isinstance(result, BaseException):
            raise result
    if redis_error is not None:
        logger.warning("Redis error (%s) while %s for group %s", type(redis_error).__name__, action, group)


async def update_rebase_fail_counters(
    context: RebaseCounterContext,
) -> None:
    """
    Update Redis rebase-failure counters after a Konflux rebase run.

    Successful images reset their counters. Direct rebase failures increment
    theirs, while images skipped because a parent failed remain unchanged.
    Counter updates only apply to stream assemblies.

    Arg(s):
        context (RebaseCounterContext): Validated rebase counter configuration.
    """
    if context.assembly != "stream":
        return

    rebase_state = {}
    if context.state_path is not None and context.state_path.exists():
        with context.state_path.open("r") as f:
            state = yaml.safe_load(f) or {}
        rebase_state = state.get(context.rebase_state_key, {})

    group_images = context.group_images or list(rebase_state.get("images", {})) or context.requested_images
    match context.image_build_strategy:
        case BuildStrategy.ALL:
            successful_images = group_images
        case BuildStrategy.EXCEPT:
            successful_images = [image for image in group_images if image not in context.images_excluded]
        case BuildStrategy.ONLY:
            successful_images = [
                image
                for image, image_state in rebase_state.get("images", {}).items()
                if image_state.get("status") == "success"
            ]
            if not successful_images:
                successful_images = group_images
        case _:
            raise ValueError(
                f"Unknown image build strategy: {context.image_build_strategy}. Valid strategies: all, except, only"
            )

    failed_set = set(context.failed_images)
    skipped_set = set(context.skipped_due_to_parent or [])
    successful_images = [image for image in successful_images if image not in failed_set and image not in skipped_set]

    # Attempt both phases (increments even if a reset fails), then surface errors.
    reset_results = await asyncio.gather(
        *[
            context.reset_counter(f"count:rebase-failure:konflux:{context.group}:{image}")
            for image in successful_images
        ],
        return_exceptions=True,
    )
    increment_results = await asyncio.gather(
        *[
            context.increment_counter(
                f"count:rebase-failure:konflux:{context.group}:{image}",
                build_variant=context.build_variant.value,
                jenkins_url=context.jenkins_url,
            )
            for image in context.failed_images
        ],
        return_exceptions=True,
    )
    _surface_counter_results(
        list(reset_results) + list(increment_results), context.group, "updating rebase fail counters"
    )


def get_failed_images_for_counter_updates(failed_images: list[str], failed_entries: dict[str, dict]) -> list[str]:
    """
    Return failed images that should update failure counters.

    Parent-dependent failures are always excluded. Infrastructure failures are
    excluded only when no image had an attempted build. An empty return value
    for a non-empty failure list indicates that no build was attempted.

    Arg(s):
        failed_images (list[str]): Names of images with failed build records.
        failed_entries (dict[str, dict]): Failed build records keyed by image name.
    Return Value(s):
        list[str]: Failed images that should update counters.
    """
    has_attempted_build = any(
        "parent images failed to build" not in failed_entries.get(image, {}).get("message", "")
        and failed_entries.get(image, {}).get("task_id") != "n/a"
        for image in failed_images
    )
    if failed_images and not has_attempted_build:
        return []

    return [
        image
        for image in failed_images
        if "parent images failed to build" not in failed_entries.get(image, {}).get("message", "")
    ]


def get_no_attempted_builds_warning(group: str, failed_count: int, job_url: str | None) -> str:
    """
    Return the warning for a build run where no failed image had a build attempt.

    Arg(s):
        group (str): Build group associated with the failed images.
        failed_count (int): Number of failed images in the build run.
        job_url (str | None): Jenkins URL for the build run.
    Return Value(s):
        str: Formatted warning message.
    """
    return (
        f"No builds were actually attempted for {group}: all {failed_count} failures "
        "have task_id=n/a (infrastructure failure) or are parent-dependency failures. "
        f"Skipping individual image counter updates. Jenkins job: {job_url}"
    )


def categorize_failed_images(failed_images: list[str], failed_entries: dict[str, dict]) -> FailedImageCategories:
    """
    Categorize failed images by their Konflux outcome.

    Canceled PLRs, ITS, release, and post-build outcomes use their dedicated categories.
    Unknown and build outcomes fall back to the build-failure category.

    Arg(s):
        failed_images (list[str]): Names of images with failed build records.
        failed_entries (dict[str, dict]): Failed build records keyed by image name.
    Return Value(s):
        FailedImageCategories: Failed images grouped by counter category.
    """
    build_failures = []
    its_failures = []
    release_failures = []
    post_build_failures = []
    cancelled_builds = []

    for image in failed_images:
        outcome = failed_entries.get(image, {}).get("outcome", "")
        if outcome == str(KonfluxBuildOutcome.ITS_ERROR):
            its_failures.append(image)
        elif outcome == str(KonfluxBuildOutcome.RELEASE_ERROR):
            release_failures.append(image)
        elif outcome == str(KonfluxBuildOutcome.POST_BUILD_ERROR):
            post_build_failures.append(image)
        elif outcome == str(KonfluxBuildOutcome.CANCELLED):
            cancelled_builds.append(image)
        else:
            build_failures.append(image)

    return FailedImageCategories(
        build=build_failures,
        its=its_failures,
        release=release_failures,
        post_build=post_build_failures,
        cancelled=cancelled_builds,
    )


async def increment_failed_image_counters(
    context: FailedImageCounterContext,
) -> list[None | BaseException]:
    """
    Increment counters for failed images grouped by failure category.

    Each category uses its corresponding Redis counter and pipeline metadata.
    The increment function is injected so callers can preserve their local
    implementation and error-handling behavior.

    Arg(s):
        context (FailedImageCounterContext): Validated counter inputs.
    Return Value(s):
        list[None | BaseException]: Results from each counter increment.
    """
    counter_specs = (
        ("build-failure", context.failure_categories.build, "build_pipeline_url"),
        ("ec-failure", context.failure_categories.its, "ec_pipeline_url"),
        ("release-failure", context.failure_categories.release, "release_pipeline"),
        ("post-build-failure", context.failure_categories.post_build, "post_build_pipeline"),
        ("plr-cancellation", context.failure_categories.cancelled, "build_pipeline_url"),
    )
    increment_tasks = [
        context.increment_counter(
            f"count:{counter_type}:konflux:{context.group}:{image}",
            build_variant=context.build_variant.value,
            jenkins_url=context.jenkins_url,
            nvr=context.failed_entries.get(image, {}).get("nvrs"),
            pipeline_url=context.failed_entries.get(image, {}).get(pipeline_field),
        )
        for counter_type, images, pipeline_field in counter_specs
        for image in images
    ]
    return await asyncio.gather(*increment_tasks, return_exceptions=context.return_exceptions)


async def update_build_fail_counters(context: BuildFailCounterContext) -> None:
    """
    Update Redis build-failure counters after a Konflux build run.

    Successfully built images reset all build, ITS, release, post-build, and PLR cancellation counters.
    A non-canceled failure clears the PLR cancellation counter before incrementing its failure counter.
    A canceled PLR increments only its cancellation counter and leaves prior failures intact.
    Direct unsuccessful builds update their categorized counter, while parent-dependent
    failures are logged and excluded. Infrastructure failures are excluded only
    when no image had an attempted build.

    Arg(s):
        context (BuildFailCounterContext): Validated counter inputs.
    """
    if context.assembly != "stream":
        return

    counter_types = (
        ("build-failure", "plr-cancellation")
        if context.build_only
        else ("build-failure", "ec-failure", "release-failure", "post-build-failure", "plr-cancellation")
    )
    counter_failed_images = get_failed_images_for_counter_updates(context.failed_images, context.failed_entries)
    failure_categories = categorize_failed_images(counter_failed_images, context.failed_entries)
    cancelled_images = set(failure_categories.cancelled)
    if context.build_only:
        failure_categories = FailedImageCategories(
            build=[image for image in counter_failed_images if image not in cancelled_images],
            its=[],
            release=[],
            cancelled=failure_categories.cancelled,
        )

    # Successful builds clear all counters; a genuine failure clears only prior cancellations.
    cancellation_resets = [image for image in counter_failed_images if image not in cancelled_images]
    # Attempt the reset phase, but keep going so a reset Redis failure does not skip increments.
    reset_results = await asyncio.gather(
        *[
            context.reset_counter(f"count:{counter_type}:konflux:{context.group}:{image}")
            for image in context.built_images
            for counter_type in counter_types
        ],
        *[
            context.reset_counter(f"count:plr-cancellation:konflux:{context.group}:{image}")
            for image in cancellation_resets
        ],
        return_exceptions=True,
    )

    for image in context.failed_images:
        if "parent images failed to build" in context.failed_entries.get(image, {}).get("message", ""):
            logger.info(f"Excluding {image} from counter updates (parent build failure, not a real build issue)")

    increment_results: list = []
    if context.failed_images and not counter_failed_images:
        logger.warning(get_no_attempted_builds_warning(context.group, len(context.failed_images), context.jenkins_url))
    else:
        increment_results = await increment_failed_image_counters(
            context=FailedImageCounterContext(
                group=context.group,
                build_variant=context.build_variant,
                jenkins_url=context.jenkins_url,
                failure_categories=failure_categories,
                failed_entries=context.failed_entries,
                increment_counter=context.increment_counter,
                return_exceptions=True,
            )
        )

    _surface_counter_results(
        list(reset_results) + list(increment_results), context.group, "updating build fail counters"
    )


async def get_failures(
    pattern: str,
    entity_index: int = -2,
    logger=None,
    build_variant: str | None = None,
    **context,
):
    """
    Generic function to fetch failure data from Redis.
    Dynamically discovers all metadata fields stored with each failure.

    Arg(s):
        pattern (str): Redis key pattern to search for failure keys
                      (e.g., 'count:build-failure:konflux:openshift-4.18:*:failure')
        entity_index (int): Index in the split key where entity name is located (default: -2, second from end)
        logger (Logger): Optional logger for debugging
        build_variant (str | None): Optional build variant filter to apply before entity deduplication.
        **context: Additional context to include in each failure record (e.g., build_system='konflux')

    Return Value(s):
        dict: {entity_name: {failure_count, <all_stored_metadata_fields>, **context}}

    Example:
        # Get build failures
        await get_failures('count:build-failure:konflux:openshift-4.18:*:failure', build_system='konflux')

        # Get rebase failures for OCP
        await get_failures('count:rebase-failure:konflux:openshift-4.18:*:failure', branch='rebase-failure', build_system='konflux')

        # Get rebase failures for OKD
        await get_failures('count:rebase-failure:konflux:okd-4.18:*:failure', branch='rebase-failure', build_system='konflux')
    """
    failures = {}

    try:
        failure_keys = await redis.get_keys(pattern)

        if not failure_keys:
            if logger:
                logger.info('No failures found for pattern %s', pattern)
            return failures

        if logger:
            logger.info('Found %d failure keys for pattern %s', len(failure_keys), pattern)

        for failure_key in failure_keys:
            # Extract entity name from key using the specified index
            # e.g., 'count:build-failure:konflux:openshift-4.18:ironic:failure' -> 'ironic' (at index -2)
            parts = failure_key.split(':')
            if len(parts) < abs(entity_index) + 1:
                if logger:
                    logger.warning('Skipping malformed key: %s', failure_key)
                continue

            entity_name = parts[entity_index]

            # Reconstruct base key (without ':failure' suffix)
            base_key = ':'.join(parts[:-1])

            # Fetch the failure count
            failure_count = await redis.get_value(failure_key)

            # Discover all metadata fields by fetching all keys under this base
            metadata_keys = await redis.get_keys(f'{base_key}:*')

            # Build failure record with count and all discovered metadata
            failure_data = {'failure_count': int(failure_count) if failure_count else 0}

            # Fetch all metadata fields dynamically
            for metadata_key in metadata_keys:
                # Skip the failure key itself (already fetched)
                if metadata_key == failure_key:
                    continue

                # Extract field name from key (last part after final ':')
                field_name = metadata_key.split(':')[-1]
                field_value = await redis.get_value(metadata_key)
                failure_data[field_name] = field_value or ''

            # Add any context passed in (e.g., build_system, branch)
            failure_data.update(context)

            # Filter by build variant before deduplicating entities from wildcard patterns.
            if build_variant is not None and failure_data.get('build_variant') != build_variant:
                continue

            # If entity already exists (from previous pattern match), keep the one with higher count
            if entity_name in failures:
                existing_count = failures[entity_name]['failure_count']
                new_count = failure_data['failure_count']
                if new_count > existing_count:
                    failures[entity_name] = failure_data
            else:
                failures[entity_name] = failure_data

        if logger and failures:
            import json

            logger.info('Failures for pattern %s: %s', pattern, json.dumps(failures, indent=2))

    except Exception as e:
        if logger:
            logger.warning('Failed to fetch failures for pattern %s: %s', pattern, e)

    return failures


async def get_rebase_failures(
    group: str,
    branches: list[str],
    build_systems: list[str],
    logger=None,
    build_variant: str | None = None,
):
    """
    Fetch rebase failure data from Redis for a specific group.
    Checks multiple branch patterns and build systems.

    Arg(s):
        group (str): Group name (e.g., "openshift-4.18", "okd-4.18")
        branches (list[str]): Branch identifiers (e.g., ['rebase-failure'])
        build_systems (list[str]): Build systems to check (e.g., ['brew', 'konflux'])
        logger (Logger): Optional logger for debugging
        build_variant (str | None): Optional build variant filter.
    Return Value(s):
        dict: {image_name: {failure_count, <all_metadata>, build_system, branch}}
    """
    all_failures = {}

    for branch in branches:
        for build_system in build_systems:
            pattern = f'count:{branch}:{build_system}:{group}:*:failure'
            failures = await get_failures(
                pattern,
                entity_index=-2,
                logger=logger,
                build_variant=build_variant,
                build_system=build_system,
                branch=branch,
            )

            # Merge results, keeping highest failure count for each image
            for image_name, failure_data in failures.items():
                if (
                    image_name not in all_failures
                    or failure_data['failure_count'] > all_failures[image_name]['failure_count']
                ):
                    all_failures[image_name] = failure_data

    return all_failures


async def get_counter_failures(
    counter_type: str,
    group: str,
    build_system: str = 'konflux',
    logger=None,
    build_variant: str | None = None,
):
    """
    Fetch failure data from Redis for a specific counter type and group.

    Arg(s):
        counter_type (str): Counter type key segment (e.g., 'build-failure', 'ec-failure', 'release-failure')
        group (str): Group name (e.g., 'openshift-4.18', 'okd-4.21')
        build_system (str): Build system (default: 'konflux')
        logger (Logger): Optional logger for debugging
        build_variant (str | None): Optional build variant filter.
    Return Value(s):
        dict: {image_name: {failure_count, <all_metadata>}}
    """
    pattern = f'count:{counter_type}:{build_system}:{group}:*:failure'
    return await get_failures(pattern, entity_index=-2, logger=logger, build_variant=build_variant)


async def create_or_update_assembly_pr(
    runtime,
    group: str,
    assembly: str,
    build_system: str,
    assembly_definition: OrderedDict,
    title: str,
    body: str,
    working_dir,
    logger: logging.Logger,
    auto_trigger_build_sync: bool = False,
):
    """
    Create or update a pull request against ocp-build-data with an assembly definition.
    Shared between gen-assembly and gen-assembly-targeted pipelines.

    Arg(s):
        runtime: pyartcd Runtime
        group: OCP group name (e.g. openshift-4.17)
        assembly: assembly name (e.g. 4.17.5)
        build_system: 'brew' or 'konflux'
        assembly_definition: YAML dict to merge into releases.yml
        title: PR title
        body: PR body
        working_dir: working directory for git clone
        logger: logger instance
        auto_trigger_build_sync: whether to trigger build-sync after PR
    Return Value(s):
        PR object, or None if nothing to commit
    """
    if auto_trigger_build_sync and build_system != 'konflux':
        raise ValueError('Brew build-sync has been retired; disable auto-trigger-build-sync for Brew assemblies')

    _yaml = new_roundtrip_yaml_handler()
    log = logger
    log.info("Creating ocp-build-data PR...")

    ocp_build_data_repo_push_url = runtime.config["build_config"]["ocp_build_data_repo_push_url"]
    match = re.search(r"github\.com[:/](.+)/(.+)(?:.git)?", ocp_build_data_repo_push_url)
    if not match:
        raise ValueError(f"Couldn't create a pull request: {ocp_build_data_repo_push_url} is not a valid github repo")

    branch = f"auto-gen-assembly-{group}-{assembly}"
    head = f"{match[1]}:{branch}"
    base = group

    if runtime.dry_run:
        log.warning(
            "[DRY RUN] Would have created PR with head '%s', base '%s', title '%s'",
            head,
            base,
            title,
        )
        if auto_trigger_build_sync:
            log.info("[DRY RUN] Would have triggered build-sync")
        d = {"html_url": "https://github.example.com/foo/bar/pull/1234", "number": 1234}
        return namedtuple("pull_request", d.keys())(*d.values())

    build_data_path = working_dir / "ocp-build-data-push"
    build_data = GitRepository(build_data_path, dry_run=runtime.dry_run)
    await build_data.setup(ocp_build_data_repo_push_url)
    await build_data.fetch_switch_branch(branch, group)

    releases_yaml_path = build_data_path / "releases.yml"
    releases_yaml = _yaml.load(releases_yaml_path) if releases_yaml_path.exists() else {}
    releases_yaml = merge_objects(assembly_definition, releases_yaml)
    _yaml.dump(releases_yaml, releases_yaml_path)
    pushed = await build_data.commit_push(f"{title}\n{body}")
    if not pushed:
        log.warning("PR is not created: Nothing to commit.")
        return None

    _, owner, repo_name = split_git_url(ocp_build_data_repo_push_url)
    gh_repo = get_github_client_for_org(owner).get_repo(f"{owner}/{repo_name}")
    existing_prs = list(gh_repo.get_pulls(state="open", base=base, head=head))
    if not existing_prs:
        result = gh_repo.create_pull(head=head, base=base, title=title, body=body, maintainer_can_modify=True)
    else:
        pr = existing_prs[0]
        pr.edit(title=title, body=body)
        result = pr

    if auto_trigger_build_sync:
        log.info("Triggering build-sync")
        build_version = group.split("-")[1]
        start_build_sync(
            build_version=build_version,
            assembly=assembly,
            build_system=build_system,
            doozer_data_path=constants.OCP_BUILD_DATA_URL,
            doozer_data_gitref=branch,
        )

    return result
