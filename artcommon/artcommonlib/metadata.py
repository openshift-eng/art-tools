import asyncio
import concurrent.futures
import datetime
import re
import time
from typing import Any

from artcommonlib import logutil
from artcommonlib.assembly import AssemblyTypes, assembly_basis_event, assembly_metadata_config
from artcommonlib.brew import BuildStates
from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxBuildRecord
from artcommonlib.model import Missing, Model
from artcommonlib.util import isolate_el_version_in_brew_tag
from artcommonlib.variants import BuildVariant

CONFIG_MODES = [
    'enabled',  # business as usual
    'disabled',  # manually disabled from automatically building
    'wip',  # Work in Progress, do not build
]

CONFIG_MODE_DEFAULT = CONFIG_MODES[0]


class MetadataBase(object):
    def __init__(self, meta_type, runtime, data_obj):
        self.meta_type = meta_type
        self.runtime = runtime
        self.data_obj = data_obj
        self.config_filename = data_obj.filename
        self.full_config_path = data_obj.path

        # Some config filenames have suffixes to avoid name collisions; strip off the suffix to find the real
        # distgit repo name (which must be combined with the distgit namespace).
        # e.g. openshift-enterprise-mediawiki.apb.yml
        #      distgit_key=openshift-enterprise-mediawiki.apb
        #      name (repo name)=openshift-enterprise-mediawiki

        self.distgit_key = data_obj.key
        self.name = self.distgit_key.split('.')[0]  # Split off any '.apb' style differentiator (if present)

        self.runtime.logger.debug("Loading metadata from {}".format(self.full_config_path))

        self.raw_config = Model(data_obj.data)  # Config straight from ocp-build-data
        assert self.raw_config.name is not Missing

        self.config = assembly_metadata_config(
            runtime.get_releases_config(), runtime.assembly, meta_type, self.distgit_key, self.raw_config
        )
        if self.config.distgit.name is not Missing:
            self.name = str(self.config.distgit.name)
        self.namespace, self._component_name = self.extract_component_info(meta_type, self.name, self.config)
        self.mode = self.config.get('mode', CONFIG_MODE_DEFAULT).lower()
        if self.mode not in CONFIG_MODES:
            raise ValueError('Invalid mode for {}'.format(self.config_filename))

        self.enabled = self.mode == CONFIG_MODE_DEFAULT

        self.qualified_name = "%s/%s" % (self.namespace, self.name)
        self.qualified_key = "%s/%s" % (self.namespace, self.distgit_key)

        # Includes information to identify the metadata being used with each log message
        self.logger = logutil.EntityLoggingAdapter(logger=self.runtime.logger, extra={'entity': self.qualified_key})

        self._distgit_repo = None

    def __repr__(self):
        return f'<{self.__class__.__name__} - {self.distgit_key}>'

    def save(self):
        self.data_obj.data = self.config.primitive()
        self.data_obj.save()

    def branch(self):
        # For OKD variant, check if okd.distgit.branch is configured
        # runtime.variant is set by commands like scan-sources --variant=okd
        if self.runtime.variant == BuildVariant.OKD:
            if self.config.okd.distgit.branch is not Missing:
                return self.config.okd.distgit.branch

            # For OKD, prefer runtime.branch (which includes merged group okd.branch)
            # over image's standard distgit.branch. This ensures group-level okd.branch
            # takes precedence when there's no image-specific okd.distgit.branch override.
            if self.runtime.branch:
                return self.runtime.branch

        # Fall back to standard branch logic
        if self.config.distgit.branch is not Missing:
            return self.config.distgit.branch
        return self.runtime.branch

    def branch_major_minor(self) -> str:
        """
        :return: Extracts and returns '{major}.{minor}' from the distgit branch.
        """
        split = self.branch().split('-')  # e.g. ['rhaos', '4.8', 'rhel', '8']
        return split[1]

    def _default_brew_target(self):
        """Returns derived brew target name from the distgit branch name"""
        return NotImplementedError()

    def determine_targets(self) -> list[str]:
        """Determine Brew targets for building this component"""
        targets = self.config.get("targets")
        if not targets:
            # If not specified in meta config, load from group config
            profile_name = self.runtime.group_config.get(f"default_{self.meta_type}_build_profile")
            if profile_name:
                targets = self.runtime.group_config.build_profiles.primitive()[self.meta_type][profile_name].get(
                    "targets"
                )
        if not targets:
            # If group config doesn't define the targets either, the target name will be derived from the distgit branch name
            targets = [self._default_brew_target()]
        return targets

    @staticmethod
    def _validate_el_target(value, source: str) -> int:
        """Validate and convert an ``el_target`` config value to a positive int.

        Accepted inputs:
        - Plain ints: 8, 9, 10
        - String representations **without** leading zeros: "8", "9", "10"

        Rejected inputs:
        - Strings with leading zeros ("09", "08") — ambiguous
        - Non-numeric strings ("nine", "rhel-9")
        - Zero or negative numbers

        :param value: The raw config value to validate.
        :param source: Human-readable label for error messages (e.g. "image config").
        :raises ValueError: If the value is not a valid RHEL major version.
        :return: Validated RHEL major version as a positive int.
        """
        if isinstance(value, int):
            if value <= 0:
                raise ValueError(f'el_target in {source} must be a positive integer, got {value}')
            return value

        s = str(value)
        # Reject leading zeros (ambiguous: "09" could be octal or typo)
        if len(s) > 1 and s[0] == '0':
            raise ValueError(f'el_target in {source} must not have leading zeros, got {s!r}')
        # Reject non-numeric strings
        if not s.isdigit():
            raise ValueError(f'el_target in {source} must be a positive integer, got {s!r}')
        result = int(s)
        if result <= 0:
            raise ValueError(f'el_target in {source} must be a positive integer, got {value}')
        return result

    def branch_el_target(self) -> int:
        """
        Determines what RHEL version this component targets and returns it as an int.

        Uses a 3-level lookup chain:
        1. Image/RPM config: ``el_target`` field in the component's own config
        2. Group config: ``el_target`` field in group.yml (shared default for all components)
        3. Branch fallback: parses the RHEL version from the distgit branch string
           (e.g. ``rhaos-4.21-rhel-9`` → 9)

        The explicit ``el_target`` field is intended for layered products where
        the distgit branch is legacy and only kept to carry the RHEL version.

        :return: RHEL major version as an int (e.g. 8, 9)
        """
        # 1. Check image/RPM-level config
        if isinstance(self.config, Model) and 'el_target' in self.config:
            return self._validate_el_target(self.config['el_target'], 'image config')

        # 2. Check group-level config
        group_cfg = self.runtime.group_config
        if isinstance(group_cfg, Model) and 'el_target' in group_cfg:
            return self._validate_el_target(group_cfg['el_target'], 'group config')

        # 3. Fallback: parse from the distgit branch string
        target_match = re.match(r'.*-rhel-(\d+)(?:-|$)', str(self.branch()))
        if target_match:
            return int(target_match.group(1))
        else:
            raise IOError(
                f'Unable to determine RHEL version from branch: {self.branch()}. '
                f'Set el_target explicitly in the image config or group.yml.'
            )

    def determine_rhel_targets(self) -> list[int]:
        """
        For each build target for the component, return the rhel version it is for. For example,
        if an RPM builds for both rhel-7 and rhel-8 targets, return [7,8]
        """
        el_targets: list[int] = []
        for target in self.determine_targets():
            el_ver = isolate_el_version_in_brew_tag(target)
            if not el_ver:
                raise IOError(f'Unable to determine RHEL version from build target {target} in {self.distgit_key}')
            el_targets.append(el_ver)
        return el_targets

    @staticmethod
    def extract_component_info(meta_type: str, meta_name: str, config_model: Model) -> tuple[str, str]:
        """
        Determine the component information for either RPM or Image metadata
        configs.
        :param meta_type: 'rpm' or 'image'
        :param meta_name: The name of the component's distgit
        :param config_model: The configuration for the metadata.
        :return: Return (namespace, component_name)
        """

        # Choose default namespace for config data
        if meta_type == "image":
            namespace = "containers"
        else:
            namespace = "rpms"

        # Allow config data to override namespace
        if config_model.distgit.namespace is not Missing:
            namespace = config_model.distgit.namespace

        if namespace == "rpms":
            # For RPMS, component names must match package name and be in metadata config
            return namespace, config_model.name

        # For RPMs, by default, the component is the name of the distgit,
        # but this can be overridden in the config yaml.
        component_name = meta_name

        # For apbs, component name seems to have -apb appended.
        # ex. http://dist-git.host.prod.eng.bos.redhat.com/cgit/apbs/openshift-enterprise-mediawiki/tree/Dockerfile?h=rhaos-3.7-rhel-7
        if namespace == "apbs":
            component_name = "%s-apb" % component_name

        # In Konflux, we do not set `-container` suffix
        if namespace == "containers":
            component_name = "%s-container" % component_name

        if config_model.distgit.component is not Missing:
            component_name = config_model.distgit.component

        return namespace, component_name

    def get_component_name(self) -> str:
        """
        :return: Returns the component name of the metadata. This is the name in the nvr
        that brew assigns to component build. Component name is synonymous with package name.
        For RPMs, spec files declare the package name. For images, it is usually based on
        the distgit repo name + '-container'.
        """
        return self._component_name

    def get_latest_brew_build(
        self,
        default: Any = -1,
        assembly: str | None = None,
        extra_pattern: str = '*',
        build_state: BuildStates = BuildStates.COMPLETE,
        component_name: str | None = None,
        el_target: str | int | None = None,
        honor_is: bool = True,
        complete_before_event: int | None = None,
        **kwargs,
    ):
        """
        :param default: A value to return if no latest is found (if not specified, an exception will be thrown)
        :param assembly: A non-default assembly name to search relative to. If not specified, runtime.assembly
                         will be used. If runtime.assembly is also None, the search will return true latest.
                         If the assembly parameter is set to '', this search will also return true latest.
        :param extra_pattern: An extra glob pattern that must be matched in the middle of the
                         build's release field. Pattern must match release timestamp and components
                         like p? and git commit (up to, but not including ".assembly.<name>" release
                         component). e.g. "*.g<commit>.*   or '*.p1.*'
        :param build_state: 0=BUILDING, 1=COMPLETE, 2=DELETED, 3=FAILED, 4=CANCELED
        :param component_name: If not specified, looks up builds for self component.
        :param el_target: In the case of an RPM, which can build for multiple targets, you can specify
                            '7' for el7, '8' for el8, etc. You can also pass in a brew target that
                            contains '....-rhel-?..' and the number will be extracted. If you want the true
                            latest, leave as None.
                            For an image, leaving as none will default to the RHEL version in the branch
                            associated with the metadata.
        :param honor_is: If True, and an assembly component specifies 'is', that nvr will be returned.
        :param complete_before_event: If a value is specified >= 0, the search will be constrained to builds which completed before
                                      the specified brew_event. If a value is specified < 0, the search will be conducted with no constraint on
                                      brew event. If no value is specified, the search will be relative to the current assembly's basis event.
        :return: Returns the most recent build object from koji for the specified component & assembly.
                 Example https://gist.github.com/jupierce/57e99b80572336e8652df3c6be7bf664
        """
        if self.runtime.assembly_type is AssemblyTypes.OVERLAY and assembly in (None, self.runtime.assembly):
            if build_state != BuildStates.COMPLETE:
                raise ValueError('Overlay Brew inspection only supports complete builds')
            if isinstance(el_target, str):
                if el_target.isdigit():
                    el_target = int(el_target)
                elif re.fullmatch(r'el[0-9]+', el_target):
                    el_target = int(el_target[2:])
                else:
                    el_target = isolate_el_version_in_brew_tag(el_target)
                    if not el_target:
                        raise ValueError('Unable to determine rhel version from the specified Brew target')
            record = self.get_latest_build_sync(default=None, el_target=el_target, honor_is=honor_is)
            if record is None:
                if default == -1:
                    raise IOError(f'No builds detected for {self.distgit_key} in overlay {self.runtime.assembly}')
                return default
            with self.runtime.pooled_koji_client_session(caching=True) as koji_api:
                build = koji_api.getBuild(record.nvr)
            if not build:
                raise ValueError(f'Overlay build {record.nvr} is unavailable in Brew')
            return build
        if not component_name:
            component_name = self.get_component_name()
        builds = []

        with self.runtime.pooled_koji_client_session(caching=True) as koji_api:
            package_info = koji_api.getPackage(
                component_name
            )  # e.g. {'id': 66873, 'name': 'atomic-openshift-descheduler-container'}
            if not package_info:
                raise IOError(f'No brew package is defined for {component_name}')
            package_id = package_info[
                'id'
            ]  # we could just constrain package name using pattern glob, but providing package ID # should be a much more efficient DB query.
            # listBuilds returns all builds for the package; We need to limit the query to the builds
            # relevant for our major/minor.

            el_ver = None
            if el_target:
                if isinstance(el_target, int):
                    el_ver = el_target
                elif isinstance(el_target, str) and el_target.isdigit():
                    el_ver = int(el_target)
                else:
                    el_ver = isolate_el_version_in_brew_tag(el_target)
                if not el_ver:
                    raise ValueError(f'Unable to determine rhel version from specified el_target: {el_target}')
            elif self.meta_type == 'image':
                el_ver = self.branch_el_target()

            if self.meta_type == 'image':
                ver_prefix = 'v'  # openshift-enterprise-console-container-v4.7.0-202106032231.p0.git.d9f4379
            else:
                # RPMs do not have a 'v' in front of their version; images do.
                ver_prefix = ''  # openshift-clients-4.7.0-202106032231.p0.git.e29b355.el8

            pattern_prefix = f'{component_name}-{ver_prefix}{self.branch_major_minor()}.'

            if assembly is None:
                assembly = self.runtime.assembly

            list_builds_kwargs = {}  # extra kwargs that will be passed to koji_api.listBuilds invocations
            if complete_before_event is not None:
                if complete_before_event < 0:
                    # By setting the parameter to None, it tells the koji wrapper to not bound the brew event.
                    list_builds_kwargs['completeBefore'] = None
                else:
                    # listBuilds accepts timestamps, not brew events, so convert brew event into seconds since the epoch
                    complete_before_ts = koji_api.getEvent(complete_before_event)['ts']
                    list_builds_kwargs['completeBefore'] = complete_before_ts

            def default_return():
                msg = (
                    f"No builds detected for using prefix: '{pattern_prefix}', extra_pattern: '{extra_pattern}', "
                    f"assembly: '{assembly}', build_state: '{build_state.name}', el_ver: '{el_ver}'"
                )
                if default != -1:
                    self.logger.info(msg)
                    return default
                raise IOError(msg)

            def latest_build_list(assembly_suffix):
                # we always add el_suffix to a nvr when we trigger a build
                # if el_ver is None, we will try and match any el version
                el_suffix = f'.el{el_ver if el_ver else "*"}'

                # we will not tolerate new naming components in pattern by default
                # so this pattern will need update as new nvr naming components are added
                pattern = f"{pattern_prefix}{extra_pattern}{assembly_suffix}{el_suffix}"

                builds = koji_api.listBuilds(
                    packageID=package_id,
                    state=None if build_state is None else build_state.value,
                    pattern=pattern,
                    queryOpts={'limit': 1, 'order': '-creation_event_id'},
                    **list_builds_kwargs,
                )

                # Ensure the suffix ends the string OR at least terminated by a '.' .
                # This latter check ensures that 'assembly.how' doesn't match a build from
                # "assembly.howdy'.
                refined = [b for b in builds if b['nvr'].endswith(assembly_suffix) or f'{assembly_suffix}.' in b['nvr']]

                if refined and build_state == BuildStates.COMPLETE:
                    # A final sanity check to see if the build is tagged with something we
                    # respect. There is a chance that a human may untag a build. There
                    # is no standard practice at present in which they should (they should just trigger
                    # a rebuild). If we find the latest build is not tagged appropriately, blow up
                    # and let a human figure out what happened.
                    check_nvr = refined[0]['nvr']
                    tags = set()
                    for i in range(2):
                        tags = {tag['name'] for tag in koji_api.listTags(build=check_nvr)}
                        if tags:
                            refined[0]['_tags'] = tags  # save tag names to dict for future use
                            break
                        # Observed that a complete build needs some time before it gets tagged. Give it some
                        # time if not immediately available.
                        time.sleep(60)

                    # RPMS have multiple targets, so our self.branch() isn't perfect.
                    # We should permit rhel-8/rhel-7/etc.
                    tag_prefix = self.branch().rsplit('-', 1)[0] + '-'  # String off the rhel version.
                    accepted_tags = [name for name in tags if name.startswith(tag_prefix)]
                    if not accepted_tags:
                        self.logger.warning(
                            f'Expected to find at least one tag starting with {self.branch()} on latest build {check_nvr} but found [{tags}]; tagging failed after build or something has changed tags in an unexpected way'
                        )

                return refined

            if honor_is and self.config['is']:
                if build_state != BuildStates.COMPLETE:
                    # If this component is defined by 'is', history failures, etc, do not matter.
                    return default_return()

                # under 'is' for RPMs, we expect 'el7' and/or 'el8', etc. For images, just 'nvr'.
                isd = self.config['is']
                if self.meta_type == 'rpm':
                    if el_ver is None:
                        raise ValueError(
                            f'Expected el_target to be set when querying a pinned RPM component {self.distgit_key}'
                        )
                    is_nvr = isd[f'el{el_ver}']
                    if not is_nvr:
                        msg = f"No pinned builds found in assembly {assembly} under 'is' for {self.distgit_key}: el_ver: '{el_ver}'"
                        if default != -1:
                            self.logger.info(msg)
                            return default
                        raise IOError(msg)
                else:
                    # The image metadata (or, more likely, the current assembly) has the image
                    # pinned. Return only the pinned NVR. When a child image is being rebased,
                    # it uses get_latest_build to find the parent NVR to use (if it is not
                    # included in the "-i" doozer argument). We need it to find the pinned NVR
                    # to place in its Dockerfile.
                    # Pinning also informs gen-payload when attempting to assemble a release.
                    is_nvr = isd.nvr
                    if not is_nvr:
                        raise ValueError(f'Did not find nvr field in pinned Image component {self.distgit_key}')

                # strict means raise an exception if not found.
                found_build = koji_api.getBuild(is_nvr, strict=True)
                # Different brew apis return different keys here; normalize to make the rest of doozer not need to change.
                found_build['id'] = found_build['build_id']
                return found_build

            if not assembly:
                # if assembly is '' (by parameter) or still None after runtime.assembly,
                # we are returning true latest.
                builds = latest_build_list('')
            else:
                basis_event = assembly_basis_event(
                    self.runtime.get_releases_config(), assembly=assembly, build_system='brew'
                )
                if basis_event:
                    # If an assembly has a basis event, its latest images can only be sourced from
                    # "is:" or the stream assembly. We've already checked for "is" above.
                    assembly = 'stream'

                # Assemblies without a basis will return assembly qualified builds for their
                # latest images. This includes "stream" and "test", but could also include
                # an assembly that is customer specific  with its own branch.
                builds = latest_build_list(f'.assembly.{assembly}')
                if not builds:
                    if assembly != 'stream':
                        builds = latest_build_list('.assembly.stream')
                    if not builds:
                        # Fall back to true latest
                        builds = latest_build_list('')
                        if builds and '.assembly.' in builds[0]['release']:
                            # True latest belongs to another assembly. In this case, just return
                            # that they are no builds for this assembly.
                            builds = []

            if not builds:
                return default_return()

            found_build = builds[0]
            # Different brew apis return different keys here; normalize to make the rest of doozer not need to change.
            found_build['id'] = found_build['build_id']
            return found_build

    async def get_pinned_konflux_build(self, el_target: int):
        """
        Return the assembly pinned NVR.
        Under 'is' for RPMs, we expect 'el7' and/or 'el8', etc. For images, just 'nvr'.
        """

        is_config = self.config['is']

        if self.meta_type == 'rpm':
            if el_target is None:
                raise ValueError(
                    f'Expected el_target to be set when querying a pinned RPM component {self.distgit_key}'
                )
            is_nvr = is_config[f'el{el_target}']
            if not is_nvr:
                self.logger.warning('No pinned NVR found for RPM %s and target %s', self.config.name, el_target)
                return None

        else:
            # The image metadata (or, more likely, the current assembly) has the image
            # pinned. Return only the pinned NVR. When a child image is being rebased,
            # it uses get_latest_build to find the parent NVR to use (if it is not
            # included in the "-i" doozer argument). We need it to find the pinned NVR
            # to place in its Dockerfile.
            # Pinning also informs gen-payload when attempting to assemble a release.
            is_nvr = is_config.nvr
            if not is_nvr:
                raise ValueError(f'Did not find nvr field in pinned Image component {self.distgit_key}')

        # strict means raise an exception if not found.
        return await self.runtime.konflux_db.get_build_record_by_nvr(is_nvr, strict=True, exclude_large_columns=False)

    async def get_latest_konflux_build(
        self,
        default=None,
        assembly: str | None = None,
        outcome: KonfluxBuildOutcome = KonfluxBuildOutcome.SUCCESS,
        el_target: int | str | None = None,
        honor_is: bool = True,
        completed_before: datetime.datetime | None = None,
        extra_patterns: dict | None = None,
        exclude_large_columns: bool = False,
        **kwargs,
    ) -> KonfluxBuildRecord | None:
        """
        :param default: the value to be returned when no build is found
        :param assembly: A non-default assembly name to search relative to. If not specified, runtime.assembly
                         will be used. If runtime.assembly is also None, the search will return true latest.
                         If the assembly parameter is set to '', this search will also return true latest.
        :param outcome: one in KonfluxBuildOutcome[FAILURE, SUCCESS, PENDING]
        :param el_target: specify 'el7', 'el8', etc.
                          For an RPM, leave as None if you want the true latest.
                          For an image, leaving as none will default to the RHEL version in the branch
                          associated with the metadata.
        :param honor_is: If True, and an assembly component specifies 'is', that nvr will be returned.
        :param completed_before: cut off timestamp for builds completion time
        :param extra_patterns: e.g. {'release': 'b45ea65'} will result in adding "AND release LIKE '%b45ea65%'" to the query
        :param exclude_large_columns: If True, exclude installed_rpms and installed_packages columns from
                                      BigQuery queries to reduce query cost and latency.
                                      Default is False (include all columns).
        """
        assert self.runtime.konflux_db is not None, 'Konflux DB must be initialized with GCP credentials'
        self.runtime.konflux_db.bind(KonfluxBuildRecord)

        if extra_patterns is None:
            extra_patterns = {}

        if self.runtime.assembly_type is AssemblyTypes.OVERLAY and assembly in (None, self.runtime.assembly):
            return await self.runtime.overlay_plan.get_build(
                self,
                default=default,
                honor_is=honor_is,
                el_target=el_target,
                outcome=outcome,
                completed_before=completed_before,
                extra_patterns=extra_patterns,
                exclude_large_columns=exclude_large_columns,
                **kwargs,
            )

        # Is the component pinned in config?
        if honor_is and self.config['is']:
            if outcome != KonfluxBuildOutcome.SUCCESS:
                # If this component is defined by 'is', history failures, etc, do not matter.
                return None
            return await self.get_pinned_konflux_build(el_target=el_target)

        # Determine the correct group and el_target for querying builds
        # For OKD variant scans, use okd-* group for ALL images
        # For OCP scans, only use okd-* group for okd-only images (mode: disabled, okd.mode: enabled)
        query_group = self.runtime.group
        is_okd = False

        # Check if we're running in OKD variant mode (set by scan-sources --variant okd)
        runtime_variant = getattr(self.runtime, 'variant', None)

        if runtime_variant == BuildVariant.OKD:
            # For OKD variant, query with okd-* group for all images
            query_group = self.runtime.group.replace('openshift-', 'okd-')
            # All images use scos prefix for OKD variant
            is_okd = True
            self.logger.debug(f"Using OKD group '{query_group}' for OKD variant scan of {self.distgit_key}")
        elif self.mode == 'disabled':
            if self.config.okd is not Missing and self.config.okd.mode == 'enabled':
                # This is an okd-only image, use okd group (e.g., okd-4.23 instead of openshift-4.23)
                is_okd = True
                query_group = self.runtime.group.replace('openshift-', 'okd-')
                self.logger.debug(f"Using OKD group '{query_group}' for okd-only image {self.distgit_key}")

        # If it's not pinned, fetch the build from the Konflux DB
        base_search_params = {
            'name': self.distgit_key if self.meta_type == 'image' else self.config.name,
            'group': query_group,
            'outcome': outcome,
            'completed_before': completed_before,
            'engine': self.runtime.build_system,
            'extra_patterns': extra_patterns,
            **kwargs,
        }
        if el_target and isinstance(el_target, int):
            if self.meta_type == 'image' and is_okd:
                el_target = f'scos{el_target}'
            else:
                el_target = f'el{el_target}'

        if self.meta_type == 'rpm':
            # For RPMs, if rhel target is not set fetch true latest
            if el_target:
                base_search_params['el_target'] = el_target
        else:
            # For images, if rhel target is not set default to the rhel version in this group
            if el_target:
                base_search_params['el_target'] = el_target
            else:
                # OKD builds use 'scos' prefix instead of 'el' (e.g., scos9 vs el9)
                el_prefix = 'scos' if is_okd else 'el'
                base_search_params['el_target'] = f'{el_prefix}{self.branch_el_target()}'

        assembly = assembly if assembly else self.runtime.assembly
        if not assembly:
            # if assembly is '' (by parameter) or still None after runtime.assembly, get true latest
            build_record = await self.runtime.konflux_db.get_latest_build(
                **base_search_params, exclude_large_columns=exclude_large_columns
            )

        else:
            basis_event = assembly_basis_event(
                self.runtime.get_releases_config(), assembly=assembly, build_system='konflux'
            )
            if basis_event:
                # If an assembly has a basis event, its latest images can only be sourced from
                # "is:" or the stream assembly. We've already checked for "is" above.
                assembly = 'stream'

            # Search by matching the assembly as well
            build_record = await self.runtime.konflux_db.get_latest_build(
                **base_search_params,
                assembly=assembly,
                exclude_large_columns=exclude_large_columns,
            )

            # If not builds were found and assembly != stream, look for 'stream' builds
            if build_record is None and assembly != 'stream':
                build_record = await self.runtime.konflux_db.get_latest_build(
                    **base_search_params,
                    assembly='stream',
                    exclude_large_columns=exclude_large_columns,
                )

        if not build_record:
            self.logger.warning(
                f"No build found for {self.distgit_key} in group {query_group} and assembly {assembly} with parameters: "
                f"outcome={outcome}, el_target={el_target}, extra_patterns={extra_patterns}"
            )
            return default
        return build_record

    async def get_latest_brew_build_async(self, **kwargs):
        return await asyncio.to_thread(self.get_latest_brew_build, **kwargs)

    async def get_latest_build(self, **kwargs):
        """
        Find the latest build for the component depending on which build system we're interested in.
        The switch is controller by the doozer --build-system option
        """
        if self.runtime.build_system == 'brew':
            return await self.get_latest_brew_build_async(**kwargs)

        elif self.runtime.build_system == 'konflux':
            basis_event = self.runtime.assembly_basis_event
            if basis_event:
                kwargs['completed_before'] = basis_event
            return await self.get_latest_konflux_build(**kwargs)

        else:
            raise ValueError(f'Invalid value for --build-system: {self.runtime.build_system}')

    def get_latest_build_sync(self, **kwargs):
        if self.runtime.build_system == 'brew':
            return self.get_latest_brew_build(**kwargs)

        elif self.runtime.build_system == 'konflux':
            basis_event = self.runtime.assembly_basis_event
            if basis_event:
                kwargs['completed_before'] = basis_event

            try:
                asyncio.get_running_loop()
            except RuntimeError:
                return asyncio.run(self.get_latest_konflux_build(**kwargs))
            else:

                def run_async():
                    return asyncio.run(self.get_latest_konflux_build(**kwargs))

                with concurrent.futures.ThreadPoolExecutor() as executor:
                    future = executor.submit(run_async)
                    return future.result()

        else:
            raise ValueError(f'Invalid value for --build-system: {self.runtime.build_system}')

    def get_konflux_network_mode(self) -> str:
        runtime_override = getattr(self.runtime, "network_mode_override", None)
        if runtime_override:
            return runtime_override

        group_config_network_mode = self.runtime.group_config.konflux.get("network_mode")
        image_config_network_mode = self.config.konflux.get("network_mode")

        network_mode = image_config_network_mode or group_config_network_mode or "open"

        valid_network_modes = ["hermetic", "internal-only", "open"]
        if network_mode not in valid_network_modes:
            raise ValueError(f"Invalid network mode; {network_mode}. Valid modes: {valid_network_modes}")
        return network_mode

    @property
    def bridge_bug_mirroring_enabled(self) -> bool:
        """Return whether bridge bug mirroring applies to this image."""
        if not self.runtime.group_config.bridge_release.bug_mirroring.enabled:
            return False

        comp_enabled = self.config.bridge_release.bug_mirroring.enabled
        if comp_enabled is not Missing:
            return bool(comp_enabled)

        return True
