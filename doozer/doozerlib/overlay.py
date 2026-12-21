"""Resolve overlay membership and build selections once per Doozer invocation."""

import asyncio
import copy
import json
import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass

from artcommonlib import constants, exectools
from artcommonlib.assembly import assembly_basis_event, assembly_metadata_config, assembly_type
from artcommonlib.build_visibility import BuildVisibility, bundle_matches_stream_visibility, get_konflux_nvr_visibility
from artcommonlib.github_auth import get_github_git_auth_env
from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxBuildRecord
from artcommonlib.model import Model
from artcommonlib.overlay_assemblies import overlay_chain
from artcommonlib.rpm_utils import parse_nvr
from artcommonlib.util import convert_remote_git_to_https

from doozerlib.rpm_delivery import delivery_brew_tags

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class OverlaySource:
    assembly: str
    url: str
    branch: str
    commit: str


class OverlayPlan:
    def __init__(self, runtime):
        self.runtime = runtime
        self.releases = runtime.releases_config.primitive()
        self.chain = overlay_chain(self.releases, runtime.assembly)
        self.basis = self.releases['releases'][self.chain[-1]]['assembly']['basis']['assembly']
        # Basis pins remain fallback selections; only overlay members override overlay branches.
        self.pin_releases = Model({'releases': {name: self.releases['releases'][name] for name in self.chain}})
        self.sources = {}
        self.branches = {}
        self.pin_rebuilds = set()
        self.parent_rebuilds = set()
        self.prepared_images = set()
        self.changed_image_pins = {}
        self.prepare_lock = asyncio.Lock()
        self.selected = {}
        self.rpm_pins = {}
        self.missing_rpm_builds = set()
        self.prepared = False
        self.build_cache = {}
        self.basis_cache = {}
        self.revert_tags = None
        self.image_nvrs = {}
        self.effective_pins = {}
        self.delivery_tags = delivery_brew_tags(runtime.group_config)
        self.parent_metas = {}
        self._reuse_stream_plashets = None

    async def can_reuse_stream_plashets(self):
        """Reuse the public stream repositories only when no overlay RPM inputs exist."""
        if self._reuse_stream_plashets is not None:
            return self._reuse_stream_plashets
        if self.basis != 'stream':
            return False

        def rpm_dependencies(value):
            if isinstance(value, dict):
                return any(
                    (key.rstrip('!?-') == 'rpms' and bool(entry)) or rpm_dependencies(entry)
                    for key, entry in value.items()
                )
            if isinstance(value, list):
                return any(rpm_dependencies(entry) for entry in value)
            return False

        for assembly in self.chain:
            definition = self.releases['releases'][assembly]['assembly']
            if rpm_dependencies(definition) or any(
                key.rstrip('!?-') in {'repos', 'all_repos', 'plashet'} for key in definition.get('group', {})
            ):
                return False

        # Successful RPM builds from overlay branches are implicit pins. A failed
        # lookup must not silently select the public repositories.
        database = self.runtime.konflux_db
        database.bind(KonfluxBuildRecord)
        for assembly in self.chain:
            async for _ in database.search_builds_by_fields(
                where={
                    'group': self.runtime.group,
                    'assembly': assembly,
                    'engine': 'brew',
                    'artifact_type': 'rpm',
                    'outcome': KonfluxBuildOutcome.SUCCESS,
                },
                limit=1,
                exclude_columns=['installed_rpms', 'installed_packages'],
            ):
                self._reuse_stream_plashets = False
                return False
        self._reuse_stream_plashets = True
        return True

    def use_public_stream_repos(self):
        """Keep repository names, but resolve plashet content from public stream siblings."""
        if getattr(self.runtime, 'repos', None) is None:
            return  # Configuration-only planning does not load repositories.
        from doozerlib.repos import Repo, Repos

        variables = self.runtime.get_replace_vars(self.runtime.group_config)
        variables['runtime_assembly'] = 'stream'
        public = copy.copy(self.runtime)
        public.assembly = 'stream'
        public.group_config = Model(
            self.runtime._build_data_loader.load_group_config('stream', self.releases, additional_vars=variables)
        )
        public_repos = {repo.name: repo for repo in public._get_repos_config().root}
        configured = self.runtime._get_repos_config()
        repos = Repos(
            configured,
            self.runtime.arches,
            self.runtime.gpgcheck,
            plashet_config=self.runtime.get_plashet_config(),
            template_vars=self.runtime.get_replace_vars(self.runtime.group_config),
        )
        required = set(self.runtime.group_config.get('rhcos', {}).get('enabled_repos', []))
        for image in self.runtime.image_metas():
            required.update(image.config.get('enabled_repos', []))
            required.update(image.config.get('non_shipping_repos', []))
        for repo in configured.root:
            if repo.disabled or repo.name not in required or not repos[repo.name].enabled:
                continue
            if repo.type != 'plashet' and '/plashets/' not in str((repo.conf or {}).get('baseurl', {})):
                continue
            sibling = (repo.plashet.embargoed_sibling if repo.plashet else None) or repo.name.removesuffix('-embargoed')
            selected = public_repos.get(sibling)
            if (
                selected is None
                or selected.disabled
                or (selected.plashet and selected.plashet.include_embargoed)
                or '-embargoed' in str((selected.conf or {}).get('baseurl', {}))
            ):
                raise ValueError(f'{repo.name}: no public stream plashet sibling is configured')
            selected = selected.model_copy(deep=True)
            if selected.plashet:
                selected.plashet.slug = selected.plashet.slug or selected.name
            selected.name = repo.name
            # These are download aliases, not compose definitions: two names may
            # intentionally read the same public slug without sharing compose output.
            repos._repos[repo.name] = Repo.from_repo_config(
                selected,
                self.runtime.arches,
                self.runtime.gpgcheck,
                plashet_config=public.get_plashet_config(),
                template_vars=variables,
            )
        self.runtime.repos = repos

    def git_config(self, meta):
        source = meta.config.content.source
        if source.git:
            return source.git.primitive()
        if source.alias:
            return self.runtime.group_config.sources[source.alias].primitive()
        return None

    def source(self, meta):
        key = (meta.meta_type, meta.distgit_key)
        if key in self.sources:
            return self.sources[key]
        from doozerlib.source_resolver import SourceResolver

        git = self.git_config(meta)
        if not git:
            self.sources[key] = None
            return None
        if 'url_pull' in git:
            raise ValueError(f'{meta.distgit_key}: overlays do not support configured url_pull')
        url = convert_remote_git_to_https(git['url'])
        if '/openshift-priv/' not in url:
            LOGGER.info(
                '%s: WARNING: skipping overlay branch discovery for %s; embargo support is not enabled '
                'until the repository is forked to openshift-priv and the configured source URL points to that fork.',
                meta.distgit_key,
                url,
            )
            self.sources[key] = None
            return None
        public_url, public_branch, mapped = SourceResolver.get_public_upstream(
            url, self.runtime.group_config.public_upstreams
        )
        branch = public_branch or git.get('branch', {}).get('target')
        if not branch:
            raise ValueError(f'{meta.distgit_key}: an overlay source requires a configured target branch')
        result = None
        if '/openshift-priv/' in url:
            for assembly in self.chain:
                definition = self.releases['releases'][assembly]['assembly']
                suffix = definition.get('overlay', {}).get('branch_suffix', '--' + assembly)
                target = branch + suffix
                lookup = (url, target)
                if lookup not in self.branches:
                    rc, output, error = exectools.cmd_gather(
                        ['git', 'ls-remote', '--exit-code', '--heads', url, 'refs/heads/' + target],
                        set_env={**constants.GIT_NO_PROMPTS, **get_github_git_auth_env(url=url)},
                    )
                    if rc == 2:
                        self.branches[lookup] = None
                    elif rc:
                        raise IOError(f'Unable to look up overlay branch for {meta.distgit_key}: {error}')
                    else:
                        lines = [line.split() for line in output.splitlines() if line.strip()]
                        if len(lines) != 1 or lines[0][1] != 'refs/heads/' + target:
                            raise IOError(f'Ambiguous overlay branch for {meta.distgit_key}')
                        self.branches[lookup] = lines[0][0]
                if self.branches[lookup]:
                    result = OverlaySource(assembly, url, target, self.branches[lookup])
                    break
        self.sources[key] = result
        return result

    def parent_metadata(self, name):
        """Resolve parents without cloning sources or expanding the build selection."""
        if name not in self.parent_metas:
            reader = copy.copy(self.runtime)
            reader.clone_source = False
            reader.prevent_cloning = True
            self.parent_metas[name] = reader.late_resolve_image(name, add=False)
        return self.parent_metas[name]

    def member_parents(self, meta):
        parent = meta.config.get('from', {})
        return [
            self.parent_metadata(entry['member'])
            for entry in [parent, *parent.get('builder', [])]
            if entry.get('member')
        ]

    def owner(self, meta, visiting=None):
        """Source siblings participate together; member-parent consumers rebuild transitively."""
        visiting = set() if visiting is None else set(visiting)
        if meta.distgit_key in visiting:
            raise ValueError(f'Overlay dependency cycle at {meta.distgit_key}')
        visiting = visiting | {meta.distgit_key}
        if meta.meta_type == 'image' and self.explicit_pin(meta):
            return None
        source = self.source(meta)
        owners = [source.assembly] if source else []
        if meta.distgit_key in self.pin_rebuilds or meta.distgit_key in self.parent_rebuilds:
            owners.append(self.runtime.assembly)
        for parent in self.member_parents(meta):
            owner = self.owner(parent, visiting)
            if owner:
                owners.append(owner)
        for candidate in self.runtime.image_metas():
            if meta.distgit_key in candidate.config.get('dependents', []):
                owner = self.owner(candidate, visiting)
                if owner:
                    owners.append(owner)
        return min(owners, key=self.chain.index) if owners else None

    def explicit_pin(self, meta, el_target=None):
        config = assembly_metadata_config(
            self.pin_releases, self.runtime.assembly, meta.meta_type, meta.distgit_key, Model({})
        )
        pin = config.get('is')
        if not pin:
            return None
        if meta.meta_type == 'image':
            return pin.get('nvr') if isinstance(pin, dict) else pin
        target = str(el_target or meta.determine_rhel_targets()[0])
        return pin.get(target if target.startswith('el') else 'el' + target)

    async def image_pin_changes_basis(self, meta):
        name = meta.distgit_key
        if name not in self.changed_image_pins and (pin := self.explicit_pin(meta)):
            base = await self.selected_basis_build(meta)
            self.changed_image_pins[name] = pin if not base or base.nvr != pin else None
        return self.changed_image_pins.get(name)

    def bundle_is_eligible(self, bundle):
        if bundle.assembly in self.chain:
            return get_konflux_nvr_visibility(bundle.nvr) is BuildVisibility.PRIVATE
        if bundle.assembly not in {self.basis, 'stream'}:
            return False
        return bundle.assembly != 'stream' or bundle_matches_stream_visibility(
            bundle.nvr, bundle.operator_nvr, bundle.operand_nvrs, BuildVisibility.PUBLIC
        )

    def basis_metadata(self, meta):
        result = copy.copy(meta)
        result.runtime = copy.copy(self.runtime)
        result.runtime.assembly = self.basis
        result.runtime.assembly_type = assembly_type(self.runtime.releases_config, self.basis)
        result.runtime.assembly_basis_event = assembly_basis_event(
            self.runtime.releases_config, self.basis, build_system='konflux'
        )
        result.config = assembly_metadata_config(
            self.runtime.releases_config, self.basis, meta.meta_type, meta.distgit_key, meta.raw_config
        )
        return result

    async def basis_build(self, meta, **kwargs):
        basis_meta = self.basis_metadata(meta)
        if meta.meta_type == 'rpm':
            kwargs.setdefault('engine', 'brew')
        if self.basis == 'stream':
            kwargs['embargoed'] = False
        elif basis_meta.runtime.assembly_basis_event:
            cutoff = kwargs.get('completed_before')
            event = basis_meta.runtime.assembly_basis_event
            kwargs['completed_before'] = min(cutoff, event) if cutoff is not None else event
        record = await basis_meta.get_latest_konflux_build(assembly=self.basis, **kwargs)
        if record and self.basis == 'stream' and meta.meta_type == 'image' and meta.is_payload:
            record = await self.apply_stream_revert(meta, record)
        return record

    def basis_key(self, meta, target=None):
        if target is None:
            target = meta.branch_el_target() if meta.meta_type == 'image' else meta.determine_rhel_targets()[0]
        target = str(target).removeprefix('el')
        return (meta.meta_type, meta.distgit_key, target)

    async def selected_basis_build(self, meta, target=None):
        key = self.basis_key(meta, target)
        target = int(key[-1]) if key[-1].isdigit() else key[-1]
        if key not in self.basis_cache:
            record = await self.basis_build(meta, el_target=target)
            if record is not None:
                self.basis_cache[key] = record
            return record
        return self.basis_cache[key]

    def source_commit(self, meta):
        source = self.source(meta)
        if source:
            return source.commit

        def resolve():
            return asyncio.run(self.selected_basis_build(meta))

        record = self.basis_cache.get(self.basis_key(meta))
        if record is None:
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                record = resolve()
            else:
                with ThreadPoolExecutor(max_workers=1) as executor:
                    record = executor.submit(resolve).result()
        if not record or not record.commitish:
            raise ValueError(f'{meta.distgit_key}: basis source provenance is unavailable')
        return record.commitish

    async def apply_stream_revert(self, meta, record):
        from doozerlib.cli.release_gen_payload import (
            default_imagestream_base_name_generic,
            payload_imagestream_namespace_and_name,
        )

        if self.revert_tags is None:
            revert_tags = {}
            base = default_imagestream_base_name_generic(self.runtime.get_minor_version(), 'konflux')
            for arch in self.runtime.group_config.konflux.arches:
                namespace, stream = payload_imagestream_namespace_and_name('ocp', base, arch, False)
                command = ['oc', '-n', namespace, 'get', 'is', stream, '-o', 'json']
                try:
                    rc, raw, error = await exectools.cmd_gather_async(command)
                    if rc:
                        raise IOError(error)
                    tags = json.loads(raw).get('spec', {}).get('tags', [])
                    for tag in tags:
                        if (tag.get('annotations') or {}).get('reverted-from'):
                            revert_tags.setdefault(tag['name'], []).append(tag)
                except Exception as error:
                    raise IOError(f'Unable to read public TRT reverts for {arch}: {command}: {error}') from error
            self.revert_tags = revert_tags
        selected = record
        for tag in self.revert_tags.get(meta.get_payload_tag_info(), []):
            reverted_from = tag['annotations']['reverted-from']
            if await self.image_nvr(reverted_from) == record.nvr:
                reverted_to = await self.image_nvr(tag['from']['name'])
                candidate = await self.runtime.konflux_db.get_build_record_by_nvr(
                    reverted_to, strict=True, exclude_large_columns=False
                )
                if candidate.embargoed:
                    raise ValueError('A public stream revert selected embargoed content')
                if selected is not record and selected.nvr != candidate.nvr:
                    raise ValueError(f'{meta.distgit_key}: public stream reverts disagree across architectures')
                selected = candidate
        return selected

    async def image_nvr(self, pullspec):
        if pullspec not in self.image_nvrs:
            _, output, _ = await exectools.cmd_gather_async(['oc', 'image', 'info', pullspec, '-o', 'json'])
            labels = json.loads(output)['config']['config']['Labels']
            self.image_nvrs[pullspec] = '-'.join(labels[key] for key in ('com.redhat.component', 'version', 'release'))
        return self.image_nvrs[pullspec]

    async def get_build(
        self,
        meta,
        default=None,
        honor_is=True,
        el_target=None,
        outcome=KonfluxBuildOutcome.SUCCESS,
        completed_before=None,
        extra_patterns=None,
        exclude_large_columns=False,
        **kwargs,
    ):
        target = el_target or (
            meta.branch_el_target() if meta.meta_type == 'image' else meta.determine_rhel_targets()[0]
        )
        key = (meta.meta_type, meta.distgit_key, str(target).removeprefix('el'), exclude_large_columns)
        cacheable = (
            honor_is
            and completed_before is None
            and outcome == KonfluxBuildOutcome.SUCCESS
            and not extra_patterns
            and not (set(kwargs) - {'engine'})
        )
        if cacheable and key in self.build_cache:
            return self.build_cache[key]
        pin = self.explicit_pin(meta, el_target) if honor_is else None
        if pin:
            if outcome != KonfluxBuildOutcome.SUCCESS:
                return None
            record = await self.runtime.konflux_db.get_build_record_by_nvr(
                pin, strict=True, exclude_large_columns=False
            )
            self.selected.setdefault((meta.meta_type, meta.distgit_key), {})[record.nvr] = record
            if cacheable:
                self.build_cache[key] = record
            return record
        owner = await exectools.to_thread(self.owner, meta)
        if not owner:
            engine = 'brew' if meta.meta_type == 'rpm' else self.runtime.build_system
            if cacheable and kwargs.get('engine', engine) == engine:
                record = await self.selected_basis_build(meta, target)
            else:
                record = await self.basis_build(
                    meta,
                    default=None,
                    honor_is=honor_is,
                    el_target=el_target,
                    completed_before=completed_before,
                    outcome=outcome,
                    extra_patterns=extra_patterns,
                    exclude_large_columns=exclude_large_columns,
                    **kwargs,
                )
            if cacheable and record is not None:
                self.build_cache[key] = record
            return record if record is not None else default
        patterns = dict(extra_patterns or {})
        source = await exectools.to_thread(self.source, meta)
        if 'commitish' not in patterns:
            if source:
                patterns['commitish'] = source.commit
            else:
                base = await self.selected_basis_build(meta, target)
                if not base or not base.commitish:
                    raise ValueError(f'{meta.distgit_key}: missing basis source provenance')
                patterns['commitish'] = base.commitish
        target = str(el_target or meta.branch_el_target())
        target = target if target.startswith('el') else 'el' + target
        search_params = {
            'name': meta.distgit_key if meta.meta_type == 'image' else meta.config.name,
            'group': self.runtime.group,
            'assembly': owner,
            'outcome': outcome,
            'el_target': target,
            'extra_patterns': patterns,
            'exclude_large_columns': exclude_large_columns,
            'engine': 'brew' if meta.meta_type == 'rpm' else self.runtime.build_system,
            **kwargs,
            'embargoed': True,
        }
        record = await self.runtime.konflux_db.get_latest_build(**search_params)
        if record and outcome == KonfluxBuildOutcome.SUCCESS:
            self.selected.setdefault((meta.meta_type, meta.distgit_key), {})[record.nvr] = record
        if cacheable and record is not None:
            self.build_cache[key] = record
        return record if record is not None else default

    def configure_source(self, meta):
        source = self.source(meta)
        git = self.git_config(meta)
        if not git:
            return
        if source:
            git['url'] = source.url
            git.pop('url_pull', None)
            git['branch'] = {'target': source.branch}
            meta.commitish = source.commit
        else:
            from doozerlib.source_resolver import SourceResolver

            public_url, public_branch, mapped = SourceResolver.get_public_upstream(
                git['url'], self.runtime.group_config.public_upstreams
            )
            if '/openshift-priv/' in public_url:
                raise ValueError(f'{meta.distgit_key}: no mapped public basis source')
            git['url'] = SourceResolver.private_build_url(git['url'], self.runtime.group_config.public_upstreams)
            git['url_pull'] = public_url if self.basis == 'stream' else git['url']
            if public_branch:
                git['branch'] = {'target': public_branch}
            meta.commitish = self.source_commit(meta)
        meta.config.content.source['git'] = Model(git)
        meta.config.content.source.pop('alias', None)

    async def prepare(self, hold_missing=False, skip_rpms=False, resolve_repos=True):
        """Resolve overlay membership before scanning, rebasing, or selecting a payload."""
        images = self.runtime.image_metas()
        await self.prepare_images(images, skip_rpms=skip_rpms, resolve_repos=resolve_repos)
        if hold_missing and not skip_rpms and await self.can_reuse_stream_plashets():
            # An overlay RPM branch with no successful build is absent from the
            # recorded-build reuse check. It must still hold payload publication.
            await self.prepare_rpm_pins(skip_rpms=False, resolve_repos=False, require_builds=True)
        if hold_missing and self.missing_rpm_builds:
            raise ValueError('Waiting for successful overlay RPM builds: ' + ', '.join(sorted(self.missing_rpm_builds)))
        for meta in images:
            record = await self.get_build(meta)
            if not hold_missing or not self.owner(meta):
                continue
            if not record:
                raise ValueError(f'{meta.distgit_key}: waiting for a successful overlay build')
            if not set(self.effective_pins.get(meta.distgit_key, {}).values()).issubset(record.installed_packages):
                raise ValueError(f'{meta.distgit_key}: overlay build did not install the required pinned RPMs')
            if await self.parent_build_changed(meta, record):
                raise ValueError(f'{meta.distgit_key}: waiting for rebuild with selected overlay parent')

    async def prepare_images(self, images, skip_rpms=False, resolve_repos=True):
        """Include late-resolved images and their parents without adding them to the build list."""
        async with self.prepare_lock:
            if not self.prepared:
                await self.prepare_rpm_pins(skip_rpms, resolve_repos)
                self.prepared = True
            for meta in images:
                await self.prepare_image(meta)

    async def prepare_rpm_pins(self, skip_rpms, resolve_repos, require_builds=False):
        reuse_stream_plashets = await self.can_reuse_stream_plashets()
        if reuse_stream_plashets and resolve_repos:
            self.use_public_stream_repos()
        if not skip_rpms and (not reuse_stream_plashets or require_builds):
            # Image-only commands still need the RPM selections that feed their private plashets.
            if not self.runtime.rpm_map:
                from artcommonlib.gitdata import GitDataPathException

                from doozerlib.rpmcfg import RPMMetadata

                try:
                    entries = self.runtime.gitdata.load_data(
                        path='rpms', replace_vars=self.runtime.get_replace_vars(self.runtime.group_config)
                    )
                except GitDataPathException:
                    entries = {}
                for entry in entries.values():
                    rpm = RPMMetadata(self.runtime, entry, clone_source=False, prevent_cloning=True)
                    if rpm.enabled:
                        self.runtime.rpm_map[rpm.distgit_key] = rpm
            for meta in self.runtime.rpm_metas():
                for target in meta.determine_rhel_targets():
                    if self.source(meta) or self.explicit_pin(meta, target):
                        record = await self.get_build(meta, el_target=target)
                        if record:
                            self.rpm_pins[(target, parse_nvr(record.nvr)['name'])] = record.nvr
                        else:
                            self.missing_rpm_builds.add(f'{meta.distgit_key}:el{target}')

    async def prepare_image(self, meta, visiting=frozenset()):
        name = meta.distgit_key
        if name in self.prepared_images:
            return
        if name in visiting:
            raise ValueError(f'Overlay dependency cycle at {name}')
        if not self.explicit_pin(meta):
            parents = self.member_parents(meta)
            for parent in parents:
                await self.prepare_image(parent, visiting | {name})
            pinned_parents = []
            for parent in parents:
                if changed_pin := await self.image_pin_changes_basis(parent):
                    pinned_parents.append(changed_pin)
            if pinned_parents:
                base = await self.selected_basis_build(meta)
                if not base or set(pinned_parents).difference(base.parent_images or []):
                    self.parent_rebuilds.add(name)
            await self.prepare_image_rpm_pins(meta)
        # A build lookup performed before this image was prepared may be stale.
        for exclude_large_columns in (False, True):
            self.build_cache.pop(
                ('image', name, str(meta.branch_el_target()).removeprefix('el'), exclude_large_columns), None
            )
        self.prepared_images.add(name)

    async def parent_build_changed(self, meta, record):
        for parent in self.member_parents(meta):
            if self.changed_image_pins.get(parent.distgit_key) or self.owner(parent):
                selected_parent = await self.get_build(parent)
                if not selected_parent or selected_parent.nvr not in (record.parent_images or []):
                    return True
        return False

    async def prepare_image_rpm_pins(self, meta):
        el = meta.branch_el_target()
        _, pins = meta.get_assembly_rpm_package_dependencies(el)
        pins = {**{name: nvr for (target, name), nvr in self.rpm_pins.items() if str(target) == str(el)}, **pins}
        if not pins:
            return
        base = await self.selected_basis_build(meta)
        if not base:
            raise ValueError(f'{meta.distgit_key}: cannot determine installed basis packages for RPM pins')
        installed = {parse_nvr(nvr)['name']: nvr for nvr in base.installed_packages}
        relevant = {name: nvr for name, nvr in pins.items() if name in installed}
        self.effective_pins[meta.distgit_key] = relevant
        for name, nvr in relevant.items():
            if installed[name] == nvr:
                continue
            if self.can_deliver(meta, name) is False:
                raise ValueError(f'{meta.distgit_key}: pinned RPM {name} has no enabled private delivery plashet')
            self.pin_rebuilds.add(meta.distgit_key)
        if relevant:
            if not meta.config.dependencies:
                meta.config['dependencies'] = Model({})
            # Persist the effective pin set in the existing config digest, not a separate ledger.
            requirements = list(meta.config.dependencies.get('rpms', []))
            requirements.extend(
                {f'el{el}': nvr}
                for nvr in sorted(relevant.values())
                if not any(entry.get(f'el{el}') == nvr for entry in requirements)
            )
            meta.config.dependencies['rpms'] = requirements

    def can_deliver(self, meta, package) -> bool | None:
        enabled = set(meta.config.get('enabled_repos', []))
        if getattr(self.runtime, 'repos', None) is not None:
            enabled &= {repo.name for repo in self.runtime.repos.values() if repo.enabled}
        if 'all_repos' not in self.runtime.group_config:
            for name in enabled:
                repo = self.runtime.group_config.repos[name]
                if repo and '/plashets/' in str(repo.conf.baseurl) and 'embargoed' in str(repo.conf.baseurl):
                    return None  # Legacy repos have no structured delivery tags.
            return False

        group_config = self.runtime.group_config
        variables = group_config.vars.primitive() if group_config.vars else {}
        delivery_tags = self.delivery_tags.get(package)
        unknown = False
        for repo in self.runtime._get_repos_config().root:
            config = repo.plashet
            if repo.name not in enabled or repo.disabled or not config or not config.include_embargoed:
                continue
            if package in config.exclude_packages or (
                config.include_packages and package not in config.include_packages
            ):
                continue
            if not delivery_tags or config.source.type != 'brew':
                unknown = True
                continue
            source_tags = {tag.name.format(**variables) for tag in config.source.from_tags}
            if delivery_tags.intersection(source_tags):
                return True
        return None if unknown else False

    def markers(self):
        from artcommonlib.assembly import AssemblyIssue, AssemblyIssueCode

        result = []
        for (kind, name), records in sorted(self.selected.items()):
            source = self.sources.get((kind, name))
            reason = (
                f'branch {source.branch}'
                if source
                else ('RPM pin' if name in self.pin_rebuilds else 'dependency or explicit pin')
            )
            facts = '; '.join(f'{record.nvr}; {record.source_repo}@{record.commitish}' for record in records.values())
            result.append(
                AssemblyIssue(
                    f'{name}: overlaid {kind} ({reason}); {facts}',
                    component=name,
                    code=AssemblyIssueCode.OVERLAID_COMPONENT,
                )
            )
        return result
