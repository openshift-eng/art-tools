"""Resolve overlay membership and build selections once per Doozer invocation."""

import copy
import json
import logging
from dataclasses import dataclass

from artcommonlib import constants, exectools
from artcommonlib.assembly import assembly_basis_event, assembly_metadata_config, assembly_type
from artcommonlib.github_auth import get_github_git_auth_env
from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxBuildRecord
from artcommonlib.model import Model
from artcommonlib.overlay_assemblies import overlay_chain
from artcommonlib.rpm_utils import parse_nvr
from artcommonlib.util import convert_remote_git_to_https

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
        self.sources = {}
        self.branches = {}
        self.pin_rebuilds = set()
        self.selected = {}
        self.rpm_pins = {}
        self.prepared = False
        self.build_cache = {}
        self.revert_tags = None
        self.image_nvrs = {}
        self.effective_pins = {}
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

    def owner(self, meta, visiting=None):
        """Source siblings participate together; member-parent consumers rebuild transitively."""
        visiting = set() if visiting is None else set(visiting)
        if meta.distgit_key in visiting:
            raise ValueError(f'Overlay dependency cycle at {meta.distgit_key}')
        visiting.add(meta.distgit_key)
        source = self.source(meta)
        owners = [source.assembly] if source else []
        if meta.distgit_key in self.pin_rebuilds:
            owners.append(self.runtime.assembly)
        parent = meta.config.get('from', {})
        for entry in [parent, *parent.get('builder', [])]:
            if entry.get('member'):
                parent_meta = self.parent_metadata(entry['member'])
                owner = self.owner(parent_meta, visiting)
                if owner:
                    owners.append(owner)
        for candidate in self.runtime.image_metas():
            if meta.distgit_key in candidate.config.get('dependents', []):
                owner = self.owner(candidate, visiting)
                if owner:
                    owners.append(owner)
        return min(owners, key=self.chain.index) if owners else None

    def explicit_pin(self, meta, el_target=None):
        for assembly in self.chain:
            members = self.releases['releases'][assembly]['assembly'].get('members', {})
            for member in members.get('images' if meta.meta_type == 'image' else 'rpms', []):
                if member['distgit_key'] != meta.distgit_key:
                    continue
                pin = member.get('metadata', {}).get('is')
                if not pin:
                    continue
                if meta.meta_type == 'image':
                    return pin['nvr'] if isinstance(pin, dict) else pin
                target = str(el_target or meta.determine_rhel_targets()[0])
                selected = pin.get(target if target.startswith('el') else 'el' + target)
                if selected:
                    return selected
        return None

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
        key = (meta.meta_type, meta.distgit_key, str(target).removeprefix('el'))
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
                base = await self.basis_build(meta)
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
            basis = self.basis_metadata(meta)
            record = (
                basis.get_latest_build_sync(default=None, embargoed=False)
                if self.basis == 'stream'
                else basis.get_latest_build_sync(default=None)
            )
            if not record or not record.commitish:
                raise ValueError(f'{meta.distgit_key}: basis source provenance is unavailable')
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
            meta.commitish = record.commitish
        meta.config.content.source['git'] = Model(git)
        meta.config.content.source.pop('alias', None)

    async def prepare(self, hold_missing=False, skip_rpms=False, resolve_repos=True):
        """Resolve pin-driven membership before scanning or selecting a payload."""
        if self.prepared:
            return
        reuse_stream_plashets = await self.can_reuse_stream_plashets()
        if reuse_stream_plashets and resolve_repos:
            self.use_public_stream_repos()
        if not skip_rpms and not reuse_stream_plashets:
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
        for meta in self.runtime.image_metas():
            el = meta.branch_el_target()
            _, pins = meta.get_assembly_rpm_package_dependencies(el)
            pins = {**{name: nvr for (target, name), nvr in self.rpm_pins.items() if str(target) == str(el)}, **pins}
            if not pins:
                continue
            base = await self.basis_build(meta)
            if not base:
                raise ValueError(f'{meta.distgit_key}: cannot determine installed basis packages for RPM pins')
            installed = {parse_nvr(nvr)['name']: nvr for nvr in base.installed_packages}
            relevant = {name: nvr for name, nvr in pins.items() if name in installed}
            self.effective_pins[meta.distgit_key] = relevant
            if any(installed[name] != nvr for name, nvr in relevant.items()):
                for name in relevant:
                    if not self.can_deliver(meta, name):
                        raise ValueError(
                            f'{meta.distgit_key}: pinned RPM {name} has no enabled private delivery plashet'
                        )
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
        for meta in self.runtime.image_metas():
            record = await self.get_build(meta)
            if hold_missing and self.owner(meta) and not record:
                raise ValueError(f'{meta.distgit_key}: waiting for a successful overlay build')
            if hold_missing and record and self.owner(meta):
                installed = set(record.installed_packages)
                if not set(self.effective_pins.get(meta.distgit_key, {}).values()).issubset(installed):
                    raise ValueError(f'{meta.distgit_key}: overlay build did not install the required pinned RPMs')
                parent = meta.config.get('from', {})
                for entry in [parent, *parent.get('builder', [])]:
                    if entry.get('member'):
                        parent_meta = self.parent_metadata(entry['member'])
                        if self.owner(parent_meta):
                            selected_parent = await self.get_build(parent_meta)
                            if not selected_parent or selected_parent.nvr not in record.parent_images:
                                raise ValueError(
                                    f'{meta.distgit_key}: waiting for rebuild with selected overlay parent'
                                )
        self.prepared = True

    def can_deliver(self, meta, package):
        enabled = set(meta.config.get('enabled_repos', []))
        if 'all_repos' in self.runtime.group_config:
            for repo in self.runtime._get_repos_config().root:
                config = repo.plashet
                if repo.name in enabled and not repo.disabled and config and config.include_embargoed:
                    if package in config.exclude_packages:
                        continue
                    if config.include_packages and package not in config.include_packages:
                        continue
                    return True
        else:
            for name in enabled:
                repo = self.runtime.group_config.repos[name]
                urls = str(repo.conf.baseurl)
                if '/plashets/' in urls and 'embargoed' in urls:
                    return True
        return False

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
