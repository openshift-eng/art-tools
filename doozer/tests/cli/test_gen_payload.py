import asyncio
import io
import json
import os
import shlex
from pathlib import Path
from typing import Dict, List
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, MagicMock, Mock, patch

import openshift_client as oc
import yaml
from artcommonlib.assembly import AssemblyIssue, AssemblyIssueCode, AssemblyTypes
from artcommonlib.model import Model
from artcommonlib.rhcos import RhcosMissingContainerException, get_container_configs
from doozerlib import rhcos
from doozerlib.assembly_inspector import AssemblyInspector
from doozerlib.build_info import BrewBuildRecordInspector, KonfluxBuildRecordInspector
from doozerlib.cli import release_gen_payload as rgp_cli
from doozerlib.exceptions import DoozerFatalError
from doozerlib.image import ImageMetadata
from flexmock import flexmock
from parameterized import parameterized


# ART regulates the frequency of multi payloads by extracting a timestamp
# from the name. This function makes it easier to generate these names.
def as_multi_release_name(prefix):
    return f'{prefix}-multi-2024-10-10-061203'


class TestGenPayloadCli(IsolatedAsyncioTestCase):
    def _set_payload_builds(self, cli, builds):
        entries = {}
        for name, build in builds.items():
            if build is None:
                continue
            meta = build.get_image_meta()
            if meta.is_payload is False:
                continue
            meta.distgit_key = name
            entries[name] = rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec=f'quay.io/payload@sha256:{name}',
                image_meta=meta,
                build_record_inspector=build,
            )
        cli.payload_entries_for_arch = {'x86_64': entries}

    def _make_rhcos_validation_cli(self):
        configs = [
            Model({'name': name, 'rhel_version': version, 'primary': name == 'node9'})
            for name, version in [('node9', '9.8'), ('ext9', '9.8'), ('node10', '10.2'), ('ext10', '10.2')]
        ]
        runtime = MagicMock(
            group_config=Model({'rhcos': {'from_art': True, 'payload_tags': [c.primitive() for c in configs]}}),
            registry_config='/tmp/registry.json',
        )
        cli = rgp_cli.GenPayloadCli(runtime)
        inspector = MagicMock(runtime=runtime)
        inspector.does_permit.return_value = False
        inspector.get_group_release_images.return_value = {}
        rhcos_build = inspector.get_rhcos_build.return_value
        rhcos_build.get_container_pullspec.side_effect = lambda config: f'quay.io/rhcos@sha256:{config.name}'
        images = {}
        metas = []
        for config in configs:
            meta = Mock(distgit_key=f'rhcos-{config.name}', is_payload=True)
            meta.get_payload_tag_info.return_value = config.name
            metas.append(meta)
            images[config.name] = Mock(
                spec=rhcos.RHCOSBuildInspector, brew_arch='x86_64', build_id='unused-rhcos-build-id'
            )
            images[config.name].get_nvr.return_value = f'rhcos-{config.name}-container-5.1-1'
            images[config.name].get_os_metadata_rpm_list.return_value = []
        runtime.get_for_release_image_metas.return_value = metas
        rhcos_build.for_image.side_effect = lambda config, _pullspec: images[config.name]
        pod = self._make_sibling_inspector('https://github.com/openshift/pod.git', 'pod', 'pod')
        self._set_payload_builds(cli, {'pod': pod})
        cli.payload_generator._find_initial_payload_entries = Mock(return_value=cli.payload_entries_for_arch['x86_64'])
        entries, issues = cli.payload_generator.find_payload_entries(inspector, 'x86_64', 'quay.io/destination')
        self.assertEqual(issues, [])
        cli.payload_entries_for_arch = {'x86_64': entries}
        return cli, inspector

    @parameterized.expand(['matching-issues', 'different-image', 'different-rpm'])
    async def test_art_rhcos_rpm_report_names_each_affected_image_and_nvr(self, scenario):
        cli, _ = self._make_rhcos_validation_cli()
        cli.runtime.assembly = 'stream'
        cli.runtime.assembly_type = AssemblyTypes.STREAM
        cli.runtime.releases_config = Model({})
        cli.runtime.group_config.vars = {'MAJOR': 5, 'MINOR': 1, 'RHCOS_EL_MAJOR': 9}
        cli.runtime.get_group_config.return_value = Model({})
        components = {
            'node9': 'rhcos-node-image',
            'ext9': 'rhcos-node-image-extensions',
            'node10': 'rhcos-node-image-rhel10',
            'ext10': 'rhcos-node-image-extensions-rhel10',
        }
        for meta in cli.runtime.get_for_release_image_metas():
            meta.distgit_key = components[meta.get_payload_tag_info()]
        inspector = AssemblyInspector(cli.runtime)
        inspector.assembly_rhcos_config = Model({})
        inspector.get_group_rpm_build_dicts = Mock(
            side_effect=lambda el_ver: {
                'openshift-clients': {'package_name': 'openshift-clients', 'nvr': f'openshift-clients-5.1-2.el{el_ver}'}
            }
        )
        template = cli.payload_entries_for_arch['x86_64']
        cli.payload_entries_for_arch = {}
        for arch in ('x86_64', 'aarch64', 's390x', 'ppc64le'):
            aggregate = Mock(spec=rhcos.RHCOSBuildInspector, brew_arch=arch)
            aggregate.get_os_metadata_rpm_list.return_value = []
            images = {}
            for tag in components:
                image = Mock(spec=rhcos.RHCOSBuildInspector, brew_arch=arch, build_id='unused-rhcos-build-id')
                el = 10 if '10' in tag else 9
                variant = tag == 'node10' and arch == 'aarch64'
                release = '2' if scenario == 'different-image' and variant else '1'
                image.get_nvr.return_value = f'rhcos-{tag}-container-5.1-{release}'
                image.get_rhel_base_version.return_value = el
                rpm_release = '0' if scenario == 'different-rpm' and variant else '1'
                image.get_package_build_objects.return_value = (
                    {'openshift-clients': {'nvr': f'openshift-clients-5.1-{rpm_release}.el{el}'}}
                    if tag.startswith('node')
                    else {}
                )
                image.get_os_metadata_rpm_list.return_value = []
                image.find_non_latest_rpms = AsyncMock(return_value=[])
                images[tag] = image
            aggregate.for_image.side_effect = lambda config, _pullspec, images=images: images[config.name]
            cli.payload_entries_for_arch[arch] = {
                tag: entry._replace(
                    rhcos_build=aggregate,
                    dest_pullspec=f'quay.io/rhcos@sha256:{tag}-{arch}',
                    issues=[],
                )
                if entry.rhcos_build
                else entry._replace(issues=[])
                for tag, entry in template.items()
            }

        cli.privacy_modes = [False, True]
        cli.private_payload_entries_for_arch = {
            arch: {tag: entry._replace(issues=[]) for tag, entry in entries.items()}
            for arch, entries in cli.payload_entries_for_arch.items()
        }

        await cli.detect_extend_payload_entry_issues(inspector)
        permitted, report = cli.summarize_issue_permits(inspector)

        self.assertFalse(permitted)
        self.assertEqual(set(report), {'rhcos-node-image', 'rhcos-node-image-rhel10'})
        self.assertEqual(len(cli.assembly_issues), 16)
        self.assertEqual(len(report['rhcos-node-image']), 1)
        self.assertNotIn('x86_64', report['rhcos-node-image'][0]['msg'])
        rows = report['rhcos-node-image-rhel10']
        self.assertEqual(len(rows), 1 if scenario == 'matching-issues' else 2)
        if scenario == 'matching-issues':
            self.assertNotIn('aarch64', rows[0]['msg'])
        else:
            self.assertTrue(rows[0]['msg'].endswith('(ppc64le, s390x, x86_64)'))
            self.assertTrue(rows[1]['msg'].endswith('(aarch64)'))
        if scenario == 'different-image':
            self.assertIn('rhcos-node10-container-5.1-2', rows[1]['msg'])
        if scenario == 'different-rpm':
            self.assertIn('openshift-clients-5.1-0.el10', rows[1]['msg'])
        for arch, entries in cli._iter_payload_entry_sets():
            for tag in ('node9', 'node10'):
                self.assertEqual(len(entries[tag].issues), 1)
                issue = entries[tag].issues[0]
                self.assertEqual(issue.code, AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED)
                self.assertIn(f'image build rhcos-{tag}-container-5.1-', issue.msg)
                self.assertNotIn(arch, issue.msg)
                annotations = rgp_cli.PayloadGenerator.build_inconsistency_annotations(entries[tag].issues)
                self.assertIn(issue.msg, annotations['release.openshift.io/inconsistency'])
            for tag in ('ext9', 'ext10'):
                self.assertEqual(entries[tag].issues, [])

    def test_art_rhcos_kernel_issues_only_target_images_with_the_conflicting_rpms(self):
        cli, _ = self._make_rhcos_validation_cli()
        entries = cli.payload_entries_for_arch['x86_64']
        build = entries['node9'].rhcos_build
        inventories = {
            'node9': [('kernel-core', 0, '5.14.0', '100.el9', 'x86_64', 'rhel-coreos')],
            'ext9': [('kernel-rt-core', 0, '5.14.0', '101.rt1.1.el9', 'x86_64', 'rhcos-coreos-extensions')],
            'node10': [('kernel-core', 0, '6.12.0', '200.el10', 'x86_64', 'rhel-coreos-10')],
            'ext10': [('kernel-rt-core', 0, '6.12.0', '200.rt1.1.el10', 'x86_64', 'rhel-coreos-10-extensions')],
        }
        build.get_os_metadata_rpm_list.return_value = [rpm for rpms in inventories.values() for rpm in rpms]
        for config in get_container_configs(cli.runtime):
            image = build.for_image(config, entries[config.name].dest_pullspec)
            image.get_os_metadata_rpm_list.return_value = inventories[config.name]

        cli.detect_rhcos_kernel_inconsistencies({False: [build], True: []})

        self.assertEqual([issue.component for issue in cli.assembly_issues], ['rhcos-node9', 'rhcos-ext9'])
        self.assertEqual(entries['node10'].issues, [])
        self.assertEqual(entries['ext10'].issues, [])

    async def test_art_rhcos_cross_arch_rpm_issues_target_the_rhel10_image(self):
        cli, inspector = self._make_rhcos_validation_cli()
        for arch in ('aarch64', 's390x'):
            other, _ = self._make_rhcos_validation_cli()
            cli.payload_entries_for_arch[arch] = other.payload_entries_for_arch['x86_64']
        for arch, entries in cli.payload_entries_for_arch.items():
            config = next(config for config in get_container_configs(cli.runtime) if config.name == 'ext10')
            image = entries['ext10'].rhcos_build.for_image(config, entries['ext10'].dest_pullspec)
            image.brew_arch = arch
            if arch == 's390x':
                continue  # This image does not install qemu-img.
            image.get_os_metadata_rpm_list.return_value = [
                ('qemu-img', 0, '1.0', '1.el10' if arch == 'x86_64' else '2.el10', arch, 'rhel-coreos-10-extensions')
            ]

        cli.runtime.rpm_metas.return_value = []
        cli.detect_mismatched_siblings = Mock()
        cli.detect_rpm_image_sibling_mismatch = Mock()
        inspector.check_rhcos_issues = AsyncMock(return_value=[])
        inspector.check_group_image_consistency = AsyncMock(return_value=[])
        inspector.check_installed_rpms_in_image.return_value = []
        cli.payload_generator.check_nightlies_consistency = AsyncMock(return_value=[])
        await cli.generate_assembly_issues_report(inspector)

        self.assertEqual([issue.component for issue in cli.assembly_issues], ['rhcos-ext10', 'rhcos-ext10'])
        for arch, entries in cli.payload_entries_for_arch.items():
            self.assertEqual(len(entries['ext10'].issues), 0 if arch == 's390x' else 1)
            for tag in ('node9', 'ext9', 'node10'):
                self.assertEqual(entries[tag].issues, [])

    @patch('doozerlib.cli.release_gen_payload.oc_image_info_for_arch')
    def test_rhcos_sibling_validation_uses_resolved_payload_images(self, image_info):
        cli, inspector = self._make_rhcos_validation_cli()
        commits = {'node9': 'aaa', 'ext9': 'aaa', 'node10': 'bbb', 'ext10': 'bbb'}
        image_info.side_effect = lambda pullspec, *_args, **_kwargs: {
            'config': {'config': {'Labels': {'io.openshift.build.commit.id': commits[pullspec.rsplit(':', 1)[-1]]}}}
        }

        cli.detect_mismatched_siblings(inspector)

        self.assertEqual(cli.assembly_issues, [])
        inspector.get_group_release_images.assert_not_called()
        self.assertEqual(image_info.call_count, 4)
        for tag in commits:
            image_info.assert_any_call(f'quay.io/rhcos@sha256:{tag}', 'amd64', registry_config='/tmp/registry.json')

    @parameterized.expand(
        [
            ('matching', None, None),
            ('kernel9', 'driver-toolkit', AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT),
            ('kernel10', 'driver-toolkit-rhel10', AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT),
            ('siblings', 'rhcos-ext10', AssemblyIssueCode.MISMATCHED_SIBLINGS),
            ('rhcos-rpm', 'rhcos-node9', AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED),
        ]
    )
    @patch('doozerlib.cli.release_gen_payload.oc_image_info_for_arch')
    async def test_assembly_checks_selected_rhcos_and_dtk(self, scenario, component, issue_code, image_info):
        for assembly_type in (AssemblyTypes.STREAM, AssemblyTypes.STANDARD):
            for private in (False, True):
                with self.subTest(assembly_type=assembly_type, private=private):
                    cli, inspector = self._make_rhcos_validation_cli()
                    cli.runtime.build_system = 'konflux'
                    cli.runtime.assembly_type = assembly_type
                    cli.runtime.rpm_metas.return_value = []
                    cli.runtime.group_config.rhcos.require_consistency = {
                        'rhel-coreos': {'driver-toolkit': ['kernel']},
                        'rhel-coreos-10': {'driver-toolkit-rhel10': ['kernel']},
                    }
                    entries = cli.payload_entries_for_arch['x86_64']
                    selected_rhcos = entries['node9'].rhcos_build
                    selected_rhcos.brew_arch = 'x86_64'
                    selected_rhcos.get_os_metadata_rpm_list.return_value = [
                        ('kernel-core', 0, '5.14.0', '100.el9', 'x86_64', 'rhel-coreos'),
                        ('kernel-core', 0, '6.12.0', '200.el10', 'x86_64', 'rhel-coreos-10'),
                    ]
                    dtk_builds = {}
                    for name, el, kernel in (
                        ('driver-toolkit', 9, '5.14.0-100.el9'),
                        ('driver-toolkit-rhel10', 10, '6.12.0-200.el10'),
                    ):
                        build = self._make_sibling_inspector(
                            'https://github.com/openshift/driver-toolkit.git', 'selected', name, el_target=el
                        )
                        installed_kernel = (
                            kernel.replace('100.el9', '101.el9').replace('200.el10', '201.el10')
                            if component == name
                            else kernel
                        )
                        build.get_build_obj.return_value.installed_rpms = [f'kernel-devel-{installed_kernel}']
                        entries[name] = rgp_cli.PayloadEntry(
                            issues=[],
                            dest_pullspec=f'quay.io/dtk@sha256:{name}',
                            image_meta=build.get_image_meta(),
                            build_record_inspector=build,
                        )
                        dtk_builds[name] = build
                    for entry in entries.values():
                        if entry.build_record_inspector:
                            entry.build_record_inspector.find_non_latest_rpms = AsyncMock(return_value={})
                            entry.build_record_inspector.get_build_obj.return_value.hermetic = True
                    cli.private_only = private
                    cli.privacy_modes = [private]
                    if private:
                        cli.private_payload_entries_for_arch = cli.payload_entries_for_arch
                        cli.payload_entries_for_arch = {}
                    inspector.check_rhcos_issues = AsyncMock(
                        side_effect=lambda _image, **kwargs: (
                            [AssemblyIssue('Selected RHCOS RPM mismatch', kwargs['component'], issue_code)]
                            if scenario == 'rhcos-rpm' and kwargs['component'] == 'rhcos-node9'
                            else []
                        )
                    )
                    inspector.check_group_image_consistency = AsyncMock(return_value=[])
                    inspector.check_installed_rpms_in_image.return_value = []
                    inspector.does_permit_all.return_value = False
                    cli._try_resolve_dtk_mismatch = AsyncMock(side_effect=lambda issues, *_args, **_kwargs: issues)
                    cli.payload_generator.check_nightlies_consistency = AsyncMock(return_value=[])
                    image_info.side_effect = lambda pullspec, *_args, **_kwargs: {
                        'config': {
                            'config': {
                                'Labels': {
                                    'com.redhat.component': f"rhcos-{pullspec.rsplit(':', 1)[-1]}-container",
                                    'version': '5.1',
                                    'release': '1',
                                    'io.openshift.build.commit.id': 'different'
                                    if scenario == 'siblings' and pullspec.endswith('ext10')
                                    else 'selected',
                                }
                            }
                        }
                    }
                    with patch.object(
                        cli.payload_generator,
                        'validate_dtk_kernel_consistency',
                        wraps=cli.payload_generator.validate_dtk_kernel_consistency,
                    ) as kernel_check:
                        permitted, _ = await cli.generate_assembly_issues_report(inspector)

                    self.assertEqual(permitted, component is None)
                    self.assertEqual(
                        [(issue.component, issue.code) for issue in cli.assembly_issues],
                        [(component, issue_code)] if component else [],
                    )
                    self.assertEqual(inspector.check_rhcos_issues.await_count, 4)
                    for call in inspector.check_rhcos_issues.await_args_list:
                        self.assertTrue(call.kwargs['component'].startswith('rhcos-'))
                        self.assertEqual(call.kwargs['image_nvr'], call.args[0].get_nvr())
                    inspector.get_group_release_images.assert_called()
                    self.assertEqual(kernel_check.call_count, 2)
                    for name, build in dtk_builds.items():
                        self.assertTrue(
                            any(call.args[:3] == (name, build, selected_rhcos) for call in kernel_check.call_args_list)
                        )
                    if assembly_type is AssemblyTypes.STREAM and scenario in ('kernel9', 'kernel10'):
                        cli._try_resolve_dtk_mismatch.assert_awaited_once()
                    else:
                        cli._try_resolve_dtk_mismatch.assert_not_awaited()

    @parameterized.expand(['configured', 'inferred', 'mixed'])
    @patch('doozerlib.cli.release_gen_payload.oc_image_info_for_arch')
    def test_rhcos_sibling_validation_detects_actual_image_mismatch(self, scenario, image_info):
        cli, inspector = self._make_rhcos_validation_cli()
        for config in get_container_configs(cli.runtime):
            if scenario == 'inferred' or (scenario == 'mixed' and config.name == 'ext10'):
                entry = cli.payload_entries_for_arch['x86_64'][config.name]
                image = entry.rhcos_build.for_image(config, entry.dest_pullspec)
                image.get_rhel_base_version.return_value = int(config.rhel_version.split('.')[0])
                del config['rhel_version']
        cli.privacy_modes = [False, True]
        cli.private_payload_entries_for_arch = cli.payload_entries_for_arch
        image_info.side_effect = lambda pullspec, *_args, **_kwargs: {
            'config': {
                'config': {
                    'Labels': {
                        'com.redhat.component': f"rhcos-{pullspec.rsplit(':', 1)[-1]}-container",
                        'version': '5.1',
                        'release': '1',
                        'io.openshift.build.commit.id': 'old' if pullspec.endswith('ext10') else 'new',
                    }
                }
            }
        }

        cli.detect_mismatched_siblings(inspector)

        self.assertEqual(len(cli.assembly_issues), 1)
        issue = cli.assembly_issues[0]
        self.assertEqual(issue.code, AssemblyIssueCode.MISMATCHED_SIBLINGS)
        self.assertEqual(issue.component, 'rhcos-ext10')
        for text in ('ext10', 'node10', 'old', 'new'):
            self.assertIn(text, issue.msg)
        self.assertNotIn('x86_64', issue.msg)
        self.assertEqual(image_info.call_count, 4)

    @patch('doozerlib.cli.release_gen_payload.oc_image_info_for_arch')
    def test_rhcos_sibling_validation_checks_private_only_and_each_architecture(self, image_info):
        cli, inspector = self._make_rhcos_validation_cli()
        cli.privacy_modes = [True]
        entries = cli.payload_entries_for_arch['x86_64']
        cli.payload_entries_for_arch = {}
        cli.private_payload_entries_for_arch = {'x86_64': entries, 'aarch64': entries}

        def labels(pullspec, arch, **_kwargs):
            commit = 'old' if arch == 'arm64' and pullspec.endswith('ext10') else 'new'
            return {
                'config': {
                    'config': {
                        'Labels': {
                            'com.redhat.component': f"rhcos-{pullspec.rsplit(':', 1)[-1]}-container",
                            'version': '5.1',
                            'release': '1',
                            'io.openshift.build.commit.id': commit,
                        }
                    }
                }
            }

        image_info.side_effect = labels
        cli.detect_mismatched_siblings(inspector)

        self.assertEqual(len(cli.assembly_issues), 1)
        self.assertIn('old', cli.assembly_issues[0].msg)
        self.assertEqual(image_info.call_count, 8)

    @parameterized.expand(['matching-issues', 'different-commits', 'different-builds'])
    @patch('doozerlib.cli.release_gen_payload.oc_image_info_for_arch')
    async def test_rhcos_sibling_report_combines_architectures(self, scenario, image_info):
        cli, inspector = self._make_rhcos_validation_cli()
        cli.runtime.assembly_type = AssemblyTypes.STANDARD
        cli.runtime.rpm_metas.return_value = []
        cli.privacy_modes = [False, True]
        template = cli.payload_entries_for_arch['x86_64']
        for private in cli.privacy_modes:
            payloads = cli.private_payload_entries_for_arch if private else cli.payload_entries_for_arch
            for arch in ('x86_64', 'aarch64', 's390x', 'ppc64le'):
                payloads[arch] = {
                    tag: entry._replace(dest_pullspec=f'quay.io/rhcos@sha256:{tag}-{arch}', issues=[])
                    if entry.rhcos_build
                    else entry._replace(issues=[])
                    for tag, entry in template.items()
                }

        def labels(pullspec, arch, **_kwargs):
            tag = pullspec.rsplit(':', 1)[-1].rsplit('-', 1)[0]
            is_extensions = tag == 'ext10'
            return {
                'config': {
                    'config': {
                        'Labels': {
                            'com.redhat.component': f'rhcos-{tag}-container',
                            'version': '5.1',
                            'release': '2'
                            if scenario == 'different-builds' and is_extensions and arch == 'arm64'
                            else '1',
                            'io.openshift.build.commit.id': (
                                'other-old' if scenario == 'different-commits' and arch == 'arm64' else 'old'
                            )
                            if is_extensions
                            else 'new',
                        }
                    }
                }
            }

        image_info.side_effect = labels
        inspector.check_rhcos_issues = AsyncMock(return_value=[])
        inspector.check_group_image_consistency = AsyncMock(return_value=[])
        inspector.check_installed_rpms_in_image.return_value = []
        cli.payload_generator.check_nightlies_consistency = AsyncMock(return_value=[])
        cli.payload_generator.find_rhcos_build_kernel_inconsistencies = Mock(return_value=[])
        cli.payload_generator.find_rhcos_build_rpm_inconsistencies = Mock(return_value={})

        permitted, report = await cli.generate_assembly_issues_report(inspector)

        self.assertFalse(permitted)
        self.assertEqual(set(report), {'rhcos-ext10'})
        self.assertEqual(len(report['rhcos-ext10']), 1 if scenario == 'matching-issues' else 2)
        self.assertEqual(image_info.call_count, 16)
        for _, entries in cli._iter_payload_entry_sets():
            self.assertEqual(len(entries['ext10'].issues), 1)
            for tag in ('node9', 'ext9', 'node10'):
                self.assertEqual(entries[tag].issues, [])

    @patch('doozerlib.cli.release_gen_payload.oc_image_info_for_arch')
    def test_rhcos_sibling_validation_requires_source_commit_label(self, image_info):
        cli, inspector = self._make_rhcos_validation_cli()
        image_info.return_value = {'config': {'config': {'Labels': {}}}}

        with self.assertRaisesRegex(DoozerFatalError, 'node9.*has no io.openshift.build.commit.id'):
            cli.detect_mismatched_siblings(inspector)

    @patch('doozerlib.cli.release_gen_payload.oc_image_info_for_arch')
    def test_rhcos_sibling_validation_preserves_external_rhcos_support(self, image_info):
        cli, inspector = self._make_rhcos_validation_cli()
        cli.runtime.group_config.rhcos.from_art = False
        inspector.get_group_release_images.side_effect = None
        inspector.get_group_release_images.return_value = {}

        cli.detect_mismatched_siblings(inspector)

        self.assertEqual(cli.assembly_issues, [])
        image_info.assert_not_called()

    def test_sibling_validation_keeps_public_and_private_payloads_separate(self):
        cli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({'rhcos': {'from_art': True}})))
        inspector = MagicMock(spec=AssemblyInspector)
        inspector.does_permit.return_value = False
        for private, commit in [(False, 'public'), (True, 'private')]:
            builds = {
                name: self._make_sibling_inspector('https://github.com/openshift/repo.git', commit, name)
                for name in ('image-a', 'image-b')
            }
            for build in builds.values():
                build.get_nvr.return_value += f'-{commit}'
            self._set_payload_builds(cli, builds)
            if private:
                cli.private_payload_entries_for_arch = cli.payload_entries_for_arch
            else:
                public_entries = cli.payload_entries_for_arch
        cli.payload_entries_for_arch = public_entries
        cli.privacy_modes = [False, True]

        cli.detect_mismatched_siblings(inspector)

        self.assertEqual(cli.assembly_issues, [])
        inspector.get_group_release_images.assert_not_called()
        self.assertEqual(len(cli._get_payload_build_inspectors()), 4)

    @parameterized.expand(
        [
            ('dtk', AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT),
            ('rhcos-rpm', AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED),
            ('cross-arch-rpm', AssemblyIssueCode.INCONSISTENT_RHCOS_RPMS),
            ('kernel', AssemblyIssueCode.FAILED_CROSS_RPM_VERSIONS_REQUIREMENT),
        ]
    )
    async def test_art_rhcos_checks_both_privacy_modes(self, scenario, code):
        runtime = MagicMock(
            assembly_type=AssemblyTypes.STREAM,
            build_system='konflux',
            group_config=Model({'rhcos': {'from_art': True, 'require_consistency': {'driver-toolkit': ['kernel']}}}),
        )
        meta = Mock(distgit_key='rhcos-node-image', is_payload=True)
        meta.get_payload_tag_info.return_value = 'machine-os-content'
        runtime.get_for_release_image_metas.return_value = [meta]
        runtime.rpm_metas.return_value = []
        cli = rgp_cli.GenPayloadCli(runtime)
        cli.privacy_modes = [False, True]
        rhcos_builds = {}
        dtk_builds = {}
        for private in cli.privacy_modes:
            payloads = cli.private_payload_entries_for_arch if private else cli.payload_entries_for_arch
            for arch in ('x86_64', 'aarch64'):
                build = Mock(brew_arch=arch)
                build.for_image.return_value = build
                build.get_nvr.return_value = f'rhcos-node-image-container-5.1-{private}-{arch}'
                release = '2.el9' if scenario == 'cross-arch-rpm' and private and arch == 'aarch64' else '1.el9'
                build.get_os_metadata_rpm_list.return_value = [('kernel', 0, '1', release, arch, 'rhel-coreos')]
                rhcos_builds[private, arch] = build
                dtk = self._make_sibling_inspector('https://github.com/openshift/dtk.git', 'selected', 'driver-toolkit')
                dtk.get_nvr.return_value += f'-{private}-{arch}'
                dtk.get_build_obj.return_value.hermetic = True
                dtk.find_non_latest_rpms = AsyncMock(return_value={})
                dtk_builds[private, arch] = dtk
                payloads[arch] = {
                    'driver-toolkit': rgp_cli.PayloadEntry(
                        issues=[],
                        dest_pullspec=f'quay.io/dtk:{private}-{arch}',
                        image_meta=dtk.get_image_meta(),
                        build_record_inspector=dtk,
                    ),
                    'machine-os-content': rgp_cli.PayloadEntry(
                        issues=[],
                        dest_pullspec=f'quay.io/rhcos:{private}-{arch}',
                        rhcos_build=rhcos_builds[private, arch],
                    ),
                }
        affected = rhcos_builds[True, 'aarch64']
        component = 'driver-toolkit' if scenario == 'dtk' else 'rhcos-node-image'
        issue = AssemblyIssue('Private payload mismatch', component, code)
        inspector = MagicMock(spec=AssemblyInspector)
        inspector.get_group_release_images.return_value = {}
        inspector.check_group_image_consistency = AsyncMock(return_value=[])
        inspector.check_installed_rpms_in_image.return_value = []
        inspector.check_rhcos_issues = AsyncMock(
            side_effect=lambda build, **_kwargs: [issue] if scenario == 'rhcos-rpm' and build is affected else []
        )
        inspector.does_permit.return_value = False
        inspector.does_permit_all.return_value = False
        cli.detect_mismatched_siblings = Mock()
        cli.detect_rpm_image_sibling_mismatch = Mock()
        cli.payload_generator.check_nightlies_consistency = AsyncMock(return_value=[])

        def check_dtk(build, builds, *_args):
            key = next(key for key, value in rhcos_builds.items() if value is build)
            self.assertIs(builds['driver-toolkit'], dtk_builds[key])
            return [issue] if scenario == 'dtk' and build is affected else []

        cli.payload_generator.find_rhcos_payload_rpm_inconsistencies = Mock(side_effect=check_dtk)
        cli._try_resolve_dtk_mismatch = AsyncMock(side_effect=lambda issues, *_args, **_kwargs: issues)
        cli.payload_generator.find_rhcos_build_kernel_inconsistencies = Mock(
            side_effect=lambda build: (
                [{'kernel': 'kernel-1-1.el9'}] if scenario == 'kernel' and build is affected else {}
            )
        )

        permitted, _ = await cli.generate_assembly_issues_report(inspector)

        self.assertFalse(permitted)
        self.assertEqual(
            [item.code for item in cli.assembly_issues], [code] * (2 if scenario == 'cross-arch-rpm' else 1)
        )
        self.assertTrue(all(item.component != 'rhcos' for item in cli.assembly_issues))
        self.assertEqual(inspector.check_rhcos_issues.await_count, 4)
        self.assertEqual(cli.payload_generator.find_rhcos_payload_rpm_inconsistencies.call_count, 4)
        for arch, entries in cli.payload_entries_for_arch.items():
            for entry in entries.values():
                self.assertEqual(entry.issues, [], (arch, entry))
        for arch, entries in cli.private_payload_entries_for_arch.items():
            for entry in entries.values():
                expected = entry.rhcos_build is not None and scenario == 'cross-arch-rpm'
                expected = expected or (
                    arch == 'aarch64' and (entry.image_meta is not None) == (component == 'driver-toolkit')
                )
                self.assertEqual([item.code for item in entry.issues], [code] if expected else [], (arch, entry))
        if scenario == 'dtk':
            cli._try_resolve_dtk_mismatch.assert_awaited_once()
            self.assertEqual(cli._try_resolve_dtk_mismatch.await_args.kwargs, {'payload': ('aarch64', True)})
        else:
            cli._try_resolve_dtk_mismatch.assert_not_awaited()

    @parameterized.expand(['inconsistent', 'installed', 'hermetic', 'outdated', 'sibling'])
    async def test_art_image_issues_stay_with_selected_build_and_architecture(self, scenario):
        runtime = MagicMock(
            assembly_type=AssemblyTypes.STREAM,
            build_system='konflux',
            group_config=Model({'rhcos': {'from_art': True}}),
        )
        runtime.rpm_metas.return_value = []
        cli = rgp_cli.GenPayloadCli(runtime)
        cli.privacy_modes = [False, True]
        builds = {}
        for private in cli.privacy_modes:
            build = self._make_sibling_inspector('https://github.com/openshift/image.git', 'same', 'image')
            if private and scenario == 'sibling':
                build.get_source_git_commit.return_value = 'different'
            build.get_nvr.return_value += f'-{private}'
            build.get_image_meta().get_konflux_network_mode.return_value = 'hermetic'
            build.get_image_meta().is_rpm_exempt.return_value = (False, None)
            build.get_build_obj.return_value.hermetic = not (private and scenario == 'hermetic')
            build.find_non_latest_rpms = AsyncMock(
                return_value={'aarch64': [('rpm-0:1-1.el9.aarch64', 'rpm-0:2-1.el9.aarch64', 'repo')]}
                if private and scenario == 'outdated'
                else {}
            )
            builds[private] = build
            payload_builds = {}
            if scenario == 'sibling':
                sibling = self._make_sibling_inspector('https://github.com/openshift/image.git', 'same', 'sibling')
                sibling.find_non_latest_rpms = AsyncMock(return_value={})
                sibling.get_build_obj.return_value.hermetic = True
                payload_builds['sibling'] = sibling
            payload_builds['image'] = build
            self._set_payload_builds(cli, payload_builds)
            entries = cli.payload_entries_for_arch['x86_64']
            cli.payload_entries_for_arch['aarch64'] = {tag: entry._replace(issues=[]) for tag, entry in entries.items()}
            if private:
                cli.private_payload_entries_for_arch = cli.payload_entries_for_arch
            else:
                public_entries = cli.payload_entries_for_arch
        cli.payload_entries_for_arch = public_entries
        issue = AssemblyIssue('Private build mismatch', 'image', AssemblyIssueCode.IMPERMISSIBLE)
        inspector = MagicMock(spec=AssemblyInspector)
        inspector.get_group_release_images.return_value = {}
        inspector.check_group_image_consistency = AsyncMock(
            side_effect=lambda build, _finder: [issue] if scenario == 'inconsistent' and build is builds[True] else []
        )
        inspector.check_installed_rpms_in_image = Mock(
            side_effect=lambda _key, build, _finder: (
                [issue] if scenario == 'installed' and build is builds[True] else []
            )
        )
        inspector.does_permit.return_value = False
        inspector.does_permit_all.return_value = False
        cli.detect_extend_payload_entry_issues = AsyncMock()
        cli.payload_generator.check_nightlies_consistency = AsyncMock(return_value=[])

        permitted, _ = await cli.generate_assembly_issues_report(inspector)

        self.assertFalse(permitted)
        self.assertEqual(len(cli.assembly_issues), 1)
        for entries in cli.payload_entries_for_arch.values():
            self.assertEqual(entries['image'].issues, [])
        for arch, entries in cli.private_payload_entries_for_arch.items():
            expected = scenario != 'outdated' or arch == 'aarch64'
            self.assertEqual(entries['image'].issues, cli.assembly_issues if expected else [])

    @parameterized.expand([('brew',), ('konflux',)])
    async def test_art_image_validation_retains_non_payload_release_builds(self, system):
        runtime = MagicMock(
            build_system=system,
            assembly='stream',
            releases_config=Model({}),
            group_config=Model({'rhcos': {'from_art': True}}),
        )
        cli = rgp_cli.GenPayloadCli(runtime)
        selected = self._make_sibling_inspector('https://github.com/openshift/pod.git', 'selected', 'pod')
        candidate = self._make_sibling_inspector('https://github.com/openshift/pod.git', 'latest', 'pod')
        non_payload = self._make_sibling_inspector(
            'https://github.com/openshift/other.git', 'latest', 'non-payload', is_payload=False
        )
        selected.find_non_latest_rpms = AsyncMock(return_value={})
        selected.get_build_obj.return_value.hermetic = True
        non_payload.find_non_latest_rpms = AsyncMock(
            return_value={'x86_64': [('kernel-0:1-1.el9.x86_64', 'kernel-0:2-1.el9.x86_64', 'repo')]}
        )
        non_payload.get_image_meta().is_rpm_exempt.return_value = (False, None)
        non_payload.get_image_meta().get_konflux_network_mode.return_value = 'hermetic'
        non_payload.get_build_obj.return_value.hermetic = False
        runtime.get_for_release_image_metas.return_value = [selected.get_image_meta(), non_payload.get_image_meta()]
        self._set_payload_builds(cli, {'pod': selected})
        cli.payload_entries_for_arch['aarch64'] = cli.payload_entries_for_arch['x86_64']
        cli.payload_entries_for_arch['x86_64']['machine-os-content'] = rgp_cli.PayloadEntry(
            issues=[],
            dest_pullspec='quay.io/rhcos@sha256:selected',
            rhcos_build=MagicMock(spec=rgp_cli.RHCOSBuildInspector),
        )
        inspector = AssemblyInspector(runtime)
        inspector._release_build_record_inspectors = {'pod': candidate, 'non-payload': non_payload, 'missing': None}
        inspector.set_payload_entries(cli.payload_entries_for_arch)
        for arch in ('x86_64', 'aarch64'):
            self.assertIs(inspector.get_group_release_images(arch)['non-payload'], non_payload)
            self.assertIs(inspector.get_group_release_images(arch)['pod'], selected)
        inconsistent = AssemblyIssue('Inconsistent dependency', 'non-payload', AssemblyIssueCode.IMPERMISSIBLE)
        stop_ship = AssemblyIssue('Stop-ship RPM', 'non-payload', AssemblyIssueCode.UNSHIPPABLE_KERNEL)
        inspector.check_group_image_consistency = AsyncMock(
            side_effect=lambda build, _finder: [inconsistent] if build is non_payload else []
        )
        inspector.check_installed_rpms_in_image = Mock(
            side_effect=lambda _name, build, _finder: [stop_ship] if build is non_payload else []
        )

        await cli.detect_non_latest_rpms(inspector)
        await cli.detect_inconsistent_images(inspector)
        cli.detect_installed_rpms_issues(inspector)
        cli.detect_hermetic_mismatches(inspector)

        for name, build in [('pod', selected), ('non-payload', non_payload)]:
            build.find_non_latest_rpms.assert_awaited_once_with(
                *(() if system == 'brew' else (cli.package_rpm_finder,))
            )
            inspector.check_group_image_consistency.assert_any_await(build, cli.package_rpm_finder)
            inspector.check_installed_rpms_in_image.assert_any_call(name, build, cli.package_rpm_finder)
        self.assertEqual(inspector.check_group_image_consistency.await_count, 2)
        self.assertEqual(inspector.check_installed_rpms_in_image.call_count, 2)
        candidate.find_non_latest_rpms.assert_not_called()
        expected_codes = [AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD, inconsistent.code, stop_ship.code]
        if system == 'konflux':
            expected_codes.append(AssemblyIssueCode.MISMATCHED_NETWORK_MODE)
        self.assertEqual([issue.code for issue in cli.assembly_issues], expected_codes)
        self.assertEqual(cli._get_image_build_inspectors(inspector, payload_only=True), [('pod', selected)])
        self.assertFalse(cli.summarize_issue_permits(inspector)[0])

    async def test_image_validation_checks_selected_public_fallback_once(self):
        cli = rgp_cli.GenPayloadCli(
            runtime=MagicMock(build_system='konflux', group_config=Model({'rhcos': {'from_art': True}}))
        )
        selected = self._make_sibling_inspector('https://github.com/openshift/repo.git', 'public', 'image-a')
        selected.get_build_obj.return_value.hermetic = True
        selected.get_image_meta().get_konflux_network_mode.return_value = 'hermetic'
        selected.find_non_latest_rpms = AsyncMock(return_value={})
        self._set_payload_builds(cli, {'image-a': selected})
        cli.payload_entries_for_arch['aarch64'] = cli.payload_entries_for_arch['x86_64']
        inspector = MagicMock(spec=AssemblyInspector)
        candidate = self._make_sibling_inspector('https://github.com/openshift/repo.git', 'latest', 'image-a')
        inspector.get_group_release_images.return_value = {'image-a': candidate}
        inspector.does_permit_all.return_value = False
        inspector.check_group_image_consistency = AsyncMock(return_value=[])
        inspector.check_installed_rpms_in_image.return_value = []

        await cli.detect_non_latest_rpms(inspector)
        await cli.detect_inconsistent_images(inspector)
        cli.detect_installed_rpms_issues(inspector)
        cli.detect_hermetic_mismatches(inspector)

        selected.find_non_latest_rpms.assert_awaited_once_with(cli.package_rpm_finder)
        inspector.check_group_image_consistency.assert_awaited_once_with(selected, cli.package_rpm_finder)
        inspector.check_installed_rpms_in_image.assert_called_once_with('image-a', selected, cli.package_rpm_finder)
        candidate.find_non_latest_rpms.assert_not_called()
        self.assertEqual(cli.assembly_issues, [])

    async def test_assembly_validation_inspects_dtk_replacement_and_attaches_issues(self):
        runtime = MagicMock(
            assembly_type=AssemblyTypes.STANDARD,
            build_system='konflux',
            group_config=Model({'rhcos': {'from_art': True}}),
        )
        runtime.rpm_metas.return_value = []
        cli = rgp_cli.GenPayloadCli(runtime)
        old = self._make_sibling_inspector('https://github.com/openshift/dtk.git', 'old', 'driver-toolkit')
        new = self._make_sibling_inspector('https://github.com/openshift/dtk.git', 'new', 'driver-toolkit')
        new.get_nvr.return_value = 'driver-toolkit-v1.0-2'
        new.get_build_obj.return_value.hermetic = True
        self._set_payload_builds(cli, {'driver-toolkit': old})
        cli.detect_extend_payload_entry_issues = AsyncMock(
            side_effect=lambda _inspector: self._set_payload_builds(cli, {'driver-toolkit': new})
        )
        issue = AssemblyIssue('Selected DTK RPM mismatch', 'driver-toolkit', AssemblyIssueCode.IMPERMISSIBLE)
        inspector = MagicMock(spec=AssemblyInspector)
        inspector.get_group_release_images.return_value = {'driver-toolkit': old}
        inspector.check_group_image_consistency = AsyncMock(return_value=[issue])
        inspector.check_installed_rpms_in_image.return_value = []
        inspector.does_permit.return_value = False
        cli.payload_generator.check_nightlies_consistency = AsyncMock(return_value=[])

        permitted, _ = await cli.generate_assembly_issues_report(inspector)

        self.assertFalse(permitted)
        inspector.check_group_image_consistency.assert_awaited_once_with(new, cli.package_rpm_finder)
        self.assertEqual(cli.payload_entries_for_arch['x86_64']['driver-toolkit'].issues, [issue])
        old.find_non_latest_rpms.assert_not_called()

    @parameterized.expand(
        [
            (f'{name}-{system}', config, system)
            for name, config in [('missing', {}), ('unset', {'rhcos': {}}), ('false', {'rhcos': {'from_art': False}})]
            for system in ('brew', 'konflux')
        ]
    )
    async def test_legacy_image_validation_uses_group_builds(self, _name, config, system):
        runtime = MagicMock(build_system=system, group_config=Model(config))
        runtime.rpm_metas.return_value = []
        cli = rgp_cli.GenPayloadCli(runtime)
        group_builds = {}
        for name, is_payload in [('payload-image', True), ('non-payload-image', False)]:
            build = self._make_sibling_inspector(
                'https://github.com/openshift/repo.git', 'group', name, is_payload=is_payload
            )
            build.get_image_meta().get_konflux_network_mode.return_value = 'hermetic'
            build.get_build_obj.return_value.hermetic = False
            build.find_non_latest_rpms = AsyncMock(
                return_value={'x86_64': [('kernel-0:1-1.el9.x86_64', 'kernel-0:2-1.el9.x86_64', 'repo')]}
            )
            build.get_image_meta().is_rpm_exempt.return_value = (False, None)
            group_builds[name] = build
        selected = self._make_sibling_inspector('https://github.com/openshift/repo.git', 'selected', 'payload-image')
        self._set_payload_builds(cli, {'payload-image': selected})
        cli._iter_payload_entry_sets = Mock(side_effect=AssertionError('Legacy checks must use group builds'))
        inspector = MagicMock(spec=AssemblyInspector)
        inspector.get_group_release_images.return_value = {**group_builds, 'missing-build': None}
        inspector.does_permit_all.return_value = False
        inspector.check_group_image_consistency = AsyncMock(return_value=[])
        inspector.check_installed_rpms_in_image.return_value = []
        cli.payload_generator.find_mismatched_siblings = Mock(return_value=[])

        cli.detect_mismatched_siblings(inspector)
        cli.detect_rpm_image_sibling_mismatch(inspector)
        await cli.detect_non_latest_rpms(inspector)
        await cli.detect_inconsistent_images(inspector)
        cli.detect_installed_rpms_issues(inspector)
        cli.detect_hermetic_mismatches(inspector)

        cli.payload_generator.find_mismatched_siblings.assert_called_once_with([group_builds['payload-image']])
        self.assertEqual(inspector.check_group_image_consistency.await_count, 2)
        for name, build in group_builds.items():
            build.find_non_latest_rpms.assert_awaited_once_with(
                *(() if system == 'brew' else (cli.package_rpm_finder,))
            )
            inspector.check_group_image_consistency.assert_any_await(build, cli.package_rpm_finder)
            inspector.check_installed_rpms_in_image.assert_any_call(name, build, cli.package_rpm_finder)
        self.assertEqual(
            [issue.component for issue in cli.assembly_issues],
            list(group_builds) * (2 if system == 'konflux' else 1),
        )

    @parameterized.expand(
        [
            (f'{name}-{system}', config, system)
            for name, config in [('missing', {}), ('unset', {'rhcos': {}}), ('false', {'rhcos': {'from_art': False}})]
            for system in ('brew', 'konflux')
        ]
        + [('art-konflux', {'rhcos': {'from_art': True}}, 'konflux')]
    )
    async def test_assembly_validation_preserves_legacy_check_order(self, _name, config, system):
        runtime = MagicMock(build_system=system, assembly_type=AssemblyTypes.STREAM, group_config=Model(config))
        runtime.rpm_metas.return_value = []
        cli = rgp_cli.GenPayloadCli(runtime)
        inspector = MagicMock(spec=AssemblyInspector)
        events = []
        for name in (
            'detect_mismatched_siblings',
            'detect_rpm_image_sibling_mismatch',
            'detect_installed_rpms_issues',
            'detect_hermetic_mismatches',
        ):
            setattr(cli, name, Mock(side_effect=lambda _inspector, event=name: events.append(event)))
        for name in ('detect_non_latest_rpms', 'detect_inconsistent_images', 'detect_extend_payload_entry_issues'):
            setattr(cli, name, AsyncMock(side_effect=lambda _inspector, event=name: events.append(event)))
        cli.collect_assembly_build_ids = Mock(return_value=set())
        cli.payload_generator.check_nightlies_consistency = AsyncMock(return_value=[])
        cli.summarize_issue_permits = Mock(return_value=(True, {}))

        await cli.generate_assembly_issues_report(inspector)

        expected = [
            'detect_mismatched_siblings',
            'detect_rpm_image_sibling_mismatch',
            'detect_non_latest_rpms',
            'detect_inconsistent_images',
            'detect_installed_rpms_issues',
            'detect_hermetic_mismatches',
        ]
        if config.get('rhcos', {}).get('from_art', False):
            expected.insert(0, 'detect_extend_payload_entry_issues')
        else:
            expected.append('detect_extend_payload_entry_issues')
        self.assertEqual(events, expected)

    @parameterized.expand([('missing', {}), ('unset', {'rhcos': {}}), ('false', {'rhcos': {'from_art': False}})])
    async def test_legacy_dtk_resolution_uses_and_updates_group_build_map(self, _name, config):
        config = {**config, 'rhcos': {**config.get('rhcos', {}), 'require_consistency': {'driver-toolkit': ['kernel']}}}
        runtime = MagicMock(build_system='konflux', assembly_type=AssemblyTypes.STREAM, group_config=Model(config))
        cli = rgp_cli.GenPayloadCli(runtime)
        old_build, replacement = Mock(), Mock()
        group_builds = {'driver-toolkit': old_build, 'missing-build': None}
        inspector = MagicMock(spec=AssemblyInspector)
        inspector.get_group_release_images.return_value = group_builds
        selected = self._make_sibling_inspector('https://github.com/openshift/dtk.git', 'selected', 'driver-toolkit')
        self._set_payload_builds(cli, {'driver-toolkit': selected})
        rhcos_build = Mock()
        cli.payload_entries_for_arch['x86_64']['machine-os-content'] = rgp_cli.PayloadEntry(
            issues=[], dest_pullspec='quay.io/rhcos@sha256:legacy', rhcos_build=rhcos_build
        )
        issue = AssemblyIssue('kernel mismatch', 'driver-toolkit', AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT)
        cli.detect_rhcos_issues = AsyncMock()
        cli.detect_rhcos_inconsistent_rpms = Mock()
        cli.detect_rhcos_kernel_inconsistencies = Mock()
        cli.payload_generator.find_rhcos_payload_rpm_inconsistencies = Mock(return_value=[issue])

        async def replace_dtk(issues, build, builds, requirements):
            self.assertIs(builds, group_builds)
            builds['driver-toolkit'] = replacement
            return []

        cli._try_resolve_dtk_mismatch = AsyncMock(side_effect=replace_dtk)

        await cli.detect_extend_payload_entry_issues(inspector)

        self.assertIs(cli.payload_generator.find_rhcos_payload_rpm_inconsistencies.call_args.args[1], group_builds)
        self.assertIs(inspector.get_group_release_images()['driver-toolkit'], replacement)
        cli._try_resolve_dtk_mismatch.assert_awaited_once()
        cli.detect_rhcos_issues.assert_awaited_once()
        cli.detect_rhcos_kernel_inconsistencies.assert_called_once()
        self.assertEqual(cli.assembly_issues, [])

    @parameterized.expand(
        [
            (f'{name}-{source}', tags, from_art)
            for name, tags in [
                (
                    'configured',
                    ['rhel-coreos', 'rhel-coreos-extensions', 'rhel-coreos-10', 'rhel-coreos-10-extensions'],
                ),
                ('custom', ['custom-node', 'custom-extensions']),
                ('default', None),
            ]
            for source, from_art in [('unset', None), ('false', False), ('art', True)]
        ]
    )
    def test_find_payload_entries_resolves_rhcos_without_inspecting_group_builds(
        self, _name, configured_tags, from_art
    ):
        tags = configured_tags if configured_tags is not None else ['machine-os-content']
        group_config = {'rhcos': {'payload_tags': [{'name': tag} for tag in tags]}} if configured_tags else {}
        if from_art is not None:
            group_config.setdefault('rhcos', {})['from_art'] = from_art
        runtime = MagicMock(group_config=Model(group_config))
        inspector = MagicMock(runtime=runtime)
        builds = {}
        images = {}
        for tag in ['pod', *tags]:
            image = MagicMock(is_payload=True)
            image.get_payload_tag_info.return_value = tag
            image.get_arches.return_value = ['x86_64']
            build = MagicMock()
            if tag in tags:
                build.get_image_inspector.side_effect = OSError('RHCOS group build must not be inspected')
            images[f'image-{tag}'] = image
            builds[f'image-{tag}'] = build
        runtime.image_map = images
        inspector.get_group_release_images.return_value = builds
        rhcos_build = inspector.get_rhcos_build.return_value
        rhcos_build.get_container_pullspec.side_effect = lambda container: f'quay.io/rhcos@sha256:{container.name}'

        entries, issues = rgp_cli.PayloadGenerator(runtime).find_payload_entries(
            inspector, 'x86_64', 'quay.io/destination', registry_config='/tmp/registry.json'
        )

        self.assertEqual(set(entries), {'pod', *tags})
        self.assertEqual(issues, [])
        builds['image-pod'].get_image_inspector.assert_called_once_with('x86_64')
        self.assertIs(entries['pod'].image_inspector, builds['image-pod'].get_image_inspector.return_value)
        inspector.get_group_release_images.assert_called_once_with(*(('x86_64',) if from_art else ()))
        inspector.get_rhcos_build.assert_called_once_with('x86_64', registry_config='/tmp/registry.json')
        for tag in tags:
            builds[f'image-{tag}'].get_image_inspector.assert_not_called()
            self.assertIs(entries[tag].rhcos_build, rhcos_build)
            self.assertEqual(entries[tag].dest_pullspec, f'quay.io/rhcos@sha256:{tag}')

    @parameterized.expand(['amd64', 'arm64'])
    @patch('doozerlib.cli.release_gen_payload.exectools.cmd_gather_async')
    async def test_reference_nightly_preserves_selected_tags_and_excluded_arches(self, arch, command):
        runtime = MagicMock(
            assembly='rc.2',
            build_system='konflux',
            registry_config=None,
            group_config=Model({'rhcos': {'from_art': True}}),
            releases_config=Model({}),
        )
        runtime.get_minor_version.return_value = '5.1'
        pod = self._make_sibling_inspector('https://github.com/openshift/pod.git', 'pod', 'pod')
        arm = self._make_sibling_inspector('https://github.com/openshift/arm.git', 'arm', 'arm-only')
        pod.get_image_meta().get_payload_tag_info.return_value = 'pod'
        pod.get_image_meta().get_arches.return_value = ['x86_64', 'aarch64']
        arm.get_image_meta().get_payload_tag_info.return_value = 'arm-only'
        arm.get_image_meta().get_arches.return_value = ['aarch64']
        for build in (pod, arm):
            image = build.get_image_inspector.return_value
            image.get_digest.return_value = f'sha256:{build.get_image_meta().distgit_key}'
            image.get_image_meta.return_value = build.get_image_meta()
            image.get_build_inspector.return_value = build
        runtime.image_map = {'pod': pod.get_image_meta(), 'arm-only': arm.get_image_meta()}
        runtime.get_for_release_image_metas.return_value = list(runtime.image_map.values())
        inspector = AssemblyInspector(runtime)
        inspector._release_build_record_inspectors = {'pod': pod, 'arm-only': arm}
        generator = rgp_cli.PayloadGenerator(runtime)
        with patch.object(generator, '_find_rhcos_payload_entries', return_value=({}, [])):
            entries, _ = generator.find_payload_entries(inspector, 'x86_64', '')
            self.assertIs(entries['arm-only'], entries['pod'])
            inspector.set_payload_entries({'x86_64': entries})
            command.return_value = (
                0,
                json.dumps(
                    {
                        'references': {
                            'spec': {
                                'tags': [
                                    {'name': tag, 'from': {'name': f'quay.io/reference@sha256:{digest}'}}
                                    for tag, digest in [
                                        ('pod', 'pod'),
                                        ('arm-only', 'pod' if arch == 'amd64' else 'arm-only'),
                                    ]
                                ]
                            }
                        }
                    }
                ),
                '',
            )

            issues = await generator._check_nightly_consistency(inspector, '5.1.0-0.nightly-2026-12-15-080847', arch)

        self.assertEqual(issues, [])

    @patch('doozerlib.cli.release_gen_payload.exectools.cmd_gather_async')
    @patch.object(rgp_cli.PayloadGenerator, 'find_payload_entries')
    async def test_reference_nightly_checks_art_rhcos_and_other_images(self, find_entries, command):
        tags = ['rhel-coreos', 'rhel-coreos-extensions', 'rhel-coreos-10', 'rhel-coreos-10-extensions']
        nightly = '5.1.0-0.nightly-2026-12-15-080847'
        command.return_value = (
            0,
            json.dumps(
                {
                    'references': {
                        'spec': {
                            'tags': [
                                {'name': tag, 'from': {'name': f'quay.io/reference@sha256:{tag}'}}
                                for tag in [*tags, 'cluster-version-operator']
                            ]
                        }
                    }
                }
            ),
            '',
        )
        cases = [
            (True, None, False, False, set(tags)),
            (False, None, False, False, set(tags)),
            (None, None, False, False, set(tags)),
            (True, 'rhel-coreos', False, False, set(tags)),
            (True, None, True, False, {*tags, 'cluster-version-operator'}),
            (True, None, False, True, set()),
        ]
        for from_art, pinned_tag, image_mismatch, rhcos_matches, mismatched_tags in cases:
            with self.subTest(
                from_art=from_art, pinned_tag=pinned_tag, image_mismatch=image_mismatch, rhcos_matches=rhcos_matches
            ):
                rhcos_config = {'payload_tags': [{'name': tag, 'primary': tag == 'rhel-coreos'} for tag in tags]}
                if from_art is not None:
                    rhcos_config['from_art'] = from_art
                runtime = MagicMock(
                    assembly='rc.2',
                    build_system='konflux',
                    registry_config=None,
                    group_config=Model({'rhcos': rhcos_config}),
                    releases_config=Model({'releases': {'rc.2': {'assembly': {'type': 'candidate'}}}}),
                )
                runtime.get_minor_version.return_value = '5.1'
                inspector = AssemblyInspector(runtime)
                if pinned_tag:
                    inspector.assembly_rhcos_config = Model(
                        {pinned_tag: {'images': {'x86_64': 'quay.io/pinned@sha256:pinned'}}}
                    )
                rhcos_build = MagicMock()
                rhcos_build.get_container_digest.side_effect = lambda container: (
                    f'sha256:{container.name}' if rhcos_matches else 'sha256:different'
                )
                entries = {tag: rgp_cli.PayloadEntry([], '', rhcos_build=rhcos_build) for tag in tags}
                image = MagicMock()
                image.get_digest.return_value = (
                    'sha256:changed' if image_mismatch else 'sha256:cluster-version-operator'
                )
                entries['cluster-version-operator'] = rgp_cli.PayloadEntry([], '', image_inspector=image)
                find_entries.return_value = entries, []

                issues = await rgp_cli.PayloadGenerator()._check_nightly_consistency(inspector, nightly, 'amd64')

                self.assertEqual(len(issues), len(mismatched_tags))
                for tag in mismatched_tags:
                    self.assertTrue(any(f'contains {tag} sha ' in issue.msg for issue in issues))
                self.assertTrue(all(issue.code == AssemblyIssueCode.IMPERMISSIBLE for issue in issues))

    @patch('doozerlib.rhcos.RHCOSBuildFinder.rhel_build_meta_layered', return_value=[])
    @patch('artcommonlib.rhcos.oc_image_info__cached')
    @patch('artcommonlib.exectools.cmd_assert')
    def test_layered_art_assembly_reports_missing_containers(self, command, image_info, rhel_metadata):
        image_info.return_value = json.dumps(
            {'config': {'config': {'Labels': {'coreos.build.manifest-list-tag': '5.1-9.8-202612171000-node-image'}}}}
        )
        tags = ['rhel-coreos', 'rhel-coreos-extensions', 'rhel-coreos-10', 'rhel-coreos-10-extensions']
        nightly = '5.1.0-0.nightly-2026-12-15-080847'
        runtime = MagicMock(
            assembly='rc.2',
            assembly_type=AssemblyTypes.CANDIDATE,
            build_system='konflux',
            releases_config=Model(
                {
                    'releases': {
                        'rc.2': {
                            'assembly': {'type': 'candidate', 'basis': {'reference_releases': {'x86_64': nightly}}}
                        }
                    }
                }
            ),
            group_config=Model(
                {
                    'rhcos': {
                        'from_art': True,
                        'layered_rhcos': True,
                        'payload_tags': [{'name': tag, 'primary': tag == 'rhel-coreos'} for tag in tags],
                    }
                }
            ),
        )
        runtime.get_minor_version.return_value = '5.1'
        missing_cases = [
            (),
            ('rhel-coreos-extensions',),
            ('rhel-coreos-10-extensions',),
            ('rhel-coreos-extensions', 'rhel-coreos-10-extensions'),
            ('rhel-coreos-10', 'rhel-coreos-10-extensions'),
        ]
        for missing in missing_cases:
            with self.subTest(missing=missing):
                pullspecs = {tag: f'quay.io/rhcos@sha256:{tag}' for tag in tags if tag not in missing}
                extracted_images = []

                def run_command(cmd, **kwargs):
                    if isinstance(cmd, list):
                        self.assertEqual(
                            cmd,
                            [
                                'oc',
                                'adm',
                                'release',
                                'info',
                                f'registry.ci.openshift.org/ocp/release-5:{nightly}',
                                '-o=json',
                            ],
                        )
                        return json.dumps(
                            {
                                'references': {
                                    'spec': {
                                        'tags': [
                                            {'name': tag, 'from': {'name': pullspec}}
                                            for tag, pullspec in pullspecs.items()
                                        ]
                                    }
                                }
                            }
                        ), ''
                    args = shlex.split(cmd)
                    self.assertEqual(args[:3], ['oc', 'image', 'extract'])
                    pullspec = args[3].removesuffix('[-1]')
                    self.assertIn(pullspec, pullspecs.values())
                    extracted_images.append(pullspec)
                    source, destination = args[args.index('--path') + 1].split(':')
                    if source.endswith('/extensions.json'):
                        metadata = {'qemu-img': '1.0-1.el9.x86_64'}
                    else:
                        metadata = {'rpmdb.pkglist': [['kernel', '0', '1.0', '1.el9', 'x86_64']]}
                    Path(destination, Path(source).name).write_text(json.dumps(metadata))
                    return '', ''

                command.side_effect = run_command
                entries, issues = rgp_cli.PayloadGenerator._find_rhcos_payload_entries(
                    AssemblyInspector(runtime), 'x86_64'
                )
                self.assertEqual(set(entries), set(pullspecs))
                self.assertEqual({issue.component for issue in issues}, set(missing))
                self.assertTrue(all(issue.code == AssemblyIssueCode.MISSING_RHCOS_CONTAINER for issue in issues))
                self.assertEqual(set(extracted_images), set(pullspecs.values()))
                build = entries['rhel-coreos'].rhcos_build
                self.assertIsInstance(build, rhcos.RHCOSBuildInspector)
                rpm_streams = {rpm[-1] for rpm in build.get_os_metadata_rpm_list()}
                self.assertIn('rhel-coreos', rpm_streams)
                self.assertEqual('rhel-coreos-10' in rpm_streams, 'rhel-coreos-10' in pullspecs)

    def test_find_rhcos_payload_entries(self):
        rhcos_build = MagicMock()
        assembly_inspector = MagicMock()
        assembly_inspector.get_rhcos_build.return_value = rhcos_build
        assembly_inspector.runtime.group_config = Model(
            {
                'rhcos': {
                    'payload_tags': [
                        dict(name="spam", build_metadata_tag="eggs", primary=True),
                        dict(name="foo", build_metadata_tag="bar"),
                    ]
                }
            }
        )

        # test when a primary container is missing from rhcos build
        rhcos_build.get_container_pullspec.side_effect = [
            RhcosMissingContainerException("primary missing"),
            "somereg/somerepo@sha256:somesum",
        ]
        rhcos_entries, issues = rgp_cli.PayloadGenerator._find_rhcos_payload_entries(assembly_inspector, "arch")
        self.assertNotIn("spam", rhcos_entries)
        self.assertIn("foo", rhcos_entries)
        self.assertEqual(issues[0].code, AssemblyIssueCode.IMPERMISSIBLE)

        # test when a non-primary container is missing from rhcos build
        rhcos_build.get_container_pullspec.side_effect = [
            "somereg/somerepo@sha256:somesum",
            RhcosMissingContainerException("non-primary missing"),
        ]
        rhcos_entries, issues = rgp_cli.PayloadGenerator._find_rhcos_payload_entries(assembly_inspector, "arch")
        self.assertIn("spam", rhcos_entries)
        self.assertNotIn("foo", rhcos_entries)
        self.assertEqual(issues[0].code, AssemblyIssueCode.MISSING_RHCOS_CONTAINER)

        # test when no container is missing from rhcos build
        rhcos_build.get_container_pullspec.side_effect = [
            "somereg/somerepo@sha256:somesum",
            "somereg/somerepo@sha256:someothersum",
        ]
        rhcos_entries, issues = rgp_cli.PayloadGenerator._find_rhcos_payload_entries(assembly_inspector, "arch")
        self.assertEqual([], issues)
        self.assertEqual(2, len(rhcos_entries))

    def test_normalize_rhcos_consistency_config_flat(self):
        """Flat {distgit_key: [pkg]} format is wrapped under the rhel-coreos stream key."""
        flat = {"driver-toolkit": ["kernel"]}
        result = rgp_cli.PayloadGenerator.normalize_rhcos_consistency_config(flat)
        self.assertEqual({"rhel-coreos": {"driver-toolkit": ["kernel"]}}, result)

    def test_normalize_rhcos_consistency_config_nested(self):
        """Stream-keyed nested format passes through unchanged."""
        nested = {
            "rhel-coreos": {"driver-toolkit": ["kernel"]},
            "rhel-coreos-10": {"driver-toolkit-rhel10": ["kernel"]},
        }
        result = rgp_cli.PayloadGenerator.normalize_rhcos_consistency_config(nested)
        self.assertEqual(nested, result)

    def test_normalize_rhcos_consistency_config_empty(self):
        """Empty or None input returns an empty dict."""
        self.assertEqual({}, rgp_cli.PayloadGenerator.normalize_rhcos_consistency_config({}))
        self.assertEqual({}, rgp_cli.PayloadGenerator.normalize_rhcos_consistency_config(None))

    def test_normalize_rhcos_consistency_config_mixed_raises(self):
        """Mixed list and dict values raise ValueError."""
        mixed = {"driver-toolkit": ["kernel"], "rhel-coreos-10": {"driver-toolkit-rhel10": ["kernel"]}}
        with self.assertRaises(ValueError):
            rgp_cli.PayloadGenerator.normalize_rhcos_consistency_config(mixed)

    @patch.object(rgp_cli.PayloadGenerator, "validate_pkg_consistency_req", return_value=None)
    def test_find_rhcos_payload_rpm_inconsistencies_legacy_flat_still_works(self, validate_mock):
        """Flat require_consistency config is treated as rhel-coreos stream; RHEL9 RPMs are used."""
        rhcos_build = MagicMock()
        rhcos_build.runtime.logger = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhel-coreos"),
        ]
        payload_bri = {"test-image": MagicMock()}
        pg = rgp_cli.PayloadGenerator(runtime=MagicMock())
        flat_config = {"test-image": ["kernel"]}

        issues = pg.find_rhcos_payload_rpm_inconsistencies(
            rhcos_build,
            payload_bri,
            flat_config,
        )

        self.assertEqual([], issues)
        validate_mock.assert_called_once()
        _, _, _, rhcos_rpm_vrs, _, _ = validate_mock.call_args[0]
        self.assertEqual(
            {"kernel-core": "5.14.0-427.116.1.el9_4", "kernel": "5.14.0-427.116.1.el9_4"},
            rhcos_rpm_vrs,
        )

    def test_find_rhcos_payload_rpm_inconsistencies_rhel10_stream_checked(self):
        """RHEL10 stream config uses the rhel-coreos-10 RPM dict, not the RHEL9 one."""
        rhcos_build = MagicMock()
        rhcos_build.runtime.logger = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel-core", 0, "6.12.0", "100.el10", "x86_64", "rhel-coreos-10"),
        ]
        payload_bri = {"test-image-rhel10": MagicMock()}
        pg = rgp_cli.PayloadGenerator(runtime=MagicMock())
        nested_config = {
            "rhel-coreos-10": {"test-image-rhel10": ["kernel"]},
        }
        mismatch_issue = AssemblyIssue(
            "RHCOS and 'test-image-rhel10' should use the same build of package 'kernel'",
            "test-image-rhel10",
            AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
        )

        with patch.object(
            rgp_cli.PayloadGenerator,
            "validate_pkg_consistency_req",
            return_value=mismatch_issue,
        ) as validate_mock:
            issues = pg.find_rhcos_payload_rpm_inconsistencies(
                rhcos_build,
                payload_bri,
                nested_config,
            )

        self.assertEqual(1, len(issues))
        self.assertEqual(AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT, issues[0].code)
        validate_mock.assert_called_once()
        _, _, _, rhcos_rpm_vrs, _, _ = validate_mock.call_args[0]
        self.assertEqual({"kernel-core": "6.12.0-100.el10"}, rhcos_rpm_vrs)

    @patch.object(rgp_cli.PayloadGenerator, "validate_pkg_consistency_req")
    def test_find_rhcos_payload_rpm_inconsistencies_missing_stream_no_issue(self, validate_mock):
        """When the RHCOS build has no RHEL10 RPMs, rhel-coreos-10 checks are skipped silently."""
        rhcos_build = MagicMock()
        rhcos_build.runtime.logger = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhel-coreos"),
        ]
        payload_bri = {"test-image-rhel10": MagicMock()}
        pg = rgp_cli.PayloadGenerator(runtime=MagicMock())
        nested_config = {
            "rhel-coreos-10": {"test-image-rhel10": ["kernel"]},
        }

        issues = pg.find_rhcos_payload_rpm_inconsistencies(
            rhcos_build,
            payload_bri,
            nested_config,
        )

        self.assertEqual([], issues)
        validate_mock.assert_not_called()

    @patch.object(rgp_cli.PayloadGenerator, "validate_pkg_consistency_req", return_value=None)
    def test_find_rhcos_payload_rpm_inconsistencies_pre_ocp5_flat_config_no_issues(self, validate_mock):
        """Pre-5.0 branch: flat require_consistency, RHEL9-only RHCOS RPMs, versions match."""
        rhcos_build = MagicMock()
        rhcos_build.runtime.logger = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhel-coreos"),
        ]
        payload_bri = {"test-image": MagicMock()}
        pg = rgp_cli.PayloadGenerator(runtime=MagicMock())

        issues = pg.find_rhcos_payload_rpm_inconsistencies(
            rhcos_build,
            payload_bri,
            {"test-image": ["kernel"]},
        )

        self.assertEqual([], issues)
        validate_mock.assert_called_once()
        # RHEL9-only RPMs must be used — no RHEL10 dict constructed
        _, _, _, rhcos_rpm_vrs, _, _ = validate_mock.call_args[0]
        self.assertIn("kernel", rhcos_rpm_vrs)
        self.assertEqual("5.14.0-427.116.1.el9_4", rhcos_rpm_vrs["kernel"])

    @patch.object(
        rgp_cli.PayloadGenerator,
        "validate_pkg_consistency_req",
        return_value=AssemblyIssue(
            "RHCOS and 'test-image' should use the same build of package 'kernel'",
            "test-image",
            AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
        ),
    )
    def test_find_rhcos_payload_rpm_inconsistencies_pre_ocp5_flat_config_mismatch(self, validate_mock):
        """Pre-5.0 branch: flat require_consistency, RHEL9-only RHCOS RPMs, version mismatch raises issue."""
        rhcos_build = MagicMock()
        rhcos_build.runtime.logger = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhel-coreos"),
        ]
        payload_bri = {"test-image": MagicMock()}
        pg = rgp_cli.PayloadGenerator(runtime=MagicMock())

        issues = pg.find_rhcos_payload_rpm_inconsistencies(
            rhcos_build,
            payload_bri,
            {"test-image": ["kernel"]},
        )

        self.assertEqual(1, len(issues))
        self.assertEqual(AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT, issues[0].code)

    def test_find_rhcos_payload_rpm_inconsistencies_unknown_distgit_key(self):
        """A distgit key not in the payload raises an IMPERMISSIBLE AssemblyIssue."""
        rhcos_build = MagicMock()
        rhcos_build.runtime.logger = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhel-coreos"),
        ]
        pg = rgp_cli.PayloadGenerator(runtime=MagicMock())
        flat_config = {"missing-image": ["kernel"]}

        issues = pg.find_rhcos_payload_rpm_inconsistencies(
            rhcos_build,
            {},
            flat_config,
        )

        self.assertEqual(1, len(issues))
        self.assertEqual(AssemblyIssueCode.IMPERMISSIBLE, issues[0].code)
        self.assertEqual("missing-image", issues[0].component)

    # --- DTK mismatch resolution tests (ART-9750) ---

    async def test_try_resolve_dtk_mismatch_finds_matching_build(self):
        """When a DTK/RHCOS kernel mismatch is detected in a stream assembly on Konflux,
        the system should query KonfluxDB for a DTK build with a matching kernel and
        resolve the issue by swapping the build — including el_target/embargoed filtering
        in the query and proper pullspec/image_inspector updates in the payload entry."""
        from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxBuildRecord

        runtime = MagicMock()
        runtime.assembly = "stream"
        runtime.assembly_type = AssemblyTypes.STREAM
        runtime.build_system = 'konflux'
        runtime.group_config.vars.MAJOR = 4
        runtime.group_config.vars.MINOR = 17
        # image_map must provide the DTK metadata so el_target can be derived
        dtk_meta = MagicMock()
        dtk_meta.distgit_key = "driver-toolkit"
        dtk_meta.branch_el_target.return_value = 9
        runtime.image_map = {"driver-toolkit": dtk_meta}

        gpcli = rgp_cli.GenPayloadCli(runtime=runtime)
        gpcli.payload_entries_for_arch = {}

        # The consistency issue that would normally block the payload
        dtk_issue = AssemblyIssue(
            "RHCOS and 'driver-toolkit' should use the same build of package 'kernel', "
            "but rhcos has kernel-5.14.0-427.50.1.el9_4 and driver-toolkit has "
            "kernel-5.14.0-427.116.1.el9_4 in driver-toolkit-container-v4.17.0-1234",
            "driver-toolkit",
            AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
        )

        # RHCOS build with kernel version — includes an extension overlay
        # carrying a newer kernel-core that must be ignored so the base OS
        # version (427.50.1) is used for the DTK search.
        rhcos_build = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel", 0, "5.14.0", "427.50.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel-core", 0, "5.14.0", "427.50.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhcos-coreos-extensions"),
            ("kernel-rt-core", 0, "5.14.0", "427.50.1.el9_4", "x86_64", "rhcos-coreos-extensions"),
        ]

        assembly_inspector = MagicMock()
        # The payload build map (mutable dict)
        old_bri = MagicMock()
        old_bri.get_nvr.return_value = "driver-toolkit-container-v4.17.0-1234"
        payload_bri = {"driver-toolkit": old_bri}
        assembly_inspector.get_group_release_images.return_value = payload_bri

        cross_payload_requirements = {"driver-toolkit": ["kernel"]}

        # Create a matching KonfluxBuildRecord
        matching_record = KonfluxBuildRecord(
            name="driver-toolkit",
            group="openshift-4.17",
            assembly="stream",
            nvr="driver-toolkit-container-v4.17.0-999",
            outcome=KonfluxBuildOutcome.SUCCESS,
            installed_rpms=["kernel-devel-5.14.0-427.50.1.el9_4", "kernel-rt-devel-5.14.0-427.50.1.el9_4"],
            image_pullspec="quay.io/openshift-release-dev/ocp-v4.0-art-dev@sha256:matching",
            embargoed=False,
            el_target="el9",
        )

        # Mock KonfluxDb — capture the query kwargs so we can assert filters
        mock_konflux_db = MagicMock()
        captured_kwargs = {}

        async def mock_search(*args, **kwargs):
            captured_kwargs.update(kwargs)
            yield KonfluxBuildRecord(installed_rpms=["kernel-devel-5.14.0-427.50.1.el9_4"])
            yield matching_record

        mock_konflux_db.search_builds_by_fields = mock_search

        with (
            patch("artcommonlib.konflux.konflux_db.KonfluxDb", return_value=mock_konflux_db),
            patch.object(gpcli.payload_generator, "find_rhcos_payload_rpm_inconsistencies", return_value=[]),
        ):
            result = await gpcli._try_resolve_dtk_mismatch(
                [dtk_issue],
                rhcos_build,
                payload_bri,
                cross_payload_requirements,
            )

        # The DTK issue should be resolved (no issues returned from re-check)
        self.assertEqual([], result)
        # The payload_bri should have been updated
        self.assertIs(payload_bri["driver-toolkit"].get_build_obj(), matching_record)

        # Verify the query included el_target but NOT embargoed (boolean
        # columns crash search_builds_by_fields's String-typed Column logic;
        # embargoed builds are filtered post-query instead).
        where = captured_kwargs.get("where", {})
        self.assertNotIn("embargoed", where)
        self.assertEqual(where.get("el_target"), "el9")
        self.assertEqual(where.get("assembly"), "stream")

    async def test_try_resolve_dtk_mismatch_ignores_build_from_another_assembly(self):
        """Preserve the mismatch when the only kernel match is in another assembly."""
        from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxBuildRecord

        runtime = MagicMock()
        runtime.assembly = "stream"
        runtime.assembly_type = AssemblyTypes.STREAM
        runtime.build_system = 'konflux'
        runtime.group_config.vars.MAJOR = 4
        runtime.group_config.vars.MINOR = 17
        dtk_meta = MagicMock()
        dtk_meta.branch_el_target.return_value = 9
        runtime.image_map = {"driver-toolkit": dtk_meta}

        gpcli = rgp_cli.GenPayloadCli(runtime=runtime)
        gpcli.payload_entries_for_arch = {}

        dtk_issue = AssemblyIssue(
            "RHCOS and 'driver-toolkit' mismatch",
            "driver-toolkit",
            AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
        )

        rhcos_build = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.50.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhcos-coreos-extensions"),
        ]

        assembly_inspector = MagicMock()
        old_bri = MagicMock()
        old_bri.get_nvr.return_value = "driver-toolkit-container-v4.17.0-1234"
        payload_bri = {"driver-toolkit": old_bri}
        assembly_inspector.get_group_release_images.return_value = payload_bri

        cross_payload_requirements = {"driver-toolkit": ["kernel"]}

        other_assembly_record = KonfluxBuildRecord(
            name="driver-toolkit",
            group="openshift-4.17",
            assembly="art20261210",
            nvr="driver-toolkit-container-v4.17.0-999",
            outcome=KonfluxBuildOutcome.SUCCESS,
            installed_rpms=["kernel-devel-5.14.0-427.50.1.el9_4"],
            el_target="el9",
            embargoed=False,
        )
        mock_konflux_db = MagicMock()

        async def mock_search(*, where, array_contains, limit):
            if where.get("assembly", other_assembly_record.assembly) == other_assembly_record.assembly:
                yield other_assembly_record

        mock_konflux_db.search_builds_by_fields = mock_search

        with (
            patch("artcommonlib.konflux.konflux_db.KonfluxDb", return_value=mock_konflux_db),
            patch.object(gpcli.payload_generator, "find_rhcos_payload_rpm_inconsistencies", return_value=[]),
        ):
            result = await gpcli._try_resolve_dtk_mismatch(
                [dtk_issue],
                rhcos_build,
                payload_bri,
                cross_payload_requirements,
            )

        self.assertEqual(result, [dtk_issue])
        self.assertIs(payload_bri["driver-toolkit"], old_bri)

    async def test_try_resolve_dtk_mismatch_non_dtk_issues_preserved(self):
        """Non-DTK consistency issues should be preserved regardless of DTK resolution."""
        from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxBuildRecord

        runtime = MagicMock()
        runtime.assembly_type = AssemblyTypes.STREAM
        runtime.build_system = 'konflux'
        runtime.group_config.vars.MAJOR = 4
        runtime.group_config.vars.MINOR = 17
        dtk_meta = MagicMock()
        dtk_meta.branch_el_target.return_value = 9
        runtime.image_map = {"driver-toolkit": dtk_meta}

        gpcli = rgp_cli.GenPayloadCli(runtime=runtime)
        gpcli.payload_entries_for_arch = {}

        # A non-DTK consistency issue (e.g. for some other image)
        other_issue = AssemblyIssue(
            "RHCOS and 'some-other-image' mismatch",
            "some-other-image",
            AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
        )
        # A DTK consistency issue
        dtk_issue = AssemblyIssue(
            "RHCOS and 'driver-toolkit' mismatch",
            "driver-toolkit",
            AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
        )

        rhcos_build = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.50.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhcos-coreos-extensions"),
        ]

        assembly_inspector = MagicMock()
        old_bri = MagicMock()
        old_bri.get_nvr.return_value = "driver-toolkit-container-v4.17.0-1234"
        payload_bri = {"driver-toolkit": old_bri}
        assembly_inspector.get_group_release_images.return_value = payload_bri

        cross_payload_requirements = {"driver-toolkit": ["kernel"]}

        # Create a matching record for the DTK issue
        matching_record = KonfluxBuildRecord(
            name="driver-toolkit",
            group="openshift-4.17",
            nvr="driver-toolkit-container-v4.17.0-999",
            outcome=KonfluxBuildOutcome.SUCCESS,
            installed_rpms=["kernel-devel-5.14.0-427.50.1.el9_4"],
        )

        mock_konflux_db = MagicMock()

        async def mock_search(*args, **kwargs):
            yield matching_record

        mock_konflux_db.search_builds_by_fields = mock_search

        with (
            patch("artcommonlib.konflux.konflux_db.KonfluxDb", return_value=mock_konflux_db),
            patch.object(gpcli.payload_generator, "find_rhcos_payload_rpm_inconsistencies", return_value=[]),
        ):
            result = await gpcli._try_resolve_dtk_mismatch(
                [other_issue, dtk_issue],
                rhcos_build,
                payload_bri,
                cross_payload_requirements,
            )

        # Non-DTK issue should be preserved; DTK issue resolved
        self.assertEqual(1, len(result))
        self.assertEqual("some-other-image", result[0].component)

    @parameterized.expand([('legacy', None), ('public', ('x86_64', False)), ('private', ('x86_64', True))])
    async def test_try_resolve_dtk_mismatch_updates_pullspecs_and_inspector(self, _name, payload):
        """ART replacements affect one selected payload; legacy swaps update all payloads."""
        from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxBuildRecord

        runtime = MagicMock()
        runtime.assembly_type = AssemblyTypes.STREAM
        runtime.build_system = 'konflux'
        runtime.group_config.vars.MAJOR = 4
        runtime.group_config.vars.MINOR = 17
        dtk_meta = MagicMock()
        dtk_meta.distgit_key = "driver-toolkit"
        dtk_meta.branch_el_target.return_value = 9
        runtime.image_map = {"driver-toolkit": dtk_meta}

        gpcli = rgp_cli.GenPayloadCli(runtime=runtime)

        # Set up public and private payload entries for one arch
        old_image_inspector = MagicMock()
        old_image_inspector.get_digest.return_value = "sha256:olddigest"
        old_pub_entry = rgp_cli.PayloadEntry(
            issues=[],
            dest_pullspec="quay.io/pub-repo:sha256-olddigest",
            dest_manifest_list_pullspec="quay.io/pub-repo:sha256-oldmldigest",
            image_meta=dtk_meta,
            build_record_inspector=MagicMock(),
            image_inspector=old_image_inspector,
        )
        old_priv_entry = rgp_cli.PayloadEntry(
            issues=[],
            dest_pullspec="quay.io/priv-repo:sha256-olddigest",
            dest_manifest_list_pullspec="quay.io/priv-repo:sha256-oldmldigest",
            image_meta=dtk_meta,
            build_record_inspector=MagicMock(),
            image_inspector=old_image_inspector,
        )
        gpcli.payload_entries_for_arch = {arch: {"driver-toolkit": old_pub_entry} for arch in ('x86_64', 'aarch64')}
        gpcli.private_payload_entries_for_arch = {
            arch: {"driver-toolkit": old_priv_entry} for arch in ('x86_64', 'aarch64')
        }

        dtk_issue = AssemblyIssue(
            "RHCOS and 'driver-toolkit' mismatch",
            "driver-toolkit",
            AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
        )

        rhcos_build = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.50.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhcos-coreos-extensions"),
        ]

        assembly_inspector = MagicMock()
        old_bri = MagicMock()
        old_bri.get_nvr.return_value = "driver-toolkit-container-v4.17.0-1234"
        payload_bri = {"driver-toolkit": old_bri}
        assembly_inspector.get_group_release_images.return_value = payload_bri

        cross_payload_requirements = {"driver-toolkit": ["kernel"]}

        matching_record = KonfluxBuildRecord(
            name="driver-toolkit",
            group="openshift-4.17",
            nvr="driver-toolkit-container-v4.17.0-999",
            outcome=KonfluxBuildOutcome.SUCCESS,
            installed_rpms=["kernel-devel-5.14.0-427.50.1.el9_4"],
            image_pullspec="quay.io/openshift-release-dev/ocp-v4.0-art-dev@sha256:newbuild",
            embargoed=False,
            el_target="el9",
        )

        mock_konflux_db = MagicMock()

        async def mock_search(*args, **kwargs):
            yield matching_record

        mock_konflux_db.search_builds_by_fields = mock_search

        # Mock the new BRI's get_image_inspector to return an inspector with new digests
        new_image_inspector = MagicMock()
        new_image_inspector.get_digest.return_value = "sha256:newdigest"
        new_image_inspector.get_manifest_list_digest.return_value = "sha256:newmldigest"

        with (
            patch("artcommonlib.konflux.konflux_db.KonfluxDb", return_value=mock_konflux_db),
            patch.object(gpcli.payload_generator, "find_rhcos_payload_rpm_inconsistencies", return_value=[]),
            patch("doozerlib.cli.release_gen_payload.KonfluxBuildRecordInspector") as mock_bri_class,
        ):
            mock_new_bri = mock_bri_class.return_value
            mock_new_bri.get_nvr.return_value = matching_record.nvr
            mock_new_bri.get_image_inspector.return_value = new_image_inspector

            result = await gpcli._try_resolve_dtk_mismatch(
                [dtk_issue],
                rhcos_build,
                payload_bri,
                cross_payload_requirements,
                payload=payload,
            )

        # DTK issue should be resolved
        self.assertEqual([], result)

        for private, entries_for_arch, original in (
            (False, gpcli.payload_entries_for_arch, old_pub_entry),
            (True, gpcli.private_payload_entries_for_arch, old_priv_entry),
        ):
            for arch, entries in entries_for_arch.items():
                entry = entries['driver-toolkit']
                if payload is not None and payload != (arch, private):
                    self.assertIs(entry, original)
                    continue
                self.assertIn('sha256-newdigest', entry.dest_pullspec)
                self.assertIn('sha256-newmldigest', entry.dest_manifest_list_pullspec)
                self.assertIs(entry.image_inspector, new_image_inspector)
                self.assertIs(entry.build_record_inspector, mock_new_bri)
                self.assertIsNot(entry, original)

    async def test_try_resolve_dtk_mismatch_partial_arch_failure_aborts(self):
        """If any arch fails to resolve an image inspector, the entire swap
        must be aborted: payload_bri stays unchanged, no arch entries are
        modified, and the DTK issue is preserved."""
        from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxBuildRecord

        runtime = MagicMock()
        runtime.assembly_type = AssemblyTypes.STREAM
        runtime.build_system = 'konflux'
        runtime.group_config.vars.MAJOR = 4
        runtime.group_config.vars.MINOR = 17
        dtk_meta = MagicMock()
        dtk_meta.distgit_key = "driver-toolkit"
        dtk_meta.branch_el_target.return_value = 9
        runtime.image_map = {"driver-toolkit": dtk_meta}

        gpcli = rgp_cli.GenPayloadCli(runtime=runtime)

        # Two arches: x86_64 succeeds, aarch64 will fail
        old_x86_entry = rgp_cli.PayloadEntry(
            issues=[],
            dest_pullspec="quay.io/repo:sha256-oldx86",
            image_meta=dtk_meta,
            build_record_inspector=MagicMock(),
            image_inspector=MagicMock(),
        )
        old_arm_entry = rgp_cli.PayloadEntry(
            issues=[],
            dest_pullspec="quay.io/repo:sha256-oldarm",
            image_meta=dtk_meta,
            build_record_inspector=MagicMock(),
            image_inspector=MagicMock(),
        )
        old_x86_priv = rgp_cli.PayloadEntry(
            issues=[],
            dest_pullspec="quay.io/priv:sha256-oldx86",
            image_meta=dtk_meta,
            build_record_inspector=MagicMock(),
            image_inspector=MagicMock(),
        )
        gpcli.payload_entries_for_arch = {
            "x86_64": {"driver-toolkit": old_x86_entry},
            "aarch64": {"driver-toolkit": old_arm_entry},
        }
        gpcli.private_payload_entries_for_arch = {
            "x86_64": {"driver-toolkit": old_x86_priv},
        }

        dtk_issue = AssemblyIssue(
            "RHCOS and 'driver-toolkit' mismatch",
            "driver-toolkit",
            AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
        )

        rhcos_build = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.50.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhcos-coreos-extensions"),
        ]

        assembly_inspector = MagicMock()
        old_bri = MagicMock()
        old_bri.get_nvr.return_value = "driver-toolkit-container-v4.17.0-1234"
        payload_bri = {"driver-toolkit": old_bri}
        assembly_inspector.get_group_release_images.return_value = payload_bri

        cross_payload_requirements = {"driver-toolkit": ["kernel"]}

        matching_record = KonfluxBuildRecord(
            name="driver-toolkit",
            group="openshift-4.17",
            nvr="driver-toolkit-container-v4.17.0-999",
            outcome=KonfluxBuildOutcome.SUCCESS,
            installed_rpms=["kernel-devel-5.14.0-427.50.1.el9_4"],
            image_pullspec="quay.io/some@sha256:new",
            embargoed=False,
            el_target="el9",
        )

        mock_konflux_db = MagicMock()

        async def mock_search(*args, **kwargs):
            yield matching_record

        mock_konflux_db.search_builds_by_fields = mock_search

        # x86_64 inspector succeeds, aarch64 returns None
        good_inspector = MagicMock()
        good_inspector.get_digest.return_value = "sha256:newx86"
        good_inspector.get_manifest_list_digest.return_value = "sha256:newml"

        def side_effect_by_arch(arch):
            if arch == "x86_64":
                return good_inspector
            return None  # aarch64 fails

        with (
            patch("artcommonlib.konflux.konflux_db.KonfluxDb", return_value=mock_konflux_db),
            patch("doozerlib.cli.release_gen_payload.KonfluxBuildRecordInspector") as mock_bri_cls,
        ):
            mock_bri_cls.return_value.get_nvr.return_value = matching_record.nvr
            mock_bri_cls.return_value.get_image_inspector.side_effect = side_effect_by_arch

            result = await gpcli._try_resolve_dtk_mismatch(
                [dtk_issue],
                rhcos_build,
                payload_bri,
                cross_payload_requirements,
            )

        # The DTK issue must remain — swap was aborted
        self.assertEqual(1, len(result))
        self.assertEqual("driver-toolkit", result[0].component)

        # payload_bri must still point to the original build
        self.assertIs(payload_bri["driver-toolkit"], old_bri)

        # No arch entry (public or private) should have been modified
        self.assertIs(gpcli.payload_entries_for_arch["x86_64"]["driver-toolkit"], old_x86_entry)
        self.assertIs(gpcli.payload_entries_for_arch["aarch64"]["driver-toolkit"], old_arm_entry)
        self.assertIs(gpcli.private_payload_entries_for_arch["x86_64"]["driver-toolkit"], old_x86_priv)

    async def test_detect_extend_skips_dtk_resolution_for_non_stream(self):
        """detect_extend_payload_entry_issues must NOT call _try_resolve_dtk_mismatch
        when the assembly type is not STREAM."""
        runtime = MagicMock()
        runtime.assembly_type = AssemblyTypes.STANDARD  # Not stream
        runtime.build_system = 'konflux'
        runtime.group_config.rhcos.require_consistency = {"driver-toolkit": ["kernel"]}

        gpcli = rgp_cli.GenPayloadCli(runtime=runtime)
        gpcli.assembly_issues = []
        gpcli.privacy_modes = [False]

        # Set up a payload entry with an RHCOS build that triggers the consistency path
        rhcos_build = MagicMock()
        primary_container = "rhel-coreos"
        rhcos_entry = rgp_cli.PayloadEntry(issues=[], dest_pullspec="ps", rhcos_build=rhcos_build)
        gpcli.payload_entries_for_arch = {"x86_64": {primary_container: rhcos_entry}}
        gpcli.private_payload_entries_for_arch = {}

        assembly_inspector = MagicMock()

        # Consistency check returns an issue so the guard is the only thing stopping resolution
        dtk_issue = AssemblyIssue("mismatch", "driver-toolkit", AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT)

        with (
            patch("artcommonlib.rhcos.get_primary_container_name", return_value=primary_container),
            patch.object(gpcli, "detect_rhcos_issues", new_callable=AsyncMock),
            patch.object(gpcli, "detect_rhcos_kernel_inconsistencies"),
            patch.object(gpcli, "detect_rhcos_inconsistent_rpms"),
            patch.object(gpcli.payload_generator, "find_rhcos_payload_rpm_inconsistencies", return_value=[dtk_issue]),
            patch.object(gpcli, "_try_resolve_dtk_mismatch", new_callable=AsyncMock) as mock_resolve,
        ):
            await gpcli.detect_extend_payload_entry_issues(assembly_inspector)

        mock_resolve.assert_not_awaited()
        # The issue should still be recorded since resolution was skipped
        self.assertIn(dtk_issue, gpcli.assembly_issues)

    async def test_detect_extend_skips_dtk_resolution_for_brew(self):
        """detect_extend_payload_entry_issues must NOT call _try_resolve_dtk_mismatch
        when the build system is brew."""
        runtime = MagicMock()
        runtime.assembly_type = AssemblyTypes.STREAM
        runtime.build_system = 'brew'  # Not konflux
        runtime.group_config.rhcos.require_consistency = {"driver-toolkit": ["kernel"]}

        gpcli = rgp_cli.GenPayloadCli(runtime=runtime)
        gpcli.assembly_issues = []
        gpcli.privacy_modes = [False]

        rhcos_build = MagicMock()
        primary_container = "rhel-coreos"
        rhcos_entry = rgp_cli.PayloadEntry(issues=[], dest_pullspec="ps", rhcos_build=rhcos_build)
        gpcli.payload_entries_for_arch = {"x86_64": {primary_container: rhcos_entry}}
        gpcli.private_payload_entries_for_arch = {}

        assembly_inspector = MagicMock()
        dtk_issue = AssemblyIssue("mismatch", "driver-toolkit", AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT)

        with (
            patch("artcommonlib.rhcos.get_primary_container_name", return_value=primary_container),
            patch.object(gpcli, "detect_rhcos_issues", new_callable=AsyncMock),
            patch.object(gpcli, "detect_rhcos_kernel_inconsistencies"),
            patch.object(gpcli, "detect_rhcos_inconsistent_rpms"),
            patch.object(gpcli.payload_generator, "find_rhcos_payload_rpm_inconsistencies", return_value=[dtk_issue]),
            patch.object(gpcli, "_try_resolve_dtk_mismatch", new_callable=AsyncMock) as mock_resolve,
        ):
            await gpcli.detect_extend_payload_entry_issues(assembly_inspector)

        mock_resolve.assert_not_awaited()
        self.assertIn(dtk_issue, gpcli.assembly_issues)

    async def test_try_resolve_dtk_mismatch_no_dtk_in_config(self):
        """When the consistency config has no driver-toolkit entries,
        the method should return the issues unchanged."""
        runtime = MagicMock()
        runtime.assembly_type = AssemblyTypes.STREAM
        runtime.build_system = 'konflux'
        runtime.group_config.vars.MAJOR = 4
        runtime.group_config.vars.MINOR = 17

        gpcli = rgp_cli.GenPayloadCli(runtime=runtime)
        gpcli.payload_entries_for_arch = {}

        some_issue = AssemblyIssue(
            "RHCOS mismatch",
            "some-image",
            AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT,
        )

        rhcos_build = MagicMock()
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.50.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel-core", 0, "5.14.0", "427.116.1.el9_4", "x86_64", "rhel-coreos-10-extensions"),
        ]

        assembly_inspector = MagicMock()
        assembly_inspector.get_group_release_images.return_value = {}

        # Config without driver-toolkit
        cross_payload_requirements = {"some-image": ["kernel"]}

        result = await gpcli._try_resolve_dtk_mismatch(
            [some_issue],
            rhcos_build,
            {},
            cross_payload_requirements,
        )

        # Issues should pass through unchanged
        self.assertEqual(1, len(result))
        self.assertEqual("some-image", result[0].component)

    def test_dtk_compares_devel_to_boot_kernel_and_extensions(self):
        rt_release = "427.170.1.el9_4"
        standard_release = "427.168.1.el9_4"
        for test_name, extension, dtk_rpms, expected_failure in (
            (
                "userspace",
                ("python3-perf", "427.169.1.el9_4"),
                [f"kernel-devel-5.14.0-{standard_release}", f"kernel-rt-devel-5.14.0-{rt_release}"],
                None,
            ),
            (
                "standard kernel mismatch",
                ("python3-perf", "427.169.1.el9_4"),
                ["kernel-devel-5.14.0-427.167.1.el9_4", f"kernel-rt-devel-5.14.0-{rt_release}"],
                f"kernel-devel-5.14.0-{standard_release}",
            ),
            (
                "RT extension kernel mismatch",
                ("python3-perf", "427.169.1.el9_4"),
                [f"kernel-devel-5.14.0-{standard_release}", "kernel-rt-devel-5.14.0-427.167.1.el9_4"],
                f"kernel-rt-devel-5.14.0-{rt_release}",
            ),
            (
                "missing RT development RPM",
                ("python3-perf", "427.169.1.el9_4"),
                [f"kernel-devel-5.14.0-{standard_release}"],
                f"kernel-rt-devel-5.14.0-{rt_release}",
            ),
            (
                "extension modules mismatch",
                ("kernel-modules-extra", "427.169.1.el9_4"),
                [f"kernel-devel-5.14.0-{standard_release}", f"kernel-rt-devel-5.14.0-{rt_release}"],
                "kernel-devel-5.14.0-427.169.1.el9_4",
            ),
            (
                "duplicate devel versions",
                ("python3-perf", "427.169.1.el9_4"),
                [
                    f"kernel-devel-5.14.0-{standard_release}",
                    "kernel-devel-5.14.0-427.167.1.el9_4",
                    f"kernel-rt-devel-5.14.0-{rt_release}",
                ],
                f"kernel-devel-5.14.0-{standard_release}",
            ),
        ):
            with self.subTest(test_name):
                rhcos_build = MagicMock(brew_arch="x86_64")
                rhcos_build.get_os_metadata_rpm_list.return_value = [
                    ("kernel-core", 0, "5.14.0", standard_release, "x86_64", "rhel-coreos"),
                    ("kernel-rt-core", 0, "5.14.0", rt_release, "x86_64", "rhcos-coreos-extensions"),
                    (extension[0], 0, "5.14.0", extension[1], "x86_64", "rhcos-coreos-extensions"),
                ]
                bri = MagicMock(spec=KonfluxBuildRecordInspector)
                bri.get_build_obj.return_value.installed_rpms = dtk_rpms
                pg = rgp_cli.PayloadGenerator(runtime=MagicMock(build_system="konflux"))

                issues = pg.find_rhcos_payload_rpm_inconsistencies(
                    rhcos_build, {"driver-toolkit": bri}, {"driver-toolkit": ["kernel"]}
                )

                if expected_failure:
                    self.assertEqual(1, len(issues))
                    self.assertEqual(AssemblyIssueCode.FAILED_CONSISTENCY_REQUIREMENT, issues[0].code)
                    self.assertIn(expected_failure, issues[0].msg)
                else:
                    self.assertEqual([], issues)

    def test_dtk_only_checks_separate_legacy_rt_build_when_configured(self):
        rpm_list = [
            ("kernel-core", 0, "4.18.0", "372.32.1.el8_6", "x86_64", "rhel-coreos"),
            ("kernel-rt-core", 0, "4.18.0", "372.32.1.rt7.189.el8_6", "x86_64", "rhcos-coreos-extensions"),
        ]
        pg = rgp_cli.PayloadGenerator(runtime=MagicMock(build_system="konflux"))
        rhcos_build = MagicMock(brew_arch="x86_64")
        rhcos_build.get_os_metadata_rpm_list.return_value = rpm_list
        bri = MagicMock(spec=KonfluxBuildRecordInspector)
        bri.get_build_obj.return_value.installed_rpms = ["kernel-devel-4.18.0-372.32.1.el8_6"]

        payload = {"driver-toolkit": bri}
        self.assertEqual(
            [], pg.find_rhcos_payload_rpm_inconsistencies(rhcos_build, payload, {"driver-toolkit": ["kernel"]})
        )
        issues = pg.find_rhcos_payload_rpm_inconsistencies(
            rhcos_build, payload, {"driver-toolkit": ["kernel", "kernel-rt"]}
        )
        self.assertEqual(1, len(issues))
        self.assertIn("requires kernel-rt-devel-4.18.0-372.32.1.rt7.189.el8_6", issues[0].msg)

    def test_dtk_uses_arch_specific_brew_rpm_inventory_and_skips_64k(self):
        rhcos_build = MagicMock(brew_arch="aarch64")
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.168.1.el9_4", "aarch64", "rhel-coreos"),
            ("kernel-64k-core", 0, "5.14.0", "427.169.1.el9_4", "aarch64", "rhcos-coreos-extensions"),
        ]
        bri = MagicMock(spec=BrewBuildRecordInspector)
        bri.get_image_inspector.return_value.get_installed_rpm_dicts.return_value = [
            {"name": "kernel-devel", "version": "5.14.0", "release": "427.168.1.el9_4"},
        ]
        pg = rgp_cli.PayloadGenerator(runtime=MagicMock(build_system="brew"))

        issues = pg.find_rhcos_payload_rpm_inconsistencies(
            rhcos_build, {"driver-toolkit": bri}, {"driver-toolkit": ["kernel"]}
        )

        bri.get_image_inspector.assert_called_once_with("aarch64")
        self.assertEqual([], issues)

    def test_dtk_uses_the_configured_rhel_stream(self):
        rhcos_build = MagicMock(brew_arch="x86_64")
        rhcos_build.get_os_metadata_rpm_list.return_value = [
            ("kernel-core", 0, "5.14.0", "427.168.1.el9_4", "x86_64", "rhel-coreos"),
            ("kernel-core", 0, "6.12.0", "100.el10", "x86_64", "rhel-coreos-10"),
        ]
        bri = MagicMock(spec=KonfluxBuildRecordInspector)
        bri.get_build_obj.return_value.installed_rpms = ["kernel-devel-6.12.0-100.el10"]
        pg = rgp_cli.PayloadGenerator(runtime=MagicMock(build_system="konflux"))

        issues = pg.find_rhcos_payload_rpm_inconsistencies(
            rhcos_build, {"driver-toolkit-rhel10": bri}, {"rhel-coreos-10": {"driver-toolkit-rhel10": ["kernel"]}}
        )
        self.assertEqual([], issues)

    # test parameter validation
    def test_parameter_validation(self):
        # test when assembly is not valid
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(assembly="booyah"))
        with self.assertRaises(DoozerFatalError):
            gpcli.validate_parameters()

        # test when called with prod assembly and nightly imagestream
        gpcli = rgp_cli.GenPayloadCli(
            is_name="art-latest",
            runtime=Mock(
                assembly="prod",
                assembly_type=AssemblyTypes.STREAM,
                releases_config=Model({"releases": {"prod": {"assembly": {"type": "stream"}}}}),
            ),
        )
        with self.assertRaises(ValueError):
            gpcli.validate_parameters()
        # ... and that a nightly has private mode
        gpcli.base_imagestream = ("ocp", "not-latest")
        gpcli.validate_parameters()
        self.assertIn(True, gpcli.privacy_modes, "stream assemblies should have private mode")

        # and that we're protected against incomplete multi nightlies
        gpcli = rgp_cli.GenPayloadCli(
            apply_multi_arch=True,
            runtime=MagicMock(
                assembly="stream",
                releases_config=Model({}),
                exclude=["some-random-image"],
            ),
        )
        with self.assertRaises(DoozerFatalError):
            gpcli.validate_parameters()

    @patch.object(AssemblyInspector, "__init__", lambda *_: None)
    @patch.object(AssemblyInspector, "get_group_release_images", Mock(return_value={}))
    @patch("doozerlib.cli.release_gen_payload.GenPayloadCli.generate_assembly_issues_report")
    async def test_generate_assembly_report(self, gai_report_mock):
        empty_arr = Mock(return_value=[])
        rt = Mock(
            build_retrying_koji_client=empty_arr,
            get_non_release_image_metas=empty_arr,
            get_for_release_image_metas=empty_arr,
            group_config=Model({}),
        )
        gpcli = rgp_cli.GenPayloadCli(runtime=rt)
        assembly_inspector = AssemblyInspector(rt, rt.build_retrying_koji_client())

        self.assertFalse(gpcli.payload_permitted, "payload not permitted by default")
        gai_report_mock.return_value = (True, {})
        await gpcli.generate_assembly_report(assembly_inspector)
        self.assertTrue(gpcli.payload_permitted, "payload permitted according to assembly report")

    @patch("doozerlib.cli.release_gen_payload.GenPayloadCli.generate_assembly_issues_report")
    async def test_generate_assembly_report_skips_checks_when_emergency_ignore_issues(self, gai_report_mock):
        empty_arr = Mock(return_value=[])
        rt = Mock(
            assembly="4.20",
            assembly_type=AssemblyTypes.STREAM,
            get_non_release_image_metas=empty_arr,
            get_for_release_image_metas=empty_arr,
        )
        assembly_inspector = Mock(get_group_release_images=Mock(return_value={}))
        gpcli = rgp_cli.GenPayloadCli(runtime=rt, emergency_ignore_issues=True)

        report = await gpcli.generate_assembly_report(assembly_inspector)

        gai_report_mock.assert_not_awaited()
        self.assertTrue(gpcli.payload_permitted)
        self.assertTrue(report["viable"])
        self.assertEqual(report["assembly_issues"], {})

    @patch("doozerlib.cli.release_gen_payload.GenPayloadCli.generate_assembly_issues_report")
    async def test_generate_assembly_report_runs_checks_for_stream_assembly(self, gai_report_mock):
        empty_arr = Mock(return_value=[])
        rt = Mock(
            assembly="stream",
            assembly_type=AssemblyTypes.STREAM,
            get_non_release_image_metas=empty_arr,
            get_for_release_image_metas=empty_arr,
        )
        assembly_inspector = Mock(get_group_release_images=Mock(return_value={}))
        gpcli = rgp_cli.GenPayloadCli(runtime=rt, emergency_ignore_issues=True)
        gai_report_mock.return_value = (False, {"issue": "found"})

        report = await gpcli.generate_assembly_report(assembly_inspector)

        gai_report_mock.assert_awaited_once_with(assembly_inspector)
        self.assertFalse(gpcli.payload_permitted)
        self.assertFalse(report["viable"])
        self.assertEqual(report["assembly_issues"], {"issue": "found"})

    @patch("doozerlib.cli.release_gen_payload.GenPayloadCli.generate_assembly_issues_report")
    async def test_generate_assembly_report_runs_checks_for_non_stream_assembly_type(self, gai_report_mock):
        empty_arr = Mock(return_value=[])
        rt = Mock(
            assembly="4.17.38",
            assembly_type=AssemblyTypes.STANDARD,
            get_non_release_image_metas=empty_arr,
            get_for_release_image_metas=empty_arr,
        )
        assembly_inspector = Mock(get_group_release_images=Mock(return_value={}))
        gpcli = rgp_cli.GenPayloadCli(runtime=rt, emergency_ignore_issues=True)
        gai_report_mock.return_value = (False, {"issue": "found"})

        report = await gpcli.generate_assembly_report(assembly_inspector)

        gai_report_mock.assert_awaited_once_with(assembly_inspector)
        self.assertFalse(gpcli.payload_permitted)
        self.assertFalse(report["viable"])
        self.assertEqual(report["assembly_issues"], {"issue": "found"})

    # this mainly checks that method names are valid and it executes
    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.check_nightlies_consistency")
    async def test_generate_assembly_issues_report(self, cnc_mock):
        gpcli = flexmock(
            rgp_cli.GenPayloadCli(runtime=MagicMock(assembly="stream", build_system="brew")),
            collect_assembly_build_ids=MagicMock(return_value={1, 2, 3}),
            detect_mismatched_siblings=None,
            detect_rpm_image_sibling_mismatch=None,
            detect_non_latest_rpms=None,
            detect_inconsistent_images=AsyncMock(),
            detect_installed_rpms_issues=None,
            detect_hermetic_mismatches=None,
            detect_extend_payload_entry_issues=AsyncMock(),
            summarize_issue_permits=(True, {}),
        )
        cnc_mock.return_value = ["spam"]
        await gpcli.generate_assembly_issues_report(Mock(AssemblyInspector))
        self.assertEqual(gpcli.assembly_issues, ["spam"])

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.find_mismatched_siblings")
    def test_detect_mismatched_siblings(self, fms_mock):
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), assembly="stream"))
        payload_img = self._make_sibling_inspector(
            "https://github.com/openshift/repo.git", "aaa", "payload-img", is_payload=True
        )
        ai = flexmock(Mock(AssemblyInspector), get_group_release_images={"payload-img": payload_img})
        bbii = flexmock(Mock(BrewBuildRecordInspector), get_nvr="spam-1.0", get_source_git_commit="spamcommit")
        fms_mock.return_value = [(bbii, bbii)]

        gpcli.detect_mismatched_siblings(ai)
        self.assertIsInstance(gpcli.assembly_issues[-1], AssemblyIssue)
        fms_mock.assert_called_once_with([payload_img])

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.find_mismatched_siblings")
    def test_detect_mismatched_siblings_skips_non_payload(self, fms_mock):
        """Non-payload images should be excluded from the sibling mismatch check."""
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), assembly="stream"))
        non_payload = self._make_sibling_inspector(
            "https://github.com/openshift/repo.git", "aaa", "non-payload-img", is_payload=False
        )
        ai = flexmock(Mock(AssemblyInspector), get_group_release_images={"non-payload-img": non_payload})
        fms_mock.return_value = []

        gpcli.detect_mismatched_siblings(ai)
        fms_mock.assert_called_once_with([])
        self.assertEqual(len(gpcli.assembly_issues), 0)

    def _make_sibling_inspector(
        self, source_url, commit, distgit_key, allow_mismatched=False, is_payload=True, el_target=9
    ):
        """Helper to build a mock BuildRecordInspector for sibling tests."""
        source_config = dict(
            git=dict(url=source_url),
        )
        if allow_mismatched:
            source_config['allow_mismatched_siblings'] = True
        raw_config = Model(dict(content=dict(source=source_config)))
        meta = MagicMock()
        meta.raw_config = raw_config
        meta.config = Model(raw_config.primitive())
        meta.distgit_key = distgit_key
        meta.is_payload = is_payload
        # Pin the RHEL target so same-repo images are grouped together by default. Without this, the
        # MagicMock would return a distinct object per inspector and break sibling grouping.
        meta.branch_el_target.return_value = el_target
        inspector = MagicMock()
        inspector.get_image_meta.return_value = meta
        inspector.get_source_git_commit.return_value = commit
        inspector.get_nvr.return_value = f"{distgit_key}-v1.0-1"
        return inspector

    def test_find_mismatched_siblings_detects_mismatch(self):
        """Two images from the same repo at different commits should be flagged."""
        img_a = self._make_sibling_inspector("https://github.com/openshift/repo.git", "aaa", "image-a")
        img_b = self._make_sibling_inspector("https://github.com/openshift/repo.git", "bbb", "image-b")
        result = rgp_cli.PayloadGenerator.find_mismatched_siblings([img_a, img_b])
        self.assertEqual(len(result), 1)

    def test_find_mismatched_siblings_no_mismatch_same_commit(self):
        """Two images from the same repo at the same commit should not be flagged."""
        img_a = self._make_sibling_inspector("https://github.com/openshift/repo.git", "aaa", "image-a")
        img_b = self._make_sibling_inspector("https://github.com/openshift/repo.git", "aaa", "image-b")
        result = rgp_cli.PayloadGenerator.find_mismatched_siblings([img_a, img_b])
        self.assertEqual(len(result), 0)

    def test_find_mismatched_siblings_allow_flag_suppresses(self):
        """An image with allow_mismatched_siblings should be excluded from sibling comparison."""
        img_a = self._make_sibling_inspector("https://github.com/openshift/repo.git", "aaa", "image-a")
        img_b = self._make_sibling_inspector(
            "https://github.com/openshift/repo.git", "bbb", "image-b", allow_mismatched=True
        )
        result = rgp_cli.PayloadGenerator.find_mismatched_siblings([img_a, img_b])
        self.assertEqual(len(result), 0, "allow_mismatched_siblings flag should suppress the mismatch")

    def test_find_mismatched_siblings_honors_assembly_override(self):
        source_url = "https://github.com/openshift/repo.git"
        img_a = self._make_sibling_inspector(source_url, "aaa", "image-a")
        img_b = self._make_sibling_inspector(source_url, "bbb", "image-b")
        source = img_b.get_image_meta().config.content.source
        source.git.url = "https://github.com/openshift/fork.git"

        self.assertEqual(rgp_cli.PayloadGenerator.find_mismatched_siblings([img_a, img_b]), [(img_b, img_a)])

        source.allow_mismatched_siblings = True
        self.assertEqual(rgp_cli.PayloadGenerator.find_mismatched_siblings([img_a, img_b]), [])

    def test_find_mismatched_siblings_allow_flag_only_on_flagged(self):
        """The flag only excludes the flagged image; unflagged siblings from different repos still compare."""
        img_a = self._make_sibling_inspector("https://github.com/openshift/repo.git", "aaa", "image-a")
        img_b = self._make_sibling_inspector(
            "https://github.com/openshift/repo.git", "bbb", "image-b", allow_mismatched=True
        )
        img_c = self._make_sibling_inspector("https://github.com/openshift/other.git", "ccc", "image-c")
        img_d = self._make_sibling_inspector("https://github.com/openshift/other.git", "ddd", "image-d")
        result = rgp_cli.PayloadGenerator.find_mismatched_siblings([img_a, img_b, img_c, img_d])
        self.assertEqual(len(result), 1, "only unflagged siblings from other.git should mismatch")

    def test_find_mismatched_siblings_different_el_target_not_flagged(self):
        """Same repo but different RHEL targets are not siblings, even at different commits."""
        img_a = self._make_sibling_inspector("https://github.com/openshift-priv/os.git", "aaa", "image-a", el_target=9)
        img_b = self._make_sibling_inspector("https://github.com/openshift-priv/os.git", "bbb", "image-b", el_target=10)
        result = rgp_cli.PayloadGenerator.find_mismatched_siblings([img_a, img_b])
        self.assertEqual(len(result), 0, "images with different el_target should not be flagged")

    def test_find_mismatched_siblings_same_el_target_mismatch(self):
        """Same repo and same RHEL target at different commits should be flagged."""
        img_a = self._make_sibling_inspector("https://github.com/openshift-priv/os.git", "aaa", "image-a", el_target=9)
        img_b = self._make_sibling_inspector("https://github.com/openshift-priv/os.git", "bbb", "image-b", el_target=9)
        result = rgp_cli.PayloadGenerator.find_mismatched_siblings([img_a, img_b])
        self.assertEqual(len(result), 1, "same repo and el_target at different commits should mismatch")

    def test_find_mismatched_siblings_mixed_el_targets_single_repo(self):
        """In one repo, an el9 pair at different commits mismatches while an el9-vs-el10 pair does not."""
        source_url = "https://github.com/openshift-priv/os.git"
        el9_a = self._make_sibling_inspector(source_url, "aaa", "el9-a", el_target=9)
        el9_b = self._make_sibling_inspector(source_url, "bbb", "el9-b", el_target=9)
        el10 = self._make_sibling_inspector(source_url, "ccc", "el10", el_target=10)
        result = rgp_cli.PayloadGenerator.find_mismatched_siblings([el9_a, el9_b, el10])
        self.assertEqual(len(result), 1, "only the el9 pair at different commits should be flagged")
        self.assertEqual(result, [(el9_b, el9_a)])

    def test_id_tags_list(self):
        gpcli = rgp_cli.GenPayloadCli()
        bbii = flexmock(Mock(BrewBuildRecordInspector), get_build_id=1)
        ai = flexmock(Mock(AssemblyInspector), get_group_release_images=dict(spam=bbii))

        self.assertEqual(gpcli.generate_id_tags_list(ai)[0][0], 1)

    def test_gc_tags_include_all_selected_architectures_and_privacy_modes(self):
        runtime = MagicMock(group_config=Model({'rhcos': {'from_art': True}}))
        cli = rgp_cli.GenPayloadCli(runtime)
        cli.privacy_modes = [False, True]
        builds = {}
        for component, build_id, payload in [('pod', 1, True), ('arm-only', 2, True), ('other', 3, False)]:
            build = self._make_sibling_inspector('https://github.com/openshift/image.git', 'selected', component)
            build.get_image_meta().is_payload = payload
            build.get_build_id.return_value = build_id
            build.get_image_meta().hotfix_brew_tag.return_value = 'hotfix'
            builds[component] = build
        self._set_payload_builds(cli, {'pod': builds['pod']})
        cli.payload_entries_for_arch['x86_64']['arm-only'] = cli.payload_entries_for_arch['x86_64']['pod']
        public_entries = cli.payload_entries_for_arch
        self._set_payload_builds(cli, {'pod': builds['pod'], 'arm-only': builds['arm-only']})
        public_entries['aarch64'] = cli.payload_entries_for_arch['x86_64']
        private_build = self._make_sibling_inspector('https://github.com/openshift/pod.git', 'private', 'pod')
        private_build.get_nvr.return_value = 'pod-private'
        private_build.get_build_id.return_value = 4
        private_build.get_image_meta().hotfix_brew_tag.return_value = 'hotfix'
        self._set_payload_builds(cli, {'pod': private_build})
        cli.private_payload_entries_for_arch = cli.payload_entries_for_arch
        cli.payload_entries_for_arch = public_entries
        runtime.get_for_release_image_metas.return_value = [build.get_image_meta() for build in builds.values()]
        inspector = AssemblyInspector(runtime)
        inspector._release_build_record_inspectors = builds
        inspector.set_payload_entries(public_entries)

        self.assertEqual(
            set(cli.generate_id_tags_list(inspector)), {(1, 'hotfix'), (2, 'hotfix'), (3, 'hotfix'), (4, 'hotfix')}
        )
        self.assertEqual(len(cli.generate_id_tags_list(inspector)), 4)

    def test_collect_assembly_build_ids(self):
        rt = MagicMock(
            rpm_metas=lambda: [Mock(determine_rhel_targets=lambda *_: [8, 9])],
            get_default_hotfix_brew_tag=lambda el_target: f"{el_target}-hotfix",
        )
        gpcli = flexmock(
            rgp_cli.GenPayloadCli(runtime=rt, skip_gc_tagging=False),
            generate_id_tags_list=lambda *_: [],
        )

        # mock out AI to return a list of build dicts with incrementing IDs
        build_id: int = 42

        def rpm_build_dict(**_):
            nonlocal build_id
            build_id += 1
            return dict(spam=dict(id=build_id))

        ai = flexmock(Mock(AssemblyInspector), get_group_rpm_build_dicts=MagicMock(side_effect=rpm_build_dict))

        # test when we should be tagging for GC prevention
        rt.assembly_type = AssemblyTypes.STANDARD
        gpcli.should_receive("tag_missing_gc_tags").with_args([(43, '8-hotfix'), (44, '9-hotfix')]).once()
        build_ids = gpcli.collect_assembly_build_ids(ai)
        self.assertEqual(build_ids, {43, 44})

        # and when we should not
        rt.assembly_type = AssemblyTypes.STREAM
        # no call here to "tag_missing_gc_tags", so still only once this test
        build_ids = gpcli.collect_assembly_build_ids(ai)
        self.assertEqual(build_ids, {45, 46})

    async def test_detect_non_latest_rpms(self):
        gpcli = rgp_cli.GenPayloadCli()
        gpcli.runtime = MagicMock(build_system='brew', group_config=Model({}))
        bbii = AsyncMock(BrewBuildRecordInspector)
        bbii.get_image_meta.return_value = Mock(ImageMetadata, is_rpm_exempt=Mock(return_value=(False, None)))
        bbii.find_non_latest_rpms.return_value = {
            "x86_64": [("foo-0:1.2.0-1.el9.x86_64", "foo-0:1.2.1-1.el9.x86_64", "repo_name")],
            "s390x": [],
        }
        ai = flexmock(Mock(AssemblyInspector), get_group_release_images=dict(spam=bbii), does_permit_all=False)
        await gpcli.detect_non_latest_rpms(ai)
        self.assertEqual(gpcli.assembly_issues[0].code, AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD)

        gpcli.assembly_issues = []
        bbii.find_non_latest_rpms.return_value = {"x86_64": [], "s390x": []}
        await gpcli.detect_non_latest_rpms(ai)
        self.assertEqual(gpcli.assembly_issues, [])

    async def test_detect_non_latest_rpms_skips_when_wildcard_permitted(self):
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(build_system='konflux'))
        inspector = AsyncMock(spec=KonfluxBuildRecordInspector)
        ai = MagicMock(spec=AssemblyInspector)
        ai.does_permit_all.return_value = True
        ai.get_group_release_images.return_value = {'spam': inspector}

        await gpcli.detect_non_latest_rpms(ai)

        ai.does_permit_all.assert_called_once_with(AssemblyIssueCode.OUTDATED_RPMS_IN_STREAM_BUILD)
        ai.get_group_release_images.assert_not_called()
        inspector.find_non_latest_rpms.assert_not_awaited()
        self.assertEqual(gpcli.assembly_issues, [])

    async def test_detect_non_latest_rpms_checks_konflux_images_concurrently(self):
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), build_system='konflux'))
        started = []
        both_started = asyncio.Event()
        images = {}

        for index in range(2):
            inspector = AsyncMock(spec=KonfluxBuildRecordInspector)
            inspector.get_image_meta.return_value.is_rpm_exempt.return_value = (False, None)
            inspector.get_nvr.return_value = f'image-{index}-1.0-1'

            async def check_image(_package_rpm_finder, image_index=index):
                started.append(image_index)
                if len(started) == 2:
                    both_started.set()
                await both_started.wait()
                return {
                    'x86_64': [
                        ('foo-0:1.0-1.el9.x86_64', 'foo-0:1.1-1.el9.x86_64', 'repo_name'),
                    ],
                }

            inspector.find_non_latest_rpms.side_effect = check_image
            images[f'image-{index}'] = inspector

        ai = MagicMock(spec=AssemblyInspector)
        ai.does_permit_all.return_value = False
        ai.get_group_release_images.return_value = {'missing': None, **images}
        await asyncio.wait_for(gpcli.detect_non_latest_rpms(ai), timeout=2)

        self.assertEqual(len(started), 2)
        self.assertEqual([issue.component for issue in gpcli.assembly_issues], list(images))
        for inspector in images.values():
            inspector.find_non_latest_rpms.assert_awaited_once_with(gpcli.package_rpm_finder)

    async def test_detect_inconsistent_images(self):
        """Payload detection awaits consistency inspection before recording issues."""
        gpcli = rgp_cli.GenPayloadCli()
        bbii = flexmock(Mock(BrewBuildRecordInspector))
        ai = MagicMock(AssemblyInspector)
        ai.get_group_release_images = MagicMock(return_value={"spam": bbii})
        ai.check_group_image_consistency = AsyncMock(return_value=["stuff"])

        await gpcli.detect_inconsistent_images(ai)
        ai.check_group_image_consistency.assert_awaited_once_with(bbii, gpcli.package_rpm_finder)
        self.assertEqual(gpcli.assembly_issues, ["stuff"])

    async def test_detect_inconsistent_images_propagates_metadata_failure(self):
        """Metadata failures from the async inspector reach the payload consumer."""
        gpcli = rgp_cli.GenPayloadCli()
        ai = MagicMock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"missing": None, "image": Mock(BrewBuildRecordInspector)}
        ai.check_group_image_consistency = AsyncMock(side_effect=RuntimeError("metadata unavailable"))
        with self.assertRaisesRegex(RuntimeError, "metadata unavailable"):
            await gpcli.detect_inconsistent_images(ai)
        ai.check_group_image_consistency.assert_awaited_once()
        self.assertEqual(gpcli.assembly_issues, [])

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.find_payload_entries")
    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.embargo_issues_for_payload")
    async def test_generate_payload_entries(self, pg_eissuesfp_mock, pg_findpe_mock):
        gpcli = rgp_cli.GenPayloadCli(
            exclude_arch=["s390x"],
            runtime=MagicMock(arches=["ppc64le", "s390x"]),
        )
        pg_eissuesfp_mock.return_value = ["embargo_issues"]

        test_payload_entry = rgp_cli.PayloadEntry(image_meta=Mock(distgit_key="spam"), issues=[], dest_pullspec="dummy")
        pg_findpe_mock.return_value = (dict(tag1=test_payload_entry), ["issues"])
        e4a = await gpcli.generate_payload_entries(Mock(AssemblyInspector))
        self.assertEqual(
            e4a, (dict(ppc64le=dict(tag1=test_payload_entry)), dict(ppc64le=dict(tag1=test_payload_entry)))
        )
        self.assertEqual(gpcli.assembly_issues, ["issues", "embargo_issues"])

    @parameterized.expand([('unset', None), ('false', False), ('art', True)])
    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.find_payload_entries")
    async def test_generate_payload_entries_rhcos(self, _name, from_art, pg_findpe_mock):
        """
        Build inspector does not exist, its RHCOS, add to public entry
        """
        gpcli = rgp_cli.GenPayloadCli(
            exclude_arch=[],
            runtime=MagicMock(
                arches=["ppc64le"],
                assembly_type=AssemblyTypes.STREAM,
                group_config=Model({} if from_art is None else {'rhcos': {'from_art': from_art}}),
            ),
        )

        test_payload_entry = rgp_cli.PayloadEntry(
            rhcos_build=Mock(spec=rhcos.RHCOSBuildInspector), issues=[], dest_pullspec="pullspec_1"
        )
        pg_findpe_mock.return_value = (dict(tag1=test_payload_entry), [])
        inspector = Mock(AssemblyInspector)
        payload_entries = await gpcli.generate_payload_entries(inspector)
        self.assertEqual(
            payload_entries, (dict(ppc64le=dict(tag1=test_payload_entry)), dict(ppc64le=dict(tag1=test_payload_entry)))
        )
        if from_art:
            inspector.set_payload_entries.assert_called_once_with(payload_entries[0])
        else:
            inspector.set_payload_entries.assert_not_called()

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.find_payload_entries")
    async def test_generate_payload_no_embargo(self, pg_findpe_mock):
        gpcli = rgp_cli.GenPayloadCli(
            exclude_arch=[],
            runtime=MagicMock(arches=["ppc64le"], assembly_type=AssemblyTypes.STREAM),
        )
        bbii = MagicMock(BrewBuildRecordInspector)
        bbii.is_under_embargo.return_value = False

        test_payload_entry = rgp_cli.PayloadEntry(
            image_meta=Mock(distgit_key="image_1"), issues=[], dest_pullspec="pullspec_1", build_record_inspector=bbii
        )
        pg_findpe_mock.return_value = (dict(tag1=test_payload_entry), [])
        payload_entries = await gpcli.generate_payload_entries(Mock(AssemblyInspector))
        self.assertEqual(
            payload_entries, (dict(ppc64le=dict(tag1=test_payload_entry)), dict(ppc64le=dict(tag1=test_payload_entry)))
        )

    def private_assembly_cli(self, **kwargs):
        assembly = "art1"
        runtime = MagicMock(
            assembly=assembly,
            assembly_type=AssemblyTypes.CUSTOM,
            build_system="konflux",
            group_config=Model({"vars": {"MAJOR": 4}, "konflux": {"arches": ["x86_64"]}}),
            releases_config=Model({"releases": {assembly: {"assembly": {"type": "custom", "visibility": "private"}}}}),
            images=[],
            exclude=[],
        )
        return rgp_cli.GenPayloadCli(
            runtime=runtime,
            is_namespace="ocp",
            is_name=f"4.22-art-assembly-{assembly}",
            organization="openshift-release-dev",
            repository="ocp-v4.0-art-dev",
            private_repository="ocp-v4.0-art-dev-priv",
            exclude_arch=[],
            **kwargs,
        )

    @patch("doozerlib.cli.release_gen_payload.asyncio.sleep", new_callable=AsyncMock)
    @patch("doozerlib.cli.release_gen_payload.exectools.cmd_assert_async", new_callable=AsyncMock)
    @patch("doozerlib.cli.release_gen_payload.aiofiles.open")
    async def test_private_assembly_syncs_only_private_entries(self, open_mirror_file, execute, _sleep):
        gpcli = self.private_assembly_cli(apply=True)
        gpcli.validate_parameters()
        inspector = Mock(AssemblyInspector)
        private_repo = "quay.io/openshift-release-dev/ocp-v4.0-art-dev-priv"
        source = "quay.io/redhat-user-workloads/ocp-art-tenant/art-images@sha256:pinned"
        embargoed_entry = rgp_cli.PayloadEntry(
            build_record_inspector=Mock(is_under_embargo=Mock(return_value=True)),
            image_inspector=Mock(get_pullspec=Mock(return_value=source)),
            dest_pullspec=f"{private_repo}:sha256-pinned",
            issues=[],
        )
        entries = {"hyperkube": embargoed_entry}
        gpcli.payload_generator.find_payload_entries = Mock(return_value=(entries, []))
        gpcli.output_path = Path("/unused")
        gpcli.write_imagestream_artifact_file = AsyncMock()
        gpcli.apply_arch_imagestream = AsyncMock()
        mirror_file = open_mirror_file.return_value.__aenter__.return_value
        mirror_file.write = AsyncMock()

        gpcli.payload_entries_for_arch, gpcli.private_payload_entries_for_arch = await gpcli.generate_payload_entries(
            inspector
        )
        await gpcli.sync_payloads()

        self.assertEqual(gpcli.privacy_modes, [True])
        self.assertEqual(gpcli.payload_entries_for_arch, {})
        self.assertEqual(gpcli.assembly_issues, [])
        gpcli.payload_generator.find_payload_entries.assert_called_once_with(
            inspector, "x86_64", private_repo, registry_config=gpcli.runtime.registry_config
        )
        mirror_path = gpcli.output_path / "src_dest.private-0.txt"
        open_mirror_file.assert_called_once_with(mirror_path, mode="w+", encoding="utf-8")
        mirror_file.write.assert_awaited_once_with(f"{source}={embargoed_entry.dest_pullspec}\n")
        mirror_commands = [
            call.args[0] for call in execute.await_args_list if call.args[0][:3] == ["oc", "image", "mirror"]
        ]
        self.assertEqual(len(mirror_commands), 1)
        self.assertIn(f"--filename={mirror_path}", mirror_commands[0])
        gpcli.apply_arch_imagestream.assert_awaited_once()
        namespace, name, tags, *_ = gpcli.apply_arch_imagestream.await_args.args
        self.assertEqual((namespace, name), ("ocp-priv", "4.22-art-assembly-art1-priv"))
        self.assertEqual(tags[0]["from"]["name"], embargoed_entry.dest_pullspec)

    async def test_private_assembly_rhcos_inconsistency_blocks_sync(self):
        gpcli = self.private_assembly_cli(apply=True)
        gpcli.validate_parameters()
        rhcos_build = Mock()
        gpcli.private_payload_entries_for_arch = {
            "x86_64": {
                "machine-os-content": rgp_cli.PayloadEntry(
                    rhcos_build=rhcos_build, dest_pullspec="quay.io/example/rhcos@sha256:abc", issues=[]
                )
            }
        }
        inspector = Mock(AssemblyInspector)
        inspector.check_rhcos_issues = AsyncMock(
            return_value=[
                AssemblyIssue(
                    "RHCOS RPM mismatch", component="rhcos", code=AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED
                )
            ]
        )
        inspector.does_permit.return_value = False
        gpcli.payload_generator.find_rhcos_build_rpm_inconsistencies = Mock(return_value={})
        gpcli.payload_generator.find_rhcos_build_kernel_inconsistencies = Mock(return_value={})

        await gpcli.detect_extend_payload_entry_issues(inspector)
        gpcli.payload_permitted, _ = gpcli.summarize_issue_permits(inspector)
        gpcli.assess_assembly_viability()

        inspector.check_rhcos_issues.assert_awaited_once_with(rhcos_build)
        gpcli.payload_generator.find_rhcos_build_rpm_inconsistencies.assert_called_once_with([rhcos_build])
        self.assertFalse(gpcli.apply)

    def test_private_assembly_rejects_public_embargo_ack(self):
        with self.assertRaises(DoozerFatalError):
            self.private_assembly_cli(embargo_permit_ack=True).validate_parameters()

    @patch("doozerlib.cli.release_gen_payload.oc.project")
    async def test_private_assembly_stages_multi_payload_in_private_repo(self, project):
        gpcli = self.private_assembly_cli(apply_multi_arch=True)
        gpcli.runtime.get_minor_version.return_value = "4.22"
        gpcli.validate_parameters()
        repo = "quay.io/openshift-release-dev/ocp-release-priv"
        digest_pullspec = f"{repo}@sha256:pinned"
        gpcli.create_multi_release_image = AsyncMock(return_value=digest_pullspec)
        gpcli.apply_multi_imagestream_update = AsyncMock()

        await gpcli.sync_heterogeneous_payloads({True: {}, False: {}})

        stream, _, destination, tag, _, private_mode = gpcli.create_multi_release_image.await_args.args
        self.assertTrue(private_mode)
        self.assertEqual(stream, "4.22-art-assembly-art1-multi-priv")
        self.assertEqual(destination, f"{repo}:{tag}")
        project.assert_called_once_with("ocp-multi-priv")
        gpcli.apply_multi_imagestream_update.assert_awaited_once_with(digest_pullspec, stream, tag)

    def test_private_assembly_requires_private_destination(self):
        gpcli = self.private_assembly_cli()
        gpcli.private_component_repo = gpcli.component_repo
        with self.assertRaisesRegex(DoozerFatalError, "must mirror to"):
            gpcli.validate_parameters()

    async def test_detect_extend_payload_entry_issues(self):
        runtime = MagicMock(group_config=Model())
        gpcli = flexmock(rgp_cli.GenPayloadCli(runtime))
        spamEntry = rgp_cli.PayloadEntry(
            image_meta=Mock(distgit_key="spam"),
            issues=[],
            dest_pullspec="dummy",
        )
        rhcosEntry = rgp_cli.PayloadEntry(rhcos_build="rbi", dest_pullspec="dummy", issues=[])
        gpcli.payload_entries_for_arch = dict(ppc64le={"spam": spamEntry, "machine-os-content": rhcosEntry})
        gpcli.assembly_issues = [Mock(component="spam")]  # should associate with spamEntry

        gpcli.should_receive("detect_rhcos_issues").with_args(rhcosEntry, None).once().and_return(
            AsyncMock(return_value=[])()
        )
        gpcli.should_receive("detect_rhcos_inconsistent_rpms").once().with_args({False: ["rbi"], True: []})
        gpcli.should_receive("detect_rhcos_kernel_inconsistencies").once().with_args({False: ["rbi"], True: []})

        await gpcli.detect_extend_payload_entry_issues(None)
        self.assertEqual(gpcli.assembly_issues, spamEntry.issues)

        bogusEntry = rgp_cli.PayloadEntry(dest_pullspec="dummy", issues=[])
        gpcli.payload_entries_for_arch = dict(ppc64le=dict(bogus=bogusEntry))
        with self.assertRaises(DoozerFatalError):
            await gpcli.detect_extend_payload_entry_issues(None)

    async def test_detect_rhcos_issues(self):
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(assembly_type=AssemblyTypes.STREAM, group_config=Model({})))
        rhcos_issue = Mock(AssemblyIssue, component='rhcos')
        ai = flexmock(Mock(AssemblyInspector), check_rhcos_issues=AsyncMock(return_value=[rhcos_issue]))
        rhcos_build = flexmock(
            Mock(rhcos.RHCOSBuildInspector, brew_arch="x86_64"),
            find_non_latest_rpms=AsyncMock(return_value=[("installed", "newest", "repo_name")]),
        )
        rhcos_entry = rgp_cli.PayloadEntry(rhcos_build=rhcos_build, dest_pullspec="dummy", issues=[])

        await gpcli.detect_rhcos_issues(rhcos_entry, ai)
        self.assertEqual(gpcli.assembly_issues[0], rhcos_entry.issues[0])

        # make the if statement false
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(assembly="standard", group_config=Model({})))
        await gpcli.detect_rhcos_issues(rhcos_entry, ai)
        self.assertEqual(gpcli.assembly_issues, [rhcos_issue])

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.find_rhcos_build_rpm_inconsistencies")
    def test_detect_rhcos_inconsistent_rpms(self, pg_find_mock):
        gpcli = rgp_cli.GenPayloadCli()
        gpcli.privacy_modes = [True, False]
        pg_find_mock.side_effect = [[], ["dummy1", "dummy2"]]
        gpcli.detect_rhcos_inconsistent_rpms({False: ["rbi"], True: []})
        self.assertEqual(gpcli.assembly_issues[0].code, AssemblyIssueCode.INCONSISTENT_RHCOS_RPMS)

    def test_summarize_issue_permits(self):
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(assembly_type=AssemblyTypes.STREAM))
        gpcli.assembly_issues = [
            Mock(AssemblyIssue, code=AssemblyIssueCode.INCONSISTENT_RHCOS_RPMS, component="spam", msg=""),
            Mock(AssemblyIssue, code=AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED, component="eggs", msg=""),
        ]
        ai = flexmock(Mock(AssemblyInspector), does_permit=lambda x: x.component == "spam")
        permitted, report = gpcli.summarize_issue_permits(ai)
        self.assertFalse(permitted)
        self.assertTrue(report["spam"][0]["permitted"])
        self.assertFalse(report["eggs"][0]["permitted"])

    def test_summarize_issue_permits_deduplicates_only_identical_report_rows(self):
        cli = rgp_cli.GenPayloadCli(runtime=MagicMock(assembly_type=AssemblyTypes.STREAM))
        code = AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED
        other_code = AssemblyIssueCode.CONFLICTING_INHERITED_DEPENDENCY
        cli.assembly_issues = [
            AssemblyIssue('image-nvr/x86_64 RPM conflict', 'rhcos-node-image', code),
            AssemblyIssue('image-nvr/x86_64 RPM conflict', 'rhcos-node-image', code),
            AssemblyIssue('image-nvr/aarch64 RPM conflict', 'rhcos-node-image', code),
            AssemblyIssue('other-image-nvr/x86_64 RPM conflict', 'rhcos-node-image', code),
            AssemblyIssue('image-nvr/x86_64 RPM conflict', 'rhcos-node-image-rhel10', code),
            AssemblyIssue('image-nvr/x86_64 RPM conflict', 'rhcos-node-image', other_code),
        ]
        inspector = Mock(spec=AssemblyInspector)
        inspector.does_permit.side_effect = lambda issue: issue.code == other_code

        permitted, report = cli.summarize_issue_permits(inspector)

        self.assertFalse(permitted)
        self.assertEqual(len(report['rhcos-node-image']), 4)
        self.assertEqual(len(report['rhcos-node-image-rhel10']), 1)
        self.assertEqual(
            [row['msg'] for row in report['rhcos-node-image']],
            [
                'image-nvr/x86_64 RPM conflict',
                'image-nvr/aarch64 RPM conflict',
                'other-image-nvr/x86_64 RPM conflict',
                'image-nvr/x86_64 RPM conflict',
            ],
        )
        self.assertEqual([row['permitted'] for row in report['rhcos-node-image']], [False, False, False, True])
        self.assertEqual(len(cli.assembly_issues), 6)
        self.assertEqual(inspector.does_permit.call_count, 6)

    def test_summarize_issue_permits_embargo(self):
        """
        If embargoed content is present, it should not be permitted
        """
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(assembly_type=AssemblyTypes.STREAM))
        gpcli.assembly_issues = [
            Mock(AssemblyIssue, code=AssemblyIssueCode.EMBARGOED_CONTENT, component="component1", msg=""),
            Mock(AssemblyIssue, code=AssemblyIssueCode.CONFLICTING_GROUP_RPM_INSTALLED, component="component2", msg=""),
        ]
        ai = flexmock(Mock(AssemblyInspector), does_permit=lambda x: x.component == "component2")
        permitted, report = gpcli.summarize_issue_permits(ai)
        self.assertFalse(permitted)
        self.assertTrue(report["component2"][0]["permitted"])

    def test_summarize_issue_permits_embargo_more_than_one(self):
        """
        If more than one embargoed content is present, the payload should not be permitted, even if one of them is permitted
        """
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(assembly_type=AssemblyTypes.STREAM))
        gpcli.assembly_issues = [
            Mock(AssemblyIssue, code=AssemblyIssueCode.EMBARGOED_CONTENT, component="component1", msg=""),
            Mock(AssemblyIssue, code=AssemblyIssueCode.EMBARGOED_CONTENT, component="component2", msg=""),
        ]
        ai = flexmock(Mock(AssemblyInspector), does_permit=lambda x: x.component == "component2")
        permitted, report = gpcli.summarize_issue_permits(ai)
        self.assertFalse(permitted)
        self.assertTrue(report["component2"][0]["permitted"])

    def test_summarize_issue_permits_embargo_unacknowledged(self):
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(assembly_type=AssemblyTypes.STANDARD))
        gpcli.assembly_issues = [
            Mock(AssemblyIssue, code=AssemblyIssueCode.EMBARGOED_CONTENT, component="component1", msg=""),
            Mock(AssemblyIssue, code=AssemblyIssueCode.EMBARGOED_CONTENT, component="component2", msg=""),
        ]
        ai = flexmock(Mock(AssemblyInspector), does_permit=lambda x: x.component == "component2")

        with self.assertRaises(IOError):
            gpcli.summarize_issue_permits(ai)

    def test_summarize_issue_permits_embargo_acknowledged(self):
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(assembly_type=AssemblyTypes.STANDARD), embargo_permit_ack=True)
        gpcli.assembly_issues = [
            Mock(AssemblyIssue, code=AssemblyIssueCode.EMBARGOED_CONTENT, component="component1", msg=""),
            Mock(AssemblyIssue, code=AssemblyIssueCode.EMBARGOED_CONTENT, component="component2", msg=""),
        ]
        ai = flexmock(Mock(AssemblyInspector), does_permit=lambda x: x.component in ["component1", "component2"])
        permitted, report = gpcli.summarize_issue_permits(ai)
        self.assertTrue(permitted)

    def test_standard_private_source_still_requires_embargo_permit_and_ack(self) -> None:
        """
        Recognizing a configured private source does not authorize embargoed content.
        """
        issue = AssemblyIssue("Private source build", "component", AssemblyIssueCode.EMBARGOED_CONTENT)
        for permit, ack in ((False, False), (False, True), (True, False), (True, True)):
            with self.subTest(permit=permit, ack=ack):
                runtime = MagicMock(
                    assembly="5.0.4",
                    assembly_type=AssemblyTypes.STANDARD,
                    group_config=Model({}),
                    releases_config=Model(
                        {
                            "releases": {
                                "5.0.4": {
                                    "assembly": {
                                        "type": "standard",
                                        "permits": [{"code": "EMBARGOED_CONTENT", "component": "component"}]
                                        if permit
                                        else [],
                                    }
                                }
                            }
                        }
                    ),
                )
                inspector = AssemblyInspector(runtime)
                gpcli = rgp_cli.GenPayloadCli(runtime=runtime, embargo_permit_ack=ack)
                gpcli.assembly_issues = [issue]
                if permit and not ack:
                    with self.assertRaisesRegex(IOError, "--embargo-permit-ack"):
                        gpcli.summarize_issue_permits(inspector)
                else:
                    permitted, _ = gpcli.summarize_issue_permits(inspector)
                    self.assertEqual(permitted, permit and ack)

    def test_assess_assembly_viability(self):
        gpcli = rgp_cli.GenPayloadCli(
            apply=True, apply_multi_arch=True, runtime=MagicMock(assembly_type=AssemblyTypes.STREAM)
        )

        gpcli.payload_permitted, gpcli.emergency_ignore_issues = True, False
        gpcli.assess_assembly_viability()
        self.assertTrue(gpcli.apply)

        gpcli.payload_permitted, gpcli.emergency_ignore_issues = False, True
        gpcli.assess_assembly_viability()
        self.assertTrue(gpcli.payload_permitted)
        self.assertTrue(gpcli.apply)

        gpcli.payload_permitted, gpcli.emergency_ignore_issues = False, False
        gpcli.assess_assembly_viability()
        self.assertFalse(gpcli.payload_permitted)
        self.assertFalse(gpcli.apply)

    async def test_sync_payloads(self):
        runtime = MagicMock(build_system="brew", group_config=Model(dict(multi_arch=dict(enabled=True))))
        gpcli = rgp_cli.GenPayloadCli(runtime, apply_multi_arch=True)
        payload_entry_test = rgp_cli.PayloadEntry(
            issues=[],
            dest_pullspec="eggs_pullspec",
            build_record_inspector=Mock(get_build_pullspec=lambda: "eggs_manifest_src"),
        )
        gpcli.payload_entries_for_arch = {"x86_64": {"x86_entries": payload_entry_test}}

        gpcli.mirror_payload_content = AsyncMock(return_value={"eggs_pullspec": "eggs_src"})
        gpcli.generate_specific_payload_imagestreams = AsyncMock()
        gpcli.sync_heterogeneous_payloads = AsyncMock()

        with patch("doozerlib.cli.release_gen_payload.asyncio.sleep", new_callable=AsyncMock) as sleep_mock:
            await gpcli.sync_payloads()
        self.assertEqual(gpcli.mirror_payload_content.await_count, 1)
        self.assertEqual(gpcli.generate_specific_payload_imagestreams.await_count, 1)
        gpcli.sync_heterogeneous_payloads.assert_awaited_once()
        sleep_mock.assert_awaited_once_with(120)

    async def test_sync_payloads_logs_in_once_and_skips_sleep_when_not_applying(self):
        runtime = MagicMock(
            build_system="konflux",
            registry_config="/tmp/auth.json",
            group_config=Model(dict(multi_arch=dict(enabled=False))),
        )
        entry = rgp_cli.PayloadEntry(issues=[], dest_pullspec="quay.io/openshift-release-dev/ocp-v5.0-art-dev:t1")

        # When applying: login runs once across all arches and both repos
        gpcli_apply = rgp_cli.GenPayloadCli(
            runtime,
            organization="openshift-release-dev",
            repository="ocp-v5.0-art-dev",
            private_repository="ocp-v5.0-art-dev-priv",
            apply=True,
        )
        gpcli_apply.payload_entries_for_arch = {"x86_64": {"a": entry}, "aarch64": {"a": entry}}
        gpcli_apply.private_payload_entries_for_arch = {"x86_64": {"a": entry}, "aarch64": {"a": entry}}
        gpcli_apply.mirror_payload_content = AsyncMock(return_value={})
        gpcli_apply.generate_specific_payload_imagestreams = AsyncMock()

        with (
            patch("artcommonlib.exectools.cmd_assert_async", new_callable=AsyncMock) as login_mock,
            patch("doozerlib.cli.release_gen_payload.asyncio.sleep", new_callable=AsyncMock) as sleep_mock,
        ):
            await gpcli_apply.sync_payloads()
        login_mock.assert_awaited_once()
        self.assertEqual(login_mock.await_args.args[0][:3], ["oc", "registry", "login"])
        self.assertEqual(gpcli_apply.mirror_payload_content.await_count, 2)
        sleep_mock.assert_awaited_once_with(120)

        # When not applying (dry-run / unviable): skip login and skip 120s sleep
        gpcli_dry = rgp_cli.GenPayloadCli(
            runtime,
            organization="openshift-release-dev",
            repository="ocp-v5.0-art-dev",
            private_repository="ocp-v5.0-art-dev-priv",
            apply=False,
            apply_multi_arch=False,
        )
        gpcli_dry.payload_entries_for_arch = {"x86_64": {"a": entry}}
        gpcli_dry.mirror_payload_content = AsyncMock(return_value={})
        gpcli_dry.generate_specific_payload_imagestreams = AsyncMock()

        with (
            patch("artcommonlib.exectools.cmd_assert_async", new_callable=AsyncMock) as login_mock,
            patch("doozerlib.cli.release_gen_payload.asyncio.sleep", new_callable=AsyncMock) as sleep_mock,
        ):
            await gpcli_dry.sync_payloads()
        login_mock.assert_not_awaited()
        sleep_mock.assert_not_awaited()

    async def test_sync_payloads_orders_public_before_private(self):
        runtime = MagicMock(
            build_system="konflux",
            registry_config="/tmp/auth.json",
            group_config=Model(dict(multi_arch=dict(enabled=False))),
        )
        gpcli = rgp_cli.GenPayloadCli(
            runtime,
            organization="openshift-release-dev",
            repository="ocp-v5.0-art-dev",
            private_repository="ocp-v5.0-art-dev-priv",
            apply=True,
        )
        pub_entry = rgp_cli.PayloadEntry(issues=[], dest_pullspec="quay.io/openshift-release-dev/ocp-v5.0-art-dev:t1")
        priv_entry = rgp_cli.PayloadEntry(
            issues=[], dest_pullspec="quay.io/openshift-release-dev/ocp-v5.0-art-dev-priv:t1"
        )
        gpcli.payload_entries_for_arch = {"x86_64": {"a": pub_entry}, "aarch64": {"a": pub_entry}}
        gpcli.private_payload_entries_for_arch = {"x86_64": {"a": priv_entry}, "aarch64": {"a": priv_entry}}

        call_order = []

        async def fake_mirror(entries_for_arch, dest_repo, private=False, reuse_from_repo=None):
            call_order.append((private, dest_repo, reuse_from_repo))
            if not private:
                return {"quay.io/openshift-release-dev/ocp-v5.0-art-dev:t1": "src1"}
            return {"quay.io/openshift-release-dev/ocp-v5.0-art-dev-priv:t1": "src1"}

        gpcli.mirror_payload_content = AsyncMock(side_effect=fake_mirror)
        gpcli.generate_specific_payload_imagestreams = AsyncMock()

        with (
            patch("artcommonlib.exectools.cmd_assert_async", new_callable=AsyncMock),
            patch("doozerlib.cli.release_gen_payload.asyncio.sleep", new_callable=AsyncMock),
        ):
            await gpcli.sync_payloads()

        self.assertEqual(len(call_order), 2)
        self.assertEqual(call_order[0], (False, "quay.io/openshift-release-dev/ocp-v5.0-art-dev", None))
        self.assertEqual(
            call_order[1],
            (
                True,
                "quay.io/openshift-release-dev/ocp-v5.0-art-dev-priv",
                (
                    "quay.io/openshift-release-dev/ocp-v5.0-art-dev",
                    {"quay.io/openshift-release-dev/ocp-v5.0-art-dev:t1": "src1"},
                ),
            ),
        )

    @patch("aiofiles.open")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_mirror_payload_content(self, exec_mock, open_mock):
        gpcli = rgp_cli.GenPayloadCli(output_dir="/tmp", apply=True, runtime=MagicMock(build_system='brew'))
        payload_entries = dict(
            rhcos=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="dummy",
            ),
            spam=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="spam_pullspec",
                image_inspector=Mock(get_pullspec=lambda: "spam_src"),
            ),
            eggs=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="eggs_pullspec",
                image_inspector=Mock(get_pullspec=lambda: "eggs_src"),
                dest_manifest_list_pullspec="eggs_manifest_pullspec",
                build_record_inspector=Mock(get_build_pullspec=lambda: "eggs_manifest_src"),
            ),
        )

        buffer = io.StringIO()
        open_mock.return_value.__aenter__.return_value.write = AsyncMock(side_effect=lambda s: buffer.write(s))
        exec_mock.return_value = None  # do not actually run the command

        await gpcli.mirror_payload_content({"s390x": payload_entries}, "quay.io/openshift-release-dev/ocp-v4.0-art-dev")

        lines = sorted(buffer.getvalue().splitlines())
        self.assertEqual(
            lines,
            [
                "eggs_manifest_src=eggs_manifest_pullspec",
                "eggs_src=eggs_pullspec",
                "spam_src=spam_pullspec",
            ],
        )  # rhcos notably absent from mirroring

    @patch("aiofiles.open")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_mirror_payload_content_deduplicates_across_arches_and_stages_manifest_lists(
        self, exec_mock, open_mock
    ):
        """Manifest lists shared across arches are mirrored once in Phase 1 before single-arch tags in Phase 2."""
        gpcli = rgp_cli.GenPayloadCli(output_dir="/tmp", apply=True, runtime=MagicMock(build_system='konflux'))
        dest_repo = "quay.io/openshift-release-dev/ocp-v5.0-art-dev"
        ml_dest = f"{dest_repo}:sha256-{'a' * 64}"
        x86_dest = f"{dest_repo}:sha256-{'b' * 64}"
        arm_dest = f"{dest_repo}:sha256-{'c' * 64}"
        bri = Mock(get_build_pullspec=lambda: f"quay.io/redhat-user-workloads/art@sha256:{'a' * 64}")

        entries_for_arch = {
            "x86_64": {
                "comp": rgp_cli.PayloadEntry(
                    issues=[],
                    dest_pullspec=x86_dest,
                    dest_manifest_list_pullspec=ml_dest,
                    image_inspector=Mock(get_pullspec=lambda: f"quay.io/redhat-user-workloads/art@sha256:{'b' * 64}"),
                    build_record_inspector=bri,
                )
            },
            "aarch64": {
                "comp": rgp_cli.PayloadEntry(
                    issues=[],
                    dest_pullspec=arm_dest,
                    dest_manifest_list_pullspec=ml_dest,
                    image_inspector=Mock(get_pullspec=lambda: f"quay.io/redhat-user-workloads/art@sha256:{'c' * 64}"),
                    build_record_inspector=bri,
                )
            },
        }

        written_files: Dict[str, List[str]] = {}

        def fake_open(path, *args, **kwargs):
            key = str(path)
            written_files[key] = []
            cm = MagicMock()
            cm.__aenter__ = AsyncMock(
                return_value=MagicMock(
                    write=AsyncMock(side_effect=lambda line: written_files[key].append(line.strip()))
                )
            )
            cm.__aexit__ = AsyncMock(return_value=False)
            return cm

        open_mock.side_effect = fake_open
        cmd_files: List[str] = []

        async def fake_exec(cmd):
            for arg in cmd:
                if arg.startswith("--filename="):
                    cmd_files.append(arg.split("=", 1)[1])

        exec_mock.side_effect = fake_exec

        await gpcli.mirror_payload_content(entries_for_arch, dest_repo, private=False)

        self.assertEqual(cmd_files, ["/tmp/src_dest.public-0.txt", "/tmp/src_dest.public-1.txt"])
        self.assertEqual(
            written_files["/tmp/src_dest.public-0.txt"],
            [f"quay.io/redhat-user-workloads/art@sha256:{'a' * 64}={ml_dest}"],
        )
        self.assertEqual(
            sorted(written_files["/tmp/src_dest.public-1.txt"]),
            sorted(
                [
                    f"quay.io/redhat-user-workloads/art@sha256:{'b' * 64}={x86_dest}",
                    f"quay.io/redhat-user-workloads/art@sha256:{'c' * 64}={arm_dest}",
                ]
            ),
        )

    @patch("aiofiles.open")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_mirror_payload_content_reuses_public_repo_for_same_org_mount(self, exec_mock, open_mock):
        """Non-embargoed private images mount from the public repo in the same org; embargoed ones keep original source."""
        gpcli = rgp_cli.GenPayloadCli(output_dir="/tmp", apply=True, runtime=MagicMock(build_system='konflux'))
        pub_repo = "quay.io/openshift-release-dev/ocp-v5.0-art-dev"
        priv_repo = "quay.io/openshift-release-dev/ocp-v5.0-art-dev-priv"
        pub_hex = "1" * 64
        emb_hex = "2" * 64
        pub_src = f"quay.io/redhat-user-workloads/art@sha256:{pub_hex}"
        emb_src = f"quay.io/redhat-user-workloads/art@sha256:{emb_hex}"

        priv_entries = {
            "x86_64": {
                "public_comp": rgp_cli.PayloadEntry(
                    issues=[],
                    dest_pullspec=f"{priv_repo}:sha256-{pub_hex}",
                    image_inspector=Mock(get_pullspec=lambda: pub_src),
                ),
                "embargoed_comp": rgp_cli.PayloadEntry(
                    issues=[],
                    dest_pullspec=f"{priv_repo}:sha256-{emb_hex}",
                    image_inspector=Mock(get_pullspec=lambda: emb_src),
                ),
            }
        }

        buffer = io.StringIO()
        open_mock.return_value.__aenter__.return_value.write = AsyncMock(side_effect=lambda s: buffer.write(s))
        exec_mock.return_value = None

        public_dest_to_src = {f"{pub_repo}:sha256-{pub_hex}": pub_src}
        await gpcli.mirror_payload_content(
            priv_entries,
            priv_repo,
            private=True,
            reuse_from_repo=(pub_repo, public_dest_to_src),
        )

        lines = sorted(buffer.getvalue().splitlines())
        self.assertEqual(
            lines,
            sorted(
                [
                    f"{pub_repo}@sha256:{pub_hex}={priv_repo}:sha256-{pub_hex}",
                    f"{emb_src}={priv_repo}:sha256-{emb_hex}",
                ]
            ),
        )

    @patch("aiofiles.open")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_mirror_payload_content_mismatched_siblings(self, exec_mock, open_mock):
        """Test that mismatched siblings are not mirrored"""
        gpcli = rgp_cli.GenPayloadCli(output_dir="/tmp", apply=True, runtime=MagicMock(build_system='brew'))

        # Mark mismatched-image as having mismatched siblings
        gpcli.mismatched_siblings = ['mismatched-image']

        payload_entries = dict(
            good_image=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="good_pullspec",
                image_meta=Mock(distgit_key="good-image"),
                image_inspector=Mock(get_pullspec=lambda: "good_src"),
            ),
            mismatched_image=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="mismatched_pullspec",
                image_meta=Mock(distgit_key="mismatched-image"),
                image_inspector=Mock(get_pullspec=lambda: "mismatched_src"),
            ),
        )

        buffer = io.StringIO()
        open_mock.return_value.__aenter__.return_value.write = AsyncMock(side_effect=lambda s: buffer.write(s))
        exec_mock.return_value = None  # do not actually run the command

        await gpcli.mirror_payload_content({"s390x": payload_entries}, "quay.io/openshift-release-dev/ocp-v4.0-art-dev")

        lines = sorted(buffer.getvalue().splitlines())
        self.assertEqual(
            lines,
            ["good_src=good_pullspec"],  # mismatched_image notably absent
        )

    @parameterized.expand(
        [
            ('legacy', {'rhcos': {'mirror_to_release_dev': True}}, True),
            ('art_without_mirroring', {'rhcos': {'from_art': True}}, False),
            (
                'art_mirroring_disabled',
                {'rhcos': {'from_art': True, 'mirror_to_release_dev': False}},
                False,
            ),
            ('art_mirroring_enabled', {'rhcos': {'from_art': True, 'mirror_to_release_dev': True}}, True),
            (
                'rhcos_team_mirroring_enabled',
                {'rhcos': {'from_art': False, 'mirror_to_release_dev': True}},
                True,
            ),
            (
                'rhcos_team_mirroring_disabled',
                {'rhcos': {'from_art': False, 'mirror_to_release_dev': False}},
                False,
            ),
            ('default', {}, False),
        ]
    )
    @patch("aiofiles.open")
    @patch("artcommonlib.exectools.cmd_assert_async")
    async def test_mirror_payload_content_rhcos_digest_reference(
        self, _name, group_config, should_mirror, exec_mock, open_mock
    ):
        """Test that RHCOS images use digest references for IS spec entries,
        while the mirror destination uses the pseudo-tag format for GC prevention."""
        runtime = MagicMock(build_system='brew')
        runtime.group_config = Model(group_config)
        gpcli = rgp_cli.GenPayloadCli(output_dir="/tmp", apply=True, runtime=runtime)

        rhcos_src = "quay.io/redhat-user-workloads/some-tenant@sha256:faebd703abcd1234567890abcdef1234567890abcdef1234567890abcdef1234"
        payload_entries = dict(
            rhel_coreos=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec=rhcos_src,
                rhcos_build=Mock(),  # non-None to trigger the RHCOS path
            ),
            spam=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="spam_pullspec",
                image_inspector=Mock(get_pullspec=lambda: "spam_src"),
            ),
        )

        buffer = io.StringIO()
        open_mock.return_value.__aenter__.return_value.write = AsyncMock(side_effect=lambda s: buffer.write(s))
        exec_mock.return_value = None

        dest_repo = "quay.io/openshift-release-dev/ocp-v5.0-art-dev"
        await gpcli.mirror_payload_content({"x86_64": payload_entries}, dest_repo)

        # The mirror file should use the pseudo-tag format for the mirror destination (GC prevention)
        mirror_lines = sorted(buffer.getvalue().splitlines())
        if not should_mirror:
            self.assertEqual(mirror_lines, ['spam_src=spam_pullspec'])
            self.assertEqual(payload_entries['rhel_coreos'].dest_pullspec, rhcos_src)
            return

        expected_mirror_dest = f"{dest_repo}:sha256-faebd703abcd1234567890abcdef1234567890abcdef1234567890abcdef1234"
        self.assertEqual(mirror_lines, [f'{rhcos_src}={expected_mirror_dest}', 'spam_src=spam_pullspec'])

        # The IS spec entry (payload_entries dest_pullspec) should use digest reference format
        rhcos_entry = payload_entries["rhel_coreos"]
        expected_is_dest = f"{dest_repo}@sha256:faebd703abcd1234567890abcdef1234567890abcdef1234567890abcdef1234"
        self.assertEqual(
            rhcos_entry.dest_pullspec,
            expected_is_dest,
            "RHCOS IS spec entry should use digest reference (@sha256:...) not pseudo-tag (:sha256-...)",
        )

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.build_payload_istag")
    async def test_generate_specific_payload_imagestreams(self, build_mock):
        build_mock.side_effect = lambda name, _: name  # just to make the test simpler
        runtime = MagicMock(images=[], exclude=[], assembly_type=AssemblyTypes.STREAM)
        gpcli = flexmock(
            rgp_cli.GenPayloadCli(
                runtime=runtime,
                apply=True,
                is_name="release",
                is_namespace="ocp",
            )
        )
        payload_entries = dict(
            rhcos=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="dummy",
            ),
            spam=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="dummy",
                build_record_inspector=Mock(BrewBuildRecordInspector, is_under_embargo=lambda: True),
            ),
            eggs=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="dummy",
                build_record_inspector=Mock(BrewBuildRecordInspector, is_under_embargo=lambda: False),
            ),
        )

        # these need to be true across two calls to generate_specific_payload_imagestreams()
        gpcli.write_imagestream_artifact_file = AsyncMock()
        gpcli.apply_arch_imagestream = AsyncMock()

        # test when we're building a public payload with an embargoed image
        multi_specs = {True: dict(), False: dict()}
        await gpcli.generate_specific_payload_imagestreams("s390x", False, payload_entries, multi_specs)
        self.maxDiff = None
        self.assertEqual(
            multi_specs,
            {
                True: dict(),
                False: dict(
                    rhcos=dict(s390x=payload_entries["rhcos"]),
                    # spam is embargoed and excluded from public payload (not even an empty dict)
                    eggs=dict(s390x=payload_entries["eggs"]),
                ),
            },
        )
        gpcli.write_imagestream_artifact_file.assert_awaited_once_with(
            "ocp-s390x", "release-s390x", ["rhcos", "eggs"], True
        )
        gpcli.apply_arch_imagestream.assert_awaited_once()

        # and when we're building a private payload too
        gpcli.write_imagestream_artifact_file = AsyncMock()
        runtime.images.append("anything")  # just to exercise the other branch of logic
        gpcli.apply = False  # just to exercise the other branch of logic
        await gpcli.generate_specific_payload_imagestreams("s390x", True, payload_entries, multi_specs)
        self.assertEqual(
            multi_specs,
            {
                True: dict(
                    rhcos=dict(s390x=payload_entries["rhcos"]),
                    spam=dict(s390x=payload_entries["spam"]),
                    eggs=dict(s390x=payload_entries["eggs"]),
                ),
                False: dict(
                    rhcos=dict(s390x=payload_entries["rhcos"]),
                    # spam was skipped in public payload (not even an empty dict)
                    eggs=dict(s390x=payload_entries["eggs"]),
                ),
            },
        )
        gpcli.write_imagestream_artifact_file.assert_awaited_once_with(
            "ocp-s390x-priv", "release-s390x-priv", ["rhcos", "spam", "eggs"], True
        )
        gpcli.apply_arch_imagestream.assert_awaited_once()

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.build_payload_istag")
    async def test_generate_specific_payload_imagestreams_mismatched_siblings(self, build_mock):
        """Test that mismatched siblings are excluded from imagestreams and multi_specs"""
        build_mock.side_effect = lambda name, _: name  # just to make the test simpler
        runtime = MagicMock(images=[], exclude=[], assembly_type=AssemblyTypes.STREAM)
        gpcli = flexmock(
            rgp_cli.GenPayloadCli(
                runtime=runtime,
                apply=True,
                is_name="release",
                is_namespace="ocp",
            )
        )

        # Mark 'mismatched-image' as having mismatched siblings
        gpcli.mismatched_siblings = ['mismatched-image']

        payload_entries = dict(
            rhcos=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="dummy",
            ),
            good_image=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="dummy",
                image_meta=Mock(distgit_key="good-image"),
                build_record_inspector=Mock(BrewBuildRecordInspector, is_under_embargo=lambda: False),
            ),
            mismatched_image=rgp_cli.PayloadEntry(
                issues=[],
                dest_pullspec="dummy",
                image_meta=Mock(distgit_key="mismatched-image"),
                build_record_inspector=Mock(BrewBuildRecordInspector, is_under_embargo=lambda: False),
            ),
        )

        gpcli.write_imagestream_artifact_file = AsyncMock()
        gpcli.apply_arch_imagestream = AsyncMock()

        multi_specs = {True: dict(), False: dict()}
        await gpcli.generate_specific_payload_imagestreams("x86_64", False, payload_entries, multi_specs)

        # Verify that mismatched-image was excluded from the imagestream tags
        # It should not appear in multi_specs at all (not even as an empty dict)
        self.assertEqual(
            multi_specs,
            {
                True: dict(),
                False: dict(
                    rhcos=dict(x86_64=payload_entries["rhcos"]),
                    good_image=dict(x86_64=payload_entries["good_image"]),
                    # mismatched_image is completely absent from multi_specs
                ),
            },
        )

        # Verify that only rhcos and good_image were included in the istags (not mismatched_image)
        # Note: x86_64 (amd64) doesn't get an arch suffix, so it's just "ocp" and "release"
        gpcli.write_imagestream_artifact_file.assert_awaited_once_with("ocp", "release", ["rhcos", "good_image"], True)

    @patch("aiofiles.open")
    async def test_write_imagestream_artifact_file(self, open_mock):
        gpcli = rgp_cli.GenPayloadCli(
            output_dir="/tmp",
            runtime=Mock(
                brew_event="999999",
                assembly_type=AssemblyTypes.STREAM,
            ),
        )

        buffer = io.StringIO()
        open_mock.return_value.__aenter__.return_value.write = AsyncMock(side_effect=lambda s: buffer.write(s))

        await gpcli.write_imagestream_artifact_file("ocp-s390x", "release-s390x", ["rhcos", "eggs"], True)
        self.assertEqual(
            buffer.getvalue().strip(),
            f"""
apiVersion: image.openshift.io/v1
kind: ImageStream
metadata:
  annotations:
    release.openshift.io/build-url: {os.getenv('BUILD_URL', "''")}
    release.openshift.io/runtime-brew-event: '999999'
  name: release-s390x
  namespace: ocp-s390x
spec:
  tags:
  - rhcos
  - eggs
        """.strip(),
        )

    @patch("doozerlib.cli.release_gen_payload.exectools.cmd_assert_async", new_callable=AsyncMock)
    @patch("doozerlib.cli.release_gen_payload.oc")
    async def test_apply_arch_imagestream(self, oc_mock, cmd_assert_mock):
        # pretty much just ensuring names aren't messed up, not checking logic
        gpcli = flexmock(rgp_cli.GenPayloadCli())
        gpcli.ensure_imagestream_apiobj = Mock()
        gpcli.apply_imagestream_update = AsyncMock()
        gpcli.apply_imagestream_update.return_value = ({"prune-me"}, {"add-me"})
        await gpcli.apply_arch_imagestream("ocp-s390x", "release-s390x", ["prune-me", "add-me"], True)
        gpcli.ensure_imagestream_apiobj.assert_called()
        gpcli.apply_imagestream_update.assert_awaited()
        cmd_assert_mock.assert_awaited_once_with(
            [
                'oc',
                'delete',
                'istag/release-s390x:prune-me',
                '-n',
                'ocp-s390x',
                '--ignore-not-found',
            ]
        )

    @patch("doozerlib.cli.release_gen_payload.oc")
    def test_ensure_imagestream_apiobj(self, oc_mock):
        # pretty much just ensuring names aren't messed up, not checking logic
        gpcli = rgp_cli.GenPayloadCli()
        gpcli.ensure_imagestream_apiobj("release-s390x")
        oc_mock.selector.return_value = Mock(object=lambda **_: False)  # other branch
        gpcli.ensure_imagestream_apiobj("release-s390x")

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.build_inconsistency_annotations")
    @patch("doozerlib.cli.release_gen_payload.modify_and_replace_api_object")
    async def test_apply_imagestream_update(self, mar_mock, binc_mock):
        gpcli = rgp_cli.GenPayloadCli(
            output_dir="/tmp",
            runtime=Mock(
                brew_event="999999",
                assembly_type=AssemblyTypes.STREAM,
            ),
        )

        # make method do basically what it would, without writing all the files
        mar_mock.side_effect = lambda apiobj, func, *_: func(apiobj)
        # return a stub inconsistency annotation
        binc_mock.side_effect = lambda issues: {
            "release.openshift.io/inconsistency": ",".join(str(it) for it in issues),
        }

        istream_apiobj = Mock(
            oc.APIObject,
            model=oc.Model(
                dict(
                    metadata=dict(),
                    spec=dict(
                        tags=[
                            dict(name="spam"),
                        ]
                    ),
                )
            ),
        )
        new_istags = [dict(name="eggs")]

        # test when it's a partial update, should just be additive
        (pruning, adding) = await gpcli.apply_imagestream_update(istream_apiobj, new_istags, True)
        self.assertEqual(pruning, set(), "nothing should be pruned in partial update")
        self.assertEqual(adding, {"eggs"}, "new thing added with update")
        self.assertEqual(
            istream_apiobj.model.spec.tags, [dict(name="eggs"), dict(name="spam")], "tags should be combined"
        )
        self.assertIn("release.openshift.io/inconsistency", istream_apiobj.model.metadata.annotations)

        # test when it's a full update, only the new should remain
        gpcli.assembly_issues = ["issue1", "issue2"]
        (pruning, adding) = await gpcli.apply_imagestream_update(istream_apiobj, new_istags, False)
        self.assertEqual(istream_apiobj.model.spec.tags, [dict(name="eggs")], "should be only new tags")
        self.assertEqual(pruning, {"spam"}, "should be pruned with complete update")
        self.assertEqual(adding, set(), "eggs added in previous update")
        self.assertEqual(
            "issue1,issue2", istream_apiobj.model.metadata.annotations["release.openshift.io/inconsistency"]
        )

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.build_inconsistency_annotations")
    @patch("doozerlib.cli.release_gen_payload.modify_and_replace_api_object")
    async def test_apply_imagestream_update_prunes_deprecated_tags(self, mar_mock, binc_mock):
        """
        During an incomplete_payload_update, tags that are NOT in full_payload_tag_names
        should be identified as deprecated and pruned.
        """
        gpcli = rgp_cli.GenPayloadCli(
            output_dir="/tmp",
            runtime=Mock(
                brew_event="999999",
                assembly_type=AssemblyTypes.STREAM,
            ),
        )

        mar_mock.side_effect = lambda apiobj, func, *_: func(apiobj)
        binc_mock.side_effect = lambda issues: {
            "release.openshift.io/inconsistency": ",".join(str(it) for it in issues),
        }

        istream_apiobj = Mock(
            oc.APIObject,
            model=oc.Model(
                dict(
                    metadata=dict(),
                    spec=dict(
                        tags=[
                            dict(name="active-image"),
                            dict(name="deprecated-image"),
                            dict(name="embargoed-image"),
                        ]
                    ),
                )
            ),
        )
        # Only active-image is in the incoming istags (embargoed-image was skipped)
        new_istags = [dict(name="active-image")]
        # Full payload knows about active-image and embargoed-image, but NOT deprecated-image
        full_payload_tag_names = {"active-image", "embargoed-image"}

        (pruning, adding) = await gpcli.apply_imagestream_update(
            istream_apiobj, new_istags, True, full_payload_tag_names
        )
        self.assertEqual(pruning, {"deprecated-image"}, "deprecated tag should be pruned")
        self.assertEqual(adding, set(), "no new tags")
        tag_names = [t["name"] if isinstance(t, dict) else t.name for t in istream_apiobj.model.spec.tags]
        self.assertIn("active-image", tag_names, "active tag should remain")
        self.assertIn("embargoed-image", tag_names, "embargoed tag should be preserved")
        self.assertNotIn("deprecated-image", tag_names, "deprecated tag should not be in final tags")

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.build_inconsistency_annotations")
    @patch("doozerlib.cli.release_gen_payload.modify_and_replace_api_object")
    async def test_apply_imagestream_update_preserves_tags_when_filtered(self, mar_mock, binc_mock):
        """
        When full_payload_tag_names is None (--images/--exclude used), all extra tags
        should be preserved during incomplete_payload_update, matching original behavior.
        """
        gpcli = rgp_cli.GenPayloadCli(
            output_dir="/tmp",
            runtime=Mock(
                brew_event="999999",
                assembly_type=AssemblyTypes.STREAM,
            ),
        )

        mar_mock.side_effect = lambda apiobj, func, *_: func(apiobj)
        binc_mock.side_effect = lambda issues: {
            "release.openshift.io/inconsistency": ",".join(str(it) for it in issues),
        }

        istream_apiobj = Mock(
            oc.APIObject,
            model=oc.Model(
                dict(
                    metadata=dict(),
                    spec=dict(
                        tags=[
                            dict(name="existing-tag"),
                            dict(name="another-tag"),
                        ]
                    ),
                )
            ),
        )
        new_istags = [dict(name="existing-tag")]

        # full_payload_tag_names=None means we can't determine deprecated tags
        (pruning, _adding) = await gpcli.apply_imagestream_update(istream_apiobj, new_istags, True, None)
        self.assertEqual(pruning, set(), "nothing should be pruned when full set is unknown")
        tag_names = [t["name"] if isinstance(t, dict) else t.name for t in istream_apiobj.model.spec.tags]
        self.assertIn("another-tag", tag_names, "unknown tag should be preserved when filtered")

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.build_inconsistency_annotations")
    @patch("doozerlib.cli.release_gen_payload.modify_and_replace_api_object")
    async def test_apply_imagestream_update_full_update_unchanged(self, mar_mock, binc_mock):
        """
        When incomplete_payload_update is False (full update), behavior should be
        unchanged regardless of full_payload_tag_names.
        """
        gpcli = rgp_cli.GenPayloadCli(
            output_dir="/tmp",
            runtime=Mock(
                brew_event="999999",
                assembly_type=AssemblyTypes.STREAM,
            ),
        )

        mar_mock.side_effect = lambda apiobj, func, *_: func(apiobj)
        binc_mock.side_effect = lambda issues: {
            "release.openshift.io/inconsistency": ",".join(str(it) for it in issues),
        }

        istream_apiobj = Mock(
            oc.APIObject,
            model=oc.Model(
                dict(
                    metadata=dict(),
                    spec=dict(
                        tags=[
                            dict(name="old-tag"),
                        ]
                    ),
                )
            ),
        )
        new_istags = [dict(name="new-tag")]

        # Full update with full_payload_tag_names set — should still prune old-tag
        (pruning, adding) = await gpcli.apply_imagestream_update(istream_apiobj, new_istags, False, {"new-tag"})
        self.assertEqual(pruning, {"old-tag"}, "full update should prune old tags regardless")
        self.assertEqual(adding, {"new-tag"}, "new tag should be added")
        self.assertEqual(istream_apiobj.model.spec.tags, [dict(name="new-tag")], "only new tags should remain")

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.build_inconsistency_annotations")
    @patch("doozerlib.cli.release_gen_payload.modify_and_replace_api_object")
    async def test_apply_imagestream_update_prunes_stale_status_tags(self, mar_mock, binc_mock):
        """
        Tags that exist in .status.tags but not in .spec.tags and not in the
        expected payload set should be detected as stale and added to pruning_tags.
        This covers the case where build-sync removed a tag from .spec.tags but
        the OpenShift image registry controller left it in .status.tags.
        """
        gpcli = rgp_cli.GenPayloadCli(
            output_dir="/tmp",
            runtime=Mock(
                brew_event="999999",
                assembly_type=AssemblyTypes.STREAM,
            ),
        )

        mar_mock.side_effect = lambda apiobj, func, *_: func(apiobj)
        binc_mock.side_effect = lambda issues: {
            "release.openshift.io/inconsistency": ",".join(str(it) for it in issues),
        }

        istream_apiobj = Mock(
            oc.APIObject,
            model=oc.Model(
                dict(
                    metadata=dict(),
                    spec=dict(
                        tags=[
                            dict(name="active-image"),
                        ]
                    ),
                    status=dict(
                        tags=[
                            dict(tag="active-image"),
                            dict(tag="stale-image"),  # exists in status but not in spec
                        ]
                    ),
                )
            ),
        )
        new_istags = [dict(name="active-image")]
        # full_payload_tag_names does NOT include stale-image
        full_payload_tag_names = {"active-image"}

        # Full update: stale-image is not in spec so it won't appear in spec-based
        # pruning, but it IS in .status.tags and should be pruned
        (pruning, adding) = await gpcli.apply_imagestream_update(
            istream_apiobj, new_istags, False, full_payload_tag_names
        )
        self.assertIn("stale-image", pruning, "stale status tag should be pruned")
        self.assertEqual(adding, set(), "no new tags")

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.build_inconsistency_annotations")
    @patch("doozerlib.cli.release_gen_payload.modify_and_replace_api_object")
    async def test_apply_imagestream_update_preserves_expected_status_tags(self, mar_mock, binc_mock):
        """
        Tags in .status.tags that ARE in the expected payload set (full_payload_tag_names)
        should NOT be pruned, even if they don't appear in the incoming istags.
        This protects tags that are legitimately in the payload but were skipped
        in this particular run (e.g. due to embargo).
        """
        gpcli = rgp_cli.GenPayloadCli(
            output_dir="/tmp",
            runtime=Mock(
                brew_event="999999",
                assembly_type=AssemblyTypes.STREAM,
            ),
        )

        mar_mock.side_effect = lambda apiobj, func, *_: func(apiobj)
        binc_mock.side_effect = lambda issues: {
            "release.openshift.io/inconsistency": ",".join(str(it) for it in issues),
        }

        istream_apiobj = Mock(
            oc.APIObject,
            model=oc.Model(
                dict(
                    metadata=dict(),
                    spec=dict(
                        tags=[
                            dict(name="tag-a"),
                        ]
                    ),
                    status=dict(
                        tags=[
                            dict(tag="tag-a"),
                            dict(tag="tag-b"),  # in status but not in spec; IS expected
                        ]
                    ),
                )
            ),
        )
        new_istags = [dict(name="tag-a")]
        # tag-b IS in the full expected payload set — it should NOT be pruned
        full_payload_tag_names = {"tag-a", "tag-b"}

        (pruning, adding) = await gpcli.apply_imagestream_update(
            istream_apiobj, new_istags, False, full_payload_tag_names
        )
        self.assertNotIn("tag-b", pruning, "expected status tag should NOT be pruned")

    @patch("doozerlib.cli.release_gen_payload.PayloadGenerator.build_inconsistency_annotations")
    @patch("doozerlib.cli.release_gen_payload.modify_and_replace_api_object")
    async def test_apply_imagestream_update_no_status_pruning_when_filtered(self, mar_mock, binc_mock):
        """
        When full_payload_tag_names is None (--images/--exclude used), no
        .status.tags entries should be pruned because we can't distinguish
        deprecated tags from simply-not-selected ones.
        """
        gpcli = rgp_cli.GenPayloadCli(
            output_dir="/tmp",
            runtime=Mock(
                brew_event="999999",
                assembly_type=AssemblyTypes.STREAM,
            ),
        )

        mar_mock.side_effect = lambda apiobj, func, *_: func(apiobj)
        binc_mock.side_effect = lambda issues: {
            "release.openshift.io/inconsistency": ",".join(str(it) for it in issues),
        }

        istream_apiobj = Mock(
            oc.APIObject,
            model=oc.Model(
                dict(
                    metadata=dict(),
                    spec=dict(
                        tags=[
                            dict(name="existing-tag"),
                        ]
                    ),
                    status=dict(
                        tags=[
                            dict(tag="existing-tag"),
                            dict(tag="status-only-tag"),
                        ]
                    ),
                )
            ),
        )
        new_istags = [dict(name="existing-tag")]

        # full_payload_tag_names=None means we can't determine deprecated tags
        (pruning, _adding) = await gpcli.apply_imagestream_update(istream_apiobj, new_istags, True, None)
        self.assertNotIn(
            "status-only-tag", pruning, "status tags should NOT be pruned when full payload set is unknown"
        )

    def test_get_multi_release_names(self):
        runtime = MagicMock(
            assembly="stream",
            assembly_type=AssemblyTypes.STREAM,
            get_minor_version=lambda: "4.10",
        )
        gpcli = rgp_cli.GenPayloadCli(runtime)
        expected = r"^4.10.0-0.nightly-multi[-\d]+$"
        self.assertRegex(gpcli.get_multi_release_names(False)[0], expected)

        runtime.assembly = "spam"
        runtime.assembly_type = AssemblyTypes.CUSTOM
        expected = r"^4.10.0-0.art-assembly-spam-multi[-\d]+$"
        self.assertRegex(gpcli.get_multi_release_names(False)[0], expected)

    async def test_build_multi_istag(self):
        gpcli = flexmock(rgp_cli.GenPayloadCli())
        args = dict(
            dest_manifest_list_pullspec="quay.io/org/repo:spam",
            image_inspector=Mock(get_manifest_list_digest=lambda: "sha256:abcdef"),
            issues=[],
            dest_pullspec="quay.io/org/repo:eggs",
        )
        arch_to_payload_entry = dict(  # both same
            s390x=rgp_cli.PayloadEntry(**args),
            ppc64le=rgp_cli.PayloadEntry(**args),
        )

        # test that we get the first flow where it just reuses the pullspec w/ digest
        gpcli.create_multi_manifest_list = AsyncMock(return_value="")
        self.assertEqual(
            await gpcli.build_multi_istag("spam", arch_to_payload_entry, "ocp"),
            {
                "annotations": {},
                "from": dict(kind="DockerImage", name="quay.io/org/repo@sha256:abcdef"),
                "name": "spam",
                "importPolicy": {"importMode": "PreserveOriginal"},
            },
        )
        gpcli.create_multi_manifest_list.assert_not_awaited()

        # test that we get the second flow with mismatched entries where it creates a manifest list
        args["dest_manifest_list_pullspec"] = "quay.io/org/repo:spam-alt"
        arch_to_payload_entry["x86_64"] = rgp_cli.PayloadEntry(**args)
        gpcli.create_multi_manifest_list = AsyncMock(return_value="new-manifest-list-pullspec")
        self.assertEqual(
            await gpcli.build_multi_istag("spam", arch_to_payload_entry, "ocp"),
            {
                "annotations": {},
                "from": dict(kind="DockerImage", name="new-manifest-list-pullspec"),
                "name": "spam",
                "importPolicy": {"importMode": "PreserveOriginal"},
            },
        )
        gpcli.create_multi_manifest_list.assert_awaited_once_with("spam", arch_to_payload_entry, "ocp")

    @patch("doozerlib.cli.release_gen_payload.find_manifest_list_sha")
    @patch("artcommonlib.exectools.cmd_assert_async")
    @patch("aiofiles.open")
    async def test_create_multi_manifest_list(self, open_mock, exec_mock, fmlsha_mock):
        with patch.dict(os.environ, {}, clear=True):
            runtime = MagicMock(uuid="uuid", registry_config="/tmp/quay-auth.json")
            gpcli = rgp_cli.GenPayloadCli(runtime, output_dir="/tmp", organization="org", repository="repo")

            buffer = io.StringIO()
            open_mock.return_value.__aenter__.return_value.write = AsyncMock(side_effect=lambda s: buffer.write(s))
            exec_mock.return_value = None  # do not actually run the command
            fmlsha_mock.return_value = "sha256:abcdef"

            arch_to_payload_entry = dict(
                s390x=rgp_cli.PayloadEntry(
                    issues=[],
                    dest_pullspec="quay.io/org/repo:eggs-s390x",
                ),
                ppc64le=rgp_cli.PayloadEntry(
                    issues=[],
                    dest_pullspec="quay.io/org/repo:eggs-ppc64le",
                ),
            )
            await gpcli.create_multi_manifest_list("spam", arch_to_payload_entry, "ocp-multi")

        self.assertEqual(
            exec_mock.call_args[0][0],
            [
                "manifest-tool",
                "--docker-cfg=/tmp/quay-auth.json",
                "push",
                "from-spec",
                "/tmp/ocp-multi.spam.manifest-list.yaml",
            ],
        )
        fmlsha_mock.assert_awaited_once()
        self.assertEqual(fmlsha_mock.await_args.kwargs["registry_config"], "/tmp/quay-auth.json")
        ml = yaml.safe_load(buffer.getvalue())
        self.assertRegex(ml["image"], r"^quay.io/org/repo:sha256-")
        self.assertEqual(len(ml["manifests"]), 2)

    @patch("artcommonlib.exectools.cmd_assert_async")
    @patch("pathlib.Path.open")
    async def test_create_multi_release_images(self, open_mock, exec_mock):
        runtime = MagicMock(registry_config="/tmp/quay-auth.json")
        gpcli = flexmock(rgp_cli.GenPayloadCli(runtime, output_dir="/tmp"))

        exec_mock.return_value = None  # do not actually execute command
        cmgr = MagicMock(__enter__=lambda _: io.StringIO())  # mock Path.open()
        open_mock.return_value = cmgr

        gpcli.create_multi_release_manifest_list = AsyncMock(return_value="some_pullspec")

        self.assertEqual(
            await gpcli.create_multi_release_image(
                imagestream_name="isname",
                multi_release_is=dict(example="spam"),
                multi_release_dest="quay.io/org/repo:spam",
                multi_release_name="relname",
                multi_specs={False: {"cluster-version-operator": dict(arch=Mock(dest_pullspec="dest"))}},
                private_mode=False,
            ),
            "some_pullspec",
        )
        gpcli.create_multi_release_manifest_list.assert_awaited_once_with(
            {"arch": "quay.io/org/repo:spam-arch"}, 'isname', 'quay.io/org/repo:spam'
        )

    @patch("doozerlib.cli.release_gen_payload.find_manifest_list_sha")
    @patch("doozerlib.cli.release_gen_payload.GenPayloadCli.mirror_payload_content")
    @patch("artcommonlib.exectools.cmd_assert_async")
    @patch("aiofiles.open")
    async def test_create_multi_release_manifest_list(
        self, open_mock, exec_mock, mirror_payload_content_mock, fmlsha_mock
    ):
        with patch.dict(os.environ, {}, clear=True):
            runtime = MagicMock(registry_config="/tmp/quay-auth.json")
            gpcli = rgp_cli.GenPayloadCli(runtime, output_dir="/tmp")

            exec_mock.return_value = None  # do not actually execute command
            buffer = io.StringIO()
            open_mock.return_value.__aenter__.return_value.write = AsyncMock(side_effect=lambda s: buffer.write(s))
            fmlsha_mock.return_value = "sha256:abcdef"

            pullspec = await gpcli.create_multi_release_manifest_list(
                arch_release_dests=dict(x86_64="pullspec:x86"),
                imagestream_name="isname",
                multi_release_dest="quay.io/org/repo:spam",
            )
        self.assertEqual(pullspec, "quay.io/org/repo@sha256:abcdef")
        self.assertEqual(
            exec_mock.call_args[0][0],
            [
                "manifest-tool",
                "--docker-cfg=/tmp/quay-auth.json",
                "push",
                "from-spec",
                "/tmp/isname.manifest-list.yaml",
            ],
        )
        fmlsha_mock.assert_awaited_once()
        self.assertEqual(fmlsha_mock.await_args.kwargs["registry_config"], "/tmp/quay-auth.json")
        self.assertEqual(
            buffer.getvalue().strip(),
            """
image: quay.io/org/repo:spam
manifests:
- image: pullspec:x86
  platform:
    architecture: amd64
    os: linux
        """.strip(),
        )

    @patch("doozerlib.cli.release_gen_payload.what_is_in_master", return_value="4.19")
    @patch("doozerlib.cli.release_gen_payload.modify_and_replace_api_object")
    async def test_apply_multi_imagestream_update(self, mar_mock, _):
        gpcli = flexmock(
            rgp_cli.GenPayloadCli(output_dir="/tmp", runtime=MagicMock(assembly_type=AssemblyTypes.STREAM))
        )

        # make MAR method do basically what it would, without writing all the files
        mar_mock.side_effect = lambda apiobj, func, *_: func(apiobj)

        # test object to modify - really testing inline function
        istream_apiobj = Mock(
            oc.APIObject,
            model=oc.Model(
                dict(
                    metadata=dict(),
                    spec=dict(
                        tags=[
                            dict(
                                name=as_multi_release_name("spam0-nightly"),
                                annotations={'release.openshift.io/phase': 'Accepted'},
                            ),
                            dict(
                                name=as_multi_release_name("spam1-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam2-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam3-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam4-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam5-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam6-nightly"),
                                annotations={'release.openshift.io/phase': 'Accepted'},
                            ),
                            dict(
                                name="tickle",  # non-nightly tag
                                annotations=None,
                            ),
                        ]
                    ),
                )
            ),
        )
        gpcli.should_receive("ensure_imagestream_apiobj").once().and_return(istream_apiobj)

        def contains(name: str):
            for tag in istream_apiobj.model.spec.tags:
                if tag.name == name:
                    return True
            return False

        await gpcli.apply_multi_imagestream_update("final_pullspec", "is_name", "multi_release_name")
        self.assertFalse(contains(name=as_multi_release_name("spam1-nightly")), "old rejected should have been pruned")
        self.assertTrue(contains(name=as_multi_release_name("spam2-nightly")), "recent rejected not pruned")
        self.assertTrue(contains(name=as_multi_release_name("spam6-nightly")), "new accepted not pruned")
        self.assertTrue(contains(name=as_multi_release_name("spam0-nightly")), "older 2nd accepted not pruned")
        self.assertTrue(contains(name="tickle"), "non-nightly tag should be preserved")

        new_tag_annotations = istream_apiobj.model.spec.tags[-1]['annotations']
        self.assertEqual('false', new_tag_annotations['release.openshift.io/rewrite'])
        self.assertEqual(os.getenv('BUILD_URL', ''), new_tag_annotations['release.openshift.io/build-url'])
        self.assertIn('release.openshift.io/runtime-brew-event', new_tag_annotations)

    def _make_bbii(self, configured_mode, actual_hermetic, nvr="test-1.0-1"):
        """Helper to create mock build record inspector for hermetic mismatch tests."""
        build_obj = Mock()
        build_obj.hermetic = actual_hermetic

        image_meta = Mock()
        image_meta.get_konflux_network_mode.return_value = configured_mode

        bbii = Mock()
        bbii.get_image_meta.return_value = image_meta
        bbii.get_build_obj.return_value = build_obj
        bbii.get_nvr.return_value = nvr
        return bbii

    def test_detect_hermetic_mismatches_configured_hermetic_built_non_hermetic(self):
        """Configured hermetic but built non-hermetically should produce an issue."""
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), build_system='konflux'))
        bbii = self._make_bbii(configured_mode="hermetic", actual_hermetic=False, nvr="spam-1.0-1")
        ai = Mock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"spam": bbii}

        gpcli.detect_hermetic_mismatches(ai)

        self.assertEqual(len(gpcli.assembly_issues), 1)
        issue = gpcli.assembly_issues[0]
        self.assertEqual(issue.code, AssemblyIssueCode.MISMATCHED_NETWORK_MODE)
        self.assertEqual(issue.component, "spam")
        self.assertIn("non-hermetic", issue.msg)

    def test_detect_hermetic_mismatches_configured_open_built_hermetic(self):
        """Configured open but built hermetically should NOT produce an issue."""
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), build_system='konflux'))
        bbii = self._make_bbii(configured_mode="open", actual_hermetic=True, nvr="eggs-2.0-1")
        ai = Mock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"eggs": bbii}

        gpcli.detect_hermetic_mismatches(ai)

        self.assertEqual(gpcli.assembly_issues, [])

    def test_detect_hermetic_mismatches_match_hermetic(self):
        """Configured hermetic and built hermetically should produce no issues."""
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), build_system='konflux'))
        bbii = self._make_bbii(configured_mode="hermetic", actual_hermetic=True, nvr="foo-1.0-1")
        ai = Mock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"foo": bbii}

        gpcli.detect_hermetic_mismatches(ai)

        self.assertEqual(gpcli.assembly_issues, [])

    def test_detect_hermetic_mismatches_match_open(self):
        """Configured open and built non-hermetically should produce no issues."""
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), build_system='konflux'))
        bbii = self._make_bbii(configured_mode="open", actual_hermetic=False, nvr="bar-1.0-1")
        ai = Mock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"bar": bbii}

        gpcli.detect_hermetic_mismatches(ai)

        self.assertEqual(gpcli.assembly_issues, [])

    def test_detect_hermetic_mismatches_defaults_to_open(self):
        """Default network mode ('open') with non-hermetic build should produce no issues."""
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), build_system='konflux'))
        bbii = self._make_bbii(configured_mode="open", actual_hermetic=False, nvr="default-1.0-1")
        ai = Mock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"default-img": bbii}

        gpcli.detect_hermetic_mismatches(ai)

        self.assertEqual(gpcli.assembly_issues, [])

    def test_detect_hermetic_mismatches_skips_none_bbii(self):
        """Images with no build record inspector (None) should be skipped."""
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), build_system='konflux'))
        ai = Mock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"missing-img": None}

        gpcli.detect_hermetic_mismatches(ai)

        self.assertEqual(gpcli.assembly_issues, [])

    def test_detect_hermetic_mismatches_multiple_images(self):
        """Only mismatched images produce issues; matched ones do not."""
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), build_system='konflux'))
        good_bbii = self._make_bbii(configured_mode="hermetic", actual_hermetic=True, nvr="good-1.0-1")
        bad_bbii = self._make_bbii(configured_mode="hermetic", actual_hermetic=False, nvr="bad-1.0-1")
        ai = Mock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"good-img": good_bbii, "bad-img": bad_bbii}

        gpcli.detect_hermetic_mismatches(ai)

        self.assertEqual(len(gpcli.assembly_issues), 1)
        self.assertEqual(gpcli.assembly_issues[0].component, "bad-img")

    def test_detect_hermetic_mismatches_skips_brew_builds(self):
        """Brew builds should be skipped - they don't have hermetic attribute."""
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(build_system='brew'))
        ai = Mock(AssemblyInspector)

        gpcli.detect_hermetic_mismatches(ai)

        ai.get_group_release_images.assert_not_called()
        self.assertEqual(gpcli.assembly_issues, [])

    @patch("doozerlib.cli.release_gen_payload.what_is_in_master", return_value="4.19")
    @patch("doozerlib.cli.release_gen_payload.modify_and_replace_api_object")
    async def test_apply_multi_imagestream_update_retain_accepted(self, mar_mock, _):
        gpcli = flexmock(
            rgp_cli.GenPayloadCli(output_dir="/tmp", runtime=MagicMock(assembly_type=AssemblyTypes.STREAM))
        )

        # make MAR method do basically what it would, without writing all the files
        mar_mock.side_effect = lambda apiobj, func, *_: func(apiobj)

        # test object to modify - really testing inline function
        istream_apiobj = Mock(
            oc.APIObject,
            model=oc.Model(
                dict(
                    metadata=dict(),
                    spec=dict(
                        tags=[
                            dict(
                                name=as_multi_release_name("spam-1-nightly"),
                                annotations={'release.openshift.io/phase': 'Accepted'},
                            ),
                            dict(
                                name=as_multi_release_name("spam0-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam1-nightly"),
                                annotations={'release.openshift.io/phase': 'Accepted'},
                            ),
                            dict(
                                name=as_multi_release_name("spam2-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam3-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam4-nightly"),
                                annotations={'release.openshift.io/phase': 'Accepted'},
                            ),
                            dict(
                                name=as_multi_release_name("spam5-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam6-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam7-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam8-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                            dict(
                                name=as_multi_release_name("spam9-nightly"),
                                annotations={'release.openshift.io/phase': 'Rejected'},
                            ),
                        ]
                    ),
                )
            ),
        )
        gpcli.should_receive("ensure_imagestream_apiobj").once().and_return(istream_apiobj)

        await gpcli.apply_multi_imagestream_update("final_pullspec", "is_name", "multi_release_name")

        def contains(name: str):
            for tag in istream_apiobj.model.spec.tags:
                if tag.name == name:
                    return True
            return False

        self.assertFalse(
            contains(name=as_multi_release_name("spam-1-nightly")), "oldest accepted release should have been pruned"
        )
        self.assertTrue(
            contains(name=as_multi_release_name("spam1-nightly")), "accepted release should not have been pruned"
        )
        self.assertTrue(
            contains(name=as_multi_release_name("spam4-nightly")), "2nd accepted release should not have been pruned"
        )
        self.assertFalse(
            contains(name=as_multi_release_name("spam0-nightly")), "oldest rejected release should have been pruned"
        )

        new_tag_annotations = istream_apiobj.model.spec.tags[-1]['annotations']
        self.assertEqual('false', new_tag_annotations['release.openshift.io/rewrite'])
        self.assertEqual(os.getenv('BUILD_URL', ''), new_tag_annotations['release.openshift.io/build-url'])
        self.assertIn('release.openshift.io/runtime-brew-event', new_tag_annotations)

    def _make_rpm_meta(self, source_url, distgit_key, el_targets=None):
        """
        Helper to build a mock RPMMetadata for RPM/image sibling tests.
        """
        if el_targets is None:
            el_targets = [9]
        raw_config = Model(dict(content=dict(source=dict(git=dict(url=source_url)))))
        meta = MagicMock()
        meta.raw_config = raw_config
        meta.distgit_key = distgit_key
        meta.determine_rhel_targets.return_value = el_targets
        return meta

    def test_detect_rpm_image_sibling_mismatch_flags_different_commits(self):
        """
        RPM and image from the same repo at different commits should be flagged.
        """
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), assembly="stream"))

        img = self._make_sibling_inspector(
            "git@github.com:openshift-priv/kubernetes.git", "aaa1234abcdef", "openshift-enterprise-hyperkube"
        )
        ai = MagicMock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"openshift-enterprise-hyperkube": img}

        rpm_meta = self._make_rpm_meta("git@github.com:openshift-priv/kubernetes.git", "openshift")
        gpcli.runtime.rpm_metas.return_value = [rpm_meta]
        ai.get_group_rpm_build_dicts.return_value = {
            "openshift": {
                "nvr": "openshift-4.20.0-202605061218.p2.gbbb5678.assembly.stream.el9",
                "release": "202605061218.p2.gbbb5678.assembly.stream.el9",
            }
        }

        gpcli.detect_rpm_image_sibling_mismatch(ai)
        self.assertEqual(len(gpcli.assembly_issues), 1)
        self.assertEqual(gpcli.assembly_issues[0].code, AssemblyIssueCode.MISMATCHED_RPM_IMAGE_SIBLINGS)
        self.assertEqual(gpcli.assembly_issues[0].component, "openshift")

    def test_detect_rpm_image_sibling_mismatch_no_issue_same_commit(self):
        """
        RPM and image from the same repo at the same commit should not be flagged.
        """
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), assembly="stream"))

        img = self._make_sibling_inspector(
            "git@github.com:openshift-priv/kubernetes.git", "aaa1234abcdef", "openshift-enterprise-hyperkube"
        )
        ai = MagicMock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"openshift-enterprise-hyperkube": img}

        rpm_meta = self._make_rpm_meta("git@github.com:openshift-priv/kubernetes.git", "openshift")
        gpcli.runtime.rpm_metas.return_value = [rpm_meta]
        ai.get_group_rpm_build_dicts.return_value = {
            "openshift": {
                "nvr": "openshift-4.20.0-202604241817.p2.gaaa1234.assembly.stream.el9",
                "release": "202604241817.p2.gaaa1234.assembly.stream.el9",
            }
        }

        gpcli.detect_rpm_image_sibling_mismatch(ai)
        self.assertEqual(len(gpcli.assembly_issues), 0)

    def test_detect_rpm_image_sibling_mismatch_different_repos_no_issue(self):
        """
        RPM and image from different repos should not be compared.
        """
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), assembly="stream"))

        img = self._make_sibling_inspector(
            "git@github.com:openshift-priv/kubernetes.git", "aaa1234abcdef", "openshift-enterprise-hyperkube"
        )
        ai = MagicMock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"openshift-enterprise-hyperkube": img}

        rpm_meta = self._make_rpm_meta("git@github.com:openshift-priv/other-repo.git", "other-rpm")
        gpcli.runtime.rpm_metas.return_value = [rpm_meta]

        gpcli.detect_rpm_image_sibling_mismatch(ai)
        self.assertEqual(len(gpcli.assembly_issues), 0)

    def test_detect_rpm_image_sibling_mismatch_no_rpm_build(self):
        """
        RPM with no build available should be skipped without error.
        """
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), assembly="stream"))

        img = self._make_sibling_inspector(
            "git@github.com:openshift-priv/kubernetes.git", "aaa1234abcdef", "openshift-enterprise-hyperkube"
        )
        ai = MagicMock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"openshift-enterprise-hyperkube": img}

        rpm_meta = self._make_rpm_meta("git@github.com:openshift-priv/kubernetes.git", "openshift")
        gpcli.runtime.rpm_metas.return_value = [rpm_meta]
        ai.get_group_rpm_build_dicts.return_value = {"openshift": None}

        gpcli.detect_rpm_image_sibling_mismatch(ai)
        self.assertEqual(len(gpcli.assembly_issues), 0)

    def test_detect_rpm_image_sibling_mismatch_no_commit_in_release(self):
        """
        RPM whose release field has no extractable commit should be skipped.
        """
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), assembly="stream"))

        img = self._make_sibling_inspector(
            "git@github.com:openshift-priv/kubernetes.git", "aaa1234abcdef", "openshift-enterprise-hyperkube"
        )
        ai = MagicMock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"openshift-enterprise-hyperkube": img}

        rpm_meta = self._make_rpm_meta("git@github.com:openshift-priv/kubernetes.git", "openshift")
        gpcli.runtime.rpm_metas.return_value = [rpm_meta]
        ai.get_group_rpm_build_dicts.return_value = {"openshift": {"nvr": "openshift-4.20.0-1.el9", "release": "1.el9"}}

        gpcli.detect_rpm_image_sibling_mismatch(ai)
        self.assertEqual(len(gpcli.assembly_issues), 0)

    def test_detect_rpm_image_sibling_mismatch_skips_non_payload(self):
        """
        Non-payload images should be excluded from sibling comparison.
        """
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), assembly="stream"))

        img = self._make_sibling_inspector(
            "git@github.com:openshift-priv/kubernetes.git",
            "aaa1234abcdef",
            "openshift-enterprise-hyperkube",
            is_payload=False,
        )
        ai = MagicMock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"openshift-enterprise-hyperkube": img}

        rpm_meta = self._make_rpm_meta("git@github.com:openshift-priv/kubernetes.git", "openshift")
        gpcli.runtime.rpm_metas.return_value = [rpm_meta]
        ai.get_group_rpm_build_dicts.return_value = {
            "openshift": {
                "nvr": "openshift-4.20.0-202605061218.p2.gbbb5678.assembly.stream.el9",
                "release": "202605061218.p2.gbbb5678.assembly.stream.el9",
            }
        }

        gpcli.detect_rpm_image_sibling_mismatch(ai)
        self.assertEqual(len(gpcli.assembly_issues), 0)

    def test_detect_rpm_image_sibling_mismatch_multiple_images_same_repo(self):
        """
        When multiple payload images share the same repo, RPM should be compared
        against all of them. A mismatch with any sibling should be flagged.
        """
        gpcli = rgp_cli.GenPayloadCli(runtime=MagicMock(group_config=Model({}), assembly="stream"))

        img_a = self._make_sibling_inspector("git@github.com:openshift-priv/kubernetes.git", "aaa1234abcdef", "image-a")
        img_b = self._make_sibling_inspector("git@github.com:openshift-priv/kubernetes.git", "bbb5678abcdef", "image-b")
        ai = MagicMock(AssemblyInspector)
        ai.get_group_release_images.return_value = {"image-a": img_a, "image-b": img_b}

        # RPM matches image-a but not image-b
        rpm_meta = self._make_rpm_meta("git@github.com:openshift-priv/kubernetes.git", "openshift")
        gpcli.runtime.rpm_metas.return_value = [rpm_meta]
        ai.get_group_rpm_build_dicts.return_value = {
            "openshift": {
                "nvr": "openshift-4.20.0-202604241817.p2.gaaa1234.assembly.stream.el9",
                "release": "202604241817.p2.gaaa1234.assembly.stream.el9",
            }
        }

        gpcli.detect_rpm_image_sibling_mismatch(ai)
        self.assertEqual(len(gpcli.assembly_issues), 1)
        self.assertIn("image-b", gpcli.assembly_issues[0].msg)
