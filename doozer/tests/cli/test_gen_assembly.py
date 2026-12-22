from collections import defaultdict
from datetime import datetime, timedelta, timezone
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock, patch

from artcommonlib.assembly import AssemblyTypes
from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome, KonfluxBuildRecord
from artcommonlib.model import Model
from doozerlib.cli.release_gen_assembly import GenAssemblyCli
from flexmock import flexmock


class TestRhcosAssemblyBasisTime(IsolatedAsyncioTestCase):
    def _make_cli(self, completion_times, from_art=True):
        rhcos_tags = ['rhel-coreos', 'rhel-coreos-extensions', 'rhel-coreos-10', 'rhel-coreos-10-extensions']
        runtime = MagicMock(
            build_system='konflux',
            registry_config='/tmp/registry.json',
            group_config=Model(
                {'rhcos': {'from_art': from_art, 'payload_tags': [{'name': tag} for tag in rhcos_tags]}}
            ),
        )
        runtime.image_map = {}
        runtime.get_major_minor_fields.return_value = (5, 1)
        cli = GenAssemblyCli(runtime, gen_assembly_name='rc.1')
        pullspecs = {tag: f'quay.io/nightly@sha256:{tag}' for tag in ['pod', *rhcos_tags]}
        nvrs = {}
        image_infos = {}
        records = {}
        for tag, pullspec in pullspecs.items():
            component = (
                'pod-container'
                if tag == 'pod'
                else 'rhcos-node-extensions-container'
                if 'extensions' in tag
                else 'rhcos-node-image-container'
            )
            release = (
                '202612210500.p2.gabcdef0.assembly.stream.el10'
                if '-10' in tag
                else '202612210500.p2.gabcdef0.assembly.stream.el9'
            )
            nvrs[pullspec] = (component, 'v5.1.0', release)
            nvr = '-'.join(nvrs[pullspec])
            distgit_key = (
                'pod' if tag == 'pod' else 'rhcos-node-extensions' if 'extensions' in tag else 'rhcos-node-image'
            )
            if '-10' in tag:
                distgit_key += '-rhel10'
            records[nvr] = KonfluxBuildRecord(name=distgit_key, nvr=nvr, end_time=completion_times[tag])
            runtime.image_map[distgit_key] = MagicMock(
                distgit_key=distgit_key,
                is_payload=True,
                base_only=False,
                for_release=True,
                get_payload_tag_info=MagicMock(return_value=tag),
                get_component_name=MagicMock(return_value=component),
                get_latest_konflux_build=AsyncMock(return_value=records[nvr]),
            )
            image_infos[pullspec] = {
                'config': {
                    'config': {'Labels': {'com.redhat.component': component, 'version': 'v5.1.0', 'release': release}}
                }
            }
        runtime.image_metas.return_value = [meta for key, meta in runtime.image_map.items() if from_art or key == 'pod']
        runtime.konflux_db.get_build_record_by_nvr = AsyncMock(side_effect=lambda **kwargs: records[kwargs['nvr']])
        self.enterContext(
            patch(
                'doozerlib.cli.release_gen_assembly.release_inspector.introspect_release',
                new=AsyncMock(
                    return_value=Model(
                        {
                            'displayVersions': {'machine-os': {'Version': '5.1.9.8.202612210500-0'}},
                            'references': {
                                'spec': {
                                    'tags': [
                                        {'name': tag, 'from': {'name': pullspec}}
                                        for tag, pullspec in {
                                            **pullspecs,
                                            'unselected': 'quay.io/other@sha256:unselected',
                                        }.items()
                                    ]
                                }
                            },
                        }
                    )
                ),
            )
        )
        self.enterContext(
            patch(
                'doozerlib.cli.release_gen_assembly.util.oc_image_info_for_arch_async',
                new=AsyncMock(side_effect=lambda pullspec, *_args, **_kwargs: image_infos[pullspec]),
            )
        )
        self.enterContext(
            patch(
                'doozerlib.cli.release_gen_assembly.release_inspector.extract_nvr_from_pullspec',
                new=AsyncMock(side_effect=lambda pullspec, **_kwargs: nvrs[pullspec]),
            )
        )
        return cli, runtime, rhcos_tags, pullspecs, records

    async def test_each_art_rhcos_image_contributes_to_generated_basis_time(self):
        ordinary_time = datetime(2026, 12, 21, 10, tzinfo=timezone.utc)
        for arch in ('x86_64', 'aarch64'):
            for latest_tag in ('rhel-coreos', 'rhel-coreos-extensions', 'rhel-coreos-10', 'rhel-coreos-10-extensions'):
                with self.subTest(arch=arch, latest_tag=latest_tag):
                    completion_times = {
                        tag: ordinary_time - timedelta(minutes=15)
                        for tag in [
                            'pod',
                            'rhel-coreos',
                            'rhel-coreos-extensions',
                            'rhel-coreos-10',
                            'rhel-coreos-10-extensions',
                        ]
                    }
                    completion_times['pod'] = ordinary_time
                    completion_times[latest_tag] = ordinary_time + timedelta(minutes=15)
                    cli, runtime, rhcos_tags, pullspecs, records = self._make_cli(completion_times)

                    await cli._process_release(arch, 'quay.io/reference:nightly', set(rhcos_tags))

                    self.assertEqual(cli.assembly_basis_time, completion_times[latest_tag])
                    self.assertEqual(cli.rhcos_by_tag, {tag: {arch: pullspecs[tag]} for tag in rhcos_tags})
                    self.assertEqual(runtime.konflux_db.get_build_record_by_nvr.await_count, 5)
                    for call in runtime.konflux_db.get_build_record_by_nvr.await_args_list:
                        self.assertIn(call.kwargs['nvr'], records)
                        self.assertEqual(call.kwargs['outcome'], KonfluxBuildOutcome.SUCCESS)
                        self.assertNotIn('completed_before', call.kwargs)
                    runtime.konflux_db.get_latest_build.assert_not_called()
                    with (
                        patch.object(cli, '_get_advisories_release_jira', return_value=({}, 'ART-0')),
                        patch.object(cli, '_get_shipment_info', return_value={}),
                        patch.object(cli, '_get_release_date', return_value='2026-12-21'),
                    ):
                        generated = cli._generate_assembly_definition()
                    self.assertEqual(
                        generated['releases']['rc.1']['assembly']['basis']['time'], completion_times[latest_tag]
                    )

    async def test_older_art_rhcos_does_not_lower_basis_time(self):
        completion_time = datetime(2026, 12, 21, 10, tzinfo=timezone.utc)
        times = {
            tag: completion_time
            for tag in ['pod', 'rhel-coreos', 'rhel-coreos-extensions', 'rhel-coreos-10', 'rhel-coreos-10-extensions']
        }
        times['pod'] += timedelta(minutes=15)
        cli, _, rhcos_tags, _, _ = self._make_cli(times)

        await cli._process_release('x86_64', 'quay.io/reference:nightly', set(rhcos_tags))

        self.assertEqual(cli.assembly_basis_time, times['pod'])

    async def test_external_rhcos_does_not_require_art_build_records(self):
        completion_time = datetime(2026, 12, 21, 10, tzinfo=timezone.utc)
        times = {
            tag: completion_time
            for tag in ['pod', 'rhel-coreos', 'rhel-coreos-extensions', 'rhel-coreos-10', 'rhel-coreos-10-extensions']
        }
        cli, runtime, rhcos_tags, pullspecs, _ = self._make_cli(times, from_art=False)

        await cli._process_release('x86_64', 'quay.io/reference:nightly', set(rhcos_tags))

        self.assertEqual(cli.assembly_basis_time, completion_time)
        runtime.konflux_db.get_build_record_by_nvr.assert_awaited_once()
        self.assertEqual(cli.rhcos_by_tag, {tag: {'x86_64': pullspecs[tag]} for tag in rhcos_tags})

    async def test_art_rhcos_uses_normal_component_tracking_and_outlier_pinning(self):
        completion_time = datetime(2026, 12, 21, 10, tzinfo=timezone.utc)
        for tag in ('rhel-coreos', 'rhel-coreos-extensions', 'rhel-coreos-10', 'rhel-coreos-10-extensions'):
            for is_outlier in (False, True):
                with self.subTest(tag=tag, is_outlier=is_outlier):
                    times = {
                        name: completion_time
                        for name in [
                            'pod',
                            'rhel-coreos',
                            'rhel-coreos-extensions',
                            'rhel-coreos-10',
                            'rhel-coreos-10-extensions',
                        ]
                    }
                    cli, runtime, _, _, records = self._make_cli(times)
                    meta = next(meta for meta in runtime.image_metas() if meta.get_payload_tag_info() == tag)
                    runtime.image_metas.return_value = [runtime.image_map['pod'], meta]
                    record = next(record for record in records.values() if record.name == meta.distgit_key)
                    if is_outlier:
                        meta.get_latest_konflux_build.return_value = KonfluxBuildRecord(
                            name=record.name,
                            nvr=record.nvr.replace('202612210500', '202612210501'),
                            end_time=completion_time,
                        )

                    await cli._process_release('x86_64', 'quay.io/reference:nightly', {tag})

                    component = meta.get_component_name()
                    self.assertIs(cli.component_image_builds[component].get_build_obj(), record)

                    await cli._collect_outliers()

                    meta.get_latest_konflux_build.assert_awaited_once_with(
                        default=None, completed_before=completion_time
                    )
                    images, rpms = cli._get_member_overrides()
                    self.assertEqual(rpms, [])
                    if is_outlier:
                        self.assertEqual(cli.force_is, {component})
                        self.assertEqual(len(images), 1)
                        self.assertEqual(images[0]['distgit_key'], meta.distgit_key)
                        self.assertEqual(images[0]['metadata']['is']['nvr'], record.nvr)
                    else:
                        self.assertEqual(cli.force_is, set())
                        self.assertEqual(images, [])

    async def test_brew_basis_keeps_target_tagging_margin(self):
        completion_time = datetime(2026, 12, 21, 10, tzinfo=timezone.utc)
        times = {
            tag: completion_time
            for tag in ['pod', 'rhel-coreos', 'rhel-coreos-extensions', 'rhel-coreos-10', 'rhel-coreos-10-extensions']
        }
        cli, runtime, rhcos_tags, _, _ = self._make_cli(times, from_art=False)
        runtime.build_system = 'brew'
        build = MagicMock()
        build.get_build_obj.return_value = {'completion_ts': 1000.0}

        with patch(
            'doozerlib.cli.release_gen_assembly.release_inspector.get_build_inspector_from_nvr',
            new=AsyncMock(return_value=build),
        ):
            await cli._process_release('x86_64', 'quay.io/reference:nightly', set(rhcos_tags))

        self.assertEqual(cli.basis_event_ts, 1300.0)


class TestGenAssemblyCli(TestCase):
    def test_initialize_assembly_type(self):
        """
        Check that the correct assembly type is set, according to
        the gen-assembly name or `custom` flag
        """

        runtime = MagicMock()

        # If `custom` flag is set to true, assembly type should be CUSTOM
        gacli = GenAssemblyCli(runtime=runtime, custom=True)
        self.assertEqual(gacli.assembly_type, AssemblyTypes.CUSTOM)

        # For RC gen-assembly names, assembly type should be CANDIDATE
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='rc.0')
        self.assertEqual(gacli.assembly_type, AssemblyTypes.CANDIDATE)

        # For FC gen-assembly names, assembly type should be CANDIDATE
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='fc.0')
        self.assertEqual(gacli.assembly_type, AssemblyTypes.CANDIDATE)

        # For EC gen-assembly names, assembly type should be PREVIEW
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='ec.0')
        self.assertEqual(gacli.assembly_type, AssemblyTypes.PREVIEW)

        # For any other non-standardard gen-assembly names, assembly type should be STANDARD
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='just-a-name')
        self.assertEqual(gacli.assembly_type, AssemblyTypes.STANDARD)

    @patch('doozerlib.cli.release_gen_assembly.GenAssemblyCli._exit_with_error', MagicMock(return_value=None))
    def test_non_stream_assembly_name(self):
        """
        Check that assembly must be "stream" in order to populate an assembly definition from nightlies.
        The command should raise an error otherwise
        """

        gacli = flexmock(
            GenAssemblyCli(
                runtime=MagicMock(assembly='custom', arches=['amd64']),
                nightlies=['4.13.0-0.nightly-2022-12-01-153811'],
            )
        )
        gacli.should_receive('_exit_with_error').once()
        gacli._validate_params()

    @patch('doozerlib.cli.release_gen_assembly.GenAssemblyCli._exit_with_error', MagicMock(return_value=None))
    def test_no_nightlies_nor_standards(self):
        """
        At least one release (--nightly or --standard) must be specified.
        The command should raise an error otherwise
        """

        gacli = flexmock(
            GenAssemblyCli(
                runtime=MagicMock(assembly='stream'),
            )
        )
        gacli.should_receive('_exit_with_error').once()
        gacli._validate_params()

    @patch('doozerlib.cli.release_gen_assembly.GenAssemblyCli._exit_with_error', MagicMock(return_value=None))
    def test_previous_and_auto_previous(self):
        """
        Only one among `--previous` and `--auto-previous` can be used.
        The command should raise an error otherwise
        """

        gacli = flexmock(
            GenAssemblyCli(
                runtime=MagicMock(assembly='stream', arches=['amd64']),
                nightlies=['4.13.0-0.nightly-2022-12-01-153811'],
                auto_previous=True,
                previous_list='4.y.z',
            )
        )
        gacli.should_receive('_exit_with_error').once()
        gacli._validate_params()

    @patch('doozerlib.cli.release_gen_assembly.GenAssemblyCli._exit_with_error', MagicMock(return_value=None))
    def test_custom_assembly(self):
        """
        Custom releases don't have previous list. The command should raise an error if `custom` is true,
        but one among `auto_previous`, `previous_list` or `in_flight` is specified
        """

        # Custom and auto_previous
        gacli = flexmock(
            GenAssemblyCli(
                runtime=MagicMock(assembly='stream', arches=['amd64']),
                nightlies=['4.13.0-0.nightly-2022-12-01-153811'],
                custom=True,
                auto_previous=True,
            )
        )
        gacli.should_receive('_exit_with_error').once()
        gacli._validate_params()

        # Custom and previous_list
        gacli = flexmock(
            GenAssemblyCli(
                runtime=MagicMock(assembly='stream', arches=['amd64']),
                nightlies=['4.13.0-0.nightly-2022-12-01-153811'],
                custom=True,
                previous_list='4.y.z',
            )
        )
        gacli.should_receive('_exit_with_error').once()
        gacli._validate_params()

        # Custom and in_flight
        gacli = flexmock(
            GenAssemblyCli(
                runtime=MagicMock(assembly='stream', arches=['amd64']),
                nightlies=['4.13.0-0.nightly-2022-12-01-153811'],
                custom=True,
                in_flight=True,
            )
        )
        gacli.should_receive('_exit_with_error').once()
        gacli._validate_params()

    def test_nightly_release_pullspecs(self):
        """
        Check that for nightlies matching group param, two maps are populated:
        One that associates the group arch with the complete nightlies pullspecs,
        and one that associates the group arch with the nightlies names
        """

        runtime = MagicMock()
        runtime.get_minor_version.return_value = '4.13'
        runtime.get_major_minor_fields.return_value = (4, 13)

        gacli = GenAssemblyCli(
            runtime=runtime,
            nightlies=['4.13.0-0.nightly-2022-12-01-153811'],
        )
        gacli._get_release_pullspecs()
        self.assertEqual(
            gacli.release_pullspecs,
            {'x86_64': 'registry.ci.openshift.org/ocp/release:4.13.0-0.nightly-2022-12-01-153811'},
        )
        self.assertEqual(
            gacli.reference_releases_by_arch,
            {'x86_64': '4.13.0-0.nightly-2022-12-01-153811'},
        )

        gacli = GenAssemblyCli(
            runtime=runtime,
            nightlies=['4.13.0-0.nightly-2022-12-01-153811', '4.13.0-0.nightly-arm64-2022-12-05-151453'],
        )
        gacli._get_release_pullspecs()
        self.assertEqual(
            gacli.release_pullspecs,
            {
                'x86_64': 'registry.ci.openshift.org/ocp/release:4.13.0-0.nightly-2022-12-01-153811',
                'aarch64': 'registry.ci.openshift.org/ocp-arm64/release-arm64:4.13.0-0.nightly-arm64-2022-12-05-151453',
            },
        )
        self.assertEqual(
            gacli.reference_releases_by_arch,
            {
                'x86_64': '4.13.0-0.nightly-2022-12-01-153811',
                'aarch64': '4.13.0-0.nightly-arm64-2022-12-05-151453',
            },
        )

    def test_nightly_release_pullspecs_ocp5(self):
        runtime = MagicMock()
        runtime.get_minor_version.return_value = '5.0'
        runtime.get_major_minor_fields.return_value = (5, 0)

        gacli = GenAssemblyCli(
            runtime=runtime,
            nightlies=['5.0.0-0.nightly-2022-12-01-153811'],
        )
        gacli._get_release_pullspecs()
        self.assertEqual(
            gacli.release_pullspecs,
            {
                'x86_64': 'registry.ci.openshift.org/ocp/release-5:5.0.0-0.nightly-2022-12-01-153811',
            },
        )

    def test_multi_nighly_arch(self):
        """
        Only one nightly per group arch should be specified.
        The command should raise an error otherwise
        """

        runtime = MagicMock()
        runtime.get_minor_version.return_value = '4.13'

        # 2 nightlies for x86_64
        gacli = GenAssemblyCli(
            runtime=runtime,
            nightlies=[
                '4.13.0-0.nightly-2022-12-01-153811',
                '4.13.0-0.nightly-2022-12-01-140621',
            ],
        )
        with self.assertRaises(ValueError):
            gacli._get_release_pullspecs()

    @patch('doozerlib.cli.release_gen_assembly.GenAssemblyCli._exit_with_error', MagicMock(return_value=None))
    def test_group_standard_mismatch(self):
        """
        Specified standard releases must match the group `major.minor` parameter.
        The command should raise an error otherwise
        """

        runtime = MagicMock()
        runtime.get_minor_version.return_value = '4.12'
        gacli = flexmock(
            GenAssemblyCli(
                runtime=runtime,
                standards=['4.11.18-x86_64'],
            )
        )
        gacli.should_receive('_exit_with_error').once()
        gacli._get_release_pullspecs()

    def test_standard_release_pullspecs(self):
        """
        Check that for standard releases matching group param, only one map is populated:
        the one that associates the group arch with the releases pullspecs.
        The one that associates the group arch with the nightlies names should be left empty
        """

        runtime = MagicMock()
        runtime.get_minor_version.return_value = '4.11'
        gacli = GenAssemblyCli(
            runtime=runtime,
            standards=['4.11.18-x86_64'],
        )
        gacli._get_release_pullspecs()
        self.assertEqual(
            gacli.release_pullspecs,
            {'x86_64': 'quay.io/openshift-release-dev/ocp-release:4.11.18-x86_64'},
        )
        self.assertEqual(
            gacli.reference_releases_by_arch,
            {},
        )

    def test_multi_standard_arch(self):
        """
        Only one standard release per group arch should be specified.
        The command should raise an error otherwise
        """

        runtime = MagicMock()
        runtime.get_minor_version.return_value = '4.11'
        gacli = GenAssemblyCli(
            runtime=runtime,
            standards=[
                '4.11.18-x86_64',
                '4.11.19-x86_64',
            ],
        )
        with self.assertRaises(ValueError):
            gacli._get_release_pullspecs()

    def test_get_advisories_release_jira_default(self):
        runtime = MagicMock(build_system='brew')
        runtime.group_config = Model({})
        runtime.get_major_minor_fields.return_value = (4, 11)
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='4.11.2')
        advisories, release_jira = gacli._get_advisories_release_jira()
        self.assertEqual(
            advisories,
            {
                'image': -1,
                'rpm': -1,
                'extras': -1,
                'metadata': -1,
            },
        )
        self.assertEqual(release_jira, "ART-0")

        runtime.get_major_minor_fields.return_value = (4, 14)
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='4.14.3')
        advisories, release_jira = gacli._get_advisories_release_jira()
        self.assertEqual(
            advisories,
            {
                'image': -1,
                'rpm': -1,
                'extras': -1,
                'metadata': -1,
            },
        )

        runtime.get_major_minor_fields.return_value = (3, 11)
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='3.11.2')
        advisories, release_jira = gacli._get_advisories_release_jira()
        self.assertEqual(
            advisories,
            {
                'image': -1,
                'rpm': -1,
                'extras': -1,
                'metadata': -1,
            },
        )

        runtime.get_major_minor_fields.return_value = (5, 1)
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='5.1.12')
        advisories, release_jira = gacli._get_advisories_release_jira()
        self.assertEqual(
            advisories,
            {
                'image': -1,
                'rpm': -1,
                'extras': -1,
                'metadata': -1,
            },
        )

        runtime.build_system = 'konflux'
        runtime.get_major_minor_fields.return_value = (4, 11)
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='4.11.2')
        advisories, release_jira = gacli._get_advisories_release_jira()
        self.assertEqual(
            advisories,
            {
                'rpm': -1,
                'rhcos': -1,
            },
        )
        self.assertEqual(release_jira, "ART-0")

    def test_get_advisories_release_jira_candidate_reuse(self):
        runtime = MagicMock(build_system='brew')
        advisories = {'image': 123, 'rpm': 456, 'extras': 789, 'metadata': 654}
        release_jira = "ART-123"
        runtime.get_releases_config.return_value = Model(
            {
                'releases': {
                    'rc.0': {
                        'assembly': {
                            'group': {
                                'advisories': advisories,
                                'release_jira': release_jira,
                            }
                        }
                    }
                }
            }
        )
        runtime.get_major_minor_fields.return_value = (4, 12)
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='rc.1')
        actual = gacli._get_advisories_release_jira()
        self.assertEqual(advisories, actual[0])
        self.assertEqual(release_jira, actual[1])

    def test_rhcos_advisories_follow_build_source(self):
        for source in (None, False, True):
            for assembly_name, previous_assembly in (
                ('5.1.1', None),
                ('5.1.1', '5.1.1'),
                ('ec.0', None),
                ('ec.1', None),
                ('ec.1', 'ec.0'),
                ('rc.0', None),
                ('rc.0', 'ec.0'),
                ('rc.1', 'rc.0'),
            ):
                with self.subTest(source=source, assembly_name=assembly_name, previous_assembly=previous_assembly):
                    runtime = MagicMock(build_system='konflux')
                    runtime.group_config = Model(
                        {
                            'rhcos': {
                                'mirror_to_release_dev': True,
                                **({'from_art': source} if source is not None else {}),
                            }
                        }
                    )
                    runtime.get_major_minor_fields.return_value = (5, 1)
                    previous_advisories = {'rpm': 123, 'rhcos': 456, 'microshift': 789}
                    releases = {}
                    if previous_assembly:
                        releases[previous_assembly] = {
                            'assembly': {'group': {'advisories': previous_advisories, 'release_jira': 'ART-123'}}
                        }
                    runtime.get_releases_config.return_value = Model({'releases': releases})
                    cli = GenAssemblyCli(runtime=runtime, gen_assembly_name=assembly_name)

                    advisories, release_jira = cli._get_advisories_release_jira()

                    self.assertEqual('rhcos' in advisories, source is not True)
                    self.assertEqual(advisories['rpm'], 123 if previous_assembly else -1)
                    self.assertEqual(release_jira, 'ART-123' if previous_assembly else 'ART-0')
                    if previous_assembly:
                        self.assertEqual(advisories['microshift'], 789)
                        self.assertEqual(previous_advisories['rhcos'], 456)

    def test_assembly_rhcos_output_follows_build_source(self):
        for build_system, assembly_name, custom in (
            ('brew', '5.1.1', False),
            ('konflux', '5.1.1', False),
            ('konflux', 'rc.0', False),
            ('konflux', 'custom', True),
        ):
            baseline = None
            for source in (None, False, True):
                with self.subTest(build_system=build_system, assembly_name=assembly_name, source=source):
                    runtime = MagicMock(build_system=build_system)
                    runtime.group_config = Model({'rhcos': {} if source is None else {'from_art': source}})
                    runtime.get_major_minor_fields.return_value = (5, 1)
                    runtime.get_releases_config.return_value = Model({'releases': {}})
                    cli = GenAssemblyCli(runtime=runtime, gen_assembly_name=assembly_name, custom=custom)
                    cli.primary_rhcos_tag = 'rhel-coreos'
                    cli.rhcos_by_tag = {'rhel-coreos': {'x86_64': 'quay.io/test@sha256:abc'}}
                    with (
                        patch.object(cli, '_get_member_overrides', return_value=([], [])),
                        patch.object(cli, '_get_shipment_info', return_value={'advisories': [{'kind': 'image'}]}),
                        patch.object(cli, '_get_release_date', return_value='2026-12-20'),
                    ):
                        generated = cli._generate_assembly_definition()
                    assembly = generated['releases'][assembly_name]['assembly']
                    if source is None:
                        baseline = generated
                        self.assertEqual(
                            assembly['rhcos'], {'rhel-coreos': {'images': cli.rhcos_by_tag['rhel-coreos']}}
                        )
                    elif source is False:
                        self.assertEqual(generated, baseline)
                    else:
                        expected_assembly = baseline['releases'][assembly_name]['assembly']
                        del expected_assembly['rhcos']
                        expected_assembly['group'].get('advisories', {}).pop('rhcos', None)
                        self.assertEqual(generated, baseline)

    def test_get_shipment_info(self):
        runtime = MagicMock(build_system='konflux')
        runtime.get_releases_config.return_value = Model({'releases': {}})
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='some-assembly')
        shipment = gacli._get_shipment_info()
        expected = {
            'advisories': [
                {'kind': 'image'},
                {'kind': 'extras'},
                {'kind': 'metadata'},
                {'kind': 'fbc'},
            ],
        }
        self.assertEqual(expected, shipment)

    def test_get_shipment_info_ec0(self):
        runtime = MagicMock(build_system='konflux')
        runtime.get_releases_config.return_value = Model({'releases': {}})
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='ec.0')
        shipment = gacli._get_shipment_info()
        expected = {
            'advisories': [
                {'kind': 'image'},
                {'kind': 'extras'},
                {'kind': 'metadata'},
                {'kind': 'fbc'},
            ],
            'env': 'stage',
        }
        self.assertEqual(expected, shipment)

    def test_get_shipment_info_ec1_from_ec0(self):
        runtime = MagicMock(build_system='konflux')
        shipment_info = {
            'advisories': [
                {'kind': 'image', 'live_id': 123},
                {'kind': 'extras', 'live_id': 456},
                {'kind': 'metadata', 'live_id': 789},
                {'kind': 'fbc'},
            ]
        }
        runtime.get_releases_config.return_value = Model(
            {'releases': {'ec.0': {'assembly': {'group': {'shipment': shipment_info}}}}}
        )
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='ec.1')
        self.assertEqual(shipment_info, gacli._get_shipment_info())

    def test_get_shipment_info_rc0_from_ec4(self):
        runtime = MagicMock(build_system='konflux')
        shipment_info = {
            'advisories': [
                {'kind': 'image', 'live_id': 123},
                {'kind': 'extras', 'live_id': 456},
                {'kind': 'metadata', 'live_id': 789},
                {'kind': 'fbc'},
            ]
        }
        runtime.get_releases_config.return_value = Model(
            {
                'releases': {
                    'ec.2': {'assembly': {'group': {'shipment': {}}}},
                    'ec.4': {'assembly': {'group': {'shipment': shipment_info}}},
                    'ec.1': {'assembly': {'group': {'shipment': {}}}},
                }
            }
        )
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='rc.0')
        self.assertEqual(shipment_info, gacli._get_shipment_info())

    def test_get_shipment_info_rc1_from_rc0(self):
        runtime = MagicMock(build_system='konflux')
        shipment_info = {
            'advisories': [
                {'kind': 'image', 'live_id': 123},
                {'kind': 'extras', 'live_id': 456},
                {'kind': 'metadata', 'live_id': 789},
                {'kind': 'fbc'},
            ]
        }
        runtime.get_releases_config.return_value = Model(
            {'releases': {'rc.0': {'assembly': {'group': {'shipment': shipment_info}}}}}
        )
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='rc.1')
        self.assertEqual(shipment_info, gacli._get_shipment_info())

    def test_get_shipment_info_rc1_no_rc0(self):
        runtime = MagicMock(build_system='konflux')
        runtime.get_releases_config.return_value = Model({'releases': {}})
        gacli = GenAssemblyCli(runtime=runtime, gen_assembly_name='rc.1')
        gacli.logger = MagicMock()
        expected = {
            'advisories': [
                {'kind': 'image'},
                {'kind': 'extras'},
                {'kind': 'metadata'},
                {'kind': 'fbc'},
            ],
            'env': 'stage',
        }
        self.assertEqual(expected, gacli._get_shipment_info())
        gacli.logger.warning.assert_called_once_with("No matching previous assembly found")


class TestGetRhcosContainerFallback(TestCase):
    """Tests for _get_rhcos_container manifest-list-tag label fallback logic."""

    def _make_gacli(self, arches=None, layered=True, rhcos_version='51.20261016.0'):
        """Create a GenAssemblyCli with mocked runtime for _get_rhcos_container tests."""
        if arches is None:
            arches = ['x86_64', 'aarch64']

        runtime = MagicMock()
        runtime.get_minor_version.return_value = '5.1'
        runtime.group_config.arches = arches
        runtime.group_config.vars.RHCOS_EL_MAJOR = 9
        runtime.group_config.vars.RHCOS_EL_MINOR = 8
        runtime.group_config.rhcos = Model({'layered_rhcos': layered})
        runtime.registry_config = '/fake/registry-config.json'

        gacli = GenAssemblyCli(runtime=runtime)
        gacli.rhcos_version = rhcos_version
        gacli.logger = MagicMock()

        # primary_rhcos_tag is set by _get_rhcos_container via rhcos.get_primary_container_name
        # We mock the functions that _get_rhcos_container calls
        return gacli

    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_primary_container_name', return_value='rhel-coreos')
    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_container_configs')
    @patch('doozerlib.cli.release_gen_assembly.util.oc_image_info_for_arch')
    def test_mirrored_pullspecs_follow_reference_repository(self, mock_oc_info, mock_get_configs, mock_primary):
        source_repo = 'quay.io/redhat-user-workloads/ocp-art-tenant/art-images'
        arches = ['x86_64', 'aarch64', 's390x', 'ppc64le']
        for major in (4, 5):
            reference_repo = f'quay.io/openshift-release-dev/ocp-v{major}.0-art-dev'
            for mirror in (False, True):
                for has_manifest_label in (False, True):
                    with self.subTest(major=major, mirror=mirror, has_manifest_label=has_manifest_label):
                        gacli = self._make_gacli(arches=arches)
                        gacli.runtime.get_minor_version.return_value = f'{major}.1'
                        gacli.runtime.group_config.rhcos = Model(
                            {
                                'layered_rhcos': True,
                                'mirror_to_release_dev': mirror,
                                'payload_tags': [
                                    {
                                        'name': 'rhel-coreos',
                                        'primary': True,
                                        'rhel_build_id_index': f'{source_repo}:{major}.1-9.8-node-image',
                                        'rhcos_index_tag': f'{source_repo}:{major}.1-9.8-node-image',
                                    }
                                ],
                            }
                        )
                        mock_get_configs.return_value = gacli.runtime.group_config.rhcos.payload_tags
                        reference_pullspec = f'{reference_repo}@sha256:amd64'
                        gacli.rhcos_by_tag = defaultdict(dict, {'rhel-coreos': {'x86_64': reference_pullspec}})
                        manifest_tag = f'{major}.1-9.8-202612150427-node-image'
                        labels = {'release': '202612150427.p2.g4386d4e.assembly.stream.el9'}
                        if has_manifest_label:
                            labels['coreos.build.manifest-list-tag'] = manifest_tag

                        def image_info(pullspec, arch, registry_config):
                            self.assertEqual(registry_config, gacli.runtime.registry_config)
                            if pullspec == reference_pullspec:
                                self.assertEqual(arch, 'amd64')
                                return {'config': {'config': {'Labels': labels}}}
                            if pullspec == f'{source_repo}:{manifest_tag}':
                                return {'digest': f'sha256:{arch}'}
                            self.assertTrue(mirror)
                            self.assertEqual(pullspec, f'{reference_repo}@sha256:{arch}')
                            return {'digest': f'sha256:{arch}'}

                        mock_oc_info.reset_mock()
                        mock_oc_info.side_effect = image_info

                        gacli._get_rhcos_container()

                        expected_repo = reference_repo if mirror else source_repo
                        self.assertEqual(
                            gacli.rhcos_by_tag['rhel-coreos'],
                            {
                                'x86_64': reference_pullspec,
                                'aarch64': f'{expected_repo}@sha256:arm64',
                                's390x': f'{expected_repo}@sha256:s390x',
                                'ppc64le': f'{expected_repo}@sha256:ppc64le',
                            },
                        )
                        self.assertEqual(mock_oc_info.call_count, 9 if mirror else 6)

    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_primary_container_name', return_value='rhel-coreos')
    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_container_configs')
    @patch('doozerlib.cli.release_gen_assembly.util.oc_image_info_for_arch')
    def test_missing_mirrored_image_is_not_recorded(self, mock_oc_info, mock_get_configs, mock_primary):
        gacli = self._make_gacli()
        gacli.runtime.group_config.rhcos = Model(
            {
                'layered_rhcos': True,
                'mirror_to_release_dev': True,
                'payload_tags': [
                    {
                        'name': 'rhel-coreos',
                        'primary': True,
                        'rhel_build_id_index': 'quay.io/source:node-image',
                    }
                ],
            }
        )
        mock_get_configs.return_value = gacli.runtime.group_config.rhcos.payload_tags
        gacli.rhcos_by_tag = defaultdict(dict, {'rhel-coreos': {'x86_64': 'quay.io/mirror@sha256:amd64'}})
        mock_oc_info.side_effect = [
            {'config': {'config': {'Labels': {'coreos.build.manifest-list-tag': 'manifest-tag'}}}},
            {'digest': 'sha256:arm64'},
            RuntimeError('manifest unknown'),
        ]

        with self.assertRaisesRegex(RuntimeError, 'manifest unknown'):
            gacli._get_rhcos_container()

        mock_oc_info.assert_called_with(
            'quay.io/mirror@sha256:arm64', 'arm64', registry_config=gacli.runtime.registry_config
        )
        self.assertNotIn('aarch64', gacli.rhcos_by_tag['rhel-coreos'])

    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_primary_container_name', return_value='rhel-coreos')
    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_container_configs')
    @patch('doozerlib.cli.release_gen_assembly.util.oc_image_info_for_arch')
    def test_manifest_list_repo_from_primary_payload_tag(self, mock_oc_info, mock_get_configs, mock_primary):
        configured_repo = 'registry.example.com:5000/rhcos'
        default_repo = 'quay.io/openshift-release-dev/ocp-v4.0-art-dev'
        configurations = [
            ({}, default_repo),
            ({'payload_tags': None}, default_repo),
            ({'payload_tags': []}, default_repo),
            ({'payload_tags': [{'rhel_build_id_index': 'quay.io/other:latest'}]}, default_repo),
            ({'payload_tags': [{'primary': True}]}, default_repo),
            ({'payload_tags': [{'primary': True, 'rhel_build_id_index': None}]}, default_repo),
            ({'payload_tags': [{'primary': True, 'rhel_build_id_index': 123}]}, default_repo),
            ({'payload_tags': [{'primary': True, 'rhel_build_id_index': 'untagged'}]}, default_repo),
            ({'payload_tags': [{'primary': True, 'rhel_build_id_index': f'{configured_repo}:'}]}, default_repo),
            ({'payload_tags': [{'primary': True, 'rhel_build_id_index': configured_repo}]}, default_repo),
            (
                {
                    'payload_tags': [
                        {'primary': False, 'rhel_build_id_index': 'quay.io/other:latest'},
                        {'primary': True, 'rhel_build_id_index': f'{configured_repo}:5.1-9.8'},
                    ]
                },
                configured_repo,
            ),
        ]
        mock_get_configs.return_value = [Model({'name': 'rhel-coreos'})]
        for rhcos_config, expected_repo in configurations:
            with self.subTest(rhcos_config=rhcos_config):
                gacli = self._make_gacli()
                gacli.runtime.group_config.rhcos = Model({'layered_rhcos': True, **rhcos_config})
                gacli.rhcos_by_tag = defaultdict(dict, {'rhel-coreos': {'x86_64': 'quay.io/source@sha256:amd64'}})
                mock_oc_info.reset_mock()
                mock_oc_info.side_effect = [
                    {'config': {'config': {'Labels': {'coreos.build.manifest-list-tag': 'manifest-tag'}}}},
                    {'digest': 'sha256:arm64'},
                ]

                gacli._get_rhcos_container()

                self.assertEqual(mock_oc_info.call_args_list[1].args[0], f'{expected_repo}:manifest-tag')
                self.assertEqual(gacli.rhcos_by_tag['rhel-coreos']['aarch64'], f'{expected_repo}@sha256:arm64')

    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_primary_container_name', return_value='rhel-coreos')
    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_container_configs')
    @patch('doozerlib.cli.release_gen_assembly.util.oc_image_info_for_arch')
    def test_manifest_list_lookup_matches_variant(self, mock_oc_info, mock_get_configs, mock_primary):
        configurations = [
            {
                'name': 'rhel-coreos',
                'primary': True,
                'rhel_build_id_index': 'registry.example.com:5000/rhel9:5.1-9.8',
                'rhcos_index_tag': 'quay.io/art-images/rhel9:5.1-9.8-node-image',
            },
            {
                'name': 'rhel-coreos-10',
                'rhel_build_id_index': 'registry.example.com:5000/rhel10:5.1-10.2',
                'rhcos_index_tag': 'quay.io/art-images/rhel10:5.1-10.2-node-image',
            },
        ]
        for reverse_order in (False, True):
            for has_manifest_label in (False, True):
                with self.subTest(reverse_order=reverse_order, has_manifest_label=has_manifest_label):
                    gacli = self._make_gacli()
                    payload_tags = configurations[::-1] if reverse_order else configurations
                    gacli.runtime.group_config.rhcos = Model({'layered_rhcos': True, 'payload_tags': payload_tags})
                    mock_get_configs.return_value = gacli.runtime.group_config.rhcos.payload_tags
                    gacli.rhcos_by_tag = defaultdict(
                        dict,
                        {
                            config['name']: {'x86_64': f'quay.io/source@sha256:{config["name"]}'}
                            for config in payload_tags
                        },
                    )
                    mock_oc_info.reset_mock()
                    image_infos = []
                    expected_pullspecs = []
                    expected_digests = {}
                    for config in payload_tags:
                        rhel_major = 9 if config.get('primary') else 10
                        manifest_tag = (
                            config['rhcos_index_tag']
                            .rsplit(':', 1)[1]
                            .replace('-node-image', '-202610160945-node-image')
                        )
                        labels = {'release': f'202610160945.p2.g62965e8.assembly.stream.el{rhel_major}'}
                        if has_manifest_label:
                            labels['coreos.build.manifest-list-tag'] = f'label-{manifest_tag}'
                            expected_repo = config['rhel_build_id_index'].rsplit(':', 1)[0]
                        else:
                            expected_repo = config['rhcos_index_tag'].rsplit(':', 1)[0]
                        expected_tag = labels.get('coreos.build.manifest-list-tag', manifest_tag)
                        expected_pullspecs.append(f'{expected_repo}:{expected_tag}')
                        digest = f'sha256:arm64-el{rhel_major}'
                        expected_digests[config['name']] = f'{expected_repo}@{digest}'
                        image_infos.extend([{'config': {'config': {'Labels': labels}}}, {'digest': digest}])
                    mock_oc_info.side_effect = image_infos

                    gacli._get_rhcos_container()

                    self.assertEqual(mock_oc_info.call_count, 4)
                    self.assertEqual(
                        [image_call.args[0] for image_call in mock_oc_info.call_args_list[1::2]], expected_pullspecs
                    )
                    for name, pullspec in expected_digests.items():
                        self.assertEqual(gacli.rhcos_by_tag[name]['aarch64'], pullspec)

    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_primary_container_name', return_value='rhel-coreos')
    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_container_configs')
    @patch('doozerlib.cli.release_gen_assembly.util.oc_image_info_for_arch')
    def test_unmatched_variant_uses_primary_prefix(self, mock_oc_info, mock_get_configs, mock_primary):
        gacli = self._make_gacli()
        gacli.runtime.group_config.rhcos = Model(
            {
                'layered_rhcos': True,
                'payload_tags': [
                    {
                        'name': 'other-name',
                        'primary': True,
                        'rhcos_index_tag': 'quay.io/art-images:5.1-10.2-node-image',
                    }
                ],
            }
        )
        mock_get_configs.return_value = [Model({'name': 'rhel-coreos'})]
        gacli.rhcos_by_tag = defaultdict(dict, {'rhel-coreos': {'x86_64': 'quay.io/source@sha256:amd64'}})
        mock_oc_info.side_effect = [
            {'config': {'config': {'Labels': {'release': '202610160945.p2.g62965e8.assembly.stream.el10'}}}},
            {'digest': 'sha256:arm64'},
        ]

        gacli._get_rhcos_container()

        self.assertEqual(mock_oc_info.call_args_list[1].args[0], 'quay.io/art-images:5.1-10.2-202610160945-node-image')
        self.assertEqual(gacli.rhcos_by_tag['rhel-coreos']['aarch64'], 'quay.io/art-images@sha256:arm64')

    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_primary_container_name', return_value='rhel-coreos')
    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_container_configs')
    @patch('doozerlib.cli.release_gen_assembly.util.oc_image_info_for_arch')
    @patch('doozerlib.cli.release_gen_assembly.get_art_prod_image_repo_for_version', return_value='quay.io/art-dev')
    def test_uses_existing_manifest_list_tag_label(self, mock_art_repo, mock_oc_info, mock_get_configs, mock_primary):
        """When coreos.build.manifest-list-tag label is present, use it directly (4.x/5.0 path)."""
        gacli = self._make_gacli()

        # x86_64 already found, need to resolve aarch64
        tag_config = MagicMock()
        tag_config.name = 'rhel-coreos'
        mock_get_configs.return_value = [tag_config]

        gacli.rhcos_by_tag = defaultdict(
            dict,
            {
                'rhel-coreos': {'x86_64': 'quay.io/art-dev@sha256:' + 'a' * 64},
            },
        )

        # oc_image_info_for_arch returns different results for different calls:
        # First call: get amd64 image info (with the existing label)
        # Second call: resolve the manifest list for aarch64
        mock_oc_info.side_effect = [
            {
                'config': {
                    'config': {
                        'Labels': {
                            'coreos.build.manifest-list-tag': '5.1-9.8-202610160945-node-image',
                        }
                    }
                }
            },
            {'digest': 'sha256:' + 'b' * 64},
        ]

        gacli._get_rhcos_container()

        # Should use the label value directly
        second_call = mock_oc_info.call_args_list[1]
        self.assertEqual(second_call.args[0], 'quay.io/art-dev:5.1-9.8-202610160945-node-image')

        # aarch64 should be resolved
        self.assertEqual(
            gacli.rhcos_by_tag['rhel-coreos']['aarch64'],
            'quay.io/art-dev@sha256:' + 'b' * 64,
        )

    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_primary_container_name', return_value='rhel-coreos')
    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_container_configs')
    @patch('doozerlib.cli.release_gen_assembly.util.oc_image_info_for_arch')
    @patch('doozerlib.cli.release_gen_assembly.get_art_prod_image_repo_for_version', return_value='quay.io/art-dev')
    def test_falls_back_to_release_label(self, mock_art_repo, mock_oc_info, mock_get_configs, mock_primary):
        """When coreos.build.manifest-list-tag is absent, derive tag from release label (5.1+ path).
        The timestamped tag only exists in the art-images repo (from rhcos_index_tag config),
        not in ocp-v4.0-art-dev."""
        art_images_repo = 'quay.io/redhat-user-workloads/ocp-art-tenant/art-images'
        gacli = self._make_gacli()

        tag_config = MagicMock()
        tag_config.name = 'rhel-coreos'
        tag_config.rhcos_index_tag = f'{art_images_repo}:5.1-9.8-node-image'
        mock_get_configs.return_value = [tag_config]

        gacli.rhcos_by_tag = defaultdict(
            dict,
            {
                'rhel-coreos': {'x86_64': 'quay.io/art-dev@sha256:' + 'a' * 64},
            },
        )

        # First call: get amd64 image info - NO manifest-list-tag, but has release label
        # Second call: resolve the derived tag for aarch64
        mock_oc_info.side_effect = [
            {
                'config': {
                    'config': {
                        'Labels': {
                            'release': '202610160945.p2.g62965e8.assembly.stream.el9',
                            # No 'coreos.build.manifest-list-tag'
                        }
                    }
                }
            },
            {'digest': 'sha256:' + 'c' * 64},
        ]

        gacli._get_rhcos_container()

        # Should derive the tag from the release label timestamp and use art-images repo
        second_call = mock_oc_info.call_args_list[1]
        self.assertEqual(second_call.args[0], f'{art_images_repo}:5.1-9.8-202610160945-node-image')

        # aarch64 should be resolved using art-images repo
        self.assertEqual(
            gacli.rhcos_by_tag['rhel-coreos']['aarch64'],
            f'{art_images_repo}@sha256:' + 'c' * 64,
        )

        # Should log the fallback
        gacli.logger.info.assert_any_call(
            'Derived manifest-list tag %s from release label %s (coreos.build.manifest-list-tag label absent)',
            '5.1-9.8-202610160945-node-image',
            '202610160945.p2.g62965e8.assembly.stream.el9',
        )

    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_primary_container_name', return_value='rhel-coreos')
    @patch('doozerlib.cli.release_gen_assembly.rhcos.get_container_configs')
    @patch('doozerlib.cli.release_gen_assembly.util.oc_image_info_for_arch')
    @patch('doozerlib.cli.release_gen_assembly.get_art_prod_image_repo_for_version', return_value='quay.io/art-dev')
    def test_errors_when_both_labels_missing(self, mock_art_repo, mock_oc_info, mock_get_configs, mock_primary):
        """When both coreos.build.manifest-list-tag and release labels are missing, exit with error."""
        gacli = self._make_gacli()

        tag_config = MagicMock()
        tag_config.name = 'rhel-coreos'
        mock_get_configs.return_value = [tag_config]

        gacli.rhcos_by_tag = defaultdict(
            dict,
            {
                'rhel-coreos': {'x86_64': 'quay.io/art-dev@sha256:' + 'a' * 64},
            },
        )
        gacli._exit_with_error = MagicMock()

        # Image has neither label
        mock_oc_info.return_value = {'config': {'config': {'Labels': {}}}}

        gacli._get_rhcos_container()

        gacli._exit_with_error.assert_called_once()
        error_msg = gacli._exit_with_error.call_args.args[0]
        self.assertIn('missing both', error_msg)
        self.assertIn('coreos.build.manifest-list-tag', error_msg)
        self.assertIn('release', error_msg)
