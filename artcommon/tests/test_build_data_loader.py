from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest import TestCase

from artcommonlib.config import BuildDataLoader
from ruamel.yaml import YAML


class _StubGitData:
    def __init__(self, data_dir: Path) -> None:
        self.data_dir = str(data_dir)

    def load_data(self, key, replace_vars=None):
        path = Path(self.data_dir) / f"{key}.yml"
        content = path.read_text()
        if replace_vars:
            content = content.format(**replace_vars)
        f = StringIO(content)
        f.name = str(path)
        return SimpleNamespace(data=YAML(typ='safe').load(f))


class TestBuildDataLoader(TestCase):
    def test_overlay_rollout_controls_are_group_scoped(self):
        from tempfile import TemporaryDirectory

        for flags, assembly_flags, error in (
            ({}, {}, False),
            ({}, {'enabled': True}, True),
            ({'enabled': True}, {}, False),
            ({'enabled': True}, {'enabled': False}, True),
            ({'public_source_enabled': True}, {'public_source_enabled': False}, True),
            ({'enabled': False, 'public_source_enabled': True}, {'enabled': True}, True),
        ):
            with self.subTest(flags=flags, assembly_flags=assembly_flags), TemporaryDirectory() as temp_dir:
                data_dir = Path(temp_dir)
                with (data_dir / 'group.yml').open('w') as file:
                    YAML().dump({'name': 'openshift-4.12', 'overlay_assemblies': flags}, file)
                loader = BuildDataLoader(
                    data_path=temp_dir,
                    clone_dir=temp_dir,
                    commitish='openshift-4.12',
                    build_system='brew',
                    gitdata=_StubGitData(data_dir),
                )
                releases = {'releases': {'test': {'assembly': {'group': {'overlay_assemblies': assembly_flags}}}}}
                if error:
                    with self.assertRaisesRegex(ValueError, 'cannot be changed by an assembly'):
                        loader.load_group_config('test', releases)
                else:
                    config = loader.load_group_config('test', releases)
                    self.assertEqual(flags, config['overlay_assemblies'])

    def test_overlay_rollout_controls_validate_direct_loads(self):
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as temp_dir:
            data_dir = Path(temp_dir)
            (data_dir / 'group.yml').write_text('name: openshift-4.12\noverlay_assemblies:\n  enabled: "false"\n')
            loader = BuildDataLoader(
                data_path=temp_dir,
                clone_dir=temp_dir,
                commitish='openshift-4.12',
                build_system='konflux',
                gitdata=_StubGitData(data_dir),
            )
            with self.assertRaisesRegex(ValueError, 'must be a boolean'):
                loader.load_group_config(None, None)

    def test_load_group_config_with_includes(self):
        with self.subTest("group.ext !include uses a fresh parser"):
            from tempfile import TemporaryDirectory

            with TemporaryDirectory() as temp_dir:
                data_dir = Path(temp_dir)
                (data_dir / "group.yml").write_text(
                    "\n".join(
                        [
                            "vars:",
                            "  MAJOR: 4",
                            "  MINOR: 21",
                            "name: openshift-{MAJOR}.{MINOR}",
                            "",
                        ]
                    )
                )
                (data_dir / "group.ext.yml").write_text("plashet: !include plashet.yml\n")
                (data_dir / "plashet.yml").write_text(
                    "\n".join(
                        [
                            'base_dir: "{MAJOR}.{MINOR}/$runtime_assembly/$slug"',
                            'plashet_dir: "$yyyy-$MM/$revision"',
                            "create_symlinks: true",
                            "",
                        ]
                    )
                )

                loader = BuildDataLoader(
                    data_path=str(data_dir),
                    clone_dir=str(data_dir),
                    commitish="openshift-4.21",
                    build_system="brew",
                    gitdata=_StubGitData(data_dir),
                )

                group_config = loader.load_group_config(assembly=None, releases_config=None)

                self.assertEqual(group_config["name"], "openshift-4.21")
                self.assertEqual(group_config["plashet"]["base_dir"], "4.21/$runtime_assembly/$slug")
                self.assertEqual(group_config["plashet"]["plashet_dir"], "$yyyy-$MM/$revision")
                self.assertTrue(group_config["plashet"]["create_symlinks"])

    def test_load_group_config_exposes_effective_vars(self):
        from tempfile import TemporaryDirectory

        with TemporaryDirectory() as temp_dir:
            data_dir = Path(temp_dir)
            (data_dir / "group.yml").write_text(
                "\n".join(
                    [
                        "name: golang",
                        "vars:",
                        "  MAJOR: major",
                        "  MINOR: minor",
                        "branch: rhaos-{MAJOR}.{MINOR}-rhel-9",
                        "",
                    ]
                )
            )

            loader = BuildDataLoader(
                data_path=str(data_dir),
                clone_dir=str(data_dir),
                commitish="golang",
                build_system="brew",
                gitdata=_StubGitData(data_dir),
            )

            group_config = loader.load_group_config(
                assembly=None,
                releases_config=None,
                additional_vars={"MAJOR": 5, "MINOR": 0},
            )

            self.assertEqual(group_config["branch"], "rhaos-5.0-rhel-9")
            self.assertEqual(group_config["vars"]["MAJOR"], 5)
            self.assertEqual(group_config["vars"]["MINOR"], 0)


def test_releases_config_keeps_overlay_definition_and_pins_in_selected_build_data(tmp_path):
    releases = {
        'releases': {
            'art27474': {
                'assembly': {
                    'type': 'overlay',
                    'active': True,
                    'visibility': 'private',
                    'basis': {'assembly': 'stream'},
                    'members': {'images': [{'distgit_key': 'example', 'metadata': {'is': {'nvr': 'example-1-1'}}}]},
                }
            }
        }
    }
    with (tmp_path / 'releases.yml').open('w') as file:
        YAML().dump(releases, file)
    loader = BuildDataLoader(
        data_path=str(tmp_path),
        clone_dir=str(tmp_path),
        commitish='a' * 40,
        build_system='konflux',
        gitdata=_StubGitData(tmp_path),
    )
    assert loader.load_releases_config() == releases
