import json
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, MagicMock

from artcommonlib.model import Model
from artcommonlib.variants import BuildVariant
from doozerlib.backend.konflux_client import MintMakerComponentSpec
from doozerlib.backend.mintmaker import (
    desired_mintmaker_components,
    mintmaker_application_name,
    mintmaker_enabled,
    sync_group_mintmaker,
)
from doozerlib.util import konflux_application_name, konflux_image_component_name


def _image(url, branch, mintmaker=None, name_override=None):
    data = {
        "content": {
            "source": {
                "git": {
                    "url": url,
                    "branch": {"target": branch},
                }
            }
        }
    }
    konflux = {}
    if mintmaker is not None:
        konflux["mintmaker"] = mintmaker
    if name_override is not None:
        konflux["component"] = {"name_override": name_override}
    if konflux:
        data["konflux"] = konflux
    return data


def _group(mintmaker=None, **extra):
    data = dict(extra)
    if mintmaker is not None:
        konflux = dict(data.get("konflux") or {})
        konflux["mintmaker"] = mintmaker
        data["konflux"] = konflux
    return Model(data)


class FakeGitData:
    def __init__(self, configs):
        self.configs = configs
        self.calls = []

    def load_data(self, path="", replace_vars=None, **kwargs):
        self.calls.append({"path": path, "replace_vars": replace_vars})
        rendered = {}
        for key, data in self.configs.items():
            raw = json.dumps(data)
            if replace_vars:
                for name, value in replace_vars.items():
                    raw = raw.replace("{" + name + "}", str(value))
            rendered[key] = SimpleNamespace(data=json.loads(raw))
        return rendered


class Runtime:
    def __init__(self, configs, group_config, image_map=None, replace_vars=None, variant=None):
        self.group_config = group_config
        self.gitdata = FakeGitData(configs)
        self.image_map = {} if image_map is None else image_map
        self.variant = variant
        self._replace_vars = replace_vars or {}

    def get_replace_vars(self, group_config):
        return self._replace_vars

    def get_major_minor_fields(self):
        return 4, 18


class TestMintMakerEnabled(TestCase):
    def test_absent_value_is_disabled(self):
        self.assertFalse(mintmaker_enabled(Model({}), Model({})))

    def test_group_true_enables_image_without_a_value(self):
        self.assertTrue(mintmaker_enabled(Model({}), _group(mintmaker=True)))

    def test_image_false_overrides_group_true(self):
        image = Model({"konflux": {"mintmaker": False}})
        self.assertFalse(mintmaker_enabled(image, _group(mintmaker=True)))

    def test_image_true_overrides_group_false(self):
        image = Model({"konflux": {"mintmaker": True}})
        self.assertTrue(mintmaker_enabled(image, _group(mintmaker=False)))

    def test_non_boolean_is_rejected(self):
        with self.assertRaises(ValueError):
            mintmaker_enabled(Model({"konflux": {"mintmaker": "true"}}), Model({}))


class TestDesiredMintMakerComponents(TestCase):
    def setUp(self):
        self.application = konflux_application_name("acm-5.1")

    def _desired(self, images, group):
        return desired_mintmaker_components(
            self.application,
            {key: Model(value) for key, value in images.items()},
            group,
        )

    def test_opt_in_uses_public_repository_and_branch(self):
        specs = self._desired(
            {"multiclusterhub-operator": _image("git@github.com:openshift-priv/multiclusterhub-operator.git", "main")},
            _group(
                mintmaker=True,
                public_upstreams=[
                    {
                        "private": "https://github.com/openshift-priv",
                        "public": "https://github.com/openshift",
                    }
                ],
            ),
        )
        self.assertEqual(len(specs), 1)
        self.assertEqual(specs[0].source_url, "https://github.com/openshift/multiclusterhub-operator")
        self.assertEqual(specs[0].revision, "main")
        self.assertEqual(
            specs[0].candidate_names[0],
            f"mintmaker-{konflux_image_component_name(self.application, 'multiclusterhub-operator')}",
        )

    def test_images_that_share_a_repository_and_branch_use_one_component(self):
        url = "https://github.com/openshift/operator"
        specs = self._desired(
            {
                "operator": _image(url, "release-4.18"),
                "agent": _image(url, "release-4.18"),
            },
            _group(mintmaker=True),
        )
        self.assertEqual(len(specs), 1)
        self.assertEqual(
            specs[0].candidate_names[0],
            f"mintmaker-{konflux_image_component_name(self.application, 'agent')}",
        )
        self.assertIn(
            f"mintmaker-{konflux_image_component_name(self.application, 'operator')}",
            specs[0].candidate_names,
        )

    def test_different_branches_are_different_components(self):
        url = "https://github.com/openshift/operator"
        specs = self._desired(
            {
                "operator": _image(url, "release-4.18"),
                "agent": _image(url, "release-4.19"),
            },
            _group(mintmaker=True),
        )
        self.assertEqual(
            {(spec.source_url, spec.revision) for spec in specs},
            {(url, "release-4.18"), (url, "release-4.19")},
        )

    def test_image_false_excludes_that_repository_when_no_other_image_uses_it(self):
        specs = self._desired(
            {
                "kept": _image("https://github.com/openshift/kept", "main"),
                "excluded": _image("https://github.com/openshift/excluded", "main", mintmaker=False),
            },
            _group(mintmaker=True),
        )
        self.assertEqual([spec.source_url for spec in specs], ["https://github.com/openshift/kept"])

    def test_image_false_keeps_component_still_needed_by_another_image(self):
        url = "https://github.com/openshift/operator"
        specs = self._desired(
            {
                "operator": _image(url, "main", mintmaker=False),
                "agent": _image(url, "main"),
            },
            _group(mintmaker=True),
        )
        self.assertEqual(len(specs), 1)
        self.assertEqual(specs[0].source_url, url)

    def test_image_true_opts_in_when_the_group_is_disabled(self):
        specs = self._desired(
            {
                "operator": _image("https://github.com/openshift/operator", "main", mintmaker=True),
                "agent": _image("https://github.com/openshift/agent", "main"),
            },
            _group(mintmaker=False),
        )
        self.assertEqual([spec.source_url for spec in specs], ["https://github.com/openshift/operator"])

    def test_public_branch_override_is_the_component_revision(self):
        specs = self._desired(
            {"operator": _image("https://github.com/openshift-priv/operator", "private-branch")},
            _group(
                mintmaker=True,
                public_upstreams=[
                    {
                        "private": "https://github.com/openshift-priv",
                        "public": "https://github.com/openshift",
                        "public_branch": "release-4.18",
                    }
                ],
            ),
        )
        self.assertEqual(specs[0].source_url, "https://github.com/openshift/operator")
        self.assertEqual(specs[0].revision, "release-4.18")

    def test_alias_source_uses_the_group_source(self):
        image = Model({"content": {"source": {"alias": "ose"}}})
        group = _group(
            mintmaker=True,
            sources={
                "ose": {
                    "url": "git@github.com:openshift/operator.git",
                    "branch": {"target": "release-4.18"},
                }
            },
        )
        specs = desired_mintmaker_components(self.application, {"operator": image}, group)
        self.assertEqual(specs[0].source_url, "https://github.com/openshift/operator")
        self.assertEqual(specs[0].revision, "release-4.18")

    def test_image_without_source_is_skipped(self):
        specs = self._desired(
            {
                "distgit-only": {},
                "operator": _image("https://github.com/openshift/operator", "main"),
            },
            _group(mintmaker=True),
        )
        self.assertEqual([spec.source_url for spec in specs], ["https://github.com/openshift/operator"])

    def test_prefixed_name_over_63_chars_has_no_new_candidate(self):
        long_key = "n" * 50
        specs = self._desired(
            {long_key: _image("https://github.com/openshift/operator", "main")},
            _group(mintmaker=True),
        )
        self.assertEqual(specs[0].candidate_names, ())

    def test_another_image_supplies_a_name_that_fits(self):
        long_key = "a" * 50
        specs = self._desired(
            {
                long_key: _image("https://github.com/openshift/operator", "main"),
                "short": _image("https://github.com/openshift/operator", "main"),
            },
            _group(mintmaker=True),
        )
        self.assertEqual(
            specs[0].candidate_names,
            (f"mintmaker-{konflux_image_component_name(self.application, 'short')}",),
        )

    def test_application_name_over_63_chars_raises(self):
        with self.assertRaises(ValueError) as ctx:
            mintmaker_application_name("a" * 60)
        self.assertIn("63-char limit", str(ctx.exception))


class TestSyncGroupMintMaker(IsolatedAsyncioTestCase):
    async def test_reconciles_every_configured_image_not_only_the_build_selection(self):
        configs = {
            "agent": _image("https://github.com/openshift/agent", "main"),
            "operator": _image("https://github.com/openshift/operator", "main"),
        }
        runtime = Runtime(
            configs,
            _group(mintmaker=True),
            image_map={"agent": SimpleNamespace(config=Model(configs["agent"]))},
            replace_vars={"MAJOR": 5, "MINOR": 1},
        )
        client = AsyncMock()
        client.default_namespace = "test-ns"
        await sync_group_mintmaker(client, SimpleNamespace(runtime=runtime), "acm-5.1")

        self.assertEqual(runtime.gitdata.calls[0]["path"], "images")
        self.assertEqual(runtime.gitdata.calls[0]["replace_vars"], {"MAJOR": 5, "MINOR": 1})
        application, specs = client.reconcile_mintmaker_components.await_args.args
        self.assertEqual(application, "mintmaker-acm-5-1")
        self.assertEqual(
            {spec.source_url for spec in specs},
            {"https://github.com/openshift/agent", "https://github.com/openshift/operator"},
        )

    async def test_assembly_override_applies_to_images_outside_the_build_selection(self):
        url = "https://github.com/openshift/operator"
        runtime = Runtime(
            {
                "operator": _image(url, "main", mintmaker=False),
                "agent": _image("https://github.com/openshift/agent", "main"),
            },
            _group(mintmaker=False),
            image_map={
                "agent": SimpleNamespace(
                    config=Model(_image("https://github.com/openshift/agent", "main", mintmaker=True))
                )
            },
        )
        runtime.assembly = "art"
        runtime.get_releases_config = lambda: Model(
            {
                "releases": {
                    "art": {
                        "assembly": {
                            "members": {
                                "images": [
                                    {
                                        "distgit_key": "operator",
                                        "metadata": {"konflux": {"mintmaker": True}},
                                    }
                                ]
                            }
                        }
                    }
                }
            }
        )
        client = AsyncMock()
        client.default_namespace = "test-ns"
        await sync_group_mintmaker(client, SimpleNamespace(runtime=runtime), "acm-5.1")
        specs = client.reconcile_mintmaker_components.await_args.args[1]
        self.assertEqual([spec.source_url for spec in specs], [url])

    async def test_branch_templates_use_group_replace_vars(self):
        runtime = Runtime(
            {"agent": _image("https://github.com/openshift/agent", "release-{MAJOR}.{MINOR}")},
            _group(mintmaker=True),
            replace_vars={"MAJOR": 5, "MINOR": 1},
        )
        client = AsyncMock()
        client.default_namespace = "test-ns"
        await sync_group_mintmaker(client, SimpleNamespace(runtime=runtime), "acm-5.1")
        specs = client.reconcile_mintmaker_components.await_args.args[1]
        self.assertEqual(specs[0].revision, "release-5.1")

    async def test_okd_uses_the_okd_application_name(self):
        runtime = Runtime(
            {"agent": _image("https://github.com/openshift/agent", "main")},
            _group(mintmaker=True),
            variant=BuildVariant.OKD,
        )
        client = AsyncMock()
        client.default_namespace = "test-ns"
        await sync_group_mintmaker(client, SimpleNamespace(runtime=runtime), "openshift-4.18")
        application, specs = client.reconcile_mintmaker_components.await_args.args
        self.assertEqual(application, "mintmaker-okd-4-18")
        self.assertEqual(specs[0].candidate_names[0], "mintmaker-okd-4-18-agent")

    async def test_runtime_without_image_configs_does_not_reconcile(self):
        client = AsyncMock()
        await sync_group_mintmaker(client, MagicMock(), "openshift-4.18")
        client.reconcile_mintmaker_components.assert_not_called()

    async def test_konflux_source_override_is_the_managed_repository(self):
        runtime = Runtime(
            {
                "operator": {
                    "content": {
                        "source": {
                            "git": {
                                "url": "https://github.com/openshift/old",
                                "branch": {"target": "old"},
                            }
                        }
                    },
                    "konflux": {
                        "mintmaker": True,
                        "component": {"name_override": "short-name"},
                        "content": {
                            "source": {
                                "git": {
                                    "url": "https://github.com/openshift/new",
                                    "branch": {"target": "main"},
                                }
                            }
                        },
                    },
                }
            },
            _group(mintmaker=False),
        )
        client = AsyncMock()
        client.default_namespace = "test-ns"
        await sync_group_mintmaker(client, SimpleNamespace(runtime=runtime), "acm-5.1")
        specs = client.reconcile_mintmaker_components.await_args.args[1]
        self.assertEqual(specs[0].source_url, "https://github.com/openshift/new")
        self.assertEqual(specs[0].revision, "main")
        self.assertEqual(specs[0].candidate_names[0], "mintmaker-short-name")

    async def test_malformed_image_config_stops_reconciliation(self):
        runtime = Runtime(
            {
                "agent": None,
                "operator": _image("https://github.com/openshift/operator", "main"),
            },
            _group(mintmaker=True),
        )
        client = AsyncMock()
        client.default_namespace = "test-ns"
        with self.assertRaises(ValueError) as ctx:
            await sync_group_mintmaker(client, SimpleNamespace(runtime=runtime), "acm-5.1")
        self.assertIn("agent", str(ctx.exception))
        client.reconcile_mintmaker_components.assert_not_called()

    async def test_repeated_sync_reuses_the_same_spec(self):
        runtime = Runtime(
            {"agent": _image("https://github.com/openshift/agent", "main")},
            _group(mintmaker=True),
        )
        client = AsyncMock()
        client.default_namespace = "test-ns"
        metadata = SimpleNamespace(runtime=runtime)
        await sync_group_mintmaker(client, metadata, "acm-5.1")
        await sync_group_mintmaker(client, metadata, "acm-5.1")
        self.assertEqual(client.reconcile_mintmaker_components.await_count, 2)
        first = client.reconcile_mintmaker_components.await_args_list[0].args[1]
        second = client.reconcile_mintmaker_components.await_args_list[1].args[1]
        self.assertEqual(first, second)
        self.assertIsInstance(first[0], MintMakerComponentSpec)
