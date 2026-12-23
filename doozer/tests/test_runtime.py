#!/usr/bin/env python
import logging
import unittest
from types import SimpleNamespace
from unittest import mock

import pytest
from artcommonlib.model import Model
from artcommonlib.variants import BuildVariant
from doozerlib import runtime


def stub_runtime():
    rt = runtime.Runtime(
        latest_parent_version=False,
        stage=False,
        branch='test-branch',
        rhpkg_config="",
    )
    rt._logger = logging.getLogger(__name__)
    rt.group_config = Model()
    return rt


class TestRuntime(unittest.TestCase):
    @staticmethod
    def _entry(key, data):
        return SimpleNamespace(key=key, data=Model(dict_to_model=data))

    def test_late_resolve_excluded_dependent_is_not_added(self):
        rt = stub_runtime()
        rt.exclude = ['other-image', 'quay-operator']
        rt.gitdata = mock.Mock()

        self.assertIsNone(rt.late_resolve_image('quay-operator', add=True, required=False))

        self.assertNotIn('quay-operator', rt.image_map)
        rt.gitdata.load_data.assert_not_called()

    def test_late_resolve_required_excluded_image_fails(self):
        rt = stub_runtime()
        rt.exclude = ['quay-operator']

        with self.assertRaisesRegex(runtime.DoozerFatalError, 'excluded image quay-operator'):
            rt.late_resolve_image('quay-operator', add=True)

    def test_late_resolve_excluded_image_can_be_queried(self):
        rt = stub_runtime()
        rt.exclude = ['quay-operator']
        rt.gitdata = mock.Mock()
        rt.gitdata.load_data.return_value = self._entry('quay-operator', {})
        rt.get_replace_vars = mock.Mock(return_value={})
        rt.upstream_commitish_overrides = {}

        with mock.patch.object(runtime, 'ImageMetadata') as constructor:
            meta = constructor.return_value
            self.assertIs(rt.late_resolve_image('quay-operator', add=False), meta)
            self.assertFalse(constructor.call_args.kwargs['process_dependents'])

        self.assertNotIn('quay-operator', rt.image_map)

    def test_okd_group_config_overrides_product(self):
        group_config = {"product": "ocp", "okd": {"product": "okd"}}
        for variant, expected in ((BuildVariant.OCP, "ocp"), (BuildVariant.OKD, "okd")):
            with self.subTest(variant=variant):
                rt = stub_runtime()
                rt.variant = variant
                rt.get_replace_vars = mock.Mock(return_value={})
                rt.get_releases_config = mock.Mock(return_value={})
                rt._build_data_loader = mock.Mock()
                rt._build_data_loader.load_group_config.return_value = group_config

                self.assertEqual(rt.get_group_config().product, expected)

    def test_populate_image_name_maps_skips_non_olm_duplicates(self):
        rt = stub_runtime()

        rt._populate_image_name_maps(
            {
                "openshift-golang-builder": self._entry(
                    "openshift-golang-builder",
                    {"name": "openshift/golang-builder"},
                ),
                "openshift-golang-builder-94": self._entry(
                    "openshift-golang-builder-94",
                    {"name": "openshift/golang-builder"},
                ),
            }
        )

        self.assertEqual({}, rt.name_in_bundle_map)

    def test_populate_image_name_maps_registers_olm_related_images(self):
        rt = stub_runtime()

        rt._populate_image_name_maps(
            {
                "my-operator": self._entry(
                    "my-operator",
                    {
                        "name": "openshift/ose-my-operator",
                        "update-csv": {"manifests-dir": "manifests"},
                    },
                ),
                "my-operand": self._entry(
                    "my-operand",
                    {
                        "name": "openshift/ose-my-operand",
                        "dependents": ["my-operator"],
                    },
                ),
            }
        )

        self.assertEqual("my-operator", rt.name_in_bundle_map["my-operator"])
        self.assertEqual("my-operator", rt.name_in_bundle_map["ose-my-operator"])
        self.assertEqual("my-operand", rt.name_in_bundle_map["my-operand"])
        self.assertEqual("my-operand", rt.name_in_bundle_map["ose-my-operand"])

    def test_populate_image_name_maps_keeps_explicit_name_in_bundle(self):
        rt = stub_runtime()

        rt._populate_image_name_maps(
            {
                "custom-image": self._entry(
                    "custom-image",
                    {
                        "name": "openshift/custom-image",
                        "name_in_bundle": "explicit-bundle-name",
                    },
                ),
            }
        )

        self.assertEqual("custom-image", rt.name_in_bundle_map["explicit-bundle-name"])


if __name__ == "__main__":
    unittest.main()


def test_overlay_group_variables_do_not_generate_a_named_release():
    from artcommonlib.assembly import AssemblyTypes

    rt = stub_runtime()
    rt.group = 'openshift-4.14'
    rt.assembly = 'art27474'
    rt.assembly_type = AssemblyTypes.OVERLAY
    rt.extra_vars = []
    with mock.patch(
        'doozerlib.runtime.util.get_release_name_for_assembly', side_effect=AssertionError('named release')
    ):
        result = rt.get_replace_vars(Model({'vars': {'MAJOR': 4, 'MINOR': 14}}))
    assert result['runtime_assembly'] == 'art27474'
    assert result['release_name'] == '' and 'PATCH' not in result


def test_overlay_cannot_be_demoted_when_assembly_support_is_disabled(tmp_path):
    rt = stub_runtime()
    rt.working_dir = str(tmp_path)
    rt.group = 'openshift-4.14'
    rt.assembly = 'art123'
    rt.releases_config = Model(
        {'releases': {'art123': {'assembly': {'type': 'overlay', 'basis': {'assembly': 'stream'}}}}}
    )
    config = Model({'name': rt.group, 'overlay_assemblies': {'enabled': True}})
    with (
        mock.patch.object(runtime.GroupRuntime, 'initialize'),
        mock.patch.object(rt, 'init_state'),
        mock.patch.object(rt, 'resolve_metadata'),
        mock.patch.object(rt, 'get_releases_config', return_value=rt.releases_config),
        mock.patch.object(rt, 'get_group_config', return_value=config),
        mock.patch.object(runtime.dblib, 'DB'),
        mock.patch.object(runtime, 'verify_overlay_jira') as jira,
    ):
        with pytest.raises(ValueError, match='assemblies.enabled: true'):
            rt.initialize(config_only=True)
        assert rt.assembly == 'art123'
        jira.assert_not_called()
