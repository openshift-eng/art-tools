import unittest

from validator.schema import group_schema


class TestGroupSchema(unittest.TestCase):
    def test_rhcos_from_art_is_boolean(self):
        for value in (True, False):
            with self.subTest(value=value):
                self.assertEqual('', group_schema.validate('group.yml', {'rhcos': {'from_art': value}}))
        for value in ('true', 1, None):
            with self.subTest(value=value):
                self.assertIn('boolean', group_schema.validate('group.yml', {'rhcos': {'from_art': value}}))

    def test_overlay_rollout_controls(self):
        for config, error in (
            ({}, ''),
            ({'enabled': False, 'public_source_enabled': False}, ''),
            ({'enabled': True, 'public_source_enabled': False}, ''),
            ({'enabled': True, 'public_source_enabled': True}, ''),
            ({'enabled': False, 'public_source_enabled': True}, ''),
            ({'enabled': 'false'}, 'boolean'),
            ({'public_source_enabled': 1}, 'boolean'),
            ({'enabled': None}, 'boolean'),
            ({'enable': True}, 'Additional properties'),
            (None, 'object'),
        ):
            with self.subTest(config=config):
                result = group_schema.validate('group.yml', {'name': 'openshift-4.12', 'overlay_assemblies': config})
                if error:
                    self.assertIn(error, result)
                else:
                    self.assertEqual('', result)

    def test_overlay_rollout_controls_resolve_group_variables(self):
        config = {
            'name': 'openshift-{MAJOR}.{MINOR}',
            'vars': {'MAJOR': 4, 'MINOR': 12},
            'overlay_assemblies': {'enabled': True},
        }
        self.assertEqual('', group_schema.validate('group.yml', config))

    def test_overlay_rollout_controls_resolve_custom_group_variables(self):
        for name, allowed in [('openshift-{VERSION}', True), ('logging-{VERSION}', False)]:
            with self.subTest(name=name):
                config = {'name': name, 'vars': {'VERSION': '4.12'}, 'overlay_assemblies': {'enabled': True}}
                error = group_schema.validate('group.yml', config)
                if allowed:
                    self.assertEqual('', error)
                else:
                    self.assertIn('only be enabled for OpenShift', error)

    def test_overlay_rollout_controls_reject_other_products(self):
        for field in ('enabled', 'public_source_enabled'):
            with self.subTest(field=field):
                config = {'name': 'logging-6.5', 'overlay_assemblies': {field: True}}
                self.assertIn('only be enabled for OpenShift', group_schema.validate('group.yml', config))

    def test_image_build_ordering_validated_without_version_history(self):
        for config, error in (
            ({'name': 'logging-6.5', 'version': 'auto', 'image_build_ordering': 'timestamp'}, ''),
            (
                {
                    'name': 'logging-{MAJOR}.{MINOR}',
                    'vars': {'MAJOR': 6, 'MINOR': 5},
                    'version': 'auto',
                    'image_build_ordering': 'timestamp',
                },
                '',
            ),
            ({'name': 'openshift-4.22', 'image_build_ordering': 'nvr'}, ''),
            (
                {'name': 'openshift-4.22', 'version': 'auto', 'image_build_ordering': 'timestamp'},
                'only supported for layered products',
            ),
            (
                {'name': 'okd-4.22', 'version': 'auto', 'image_build_ordering': 'timestamp'},
                'only supported for layered products',
            ),
            (
                {'name': 'logging-6.5', 'version': '6.5.6', 'image_build_ordering': 'timestamp'},
                'requires version: auto',
            ),
            ({'name': 'logging-6.5', 'image_build_ordering': 'timestamp'}, 'requires version: auto'),
            ({'version': 'auto', 'image_build_ordering': 'timestamp'}, 'only supported for layered products'),
            ({'name': 'logging', 'version': 'auto', 'image_build_ordering': 'timestamp'}, 'expected a group ending'),
            ({'name': 'logging-6.5', 'version': 'auto', 'image_build_ordering': 'invalid'}, 'not one of'),
        ):
            with self.subTest(config=config):
                result = group_schema.validate('group.yml', config)
                if error:
                    self.assertIn(error, result)
                else:
                    self.assertEqual('', result)

    def test_art_yaml_overrides_enabled_only_for_openshift_4_23(self):
        flag = 'art_yaml_overrides_enabled'
        for name, variables, enabled, expected_error in (
            ('openshift-4.23', {}, True, ''),
            ('openshift-{MAJOR}.{MINOR}', {'MAJOR': 4, 'MINOR': 23}, True, ''),
            ('openshift-{MAJOR}.{MINOR}', {'MAJOR': 5, 'MINOR': 0}, True, 'may only be true for openshift-4.23'),
            ('openshift-4.22', {}, True, 'may only be true for openshift-4.23'),
            ('layered-product-4.23', {}, True, 'may only be true for openshift-4.23'),
            ('openshift-5.0', {}, False, ''),
            ('openshift-4.23', {}, 'true', "is not of type 'boolean'"),
        ):
            with self.subTest(name=name, variables=variables, enabled=enabled):
                result = group_schema.validate('group.yml', {'name': name, 'vars': variables, flag: enabled})
                if expected_error:
                    self.assertIn(expected_error, result)
                else:
                    self.assertEqual('', result)

    def test_ignore_incorrect_nvr_is_boolean(self):
        """The existing group-level NVR override accepts booleans and rejects strings."""
        for value in (True, False):
            self.assertEqual('', group_schema.validate('group.yml', {'ignore_incorrect_nvr': value}))
        self.assertIn('boolean', group_schema.validate('group.yml', {'ignore_incorrect_nvr': 'true'}))

    def test_validate_custom_integration_test_scenarios(self):
        valid_data = {
            "konflux": {
                "integration_test_scenarios": ["abi-qe-prow-compact"],
            }
        }
        self.assertEqual("", group_schema.validate("group.yml", valid_data))

    def test_reject_duplicate_custom_integration_test_scenarios(self):
        invalid_data = {
            "konflux": {
                "integration_test_scenarios": ["abi-qe-prow-compact", "abi-qe-prow-compact"],
            }
        }
        self.assertIn("has non-unique elements", group_schema.validate("group.yml", invalid_data))

    def test_validate_custom_integration_test_snapshot_annotations(self):
        valid_data = {
            "konflux": {
                "integration_test_snapshot_annotations": {
                    "pac.test.appstudio.openshift.io/branch": "release-4.22",
                },
            }
        }
        self.assertEqual("", group_schema.validate("group.yml", valid_data))

    def test_reject_non_string_custom_integration_test_snapshot_annotation(self):
        invalid_data = {
            "konflux": {
                "integration_test_snapshot_annotations": {
                    "pac.test.appstudio.openshift.io/branch": 422,
                },
            }
        }
        self.assertIn("is not of type 'string'", group_schema.validate("group.yml", invalid_data))

    def test_reject_controller_managed_custom_integration_test_snapshot_annotation(self):
        invalid_data = {
            "konflux": {
                "integration_test_snapshot_annotations": {
                    "test.appstudio.openshift.io/status": "[]",
                },
            }
        }
        self.assertIn("should not be valid", group_schema.validate("group.yml", invalid_data))

    def test_validate_with_valid_bridge_release_config(self):
        valid_data = {
            "name": "openshift-4.23",
            "vars": {"MAJOR": 4, "MINOR": 23},
            "bridge_release": {
                "basis_group": "openshift-5.0",
                "bug_mirroring": {"enabled": True},
            },
        }
        self.assertEqual("", group_schema.validate("group.yml", valid_data))

    def test_validate_with_invalid_bridge_release_config(self):
        invalid_data = {
            "name": "openshift-4.23",
            "vars": {"MAJOR": 4, "MINOR": 23},
            "bridge_release": {
                "basis_group": "openshift-5.0",
                "bug_mirroring": {"enabled": "yes"},
            },
        }
        self.assertIn("'yes' is not of type 'boolean'", group_schema.validate("group.yml", invalid_data))

    def test_validate_reposync_requires_enabled(self):
        data_missing_enabled = {
            "repos": {
                "my-repo": {
                    "conf": {"baseurl": {"x86_64": "https://example.com/repo/"}},
                    "reposync": {"latest_only": False},
                }
            }
        }
        result = group_schema.validate("group.yml", data_missing_enabled)
        self.assertIn("'enabled' is a required property", result)

    def test_validate_reposync_with_enabled(self):
        data_with_enabled = {
            "repos": {
                "my-repo": {
                    "conf": {"baseurl": {"x86_64": "https://example.com/repo/"}},
                    "reposync": {"enabled": False},
                }
            }
        }
        self.assertEqual("", group_schema.validate("group.yml", data_with_enabled))

    def test_validate_with_mismatched_bridge_release_basis_group(self):
        invalid_data = {
            "name": "openshift-4.23",
            "vars": {"MAJOR": 4, "MINOR": 23},
            "bridge_release": {
                "basis_group": "openshift-5.1",
                "bug_mirroring": {"enabled": True},
            },
        }
        self.assertIn("must be 'openshift-5.0'", group_schema.validate("group.yml", invalid_data))

    def test_validate_with_templated_group_name_and_valid_bridge_release(self):
        valid_data = {
            "name": "openshift-{MAJOR}.{MINOR}",
            "vars": {"MAJOR": 4, "MINOR": 23},
            "bridge_release": {
                "basis_group": "openshift-5.0",
                "bug_mirroring": {"enabled": True},
            },
        }
        self.assertEqual("", group_schema.validate("group.yml", valid_data))

    def test_validate_with_templated_group_name_and_mismatched_bridge_release(self):
        invalid_data = {
            "name": "openshift-{MAJOR}.{MINOR}",
            "vars": {"MAJOR": 4, "MINOR": 23},
            "bridge_release": {
                "basis_group": "openshift-5.1",
                "bug_mirroring": {"enabled": True},
            },
        }
        self.assertIn("must be 'openshift-5.0'", group_schema.validate("group.yml", invalid_data))

    def test_validate_with_okd_enabled_flag(self):
        valid_data = {
            "name": "openshift-4.21",
            "vars": {"MAJOR": 4, "MINOR": 21},
            "okd": {
                "enabled": True,
                "product": "okd",
                "konflux": {"build_priority": 8},
            },
        }
        self.assertEqual("", group_schema.validate("group.yml", valid_data))

    def test_validate_with_invalid_okd_product(self):
        invalid_data = {"okd": {"product": "ocp"}}
        self.assertIn("'okd' was expected", group_schema.validate("group.yml", invalid_data))

    def test_validate_with_invalid_okd_enabled_flag(self):
        invalid_data = {
            "name": "openshift-4.21",
            "vars": {"MAJOR": 4, "MINOR": 21},
            "okd": {
                "enabled": "yes",
            },
        }
        self.assertIn("'yes' is not of type 'boolean'", group_schema.validate("group.yml", invalid_data))

    def test_validate_with_valid_use_source_fallback_branch_values(self):
        for value in ("yes", "always", "never"):
            with self.subTest(value=value):
                valid_data = {
                    "use_source_fallback_branch": value,
                }
                self.assertEqual("", group_schema.validate("group.yml", valid_data))

    def test_validate_with_invalid_use_source_fallback_branch_value(self):
        invalid_data = {
            "use_source_fallback_branch": "sometimes",
        }
        error = group_schema.validate("group.yml", invalid_data)
        self.assertIsNotNone(error)
        self.assertIn("'sometimes' is not one of", error)

    def test_validate_with_binaries_cdn_enabled_flag(self):
        for binaries in ({"cdn": {"enabled": False}}, {"cdn": {"enabled": True}}, {"cdn!": {"enabled": True}}, {}):
            valid_data = {
                "name": "openshift-4.22",
                "vars": {"MAJOR": 4, "MINOR": 22},
                "binaries": binaries,
            }
            self.assertEqual("", group_schema.validate("group.yml", valid_data))

    def test_validate_with_invalid_binaries(self):
        for binaries, message in (
            ({"cdn": {"enabled": "yes"}}, "'yes' is not of type 'boolean'"),
            ({"cdn": {"enabled": True, "clients": ["oc"]}}, "Additional properties are not allowed"),
            ({"enabled": True}, "Additional properties are not allowed"),
        ):
            invalid_data = {
                "name": "openshift-4.22",
                "vars": {"MAJOR": 4, "MINOR": 22},
                "binaries": binaries,
            }
            self.assertIn(message, group_schema.validate("group.yml", invalid_data))

    def test_validate_rejects_old_cdn_clients_key(self):
        invalid_data = {
            "name": "openshift-4.22",
            "vars": {"MAJOR": 4, "MINOR": 22},
            "cdn_clients": {"enabled": True},
        }
        self.assertIn("cdn_clients", group_schema.validate("group.yml", invalid_data))

    def test_validate_with_valid_el_target(self):
        valid_data = {
            "el_target": 9,
        }
        self.assertEqual("", group_schema.validate("group.yml", valid_data))

    def test_validate_with_el_target_zero_invalid(self):
        invalid_data = {
            "el_target": 0,
        }
        self.assertIn("is less than the minimum of 1", group_schema.validate("group.yml", invalid_data))

    def test_validate_with_el_target_negative_invalid(self):
        invalid_data = {
            "el_target": -1,
        }
        self.assertIn("is less than the minimum of 1", group_schema.validate("group.yml", invalid_data))


def test_layered_product_group_fields_are_valid():
    from validator.schema import group_schema

    assert (
        group_schema.validate(
            'group.yml',
            {
                'name': 'zero-trust-1.1',
                'product': 'zero-trust-workload-identity-manager',
                'version': '1.1.2',
                'OCP_TARGET_VERSIONS': ['4.20', '5.0'],
                'operator_index_mode': 'ga-plus',
            },
        )
        == ''
    )


def test_rollout_merge_operators_are_rejected_before_runtime_loading():
    for operator in ('!', '?', '-'):
        result = group_schema.validate(
            'group.yml',
            {
                'name': 'openshift-4.14',
                'overlay_assemblies': {'enabled' + operator: True},
            },
        )
        assert 'only supports enabled and public_source_enabled' in result
        result = group_schema.validate(
            'group.yml',
            {
                'name': 'openshift-4.14',
                'overlay_assemblies' + operator: {'enabled': True},
            },
        )
        assert 'does not support merge operators' in result
