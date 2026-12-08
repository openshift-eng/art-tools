import json
from unittest import TestCase

from artcommonlib import util as artlib_util
from artcommonlib.konflux.konflux_build_record import (
    KonfluxBuildOutcome,
    KonfluxBuildRecord,
    KonfluxBundleBuildRecord,
    KonfluxFbcBuildRecord,
)
from artcommonlib.variants import BuildVariant


class TestKonfluxBuildOutcome(TestCase):
    def test_granular_outcome_serialization(self):
        for outcome, value in (
            (KonfluxBuildOutcome.BUILD_ERROR, 'build_error'),
            (KonfluxBuildOutcome.ITS_ERROR, 'its_error'),
            (KonfluxBuildOutcome.POST_BUILD_ERROR, 'post_build_error'),
            (KonfluxBuildOutcome.RELEASE_ERROR, 'release_error'),
        ):
            build = KonfluxBuildRecord(outcome=outcome)
            self.assertEqual(build.to_dict()['outcome'], value)
            self.assertEqual(KonfluxBuildOutcome(value), outcome)

    def test_is_success_and_is_failure(self):
        self.assertTrue(KonfluxBuildOutcome.SUCCESS.is_success())
        self.assertFalse(KonfluxBuildOutcome.SUCCESS.is_failure())

        for outcome in (
            KonfluxBuildOutcome.FAILURE,
            KonfluxBuildOutcome.BUILD_ERROR,
            KonfluxBuildOutcome.ITS_ERROR,
            KonfluxBuildOutcome.POST_BUILD_ERROR,
            KonfluxBuildOutcome.RELEASE_ERROR,
            KonfluxBuildOutcome.TIMEOUT,
            KonfluxBuildOutcome.CANCELLED,
        ):
            self.assertTrue(outcome.is_failure(), outcome)
            self.assertFalse(outcome.is_success(), outcome)

        self.assertFalse(KonfluxBuildOutcome.PENDING.is_failure())
        self.assertFalse(KonfluxBuildOutcome.PENDING.is_success())

    def test_db_filter_values_includes_granular_outcomes(self):
        values = KonfluxBuildOutcome.db_filter_values()
        self.assertIn('success', values)
        self.assertIn('failure', values)
        self.assertIn('build_error', values)
        self.assertIn('its_error', values)
        self.assertIn('post_build_error', values)
        self.assertIn('release_error', values)
        self.assertNotIn('pending', values)

    def test_extract_from_pipelinerun_failed_plr(self):
        failed_condition = artlib_util.KubeCondition(
            {'type': 'Succeeded', 'status': 'False', 'reason': 'Failed', 'message': 'build failed'}
        )
        self.assertEqual(
            KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition(failed_condition),
            KonfluxBuildOutcome.BUILD_ERROR,
        )
        timeout_condition = artlib_util.KubeCondition(
            {'type': 'Succeeded', 'status': 'False', 'reason': 'Timeout', 'message': 'timed out'}
        )
        self.assertEqual(
            KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition(timeout_condition),
            KonfluxBuildOutcome.TIMEOUT,
        )


class TestKonfluxBuild(TestCase):
    def test_post_build_pipeline_round_trip_preserves_build_id(self):
        legacy = KonfluxBuildRecord()
        failed = KonfluxBuildRecord(
            outcome=KonfluxBuildOutcome.POST_BUILD_ERROR,
            post_build_pipeline='https://jenkins.example/post-build/5',
        )
        restored = KonfluxBuildRecord(**failed.to_dict())

        self.assertEqual(legacy.post_build_pipeline, '')
        self.assertEqual(restored.post_build_pipeline, failed.post_build_pipeline)
        self.assertEqual(restored.outcome, KonfluxBuildOutcome.POST_BUILD_ERROR)
        failed.post_build_pipeline = 'https://jenkins.example/post-build/6'
        self.assertEqual(failed.build_id, failed.generate_build_id())

    def test_empty_build(self):
        build_1 = KonfluxBuildRecord()
        build_2 = KonfluxBuildRecord()
        self.assertEqual(build_1.build_id, build_2.build_id)
        self.assertNotEqual(build_1.record_id, build_2.record_id)

    def test_build_variant_defaults_to_none_for_existing_construction(self):
        for record_type in (KonfluxBuildRecord, KonfluxBundleBuildRecord, KonfluxFbcBuildRecord):
            self.assertIsNone(record_type().build_variant)

    def test_build_variant_serializes_enum_value_and_normalizes_string(self):
        enum_record = KonfluxBuildRecord(build_variant=BuildVariant.OADP)
        string_record = KonfluxBuildRecord(build_variant='oadp')

        self.assertIs(enum_record.build_variant, BuildVariant.OADP)
        self.assertIs(string_record.build_variant, BuildVariant.OADP)
        self.assertEqual(enum_record.to_dict()['build_variant'], 'oadp')

    def test_build_variant_mirror_gui_hyphen_normalization(self):
        """BQ stores 'mirror-gui' but ProductId uses 'mirror_gui'."""
        record = KonfluxBuildRecord(build_variant='mirror-gui')
        self.assertIs(record.build_variant, BuildVariant.MIRROR_GUI)
        self.assertEqual(record.to_dict()['build_variant'], 'mirror_gui')

    def test_build_variant_preserves_legitimate_hyphens(self):
        """Hyphenated ProductId values like 'cert-manager' must not be altered."""
        for value, expected in (
            ('cert-manager', BuildVariant.CERT_MANAGER),
            ('cluster-observability-operator', BuildVariant.COO),
            ('oc-mirror', BuildVariant.OC_MIRROR),
        ):
            record = KonfluxBuildRecord(build_variant=value)
            self.assertIs(record.build_variant, expected, f'{value!r} was not preserved')

    def test_build_variant_unknown_raises_value_error(self):
        """An unknown value not in the enum or catalog must raise ValueError."""
        with self.assertRaises(ValueError):
            KonfluxBuildRecord(build_variant='totally-unknown-product')

    def test_build_id_omits_none_variant_but_includes_present_variant(self):
        # Keep this legacy hash fixture independent of scheduling defaults.
        default_record = KonfluxBuildRecord(build_priority=5)
        variant_record = KonfluxBuildRecord(build_priority=5, build_variant=BuildVariant.OADP)

        self.assertEqual(default_record.build_id, '944cef3a-8c5f-81aa-5716-c764919ffeb8')
        self.assertEqual(default_record.generate_build_id(), default_record.build_id)
        self.assertNotEqual(variant_record.build_id, default_record.build_id)

    def test_build_id_reentrance(self):
        build = KonfluxBuildRecord()
        self.assertEqual(build.build_id, build.generate_build_id())

    def test_update_fields(self):
        build_1 = KonfluxBuildRecord()
        build_2 = KonfluxBuildRecord(embargoed=True)
        self.assertNotEqual(build_1.build_id, build_2.build_id)

        build_2.embargoed = False
        build_2.build_id = build_2.generate_build_id()
        self.assertEqual(build_1.build_id, build_2.build_id)

    def test_unique_record_id(self):
        build = KonfluxBuildRecord()
        record_id = build.generate_record_id()
        self.assertNotEqual(build.record_id, record_id)

    def test_string_repr(self):
        build = KonfluxBuildRecord()
        str_repr = str(build)
        self.assertEqual(str_repr, json.dumps(build.to_dict(), indent=4))

    def test_nvr(self):
        build = KonfluxBuildRecord()
        self.assertIsNotNone(build.nvr)
        self.assertEqual(build.nvr, build.get_nvr())

        build.nvr = 'nvr'
        self.assertNotEqual(build.nvr, build.get_nvr())

        build = KonfluxBuildRecord(name='image', version='v1', release='123456')
        self.assertEqual(build.nvr, 'image-v1-123456')
        build.version = 'v2'
        self.assertEqual(build.get_nvr(), build.nvr)

    def test_excluded_keys(self):
        build = KonfluxBuildRecord()
        build_id = build.build_id

        build.nvr = 'nvr'
        self.assertEqual(build.generate_build_id(), build_id)

        build.build_id = 'build_id'
        self.assertEqual(build.generate_build_id(), build_id)

        build.record_id = 'record_id'
        self.assertEqual(build.generate_build_id(), build_id)


class TestKonfluxBundleBuildRecordEC(TestCase):
    def test_ec_pipeline_url_default(self):
        build = KonfluxBundleBuildRecord()
        self.assertEqual(build.ec_pipeline_url, '')


class TestKonfluxFbcBuildRecordEC(TestCase):
    def test_verification_proof_is_optional_and_preserves_build_identity(self):
        record = KonfluxFbcBuildRecord()
        self.assertIsNone(record.verification_pipeline_id)
        self.assertNotIn('verification_pipeline_id', record.to_dict())
        before = record.generate_build_id()
        record.verification_pipeline_id = 'a' * 64
        self.assertEqual(before, record.generate_build_id())
        self.assertEqual(record.to_dict()['verification_pipeline_id'], 'a' * 64)

    def test_ec_pipeline_url_default(self):
        build = KonfluxFbcBuildRecord()
        self.assertEqual(build.ec_pipeline_url, '')
