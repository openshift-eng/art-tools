"""Audit source LABEL contracts without evaluating source templates."""

import pytest
from validator.containerfile_labels import _unresolved, audit_labels


def test_template_detection_handles_many_unclosed_opening_braces():
    assert not _unresolved('{{' * 100000)
    assert _unresolved('{{ nested {{value}}')
    assert _unresolved('{{}}')


def test_debug_reports_matched_and_skipped_label_comparisons():
    debug = []
    warnings = audit_labels(
        'FROM scratch\nLABEL com.redhat.component="operator-container" name="${IMAGE_NAME}"\n',
        {'delivery': {'delivery_repo_names': ['product/operator']}},
        component='operator-container',
        bundle_component='operator-metadata-container',
        debug=debug.append,
    )
    assert not warnings
    assert any('com.redhat.component' in line and 'matched' in line and 'operator-container' in line for line in debug)
    assert any('name' in line and 'skipped' in line and 'template' in line for line in debug)


def audit(content, data=None):
    return audit_labels(
        content,
        data or {'delivery': {'delivery_repo_names': ['product/operator']}},
        component='operator-container',
        bundle_component='operator-metadata-container',
    )


def test_matching_labels_and_continuations():
    assert audit('FROM scratch\nLABEL com.redhat.component="operator-container" \\\n name="product/operator"\n') == []


def test_component_mismatch_uses_supplied_brew_identity():
    warnings = audit('FROM scratch\nLABEL com.redhat.component="konflux-app-operator" name="product/operator"\n')
    assert len(warnings) == 1
    assert 'com.redhat.component' in warnings[0] and 'operator-container' in warnings[0]


def test_image_name_mismatch():
    warnings = audit('FROM scratch\nLABEL com.redhat.component="operator-container" name="product/wrong"\n')
    assert len(warnings) == 1
    assert 'name' in warnings[0] and 'product/operator' in warnings[0]


def test_missing_labels():
    warnings = audit('FROM scratch\n')
    assert len(warnings) == 2
    assert any('com.redhat.component' in warning for warning in warnings)
    assert any('name' in warning for warning in warnings)


def test_non_releasable_skips_delivery_but_checks_component():
    assert audit('FROM scratch\nLABEL com.redhat.component="operator-container"\n', {'for_release': False}) == []
    assert len(audit('FROM scratch\nLABEL com.redhat.component="wrong"\n', {'for_release': False})) == 1


def test_generated_bundle_uses_literal_marker_and_name_separately():
    data = {'delivery': {'bundle_delivery_repo_name': 'product/operator-bundle'}}
    content = (
        'FROM scratch\nLABEL com.redhat.component="operator-metadata-container" '
        'com.redhat.delivery.operator.bundle="true" name="product/operator-bundle"\n'
    )
    assert audit(content, data) == []
    warnings = audit(content.replace('product/operator-bundle', 'product/wrong'), data)
    assert len(warnings) == 1 and 'product/operator-bundle' in warnings[0]


def test_bundle_component_mismatch():
    content = (
        'FROM scratch\nLABEL com.redhat.component="operator-container" '
        'com.redhat.delivery.operator.bundle=true name="product/operator-bundle"\n'
    )
    warnings = audit(content, {'delivery': {'bundle_delivery_repo_name': 'product/operator-bundle'}})
    assert len(warnings) == 1 and 'operator-metadata-container' in warnings[0]


def test_bundle_delivery_override():
    content = (
        'FROM scratch\nLABEL com.redhat.component="operator-metadata-container" '
        'com.redhat.delivery.operator.bundle=true name="product/override"\n'
    )
    data = {
        'delivery': {
            'bundle_delivery_repo_name': 'product/unused',
            'delivery_repo_name_override': True,
            'delivery_repo_names': ['product/override'],
        }
    }
    assert audit(content, data) == []
    data['delivery']['delivery_repo_names'].append('product/ambiguous')
    warnings = audit(content, data)
    assert len(warnings) == 1 and 'exactly one' in warnings[0]


def test_operator_source_does_not_need_generated_bundle_marker():
    data = {
        'update-csv': {},
        'delivery': {
            'delivery_repo_names': ['product/operator'],
            'bundle_delivery_repo_name': 'product/operator-bundle',
        },
    }
    assert audit('FROM scratch\nLABEL com.redhat.component="operator-container" name="product/operator"\n', data) == []


@pytest.mark.parametrize(
    'template', ['$COMPONENT', '${COMPONENT}', '{{ component }}', '{COMPONENT}', '%{COMPONENT}', '@COMPONENT@']
)
def test_unresolved_templates_do_not_emit_mismatch_warnings(template):
    content = f'FROM scratch\nLABEL com.redhat.component="{template}" name="product/{template}"\n'
    assert audit(content) == []


def test_environment_replacement_is_disabled():
    assert (
        audit('FROM scratch\nENV COMPONENT=wrong\nLABEL com.redhat.component="$COMPONENT" name="product/operator"\n')
        == []
    )


def test_only_final_stage_labels_are_audited():
    content = (
        'FROM scratch AS builder\nLABEL com.redhat.component="wrong" name="wrong"\n'
        'FROM scratch\nLABEL com.redhat.component="operator-container" name="product/operator"\n'
    )
    assert audit(content) == []
    assert len(audit('FROM scratch AS builder\nLABEL name="product/operator"\nFROM scratch\n')) == 2


def test_malformed_label_emits_a_parse_warning():
    warnings = audit('FROM scratch\nLABEL name="unterminated\n')
    assert warnings and any('pars' in warning.lower() for warning in warnings)
