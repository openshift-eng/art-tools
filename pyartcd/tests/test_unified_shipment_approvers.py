"""Approver collection from pinned unified FBC contributors."""

from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest
from pyartcd.unified_shipment import resolve_mr_approvers
from yaml import safe_dump


def contributor(group='mta-8.2', assembly='8.2.3', revision='a' * 40, operator='mta-operator'):
    return dict(group=group, assembly=assembly, group_revision=revision, operator=operator)


def plan(*records):
    return SimpleNamespace(inputs=dict(enumerate(records)))


def repository(files):
    repo = Mock()
    repo.get_contents.side_effect = lambda path, ref: SimpleNamespace(decoded_content=safe_dump(files[ref, path]))
    return repo


def test_combines_groups_and_only_contributing_images_at_pinned_revisions():
    first = contributor()
    second = contributor(group='mta-8.3', assembly='8.3.1', revision='b' * 40)
    extra = contributor(operator='another-operator')
    files = {}
    for source, group_users, image_users in (
        (first, ['group-a', 'shared'], ['image-a']),
        (second, ['group-b'], ['shared']),
    ):
        ref = source['group_revision']
        files[ref, 'releases.yml'] = {'releases': {source['assembly']: {'assembly': {}}}}
        files[ref, 'group.yml'] = {'mr_approvers': {'QE': group_users}}
        files[ref, 'images/mta-operator.yml'] = {'mr_approvers': {'QE': image_users, 'Release': ['release-owner']}}
    files['a' * 40, 'images/another-operator.yml'] = {'mr_approvers': {'Security': ['security-owner']}}
    repo = repository(files)
    plans = [plan(first, second, extra), plan(first, second)]
    expected = {
        'QE': ['group-a', 'group-b', 'image-a', 'shared'],
        'Release': ['release-owner'],
        'Security': ['security-owner'],
    }
    assert resolve_mr_approvers(repo, plans) == expected
    assert repo.get_contents.call_count == len(files)
    repo.get_contents.assert_has_calls([call(path, ref=ref) for ref, path in files], any_order=True)
    assert resolve_mr_approvers(repo, list(reversed(plans))) == expected


def test_inherited_assembly_overrides_apply_to_group_and_image_rules():
    revision = 'a' * 40
    files = {
        (revision, 'group.yml'): {'mr_approvers': {'QE': ['base-group']}},
        (revision, 'images/mta-operator.yml'): {'mr_approvers': {'QE': ['base-image']}},
        (revision, 'releases.yml'): {
            'releases': {
                'parent': {
                    'assembly': {
                        'group': {'mr_approvers!': {'QE': ['parent-group']}},
                        'members': {
                            'images': [
                                {
                                    'distgit_key': 'mta-operator',
                                    'metadata': {
                                        'mr_approvers!': {'QE': ['parent-image'], 'Release': ['release-owner']},
                                    },
                                }
                            ]
                        },
                    }
                },
                '8.2.3': {
                    'assembly': {
                        'basis': {'assembly': 'parent'},
                        'members': {
                            'images': [
                                {
                                    'distgit_key': 'mta-operator',
                                    'metadata': {
                                        'mr_approvers': {'QE!': ['assembly-image']},
                                    },
                                }
                            ]
                        },
                    }
                },
            },
        },
    }
    assert resolve_mr_approvers(repository(files), [plan(contributor())]) == {
        'QE': ['assembly-image', 'parent-group'],
        'Release': ['release-owner'],
    }


@pytest.mark.parametrize(
    'group_rules,image_rules,expected',
    [
        ({}, {}, {}),
        ({'mr_approvers': {'QE': ['group']}}, {}, {'QE': ['group']}),
        ({}, {'mr_approvers': {'QE': ['image']}}, {'QE': ['image']}),
    ],
)
def test_optional_approver_configuration(group_rules, image_rules, expected):
    revision = 'a' * 40
    repo = repository(
        {
            (revision, 'releases.yml'): {'releases': {'8.2.3': {'assembly': {}}}},
            (revision, 'group.yml'): group_rules,
            (revision, 'images/mta-operator.yml'): image_rules,
        }
    )
    assert resolve_mr_approvers(repo, [plan(contributor())]) == expected


@pytest.mark.parametrize('path', ['group.yml', 'images/mta-operator.yml'])
@pytest.mark.parametrize('rules', [None, [], {'': ['alice']}, {'QE': []}, {'QE': 'alice'}, {'QE': [7]}, {'QE': [' ']}])
def test_malformed_approvers_fail_with_contributor_context(path, rules):
    revision = 'a' * 40
    files = {
        (revision, 'releases.yml'): {'releases': {'8.2.3': {'assembly': {}}}},
        (revision, 'group.yml'): {},
        (revision, 'images/mta-operator.yml'): {},
    }
    files[revision, path] = {'mr_approvers': rules}
    with pytest.raises(ValueError, match='mta-8.2@.*assembly 8.2.3.*mr_approvers'):
        resolve_mr_approvers(repository(files), [plan(contributor())])


def test_configuration_read_failure_is_not_treated_as_absent_approvers():
    repo = Mock()
    repo.get_contents.side_effect = RuntimeError('GitHub unavailable')
    with pytest.raises(RuntimeError, match='releases.yml at .*GitHub unavailable'):
        resolve_mr_approvers(repo, [plan(contributor())])


def test_missing_operator_key_fails_before_loading_configuration():
    repo = Mock()
    with pytest.raises(ValueError, match='contributing operator image key'):
        resolve_mr_approvers(repo, [plan(contributor(operator=None))])
    repo.get_contents.assert_not_called()
