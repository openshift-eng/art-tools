import json
import subprocess
import sys
from pathlib import Path

import pytest
from validator import checks, ci

from conftest import subprocess_calls_legit

pytestmark = subprocess_calls_legit(
    "git()/repository() helpers build a real local git fixture checkout under tmp_path; no network"
)


def test_non_release_image_checks_metadata_and_admission_together(tmp_path):
    repository(tmp_path)
    (tmp_path / 'images/test.yml').write_text(
        'name: test/image\nowners: [test@example.com]\nfor_release: false\n'
        'delivery:\n  delivery_repo_names: [test/image]\nfrom:\n  image: quay.io/example/base:latest\n'
    )
    admissions = tmp_path / 'admissions'
    admissions.mkdir()
    (admissions / 'stage.yaml').write_text(
        json.dumps(
            {
                'kind': 'ReleasePlanAdmission',
                'spec': {
                    'applications': ['product-1-0'],
                    'data': {
                        'intention': 'stage',
                        'mapping': {
                            'components': [
                                {'name': 'product-1-0-test', 'repositories': [{'url': 'registry.redhat.io/test/image'}]}
                            ]
                        },
                    },
                },
            }
        )
    )
    errors = ci.validate(tmp_path, [Path('images/test.yml')], True, None, admissions, 'product-1-0')
    assert any('delivery.delivery_repo_names' in error and 'for_release' in error for error in errors), errors
    assert any('stage.yaml' in error and 'product-1-0-test' in error and 'for_release' in error for error in errors), (
        errors
    )


def test_non_release_invalid_delivery_writes_json_report(tmp_path):
    repository(tmp_path)
    (tmp_path / 'images/test.yml').write_text(
        'name: test/image\nowners: [test@example.com]\nfor_release: false\n'
        'delivery: invalid\nfrom:\n  image: quay.io/example/base:latest\n'
    )
    admissions = tmp_path / 'admissions'
    admissions.mkdir()
    report = tmp_path / 'report.json'
    assert (
        ci.main(
            [
                '--repo',
                str(tmp_path),
                '--schema-only',
                '--rpa-root',
                str(admissions),
                '--application',
                'product-1-0',
                '--report',
                str(report),
            ]
        )
        == 1
    )
    assert any('delivery' in error for error in json.loads(report.read_text())['errors'])


def test_validator_checks_image_enabled_repo_target(tmp_path):
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text(
        'name: quay-3.18\nbranch: rhaos-3.18-rhel-9\nrepos:\n  rhel-8-baseos-rpms: {}\n'
    )
    image = tmp_path / 'images/test.yml'
    image.write_text(
        'name: test/image\nowners: [test@example.com]\nfor_release: false\nfrom:\n  image: quay.io/example/base:latest\nenabled_repos: [rhel-8-baseos-rpms]\n'
    )
    errors = ci.validate(tmp_path, [Path('images/test.yml')], True, None, None, None)
    assert any(
        'images/test.yml' in error and 'rhel-8-baseos-rpms' in error and 'RHEL 9' in error for error in errors
    ), errors


@pytest.mark.parametrize('repo,expect_error', [('rhel-8-baseos-rpms', False), ('rhel-9-baseos-rpms', True)])
def test_group_extension_overrides_image_target(tmp_path, repo, expect_error):
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text('name: quay-3.18\nbranch: rhaos-3.18-rhel-9\n')
    (tmp_path / 'group.ext.yml').write_text('el_target: 8\n')
    (tmp_path / 'images/test.yml').write_text(
        'name: test/image\nowners: [test@example.com]\nfor_release: false\n'
        f'from:\n  image: quay.io/example/base:latest\nenabled_repos: [{repo}]\n'
    )
    errors = ci.validate(tmp_path, [Path('images/test.yml')], True, None, None, None)
    assert any('enabled_repos:' in error for error in errors) == expect_error, errors


def test_templated_repo_enablement_is_resolved(tmp_path):
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text(
        'name: quay-3.18\nbranch: rhaos-3.18-rhel-9\nvars: {REPO_ENABLED: false}\nrepos:\n'
        '  rhel-8-baseos-rpms:\n    conf:\n      enabled: "{REPO_ENABLED}"\n'
    )
    (tmp_path / 'images/test.yml').write_text(
        'name: test/image\nowners: [test@example.com]\nfor_release: false\n'
        'from:\n  image: quay.io/example/base:latest\nenabled_repos: [rhel-8-baseos-rpms]\n'
    )
    errors = ci.validate(tmp_path, [Path('images/test.yml')], True, None, None, None)
    assert not any('enabled_repos:' in error for error in errors), errors


def test_validator_uses_rpm_target_instead_of_group_branch(tmp_path):
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text('name: openshift-4.9\nbranch: rhaos-4.9-rhel-8\n')
    (tmp_path / 'rpms').mkdir()
    (tmp_path / 'rpms/test.yml').write_text(
        'name: test\ncontent: {}\nowners: [test@example.com]\n'
        'targets: [rhaos-4.9-rhel-9-candidate]\nenabled_repos: [rhel-9-baseos-rpms]\n'
    )
    errors = ci.validate(tmp_path, [Path('rpms/test.yml')], True, None, None, None)
    assert errors == []


@pytest.mark.parametrize('enabled', [0, 1])
def test_validator_uses_included_repo_enablement(tmp_path, enabled):
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text(
        'name: quay-3.18\nbranch: rhaos-3.18-rhel-9\nrepos:\n'
        f'  rhel-8-baseos-rpms:\n    conf:\n      enabled: {1 - enabled}\n'
    )
    (tmp_path / 'group.ext.yml').write_text('all_repos: !include repos/*.yml\n')
    (tmp_path / 'repos').mkdir()
    (tmp_path / 'repos/test.yml').write_text(f'- name: rhel-8-baseos-rpms\n  conf:\n    enabled: {enabled}\n')
    (tmp_path / 'images/test.yml').write_text(
        'name: test/image\nowners: [test@example.com]\nfor_release: false\n'
        'from:\n  image: quay.io/example/base:latest\nenabled_repos: [rhel-8-baseos-rpms]\n'
    )
    errors = ci.validate(tmp_path, [Path('images/test.yml')], True, None, None, None)
    assert any('enabled_repos:' in error for error in errors) == bool(enabled), errors


def test_invalid_included_repo_list_is_reported(tmp_path):
    repository(tmp_path)
    (tmp_path / 'group.ext.yml').write_text('all_repos: null\n')
    report = tmp_path / 'report.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    assert any('all_repos must be a list' in error for error in json.loads(report.read_text())['errors'])


def test_group_extension_change_rechecks_all_metadata(tmp_path):
    repository(tmp_path)
    (tmp_path / 'group.ext.yml').write_text('all_repos: []\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'change repo configuration')
    assert ci.select_files(tmp_path, 'HEAD^') == ci.all_files(tmp_path)


def test_cli_writes_report_with_null_build_profiles(tmp_path):
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text(
        'name: quay-3.18\nbranch: rhaos-3.18-rhel-9\ndefault_rpm_build_profile: default\nbuild_profiles: null\n'
    )
    (tmp_path / 'rpms').mkdir()
    (tmp_path / 'rpms/test.yml').write_text(
        'name: test\ncontent: {}\nowners: [test@example.com]\nenabled_repos: [rhel-8-baseos-rpms]\n'
    )
    report = tmp_path / 'report.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    assert json.loads(report.read_text())['errors']


@pytest.mark.parametrize('host', ['registry.access.redhat.com', 'registry.access.redhat.io'])
@pytest.mark.parametrize('port', ['', ':443'])
@pytest.mark.parametrize('location', ['stream', 'parent', 'builder'])
def test_cli_rejects_unauthenticated_redhat_registry(tmp_path, host, port, location):
    """Check real metadata through the shared CLI, including nested image references."""
    repository(tmp_path)
    pullspec = f'{host}{port}/ubi9/go-toolset:1.27'
    if location == 'stream':
        path, field = 'streams.yml', '$.builder.image'
        (tmp_path / path).write_text(f'builder:\n  image: {pullspec}\n')
    else:
        path = 'images/test.yml'
        field = '$.from.image' if location == 'parent' else '$.from.builder[0].image'
        parent = f'image: {pullspec}' if location == 'parent' else f'builder:\n    - image: {pullspec}'
        (tmp_path / path).write_text(
            f'name: test/image\nowners: [test@example.com]\ndelivery:\n  delivery_repo_names: [test/image]\n'
            f'from:\n  {parent}\n'
        )
    report = tmp_path / 'report.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    errors = json.loads(report.read_text())['errors']
    assert any(path in e and field in e and pullspec in e and 'registry.redhat.io' in e for e in errors), errors


def test_cli_checks_registry_after_group_variable_substitution(tmp_path):
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text('name: test\nvars: {REGISTRY: registry.access.redhat.com}\n')
    (tmp_path / 'streams.yml').write_text('builder:\n  image: "{REGISTRY}/ubi9/ubi:latest"\n')
    report = tmp_path / 'report.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    assert any(
        '$.builder.image' in e and 'registry.access.redhat.com/ubi9/ubi:latest' in e
        for e in json.loads(report.read_text())['errors']
    )


def test_registry_check_handles_recursive_and_shared_yaml_nodes():
    loop = []
    loop.append(loop)
    shared = {'image': 'registry.access.redhat.com/image:latest'}
    errors = checks.validate_registry_pullspecs({'loop': loop, 'first': shared, 'second': shared})
    assert any('$.loop[0]' in e and 'recursive' in e for e in errors)
    assert any('$.first.image' in e for e in errors)
    assert any('$.second.image' in e for e in errors)


def test_cli_reports_recursive_yaml_alias(tmp_path):
    repository(tmp_path)
    (tmp_path / 'streams.yml').write_text('builder:\n  image: quay.io/test/image:latest\n  aliases: &loop [*loop]\n')
    report = tmp_path / 'report.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    assert any('recursive YAML alias' in e for e in json.loads(report.read_text())['errors'])


@pytest.mark.parametrize(
    'pullspec',
    [
        'registry.redhat.io/ubi9/ubi:latest',
        'quay.io/example/image:latest',
        'registry.access.redhat.com.example.org/image:latest',
    ],
)
def test_cli_accepts_other_registry_pullspecs(tmp_path, pullspec):
    repository(tmp_path)
    (tmp_path / 'streams.yml').write_text(f'builder:\n  image: {pullspec}\n')
    assert ci.main(['--repo', str(tmp_path), '--schema-only']) == 0


def git(root, *args):
    """Execute a Git command in the temporary test repository and return its output."""
    return subprocess.run(['git', '-C', str(root), *args], check=True, capture_output=True).stdout


def repository(tmp_path):
    """Create a minimal committed release checkout with hooks and signing disabled."""
    git(tmp_path, 'init')
    git(tmp_path, 'config', 'user.email', 'test@example.com')
    git(tmp_path, 'config', 'user.name', 'Test')
    git(tmp_path, 'config', 'commit.gpgsign', 'false')
    git(tmp_path, 'config', 'core.hooksPath', '/dev/null')
    (tmp_path / 'images').mkdir()
    for name in ('a', 'b'):
        (tmp_path / 'images' / f'{name}.yml').write_text('mode: disabled\n')
    (tmp_path / 'group.yml').write_text('name: test\nvars: {MAJOR: 1, MINOR: 0}\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'base')
    return git(tmp_path, 'rev-parse', 'HEAD').decode().strip()


@pytest.mark.parametrize('schema_only', [False, True])
@pytest.mark.parametrize('payload_image', [None, 'a', 'b'])
def test_duplicate_components_are_checked_against_unchanged_images(
    tmp_path, mocker, capsys, schema_only, payload_image
):
    """A one-image PR must still detect a component collision with its unchanged peer."""
    repository(tmp_path)
    source_check = mocker.patch('validator.checks.validate_sources', return_value=[])
    data = {'name': 'test/image', 'from': {}, 'for_release': False, 'owners': ['owner@redhat.com']}
    for name in ('a', 'b'):
        image = dict(data)
        if name == payload_image:
            image.update(for_payload=True, payload_name=name)
        (tmp_path / 'images' / f'{name}.yml').write_text(json.dumps(image))
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'distinct component names inferred from filenames')
    base = git(tmp_path, 'rev-parse', 'HEAD').decode().strip()
    changed = tmp_path / 'images/b.yml'
    image = json.loads(changed.read_text())
    image['distgit'] = {'component': 'a-container'}
    changed.write_text(json.dumps(image))
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'introduce component collision')
    report = tmp_path / 'report.json'
    args = ['--repo', str(tmp_path), '--base-ref', base, '--report', str(report)]
    if schema_only:
        args.append('--schema-only')

    assert ci.main(args) == (1 if payload_image else 0)

    result = json.loads(report.read_text())
    assert result['files'] == ['images/b.yml']
    message = "Duplicate image component name 'a-container': a, b"
    assert result['errors'] == ([message] if payload_image else [])
    assert (f'WARNING: {message}' in capsys.readouterr().out) is (payload_image is None)
    assert source_check.call_count == (0 if schema_only else 1)


@pytest.mark.parametrize('mode', ['wip', 'disabled'])
def test_inactive_component_duplicates_do_not_fail_ci(tmp_path, mode):
    repository(tmp_path)
    data = {'name': 'test/image', 'from': {}, 'for_release': False, 'owners': ['owner@redhat.com']}
    (tmp_path / 'images/a.yml').write_text(json.dumps(data))
    data.update({'mode': mode, 'distgit': {'component': 'a-container'}})
    (tmp_path / 'images/b.yml').write_text(json.dumps(data))

    assert ci.main(['--repo', str(tmp_path), '--schema-only']) == 0


@pytest.mark.parametrize(
    'configuration,message',
    [
        ('version: auto\nimage_build_ordering: invalid\n', 'image_build_ordering must be nvr or timestamp'),
        ('version: "{MISSING}"\nvars: {MAJOR: 6, MINOR: 5}\n', 'Could not resolve group.yml version variables'),
    ],
)
def test_cli_preserves_file_errors_when_version_comparison_raises(tmp_path, configuration, message):
    repository(tmp_path)
    group = tmp_path / 'group.yml'
    group.write_text('name: logging-6.5\nversion: "6.5.7"\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'existing version')
    base = git(tmp_path, 'rev-parse', 'HEAD').decode().strip()
    group.write_text(f'name: logging-6.5\n{configuration}')
    (tmp_path / 'streams.yml').write_text('builder:\n  image: registry.access.redhat.com/ubi9/ubi:latest\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'proposed metadata')
    report = tmp_path / 'report.json'

    assert ci.main(['--repo', str(tmp_path), '--base-ref', base, '--schema-only', '--report', str(report)]) == 1

    errors = json.loads(report.read_text())['errors']
    assert any('streams.yml' in error and 'registry.redhat.io' in error for error in errors), errors
    assert any(message in error for error in errors), errors


@pytest.mark.parametrize(
    'before,after,decrease',
    [
        ('3.18.2', '3.18.1', True),
        ('3.18.9', '3.18.10', False),
        ('3.18.2', '3.18.2', False),
        ('3.18.2', '3.19.0', False),
        ('3.18.2', '3.17.99', True),
        ('4.22', '4.21', True),
        ('4.22', '4.22.0', False),
        ('3.18.2', '3.18.2-rc.1', True),
        ('3.18.2-rc.1', '3.18.2', False),
        ('3.18.2+build.2', '3.18.2+build.1', False),
        ('3.18.2', 'auto', True),
        ('auto', '3.18.1', False),
        ('auto', 'auto', False),
    ],
)
@pytest.mark.parametrize('committed', [False, True])
def test_cli_rejects_version_decreases(tmp_path, before, after, decrease, committed):
    """Compare semantic versions against committed metadata, including auto's effective version."""
    repository(tmp_path)
    group = tmp_path / 'group.yml'
    group.write_text(f'name: quay-3.18\nversion: "{before}"\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'target version')
    base = git(tmp_path, 'rev-parse', 'HEAD').decode().strip()
    group.write_text(f'name: quay-3.18\nversion: "{after}"\n')
    if committed:
        git(tmp_path, 'add', '.')
        git(tmp_path, 'commit', '--allow-empty', '-m', 'proposed version')
    report = tmp_path / 'report.json'
    result = ci.main(['--repo', str(tmp_path), '--base-ref', base, '--schema-only', '--report', str(report)])
    errors = json.loads(report.read_text())['errors']
    assert result == int(decrease), errors
    assert any('version must not decrease' in error for error in errors) == decrease


@pytest.mark.parametrize('extra_ref', [False, True])
def test_prow_compares_metadata_pr_target_not_release_pr(tmp_path, monkeypatch, extra_ref):
    """Use the metadata PR's base SHA regardless of where Prow puts its refs."""
    repository(tmp_path)
    group = tmp_path / 'group.yml'
    group.write_text('name: quay-3.18\nversion: "3.18.2"\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'target')
    base = git(tmp_path, 'rev-parse', 'HEAD').decode().strip()
    group.write_text('name: quay-3.18\nversion: "3.18.1"\n')
    refs = {'org': 'openshift-eng', 'repo': 'ocp-build-data', 'base_sha': base, 'pulls': [{'number': 1}]}
    job = {'refs': refs}
    if extra_ref:
        job = {'refs': {'org': 'openshift', 'repo': 'release', 'base_sha': 'bad'}, 'extra_refs': [refs]}
    monkeypatch.setenv('JOB_SPEC', json.dumps(job))
    report = tmp_path / 'report.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    assert 'version must not decrease' in json.loads(report.read_text())['errors'][0]


def test_rehearsal_without_metadata_pr_does_not_use_release_base(tmp_path, monkeypatch):
    """A release PR rehearsal has no metadata version change to compare."""
    repository(tmp_path)
    monkeypatch.setenv(
        'JOB_SPEC',
        json.dumps({'refs': {'org': 'openshift', 'repo': 'release', 'base_sha': 'bad', 'pulls': [{}]}}),
    )
    assert ci.main(['--repo', str(tmp_path), '--schema-only']) == 0


@pytest.mark.parametrize('after', ['', 'version: nonsense\n', 'version: auto\n'])
def test_cannot_bypass_guard_with_missing_or_unresolvable_version(tmp_path, after):
    """Removing or making an existing version incomparable must fail closed."""
    repository(tmp_path)
    group = tmp_path / 'group.yml'
    group.write_text('name: test\nversion: "3.18.2"\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'target')
    group.write_text('name: test\n' + after)
    assert ci.main(['--repo', str(tmp_path), '--base-ref', 'HEAD', '--schema-only']) == 1


@pytest.mark.parametrize(
    'before,after,rollback',
    [
        ('auto', '4.22.1', False),
        ('auto', '4.21.9', True),
        ('{MAJOR}.{MINOR}.0', '{MAJOR}.{MINOR}.0', True),
    ],
)
def test_version_comparison_expands_each_revision_variables(tmp_path, before, after, rollback):
    """Compare values after expanding the variables belonging to each revision."""
    repository(tmp_path)
    group = tmp_path / 'group.yml'
    group.write_text(f'name: "quay-{{MAJOR}}.{{MINOR}}"\nvars: {{MAJOR: 4, MINOR: 22}}\nversion: "{before}"\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'target')
    minor = 21 if before == after else 22
    group.write_text(f'name: "quay-{{MAJOR}}.{{MINOR}}"\nvars: {{MAJOR: 4, MINOR: {minor}}}\nversion: "{after}"\n')
    report = tmp_path / 'report.json'
    result = ci.main(['--repo', str(tmp_path), '--base-ref', 'HEAD', '--schema-only', '--report', str(report)])
    errors = json.loads(report.read_text())['errors']
    assert result == int(rollback), errors
    assert any('version must not decrease' in error for error in errors) == rollback


def test_null_group_name_reports_auto_version_error(tmp_path):
    """Malformed names produce a report instead of terminating the validator."""
    repository(tmp_path)
    group = tmp_path / 'group.yml'
    group.write_text('name: quay-3.18\nversion: "3.18.2"\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'target')
    group.write_text('name: null\nversion: auto\n')
    report = tmp_path / 'report.json'
    assert ci.main(['--repo', str(tmp_path), '--base-ref', 'HEAD', '--schema-only', '--report', str(report)]) == 1
    assert any('group name' in error for error in json.loads(report.read_text())['errors'])


@pytest.mark.parametrize('base_sha', [None, 'missing', 'a' * 40])
def test_metadata_pr_without_usable_target_history_fails(tmp_path, monkeypatch, base_sha):
    """Missing or unavailable target SHAs cannot silently disable rollback checks."""
    repository(tmp_path)
    monkeypatch.setenv(
        'JOB_SPEC',
        json.dumps({'refs': {'org': 'openshift-eng', 'repo': 'ocp-build-data', 'base_sha': base_sha, 'pulls': [{}]}}),
    )
    report = tmp_path / 'report.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    assert json.loads(report.read_text())['errors']


@pytest.mark.parametrize('empty_branch', [False, True])
def test_initial_group_version_has_no_rollback_baseline(tmp_path, empty_branch):
    """A first version or first group file is allowed on an existing branch."""
    repository(tmp_path)
    if empty_branch:
        (tmp_path / 'group.yml').unlink()
        git(tmp_path, 'add', '.')
        git(tmp_path, 'commit', '-m', 'empty branch')
    (tmp_path / 'group.yml').write_text('name: quay-3.18\nversion: "3.18.1"\n')
    assert ci.main(['--repo', str(tmp_path), '--base-ref', 'HEAD', '--schema-only']) == 0


def test_regular_change_selects_changed_metadata_only(tmp_path):
    """Regular change selects changed metadata only."""
    base = repository(tmp_path)
    (tmp_path / 'images/a.yml').write_text('mode: disabled\nname: updated\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'change')
    assert ci.select_files(tmp_path, base) == [Path('images/a.yml')]


@pytest.mark.parametrize('outside_change', [False, True])
def test_select_files_limits_changes_to_nested_build_data_root(tmp_path, outside_change):
    repository(tmp_path)
    nested = tmp_path / 'build-data'
    nested.mkdir()
    git(tmp_path, 'mv', 'group.yml', 'images', 'build-data/')
    git(tmp_path, 'commit', '-m', 'move build data')
    base = git(tmp_path, 'rev-parse', 'HEAD').decode().strip()
    (nested / 'images/a.yml').write_text('mode: disabled\nname: updated\n')
    if outside_change:
        (tmp_path / 'group.yml').write_text('name: unrelated\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'change nested and outside metadata')
    assert ci.select_files(nested, base) == [Path('images/a.yml')]


def test_shared_change_and_image_deletion_revalidate_remaining_files(tmp_path):
    """Shared change and image deletion revalidate remaining files."""
    base = repository(tmp_path)
    (tmp_path / 'images/a.yml').unlink()
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'delete')
    assert ci.select_files(tmp_path, base) == [Path('group.yml'), Path('images/b.yml')]


def test_ci_reports_malformed_yaml_as_failure_and_writes_artifact(tmp_path):
    """Ci reports malformed yaml as failure and writes artifact."""
    repository(tmp_path)
    (tmp_path / 'images/a.yml').write_text('[]\n')
    report = tmp_path / 'report.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    data = json.loads(report.read_text())
    assert any('images/a.yml' in error and 'mapping' in error for error in data['errors'])


def test_ci_rejects_metadata_symlink_escaping_checkout(tmp_path):
    """Ci rejects metadata symlink escaping checkout."""
    repository(tmp_path)
    (tmp_path / 'images/a.yml').unlink()
    (tmp_path / 'images/a.yml').symlink_to('/etc/passwd')
    assert ci.main(['--repo', str(tmp_path), '--schema-only']) == 1


def test_no_metadata_changes_is_success(tmp_path):
    """No metadata changes is success."""
    base = repository(tmp_path)
    assert ci.main(['--repo', str(tmp_path), '--base-ref', base, '--schema-only']) == 0


@pytest.mark.parametrize('offline', [True, False])
def test_ci_checks_fbc_targets_only_in_online_mode(tmp_path, mocker, offline):
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text('name: test\nvars: {MAJOR: 1, MINOR: 0}\nOCP_TARGET_VERSIONS: ["4.22"]\n')
    catalog_check = mocker.patch('validator.checks.validate_fbc_catalogs', return_value=['FBC catalog missing'])
    args = ['--repo', str(tmp_path), '--report', str(tmp_path / 'report.json')]
    if offline:
        args.append('--schema-only')
    assert ci.main(args) == (0 if offline else 1)
    if offline:
        catalog_check.assert_not_called()
    else:
        catalog_check.assert_called_once()
        assert 'FBC catalog missing' in json.loads((tmp_path / 'report.json').read_text())['errors']


def test_missing_base_revision_fails_instead_of_skipping(tmp_path):
    """Missing base revision fails instead of skipping."""
    repository(tmp_path)
    assert ci.main(['--repo', str(tmp_path), '--base-ref', 'missing', '--schema-only']) == 1


def test_invalid_wip_does_not_hide_invalid_regular_metadata(tmp_path):
    """Invalid wip does not hide invalid regular metadata."""
    repository(tmp_path)
    (tmp_path / 'images/a.yml').write_text('mode: wip\nname: test/image\n')
    (tmp_path / 'images/b.yml').write_text('[]\n')
    report = tmp_path / 'result.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    errors = json.loads(report.read_text())['errors']
    assert any('images/b.yml' in error for error in errors)
    assert not any('images/a.yml' in error for error in errors)


def test_bad_reference_structure_still_produces_json_report(tmp_path):
    """Bad reference structure still produces json report."""
    repository(tmp_path)
    (tmp_path / 'images/a.yml').write_text('name: test/image\nfrom: [bad]\n')
    report = tmp_path / 'result.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    assert json.loads(report.read_text())['errors']


def test_empty_or_main_checkout_is_not_reported_as_valid(tmp_path):
    """Empty or main checkout is not reported as valid."""
    report = tmp_path / 'result.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    assert any('group.yml' in error for error in json.loads(report.read_text())['errors'])


def test_layered_product_shipment_merge_request_is_valid(tmp_path):
    """Layered product shipment merge request is valid."""
    repository(tmp_path)
    (tmp_path / 'releases.yml').write_text(
        'releases:\n  1.0.0:\n    assembly:\n      type: standard\n      group:\n        shipment:\n          mr: https://gitlab.cee.redhat.com/art/data/-/merge_requests/1\n'
    )
    assert ci.main(['--repo', str(tmp_path), '--schema-only']) == 0


def test_malformed_stream_alias_still_writes_report(tmp_path):
    """Malformed stream alias still writes report."""
    repository(tmp_path)
    (tmp_path / 'streams.yml').write_text('builder:\n  image: example/image:tag\n  aliases: [7]\n')
    report = tmp_path / 'result.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    assert any('alias' in error for error in json.loads(report.read_text())['errors'])


@pytest.mark.parametrize('base', ['--output={output}', '-R', 'HEAD..HEAD'])
def test_base_revision_cannot_inject_git_options_or_ranges(tmp_path, base):
    """Only a single commit can select metadata; options cannot create files or skip checks."""
    repository(tmp_path)
    output = tmp_path / 'injected-output'
    report = tmp_path / 'result.json'
    assert (
        ci.main(
            [
                '--repo',
                str(tmp_path),
                f'--base-ref={base.format(output=output)}',
                '--schema-only',
                '--report',
                str(report),
            ]
        )
        == 1
    )
    assert not output.exists()
    assert json.loads(report.read_text())['errors']


@pytest.mark.parametrize(
    'release,upgrades',
    [
        ('1.0.0', '0.9.0,1.0.0'),
        ('ec.1', '1.0.0-ec.0,1.0.0-ec.1'),
        ('rc.1', '1.0.0-rc.1'),
    ],
)
@pytest.mark.parametrize('key', ['upgrades', 'upgrades!', 'upgrades?'])
def test_root_releases_semantics_use_the_selected_checkout(tmp_path, release, upgrades, key):
    """Release upgrade self-references fail even when invoked outside the metadata checkout."""
    repository(tmp_path)
    (tmp_path / 'releases.yml').write_text(
        f'releases:\n  {release}:\n    assembly:\n      type: standard\n      group:\n        {key}: {upgrades}\n'
    )
    report = tmp_path / 'result.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    errors = json.loads(report.read_text())['errors']
    assert any('releases.yml' in error and 'references to themselves' in error for error in errors)


def test_root_prerelease_upgrade_can_reference_another_release(tmp_path):
    """Valid prerelease upgrades use group variables from --repo rather than the process cwd."""
    repository(tmp_path)
    (tmp_path / 'releases.yml').write_text(
        'releases:\n  ec.1:\n    assembly:\n      type: standard\n      group:\n        upgrades: 1.0.0-ec.0\n'
    )
    assert ci.main(['--repo', str(tmp_path), '--schema-only']) == 0


def test_assembly_pin_without_reason_remains_a_metadata_error(tmp_path):
    """LP compatibility does not bypass the existing reason requirement for assembly pins."""
    repository(tmp_path)
    (tmp_path / 'releases.yml').write_text(
        'releases:\n  3.18.3:\n    assembly:\n      type: standard\n      members:\n        images:\n        - distgit_key: quay-quay\n          metadata:\n            is:\n              nvr: quay-quay-container-3.18.3-1\n'
    )
    report = tmp_path / 'result.json'
    assert ci.main(['--repo', str(tmp_path), '--schema-only', '--report', str(report)]) == 1
    assert any("'why' is a required property" in error for error in json.loads(report.read_text())['errors'])


@pytest.mark.parametrize('contents', ['', '# No named assemblies yet\n'])
def test_empty_optional_releases_file_means_no_assemblies(tmp_path, contents):
    """LP branches without named assemblies may keep an empty releases.yml placeholder."""
    repository(tmp_path)
    (tmp_path / 'releases.yml').write_text(contents)
    assert ci.main(['--repo', str(tmp_path), '--schema-only']) == 0


def test_empty_group_file_is_still_invalid(tmp_path):
    """Allowing an optional assembly placeholder must not allow empty group metadata."""
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text('')
    assert ci.main(['--repo', str(tmp_path), '--schema-only']) == 1


@pytest.mark.parametrize(
    'group',
    [
        {'upgrades': '1.0.0', 'upgrades!': '0.9.0'},
        {'upgrades': '0.9.0', 'upgrades?': '1.0.0'},
    ],
)
def test_upgrade_semantics_honor_replacement_and_default_precedence(group):
    """Replacement overrides ordinary upgrades; defaults apply only when ordinary upgrades are absent."""
    from validator import releases

    data = {'releases': {'1.0.0': {'assembly': {'group': group}}}}
    assert releases.validate(data) is None


@pytest.mark.parametrize(
    'parent,variables,expected_error',
    [
        ({'member': 'base-rhel{RHEL}'}, {'RHEL': 9}, None),
        ({'builder': [{'member': 'base-rhel{RHEL}'}]}, {'RHEL': 9}, None),
        ({'member': 'base-rhel{RHEL}'}, {'RHEL': 10}, 'base-rhel10'),
        ({'member': 'base-rhel{MISSING}'}, {'RHEL': 9}, 'undefined group variable MISSING'),
        ({'member': 'operator'}, {}, 'Parent member cycle: operator -> operator'),
    ],
)
def test_full_cli_resolves_templated_members_before_schema_lookup(tmp_path, parent, variables, expected_error):
    """Exercise schema and semantic validation together through the actual CLI process."""
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text(json.dumps({'name': 'test', 'vars': {'MAJOR': 1, 'MINOR': 0, **variables}}))
    base = {'name': 'test/base', 'from': {}, 'for_release': False, 'owners': ['owner@redhat.com']}
    (tmp_path / 'images/base-rhel9.yml').write_text(json.dumps(base))
    operator = {'name': 'test/operator', 'from': parent, 'for_release': False, 'owners': ['owner@redhat.com']}
    (tmp_path / 'images/operator.yml').write_text(json.dumps(operator))
    report = tmp_path / 'result.json'
    result = subprocess.run(
        [sys.executable, '-I', '-m', 'validator.ci', '--repo', str(tmp_path), '--schema-only', '--report', str(report)],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    errors = json.loads(report.read_text())['errors']
    if expected_error is None:
        assert result.returncode == 0, result.stdout + result.stderr
        assert errors == []
    else:
        assert result.returncode == 1, result.stdout + result.stderr
        assert any(expected_error in error for error in errors)


def test_ci_reports_private_source_and_component_mapping_failures(tmp_path, mocker):
    """The CI entry point passes credentials and reports both kinds of regression."""
    repository(tmp_path)
    image = {
        'name': 'product/operator',
        'from': {},
        'owners': ['owner@redhat.com'],
        'delivery': {'delivery_repo_names': ['product/operator'], 'bundle_delivery_repo_name': 'product/bundle'},
        'content': {
            'source': {
                'git': {
                    'url': 'git@github.com:openshift-priv/operator.git',
                    'web': 'https://github.com/team/operator',
                    'branch': {'target': 'main'},
                }
            }
        },
    }
    (tmp_path / 'images/operator.yml').write_text(json.dumps(image))
    rpa_root = tmp_path / 'rpas'
    rpa_root.mkdir()
    for environment in ('stage', 'prod'):
        rpa = {
            'kind': 'ReleasePlanAdmission',
            'spec': {
                'applications': ['product-1-0'],
                'data': {
                    'intention': environment,
                    'mapping': {
                        'components': [
                            {
                                'name': 'product-1-0-operator',
                                'repositories': [{'url': 'registry.redhat.io/product/bundle'}],
                            },
                            {
                                'name': 'product-1-0-operator-bundle',
                                'repositories': [{'url': 'registry.redhat.io/product/operator'}],
                            },
                        ]
                    },
                },
            },
        }
        (rpa_root / f'{environment}.yaml').write_text(json.dumps(rpa))
    client_class = mocker.patch('validator.checks.GitHubClient')
    client = client_class.return_value
    client.exists.side_effect = lambda repo, path, ref, **kwargs: repo != 'openshift-priv/operator'
    token_file = tmp_path / 'token'
    token_file.write_text('test-read-only-token\n')
    report = tmp_path / 'report.json'
    assert (
        ci.main(
            [
                '--repo',
                str(tmp_path),
                '--rpa-root',
                str(rpa_root),
                '--application',
                'product-1-0',
                '--github-token-file',
                str(token_file),
                '--report',
                str(report),
            ]
        )
        == 1
    )
    client_class.assert_called_once_with(token='test-read-only-token')
    client.exists.assert_any_call('team/operator', 'Dockerfile', 'main', kind='file')
    errors = json.loads(report.read_text())['errors']
    assert any('openshift-priv/operator: no configured branch' in error for error in errors)
    for environment in ('stage', 'prod'):
        assert any(
            f'{environment} RPA component product-1-0-operator missing delivery repository product/operator' in e
            for e in errors
        )
        assert any(
            f'{environment} RPA component product-1-0-operator-bundle missing delivery repository product/bundle' in e
            for e in errors
        )
    assert all('test-read-only-token' not in error for error in errors)


@pytest.mark.parametrize(
    'change, expected',
    [
        ('image', {'first'}),
        ('group', {'first', 'second'}),
        ('none', set()),
        ('rehearsal', {'first', 'second'}),
    ],
)
def test_prow_limits_source_checks_but_keeps_full_local_validation(tmp_path, monkeypatch, mocker, change, expected):
    repository(tmp_path)
    for name in ('first', 'second'):
        (tmp_path / 'images' / f'{name}.yml').write_text(
            f'name: {name}\nowners: [test@example.com]\ndelivery:\n  delivery_repo_names: [{name}]\n'
        )
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'metadata baseline')
    base = git(tmp_path, 'rev-parse', 'HEAD').decode().strip()
    if change == 'image':
        with (tmp_path / 'images/first.yml').open('a') as output:
            output.write('for_payload: false\n')
    elif change == 'group':
        with (tmp_path / 'group.yml').open('a') as output:
            output.write('description: updated\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '--allow-empty', '-m', 'proposed change')
    refs = {'org': 'openshift-eng', 'repo': 'ocp-build-data', 'base_sha': base, 'pulls': [{'number': 1}]}
    job = {'refs': refs} if change != 'rehearsal' else {'refs': {'org': 'openshift', 'repo': 'release'}}
    monkeypatch.setenv('JOB_SPEC', json.dumps(job))
    schema = mocker.patch('validator.ci.schema.validate', return_value=None)
    mocker.patch('validator.checks.validate_fbc_catalogs', return_value=[])
    sources = mocker.patch('validator.checks.validate_sources', return_value=[])
    assert ci.main(['--repo', str(tmp_path)]) == 0
    assert {call.args[0]['name'] for call in sources.call_args_list} == expected
    assert {'images/first.yml', 'images/second.yml'} <= {call.args[0] for call in schema.call_args_list}


@pytest.mark.parametrize(
    'before,ordering,rejected', [('3.18.6', 'nvr', True), ('3.18.6', 'timestamp', False), ('3.19.6', 'timestamp', True)]
)
@pytest.mark.parametrize('ordering_key', ['image_build_ordering', 'image_build_ordering!'])
def test_timestamp_ordering_allows_only_same_stream_patch_reset(tmp_path, before, ordering, rejected, ordering_key):
    repository(tmp_path)
    group = tmp_path / 'group.yml'
    group.write_text(f'name: quay-3.18\nversion: {before}\n')
    git(tmp_path, 'add', '.')
    git(tmp_path, 'commit', '-m', 'previous version')
    group.write_text(f'name: quay-3.18\nversion: auto\n{ordering_key}: {ordering}\n')
    assert ci.main(['--repo', str(tmp_path), '--base-ref', 'HEAD', '--schema-only']) == int(rejected)


@pytest.mark.parametrize('group_name', ['openshift-4.22', 'okd-4.22'])
@pytest.mark.parametrize('use_base', [False, True])
def test_timestamp_ordering_rejected_for_ocp_without_previous_version(tmp_path, group_name, use_base):
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text(f'name: {group_name}\nversion: auto\nimage_build_ordering: timestamp\n')
    report = tmp_path / 'report.json'
    args = ['--repo', str(tmp_path), '--schema-only', '--report', str(report)]
    if use_base:
        args += ['--base-ref', 'HEAD']
    assert ci.main(args) == 1
    assert any('only supported for layered products' in error for error in json.loads(report.read_text())['errors'])


def test_validator_skips_globally_disabled_rhel_repo(tmp_path):
    repository(tmp_path)
    (tmp_path / 'group.yml').write_text(
        'name: quay-3.18\nbranch: rhaos-3.18-rhel-9\nrepos:\n  rhel-8-baseos-rpms:\n    conf:\n      enabled: 0\n'
    )
    (tmp_path / 'images/test.yml').write_text(
        'name: test/image\nowners: [test@example.com]\nfor_release: false\n'
        'from:\n  image: quay.io/example/base:latest\nenabled_repos: [rhel-8-baseos-rpms]\n'
    )
    errors = ci.validate(tmp_path, [Path('images/test.yml')], True, None, None, None)
    assert not any('enabled_repos:' in error for error in errors), errors
