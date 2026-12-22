"""Warning-only source label audit and shared Containerfile fetch contracts."""

import base64
from unittest.mock import Mock

import pytest
from validator import checks


def file_response(text):
    response = Mock(status_code=200)
    response.json.return_value = {
        'type': 'file',
        'encoding': 'base64',
        'content': base64.b64encode(text.encode()).decode(),
    }
    return response


def test_contents_read_reuses_source_existence_request():
    """Source validation and label rules must share one authenticated file GET."""
    session = Mock()
    session.get.return_value = file_response('FROM scratch\nLABEL name="product/operator"\n')
    client = checks.GitHubClient(session, token='read-only')
    assert client.exists('team/operator', 'build/./Containerfile', 'release/1.0', kind='file')
    assert client.read_file('team/operator', 'build/Containerfile', 'release/1.0').endswith('name="product/operator"\n')
    assert client.read_file('team/operator', 'build/Containerfile', 'release/1.0').startswith('FROM scratch')
    assert session.get.call_count == 1


def test_missing_contents_are_cached_without_extra_gets():
    session = Mock()
    session.get.return_value.status_code = 404
    client = checks.GitHubClient(session, token='read-only')
    assert client.read_file('team/operator', 'Containerfile', 'main') is None
    assert client.read_file('team/operator', 'Containerfile', 'main') is None
    assert not client.exists('team/operator', 'Containerfile', 'main', kind='file')
    assert session.get.call_count == 1


def test_public_contents_are_fetched_once_from_fixed_raw_endpoint():
    session = Mock()
    session.get.return_value.status_code = 200
    session.get.return_value.text = 'FROM scratch\n'
    client = checks.GitHubClient(session)
    assert client.read_file('team/operator', 'Containerfile', 'release/1.0') == 'FROM scratch\n'
    assert client.read_file('team/operator', 'Containerfile', 'release/1.0') == 'FROM scratch\n'
    assert client.exists('team/operator', 'Containerfile', 'release/1.0', kind='file')
    session.get.assert_called_once_with(
        'https://raw.githubusercontent.com/team/operator/release%2F1.0/Containerfile',
        timeout=(10, 30),
        allow_redirects=False,
    )
    session.head.assert_not_called()


@pytest.mark.parametrize('path', ['../Containerfile', '/Containerfile', 'build/../../Containerfile'])
def test_contents_path_cannot_escape_repository(path):
    session = Mock()
    client = checks.GitHubClient(session, token='read-only')
    with pytest.raises(ValueError, match='inside|repository'):
        client.read_file('team/operator', path, 'main')
    session.get.assert_not_called()


@pytest.mark.parametrize(
    'payload',
    [
        {'type': 'file', 'encoding': 'base64', 'content': '!invalid!'},
        {'type': 'file', 'encoding': 'none', 'content': ''},
        {'type': 'file'},
    ],
)
def test_unavailable_content_is_not_retried_or_treated_as_empty(payload):
    session = Mock()
    session.get.return_value.status_code = 200
    session.get.return_value.json.return_value = payload
    client = checks.GitHubClient(session, token='read-only')
    assert client.exists('team/operator', 'Containerfile', 'main', kind='file')
    with pytest.raises(checks.RemoteError):
        client.read_file('team/operator', 'Containerfile', 'main')
    assert session.get.call_count == 1


def test_source_resolution_is_shared_with_label_audit():
    data = {
        'content': {
            'source': {
                'git': {
                    'url': 'git@github.com:team/operator.git',
                    'web': 'https://github.com/public/operator',
                    'branch': {'target': 'release-{MINOR}', 'fallback': 'main'},
                }
            }
        }
    }
    group = {
        'vars': {'MINOR': 6},
        'public_upstreams': [
            {
                'private': 'https://github.com/team',
                'public': 'https://github.com/public',
                'public_branch': 'stable-{MINOR}',
            }
        ],
    }
    client = Mock()
    client.exists.side_effect = lambda repo, path, ref, **kwargs: ref != 'release-6'
    resolved = []
    assert checks.validate_sources(data, group, client, resolved_sources=resolved) == []
    assert resolved == [('team/operator', 'main'), ('public/operator', 'stable-6')]


@pytest.mark.parametrize('repos', [['product/operator'], ['product/operator', 7]])
def test_ci_reports_label_mismatch_as_warning_not_failure(tmp_path, mocker, capsys, monkeypatch, repos):
    import json

    from validator import ci

    (tmp_path / 'group.yml').write_text('name: coo-1.6\nvars: {MAJOR: 1, MINOR: 6}\n')
    (tmp_path / 'images').mkdir()
    data = {
        'name': 'product/operator',
        'owners': ['owner@redhat.com'],
        'from': {},
        'distgit': {'component': 'operator-container'},
        'delivery': {'delivery_repo_names': repos},
        'content': {
            'source': {
                'git': {'url': 'git@github.com:team/operator.git', 'branch': {'target': 'release-{MAJOR}.{MINOR}'}}
            }
        },
    }
    (tmp_path / 'images/operator.yml').write_text(json.dumps(data))
    session = Mock()
    session.get.return_value = file_response('FROM scratch\nLABEL com.redhat.component="wrong" name="product/wrong"\n')
    client = checks.GitHubClient(session, token='read-only')
    mocker.patch('validator.checks.GitHubClient', return_value=client)
    report = tmp_path / 'report.json'
    assert ci.main(['--repo', str(tmp_path), '--application', 'coo-1-6', '--report', str(report)]) == 0
    result = json.loads(report.read_text())
    assert result['errors'] == []
    if len(repos) > 1:
        assert any('delivery_repo_names' in w and 'string' in w for w in result['warnings'])
        return
    assert any('com.redhat.component' in w and 'operator-container' in w for w in result['warnings'])
    assert any('delivery_repo_names' in w for w in result['warnings'])
    assert all('team/operator' in w and 'release-1.6' in w for w in result['warnings'])
    # One branch lookup and one shared Dockerfile body, regardless of the label-rule count.
    assert session.get.call_count == 2
    assert 'DEBUG:' not in capsys.readouterr().out
    assert ci.main(['--repo', str(tmp_path), '--application', 'coo-1-6', '--debug']) == 0
    output = capsys.readouterr().out
    assert 'DEBUG: images/operator.yml: team/operator@release-1.6:Dockerfile:' in output
    assert 'com.redhat.component: mismatch' in output and 'expected=' in output
    assert 'name: mismatch' in output and 'product/operator' in output
    monkeypatch.setenv('ART_VALIDATION_DEBUG', 'true')
    assert ci.main(['--repo', str(tmp_path), '--application', 'coo-1-6']) == 0
    assert 'DEBUG: images/operator.yml:' in capsys.readouterr().out


@pytest.mark.parametrize('filename', ['Containerfile', 'Dockerfile', 'konflux.Dockerfile', 'Containerfile.art'])
def test_audit_discovers_supported_containerfiles(filename):
    client = Mock()
    client.read_file.side_effect = lambda repo, path, ref: (
        'FROM scratch\nLABEL com.redhat.component="operator-container" name="product/operator"\n'
        if path == 'build/' + filename
        else None
    )
    data = {
        'distgit': {'component': 'operator-container'},
        'delivery': {'delivery_repo_names': ['product/operator']},
        'content': {'source': {'path': 'build'}},
    }
    assert checks.audit_source_labels(data, 'operator', client, [('team/operator', 'release')]) == []
    assert client.read_file.call_args.args == ('team/operator', 'build/' + filename, 'release')


def test_missing_containerfile_is_a_warning():
    client = Mock()
    client.read_file.return_value = None
    warnings = checks.audit_source_labels({}, 'operator', client, [('team/operator', 'release')])
    assert len(warnings) == 1
    assert 'no supported Containerfile' in warnings[0]


def test_unavailable_component_does_not_fail_warning_only_audit():
    client = Mock()
    data = {'distgit': {'namespace': 'rpms'}}
    assert checks.audit_source_labels(data, 'operator', client, []) == []
    warnings = checks.audit_source_labels(data, 'operator', client, [('team/operator', 'main')])
    assert len(warnings) == 1 and 'operator' in warnings[0] and 'component' in warnings[0]


def test_label_fetch_failure_is_a_warning():
    client = Mock()
    client.read_file.side_effect = checks.RemoteError('unavailable')
    warnings = checks.audit_source_labels({}, 'operator', client, [('team/operator', 'release')])
    assert len(warnings) == 1
    assert 'label audit unavailable' in warnings[0]


@pytest.mark.parametrize(
    ('application', 'schema_only', 'changed_sources'),
    [
        ('openshift-4-22', False, None),
        ('coo-1-6', True, None),
        ('coo-1-6', False, set()),
    ],
)
def test_source_audit_honors_existing_ci_gate(tmp_path, mocker, application, schema_only, changed_sources):
    import json
    from pathlib import Path

    from validator import ci

    (tmp_path / 'group.yml').write_text('name: coo-1.6\n')
    (tmp_path / 'images').mkdir()
    data = {'name': 'product/operator', 'owners': ['owner@redhat.com'], 'from': {}}
    (tmp_path / 'images/operator.yml').write_text(json.dumps(data))
    mocker.patch('validator.checks.validate_sources', return_value=[])
    audit = mocker.patch('validator.checks.audit_source_labels', return_value=[])
    ci.validate(
        tmp_path, [Path('images/operator.yml')], schema_only, None, None, application, source_files=changed_sources
    )
    audit.assert_not_called()


@pytest.mark.parametrize(
    ('distgit', 'expected'),
    [
        ({}, 'operator-container'),
        ({'name': 'custom'}, 'custom-container'),
        ({'namespace': 'apbs'}, 'operator-apb'),
        ({'component': 'explicit-nvr-component'}, 'explicit-nvr-component'),
    ],
)
def test_audit_uses_production_component_identity(distgit, expected):
    client = Mock()
    client.read_file.return_value = f'FROM scratch\nLABEL com.redhat.component="{expected}"\n'
    data = {
        'distgit': distgit,
        'for_release': False,
        'konflux': {'component': {'name_override': 'different-konflux-resource'}},
    }
    assert checks.audit_source_labels(data, 'operator.variant', client, [('team/operator', 'main')]) == []
