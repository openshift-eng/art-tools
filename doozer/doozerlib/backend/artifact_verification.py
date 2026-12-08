"""Contract between ART and a tenant-owned blocking verification Pipeline."""

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import PurePosixPath

RESERVED_PARAMS = {'SNAPSHOT', 'POLICY_CONFIGURATION', 'ART_CONFIG_REVISION', 'EFFECTIVE_TIME', 'SINGLE_COMPONENT'}


@dataclass
class ArtifactVerificationResult:
    pipeline_url: str
    failed: bool


def verification_config(group_config):
    """Preserve the distinction between absent and invalid opt-in configuration."""
    if not isinstance(group_config, Mapping):
        return None
    konflux = group_config.get('konflux', {})
    if not isinstance(konflux, Mapping) or 'verification_pipeline' not in konflux:
        return None
    return validate_config(konflux['verification_pipeline'])


def validate_config(config):
    if not isinstance(config, Mapping) or set(config) - {'url', 'revision', 'path', 'params'}:
        raise ValueError('Invalid konflux.verification_pipeline configuration')
    url, revision, path = (config.get(key) for key in ('url', 'revision', 'path'))
    if not isinstance(url, str) or not re.fullmatch(r'https://[^\s]+', url):
        raise ValueError('verification_pipeline.url must be an HTTPS Git repository URL')
    if not isinstance(revision, str) or not re.fullmatch(r'[0-9a-f]{40}', revision):
        raise ValueError('verification_pipeline.revision must be a full Git commit SHA')
    if not isinstance(path, str) or not path or PurePosixPath(path).is_absolute() or '..' in path.split('/'):
        raise ValueError('verification_pipeline.path must be a relative repository path')
    params = config.get('params', {})
    if not isinstance(params, Mapping) or any(
        not isinstance(k, str) or not k or k in RESERVED_PARAMS or not isinstance(v, str) for k, v in params.items()
    ):
        raise ValueError('verification_pipeline.params must contain strings and cannot override ART inputs')
    for name, value in params.items():
        if name.endswith('_REVISION') and not re.fullmatch(r'[0-9a-f]{40}', value):
            raise ValueError(f'{name} must be a full Git commit SHA')
        if name.endswith('_IMAGE') and not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', value):
            raise ValueError(f'{name} must be an immutable image digest')
    return {'url': url, 'revision': revision, 'path': path, 'params': dict(params)}


def verification_identity(config, policy):
    """Aggregate composition provenance, without per-test database columns."""
    value = json.dumps({'pipeline': validate_config(config), 'policy': policy}, sort_keys=True, separators=(',', ':'))
    return hashlib.sha256(value.encode()).hexdigest()


def require_verified_reuse(record, config, policy):
    if (
        getattr(record, 'verification_pipeline_id', '') != verification_identity(config, policy)
        or not record.ec_pipeline_url
    ):
        raise ValueError(
            f'FBC {record.nvr} lacks matching tenant verification evidence; '
            'do not reuse historical Conforma-only success. Use a new build or complete verification migration first.'
        )


def validate_aggregate(pipelinerun):
    status = pipelinerun.get('status', {})
    conditions = [c for c in status.get('conditions', []) if c.get('type') == 'Succeeded']
    if len(conditions) != 1 or conditions[0].get('status') != 'True':
        raise ValueError('Verification PipelineRun did not succeed')
    results = status.get('results', [])
    values = {}
    for name in ('verification-status', 'TEST_OUTPUT'):
        matches = [r.get('value') for r in results if r.get('name') == name]
        if len(matches) != 1:
            raise ValueError(f'Verification must publish exactly one {name} result')
        values[name] = matches[0]
    if values['verification-status'] != 'SUCCESS':
        raise ValueError('Required verification checks did not pass')
    output = json.loads(values['TEST_OUTPUT'])
    if (
        not isinstance(output, dict)
        or output.get('result') != 'SUCCESS'
        or type(output.get('failures')) is not int
        or output['failures'] != 0
    ):
        raise ValueError('Verification TEST_OUTPUT does not report SUCCESS with zero failures')


def verification_manifest(
    *,
    config,
    namespace,
    application_name,
    component_name,
    image_pullspec,
    source_url,
    commit_sha,
    ec_policy,
    watch_labels,
    job_url,
):
    config = validate_config(config)
    if not re.fullmatch(r'[^\s@]+@sha256:[0-9a-f]{64}', image_pullspec):
        raise ValueError('Artifact verification requires an immutable image@sha256 digest')
    if not ec_policy:
        raise ValueError('Artifact verification requires a Conforma policy')
    snapshot = {
        'application': application_name,
        'components': [
            {
                'name': component_name,
                'containerImage': image_pullspec,
                'source': {'git': {'url': source_url, 'revision': commit_sha}},
            }
        ],
    }
    params = {
        **config['params'],
        'SNAPSHOT': json.dumps(snapshot),
        'POLICY_CONFIGURATION': ec_policy,
        'ART_CONFIG_REVISION': config['revision'],
        'EFFECTIVE_TIME': 'now',
        'SINGLE_COMPONENT': 'true',
    }
    return {
        'apiVersion': 'tekton.dev/v1',
        'kind': 'PipelineRun',
        'metadata': {
            'generateName': 'verify-artifact-',
            'namespace': namespace,
            'labels': {
                'appstudio.openshift.io/application': application_name,
                'appstudio.openshift.io/component': component_name,
                'art.redhat.com/purpose': 'artifact-verification',
                **watch_labels,
            },
            'annotations': {'art-overall-timeout-minutes': '550', 'art-jenkins-job-url': job_url},
        },
        'spec': {
            'pipelineRef': {
                'resolver': 'git',
                'params': [
                    {'name': 'url', 'value': config['url']},
                    {'name': 'revision', 'value': config['revision']},
                    {'name': 'pathInRepo', 'value': config['path']},
                ],
            },
            'params': [{'name': name, 'value': value} for name, value in params.items()],
            'taskRunTemplate': {
                'serviceAccountName': 'konflux-integration-runner',
                'podTemplate': {'nodeSelector': {'kubernetes.io/arch': 'amd64'}},
            },
            'timeouts': {'pipeline': '9h', 'finally': '5m'},
        },
    }
