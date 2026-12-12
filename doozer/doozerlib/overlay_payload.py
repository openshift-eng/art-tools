"""Private release-controller configuration and history rules for overlay payloads."""

import copy
import os
import re
from datetime import datetime, timedelta, timezone

from artcommonlib.assembly import _merger

VERIFY_FIELDS = {
    'prowJob',
    'optional',
    'upgrade',
    'upgradeFrom',
    'upgradeFromRelease',
    'maxRetries',
    'disabled',
    'async',
}


def release_controller_config(template, version, assembly, basis, overrides=None):
    config = copy.deepcopy(template)
    config.pop('publish', None)
    if 'ocp-release-priv' in str(config.get('alternateImageRepository', '')):
        raise ValueError('The permanent private release repository cannot be an alternateImageRepository')
    config['name'] = f'{version}.0-0.nightly-{assembly}-multi-priv'
    config['mirrorPrefix'] = f'{version}-art-assembly-{assembly}-multi-priv'
    config['message'] = f'Private overlay {assembly} based on {basis}'
    overrides = overrides or {}
    verify = copy.deepcopy(config.get('verify', {}))
    trusted_jobs = {entry.get('prowJob', {}).get('name') for entry in verify.values()}
    trusted_jobs.update(filter(None, os.environ.get('ART_OVERLAY_PRIVATE_PROW_JOBS', '').split(',')))
    for entry in verify.values():
        selector = entry.get('upgradeFromRelease', {})
        candidate = selector.get('candidate', {})
        if candidate.get('stream') == 'nightly-multi':
            if not re.fullmatch(r'[0-9]+\.[0-9]+', str(candidate.get('version', ''))):
                raise ValueError('Private upgrade verification has an unresolved minor-version selector')
            entry['upgradeFromRelease'] = {
                'release': {
                    'version': candidate['version'],
                    'channel': 'candidate',
                    'architecture': 'multi',
                }
            }
        if entry.get('upgrade') and entry.get('upgradeFrom') != 'Previous' and overrides.get('upgrade_from'):
            entry.pop('upgradeFrom', None)
            entry['upgradeFromRelease'] = copy.deepcopy(overrides['upgrade_from'])
    generated = {'verify': verify}
    generated = _merger(overrides.get('release_controller', {}), generated)
    verify = generated['verify']
    if not isinstance(verify, dict):
        raise ValueError('Overlay release-controller verify must be a mapping')
    for name, entry in verify.items():
        if not isinstance(entry, dict) or set(entry) - VERIFY_FIELDS:
            raise ValueError(f'{name}: unsupported release-controller verification fields')
        job = entry.get('prowJob', {})
        if not isinstance(job, dict) or set(job) - {'name'} or not isinstance(job.get('name'), str):
            raise ValueError(f'{name}: a private prowJob.name is required')
        if job['name'] not in trusted_jobs:
            raise ValueError(f'{name}: Prow job is not in the private template or approved private job allow-list')
        for flag in ('optional', 'upgrade', 'disabled', 'async'):
            if flag in entry and type(entry[flag]) is not bool:
                raise ValueError(f'{name}: {flag} must be boolean')
        if 'maxRetries' in entry and (type(entry['maxRetries']) is not int or entry['maxRetries'] < 0):
            raise ValueError(f'{name}: maxRetries must be a nonnegative integer')
    config['verify'] = verify
    return config


def overlay_history(tags, now=None):
    """Return retained history and whether another payload may be emitted."""
    now = now or datetime.now(timezone.utc)
    nightlies = [
        tag
        for tag in tags
        if re.fullmatch(
            r'[0-9]+\.[0-9]+\.0-0\.nightly-art[0-9]+-multi-priv-[0-9]{4}-[0-9]{2}-[0-9]{2}-[0-9]{6}',
            tag.get('name', ''),
        )
    ]
    other = [tag for tag in tags if tag not in nightlies]
    nightlies.sort(key=lambda tag: tag['name'])
    if nightlies:
        stamp = re.search(r'(\d{4}-\d{2}-\d{2}-\d{6})$', nightlies[-1]['name'])
        if not stamp:
            raise ValueError('Overlay payload tag has no valid timestamp')
        last = datetime.strptime(stamp[1], '%Y-%m-%d-%H%M%S').replace(tzinfo=timezone.utc)
        if now < last + timedelta(hours=6):
            return tags, False
    retained = nightlies[-4:]  # The new tag brings the retained recent history to five.
    accepted = [
        tag for tag in nightlies if (tag.get('annotations') or {}).get('release.openshift.io/phase') == 'Accepted'
    ]
    for tag in accepted[-2:]:
        if tag not in retained:
            retained.append(tag)
    retained.sort(key=lambda tag: tag['name'])
    return other + retained, True
