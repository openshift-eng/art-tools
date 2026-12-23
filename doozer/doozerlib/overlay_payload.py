"""Private release-controller configuration and history rules for overlay payloads."""

import re
from datetime import datetime, timedelta, timezone


def release_controller_config(version, assembly, basis):
    """Build standalone overlay configuration with private verification for the 4.22 pilot."""
    verify = {}
    if version == '4.22':
        for architecture in ('a-a', 'x-x'):
            name = f'e2e-aws-ovn-multi-{architecture}'
            verify[name] = {
                'disabled': False,
                'optional': False,
                'maxRetries': 1,
                'prowJob': {
                    'name': f'periodic-ci-openshift-multiarch-main-nightly-{version}-ocp-{name}-priv',
                },
            }
        verify['hypershift-e2e-aks-multi-x-ax'] = {
            'disabled': False,
            'optional': False,
            'maxRetries': 1,
            'prowJob': {
                'name': f'periodic-ci-openshift-hypershift-release-{version}-periodics-e2e-aks-multi-x-ax-priv',
            },
            'upgrade': True,
            'upgradeFrom': 'Previous',
        }
    return {
        'name': f'{version}.0-0.nightly-{assembly}-multi-priv',
        'as': 'Stable',
        'referenceMode': 'source',
        'pullSecretName': 'source',
        'mirrorPrefix': f'{version}-art-assembly-{assembly}-multi-priv',
        'message': f'Private overlay {assembly} based on {basis}',
        'verify': verify,
    }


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
