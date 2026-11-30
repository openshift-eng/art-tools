"""Pure warning-only checks for source Containerfile labels."""

import re
import shlex
from io import BytesIO

from dockerfile_parse import DockerfileParser

_TEMPLATE = re.compile(r'\$[A-Za-z_]|\$\{|\{\{.*?\}\}|\{[^{}\n]+\}|%\{[^{}\n]+\}|@[A-Za-z_][A-Za-z0-9_]*@')


def _unresolved(value: str) -> bool:
    """Recognize source placeholders without evaluating their values."""
    return bool(_TEMPLATE.search(value))


def audit_labels(content: str, data: dict, *, component: str, bundle_component: str) -> list[str]:
    """Return source-label audit findings; component identities come from the caller.

    Only explicit final-stage labels are inspected. Base-image labels and templates
    cannot be resolved safely from a source Containerfile and are not inferred.
    """
    try:
        parser = DockerfileParser(fileobj=BytesIO(content.encode('utf-8')), env_replace=False)
        structure = parser.structure
        if not any(item['instruction'] == 'FROM' for item in structure):
            return ['Cannot parse Containerfile labels: no FROM instruction found']
        # dockerfile-parse tolerates unmatched quotes and lone LABEL keys. Check
        # syntax conservatively before trusting the labels it extracts.
        for item in structure:
            if item['instruction'] == 'LABEL':
                tokens = shlex.split(item['value'])
                if not tokens or (len(tokens) == 1 and '=' not in tokens[0]):
                    return ['Cannot parse Containerfile LABEL instruction: missing label value']
        labels = dict(parser.labels)
    except Exception as error:
        return [f'Cannot parse Containerfile labels: {error}']

    warnings = []
    marker = labels.get('com.redhat.delivery.operator.bundle', '')
    # A templated marker leaves both the component kind and delivery destination
    # unknown. Missing component labels can still be reported independently.
    unknown_kind = _unresolved(marker)
    is_bundle = marker == 'true'
    expected_component = bundle_component if is_bundle else component
    actual_component = labels.get('com.redhat.component')
    if not actual_component:
        warnings.append('Missing Containerfile LABEL com.redhat.component')
    elif not unknown_kind and not _unresolved(actual_component) and not _unresolved(expected_component):
        if actual_component != expected_component:
            warnings.append(
                f'Containerfile LABEL com.redhat.component={actual_component!r} does not match '
                f'expected component {expected_component!r}'
            )

    if data.get('for_release', True) is False or unknown_kind:
        return warnings

    name = labels.get('name')
    if not name:
        warnings.append('Missing Containerfile LABEL name')
        return warnings
    if _unresolved(name):
        return warnings

    delivery = data.get('delivery') or {}
    if is_bundle:
        if delivery.get('delivery_repo_name_override'):
            names = delivery.get('delivery_repo_names') or []
            if len(names) != 1:
                warnings.append(
                    'Bundle delivery_repo_name_override requires exactly one delivery.delivery_repo_names entry'
                )
                return warnings
            expected_names = names
        else:
            bundle_name = delivery.get('bundle_delivery_repo_name')
            expected_names = [bundle_name] if bundle_name else []
        config_name = 'bundle delivery repository'
    else:
        expected_names = delivery.get('delivery_repo_names') or []
        config_name = 'delivery.delivery_repo_names'

    if not expected_names:
        warnings.append(f'Cannot audit Containerfile LABEL name: no {config_name} configured')
    elif not any(_unresolved(value) for value in expected_names) and name not in expected_names:
        warnings.append(f'Containerfile LABEL name={name!r} does not match {config_name} {expected_names!r}')
    return warnings
