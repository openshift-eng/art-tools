"""Opt-in, content-addressed cache for parsed RPM repository metadata."""

import hashlib
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile


def metadata_checksum(element, namespaces):
    checksum = element.find('repo:checksum', namespaces)
    if checksum is None or not checksum.text:
        return None
    algorithm = checksum.get('type')
    if algorithm not in ('sha256', 'sha384', 'sha512'):
        return None
    return f'{algorithm}:{checksum.text.lower()}'


def verify_checksum(stream, checksum):
    algorithm, expected = checksum.split(':', 1)
    actual = hashlib.file_digest(stream, algorithm).hexdigest()
    stream.seek(0)
    if actual != expected:
        raise ValueError(f'RPM repository metadata checksum mismatch ({algorithm})')


def cache_path(directory, repo_url, primary_checksum, modules_checksum):
    # Include the repository identity to scope reuse to the same repository.
    key = json.dumps(['v1', repo_url, primary_checksum, modules_checksum])
    return Path(directory) / (hashlib.sha256(key.encode()).hexdigest() + '.json')


def read_index(path):
    with path.open(encoding='utf-8') as stream:
        return json.load(stream)


def write_index(path, rpm_data):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with NamedTemporaryFile(mode='w', encoding='utf-8', dir=path.parent, delete=False) as stream:
        temporary = Path(stream.name)
        try:
            json.dump(rpm_data, stream, default=lambda value: sorted(value) if isinstance(value, set) else vars(value))
            stream.close()
            temporary.replace(path)
        finally:
            temporary.unlink(missing_ok=True)


def record_revision(repo_name, repo_url, primary_checksum, modules_checksum, reused):
    receipt_path = os.getenv('DOOZER_RPM_INDEX_RECEIPT')
    if receipt_path:
        with open(receipt_path, 'a', encoding='utf-8') as stream:
            json.dump(
                {
                    'name': repo_name,
                    'repository': hashlib.sha256(repo_url.encode()).hexdigest(),
                    'primary': primary_checksum,
                    'modules': modules_checksum,
                    'cache_hit': reused,
                },
                stream,
            )
            stream.write('\n')
