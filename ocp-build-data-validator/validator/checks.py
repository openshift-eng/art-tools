"""Product-independent checks used by Prow, separate from legacy CLI policy."""

import base64
import binascii
import posixpath
import re
import subprocess
import time
from pathlib import Path
from urllib.parse import quote

import requests
from artcommonlib.gitdata import SafeFormatter
from artcommonlib.metadata import MetadataBase
from artcommonlib.model import Missing, Model
from requests.adapters import HTTPAdapter
from ruamel.yaml import YAML
from ruamel.yaml.error import YAMLError
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential
from urllib3.util.retry import Retry


class RemoteError(ValueError):
    """A remote service could not provide an authoritative validation result."""


class RateLimitedError(RemoteError):
    """GitHub signaled a rate limit; retrying later with backoff may succeed."""

    def __init__(self, message: str, retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after


def _github_retry_after(response) -> float:
    """GitHub's documented cooldown: Retry-After, else the reset time, else a 60s minimum."""
    retry_after = response.headers.get('Retry-After')
    if isinstance(retry_after, str) and re.fullmatch(r'[0-9]{1,12}', retry_after):
        return float(retry_after)
    reset = response.headers.get('X-RateLimit-Reset')
    if (
        response.headers.get('X-RateLimit-Remaining') == '0'
        and isinstance(reset, str)
        and re.fullmatch(r'[0-9]{1,12}', reset)
    ):
        return max(float(reset) - time.time(), 0)
    return 60.0


def _github_rate_limit_wait(retry_state):
    """Honor GitHub's requested cooldown (Retry-After or reset time) before falling back to backoff."""
    retry_after = getattr(retry_state.outcome.exception(), 'retry_after', None)
    if retry_after is not None:
        return retry_after
    return wait_exponential(multiplier=2, min=2, max=60)(retry_state)


def load_mapping(path: Path) -> dict:
    """Reject empty documents, duplicate keys, and non-mapping YAML."""
    with path.open() as source:
        data = YAML(typ='safe').load(source)
    if not isinstance(data, dict):
        raise ValueError(f'{path.name} must contain a nonempty YAML mapping')
    return data


def validate_fbc_catalogs(group: dict, auth_file: Path | None = None) -> list[str]:
    """Verify production index manifests for configured OCP targets, without pulling layers."""
    versions = group.get('OCP_TARGET_VERSIONS', [])
    if not isinstance(versions, list) or any(
        not isinstance(version, str) or not re.fullmatch(r'[0-9]+\.[0-9]+', version) for version in versions
    ):
        return ['OCP_TARGET_VERSIONS must be a list of major.minor version strings']
    errors = []
    for version in dict.fromkeys(versions):
        catalog = f'registry.redhat.io/redhat/redhat-operator-index:v{version}'
        command = ['skopeo', 'inspect', '--raw']
        if auth_file:
            command.extend(['--authfile', str(auth_file)])
        command.append(f'docker://{catalog}')
        try:
            result = subprocess.run(command, capture_output=True, text=True, timeout=60, check=False)
        except FileNotFoundError:
            return ['OCP_TARGET_VERSIONS: skopeo is required to verify FBC catalogs']
        except subprocess.TimeoutExpired:
            errors.append(f'OCP_TARGET_VERSIONS: timed out verifying FBC catalog {catalog}; retry the job')
            continue
        if result.returncode:
            # Only authoritative registry missing-manifest responses mean the catalog is absent.
            if re.search(r'\b(?:manifest unknown|name unknown|MANIFEST_UNKNOWN|NAME_UNKNOWN)\b', result.stderr):
                errors.append(f'OCP_TARGET_VERSIONS: FBC catalog does not exist: {catalog}')
            else:
                # Do not include tool output, which may contain registry authentication details.
                errors.append(
                    f'OCP_TARGET_VERSIONS: could not verify FBC catalog {catalog}; '
                    'check registry access/authentication (--registry-auth-file) and retry'
                )
    return errors


def validate_registry_pullspecs(data: dict, variables: dict | None = None) -> list[str]:
    """Reject unauthenticated Red Hat registry hosts in image reference fields."""
    errors = []

    def visit(value, path, ancestors):
        if isinstance(value, (dict, list)):
            if id(value) in ancestors:
                errors.append(f'{path}: recursive YAML alias is not supported')
                return
            ancestors = ancestors | {id(value)}
        if isinstance(value, dict):
            for key, item in value.items():
                field = f'{path}.{key}'
                if key == 'image' and isinstance(item, str):
                    resolved = item
                    if variables:
                        try:
                            resolved = SafeFormatter().format(item, **variables)
                        except (KeyError, IndexError, AttributeError, TypeError, ValueError):
                            pass  # GitData retains the original text when formatting fails.
                    if re.match(
                        r'^(?:docker://)?registry\.access\.redhat\.(?:com|io)(?::[0-9]+)?/', resolved, re.IGNORECASE
                    ):
                        errors.append(f'{field}: {resolved}: use registry.redhat.io for Red Hat images')
                else:
                    visit(item, field, ancestors)
        elif isinstance(value, list):
            for index, item in enumerate(value):
                visit(item, f'{path}[{index}]', ancestors)

    visit(data, '$', set())
    return errors


def validate_image(data: dict) -> list[str]:
    """Validate ownership, release delivery names and source paths for an enabled image."""
    errors = []
    owners = data.get('owners')
    if (
        not isinstance(owners, list)
        or not owners
        or any(not isinstance(owner, str) or not owner.strip() or '@' not in owner for owner in owners)
    ):
        errors.append('owners must contain at least one nonblank email address')
    if data.get('for_release') is False:
        delivery = data.get('delivery')
        if delivery is not None and not isinstance(delivery, dict):
            errors.append('delivery must be a mapping')
        else:
            for field, expected_type in (('delivery_repo_names', list), ('bundle_delivery_repo_name', str)):
                value = (delivery or {}).get(field)
                if value is not None and (not isinstance(value, expected_type) or value):
                    errors.append(f'delivery.{field} must be empty when for_release is false')
    else:
        repos = data.get('delivery', {}).get('delivery_repo_names', [])
        if not isinstance(repos, list) or not repos or data.get('name') not in repos:
            errors.append('name must match an entry in delivery.delivery_repo_names')
        elif len(repos) != len(set(repos)):
            errors.append('delivery.delivery_repo_names must not contain duplicates')
    errors.extend(validate_source_paths(data))
    return errors


def validate_component_names(images: dict[str, dict], variables: dict | None = None) -> tuple[list[str], list[str]]:
    """Reject collisions involving payload images and warn for other enabled images."""
    components = {}
    errors = []
    warnings = []
    for name, data in sorted(images.items()):
        if data.get('mode') in {'wip', 'disabled'}:
            continue
        if not isinstance(data.get('distgit', {}), dict):
            errors.append(f'{name}: distgit must be a mapping')
            continue
        config = Model(data)
        meta_name = name.split('.')[0] if config.distgit.name is Missing else str(config.distgit.name)
        _, component = MetadataBase.extract_component_info('image', meta_name, config)
        if not isinstance(component, str) or not component:
            continue  # Invalid component types are reported by schema validation.
        if variables:
            component = SafeFormatter().format(component, **variables)
        components.setdefault(component, []).append(name)
    for component, names in sorted(components.items()):
        if len(names) < 2:
            continue
        message = f'Duplicate image component name {component!r}: {", ".join(names)}'
        if any(images[name].get('for_payload') is True for name in names):
            errors.append(message)
        else:
            warnings.append(message)
    return errors, warnings


def relative_path(value: str, *, directory: bool = False) -> bool:
    """Accept repository-relative paths whose normalized form stays inside the repository."""
    if not isinstance(value, str) or not value.strip() or value.startswith('/') or '\x00' in value:
        return False
    normalized = posixpath.normpath(value)
    return normalized != '..' and not normalized.startswith('../') and (directory or normalized != '.')


def validate_source_paths(data: dict, *, image: bool = True) -> list[str]:
    """Check all metadata paths before source validation makes authenticated requests."""
    source = data.get('content', {}).get('source', {})
    paths = [('content.source.path', source.get('path'), True)]
    if image:
        paths.append(('content.source.dockerfile', source.get('dockerfile'), False))
    paths.append(('update-csv.manifests-dir', data.get('update-csv', {}).get('manifests-dir'), True))
    return [
        f'{name} must be a nonempty relative path inside the repository'
        for name, value, directory in paths
        if value is not None and not relative_path(value, directory=directory)
    ]


def validate_references(images: dict[str, dict], streams: dict, variables: dict | None = None) -> list[str]:
    """Check basic member and stream references across enabled image metadata."""
    errors = []
    parents = {}

    def resolve(value):
        """Expand configured group variables in a metadata reference."""
        return value.format_map(variables) if isinstance(value, str) and variables is not None else value

    stream_names = set()
    for name, stream in streams.items():
        try:
            if not isinstance(name, str):
                errors.append('streams: names must be strings')
                continue
            stream_names.add(resolve(name))
            if isinstance(stream, dict):
                aliases = stream.get('aliases', [])
                if not isinstance(aliases, list) or any(not isinstance(alias, str) for alias in aliases):
                    errors.append(f'{name}: stream aliases must be a list of strings')
                else:
                    stream_names.update(resolve(alias) for alias in aliases)
        except KeyError as error:
            errors.append(f'streams: undefined group variable {error.args[0]}')
    for name, data in images.items():
        if data.get('mode') in {'wip', 'disabled'}:
            continue
        parent = data.get('from') or {}
        if not isinstance(parent, dict) or not isinstance(parent.get('builder', []), list):
            errors.append(f'{name}: from must be a mapping with a list of builders')
            continue
        references = [parent, *parent.get('builder', [])]
        for reference in references:
            if not isinstance(reference, dict):
                errors.append(f'{name}: from.builder entries must be mappings')
                continue
            try:
                member = resolve(reference.get('member'))
                stream = resolve(reference.get('stream'))
            except KeyError as error:
                errors.append(f'{name}: undefined group variable {error.args[0]}')
                continue
            if member:
                if member not in images or images[member].get('mode') == 'disabled':
                    errors.append(f'{name}: from.member references absent or disabled image {member}')
                elif reference is parent and images[member].get('mode') != 'wip':
                    parents[name] = member
            if stream:
                if stream not in stream_names:
                    errors.append(f'{name}: from.stream references unknown stream {stream}')
        for dependent in data.get('dependents', []):
            if dependent not in images:
                errors.append(f'{name}: dependents references absent image {dependent}')
    # Each image has at most one parent. Walk iteratively to handle deep image trees.
    visited = set()
    for name in parents:
        path = []
        positions = {}
        current = name
        while current in parents and current not in visited:
            if current in positions:
                cycle = path[positions[current] :] + [current]
                errors.append(f'Parent member cycle: {" -> ".join(cycle)}')
                break
            positions[current] = len(path)
            path.append(current)
            current = parents[current]
        visited.update(path)
    return errors


def repository_url(url: str) -> str:
    """Normalize supported SSH and HTTPS repository URLs for mapping comparisons."""
    url = url.removesuffix('.git').rstrip('/')
    return url.replace('git@github.com:', 'https://github.com/')


def repository_name(url: str) -> str:
    """Extract a GitHub owner/repository pair without credentials or ambiguous URL segments."""
    match = re.fullmatch(r'https://github\.com/([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+)', repository_url(url))
    if not match or any(part in {'.', '..'} for part in match[1].split('/')):
        raise ValueError('source repositories must use a GitHub URL without credentials or query parameters')
    return match[1]


def source_repositories(data: dict, group: dict) -> list[tuple[str, str | None]]:
    """Check the declared midstream and explicit or mapped public upstream independently."""
    source = data.get('content', {}).get('source', {}).get('git', {})
    if not source.get('url'):
        return []
    private = repository_url(source['url'])
    repositories = [(repository_name(private), None)]
    public = source.get('web')
    public_branch = None
    # Match complete path boundaries; repo-level overrides take priority over org mappings.
    mappings = sorted(group.get('public_upstreams', []), key=lambda m: len(m['private']), reverse=True)
    for mapping in mappings:
        prefix = repository_url(mapping['private'])
        if private == prefix or private.startswith(prefix + '/'):
            public_branch = mapping.get('public_branch')
            if not public:
                public = repository_url(mapping['public'])
                suffix = private[len(prefix) :]
                org = public.rsplit('/', 1)[-1]
                if org != 'openshift' and suffix.startswith(f'/{org}-'):
                    suffix = '/' + suffix.removeprefix(f'/{org}-')
                public += suffix
            break
    if public:
        repositories.append((repository_name(public), public_branch))
    if source.get('url_pull'):
        repositories.append((repository_name(source['url_pull']), None))
    return list(dict.fromkeys(repositories))


class GitHubClient:
    """Read public GitHub URLs, or use the API when optional credentials are supplied."""

    def __init__(self, session=None, token: str | None = None):
        """Configure bounded retries; public checks do not require a token."""
        self.session = session or requests.Session()
        self.authenticated = bool(token)
        if token:
            self.session.headers.update({'Accept': 'application/vnd.github+json', 'Authorization': f'Bearer {token}'})
        # 429 is deliberately excluded: Tenacity (below) owns rate-limit retries so it can
        # honor Retry-After/reset instead of urllib3 raising RetryError once its own retries
        # are exhausted.
        retries = Retry(total=3, backoff_factor=1, status_forcelist=(500, 502, 503, 504))
        self.session.mount('https://api.github.com/', HTTPAdapter(max_retries=retries))
        self.session.mount('https://github.com/', HTTPAdapter(max_retries=retries))
        self.session.mount('https://raw.githubusercontent.com/', HTTPAdapter(max_retries=retries))
        self.cache = {}
        self.file_contents = {}

    def exists(self, repository: str, path: str | None, ref: str, *, kind: str | None = None) -> bool:
        """Check a branch or typed contents entry, caching successful authoritative responses."""
        repository = repository_name(f'https://github.com/{repository}')
        if path is not None:
            if not relative_path(path, directory=kind == 'dir'):
                raise ValueError('GitHub contents path must stay inside the repository')
            path = posixpath.normpath(path)
        key = (repository, path, ref, kind)
        if key not in self.cache:
            self.cache[key] = self._fetch(repository, path, ref, kind)
        return self.cache[key]

    def read_file(self, repository: str, path: str, ref: str) -> str | None:
        """Reuse Contents payloads from source checks; download each unique source file once."""
        repository = repository_name(f'https://github.com/{repository}')
        if not relative_path(path):
            raise ValueError('GitHub contents path must stay inside the repository')
        path = posixpath.normpath(path)
        key = (repository, path, ref, 'file')
        if self.authenticated:
            if not self.exists(repository, path, ref, kind='file'):
                return None
        elif key not in self.file_contents:
            # A previous public HEAD can establish absence, but cannot supply labels.
            if self.cache.get(key) is False:
                return None
            self.cache[key] = self._fetch(repository, path, ref, 'file', read_content=True)
        if not self.cache.get(key):
            return None
        content = self.file_contents.get(key)
        if isinstance(content, str):
            return content
        if isinstance(content, dict) and content.get('encoding') == 'base64':
            value = content.get('content')
            if isinstance(value, str) and len(value) <= 2_000_000:
                try:
                    return base64.b64decode(''.join(value.split()), validate=True).decode('utf-8')
                except (ValueError, binascii.Error, UnicodeDecodeError):
                    pass
        raise RemoteError(f'GitHub file content unavailable or invalid for {repository}/{path} at {ref}')

    @retry(
        reraise=True,
        stop=stop_after_attempt(5),
        wait=_github_rate_limit_wait,
        retry=retry_if_exception_type(RateLimitedError),
    )
    def _fetch(
        self, repository: str, path: str | None, ref: str, kind: str | None, *, read_content: bool = False
    ) -> bool:
        """Perform the GitHub request, retrying with backoff when GitHub signals a rate limit."""
        try:
            if self.authenticated:
                endpoint = f'https://api.github.com/repos/{repository}/'
                endpoint += (
                    'contents/' + quote(path, safe='/') if path is not None else 'git/ref/heads/' + quote(ref, safe='')
                )
                response = self.session.get(
                    endpoint,
                    params={'ref': ref} if path is not None else {},
                    timeout=(10, 30),
                    allow_redirects=False,
                )
            elif read_content:
                endpoint = (
                    f'https://raw.githubusercontent.com/{repository}/{quote(ref, safe="")}/{quote(path, safe="/")}'
                )
                response = self.session.get(endpoint, timeout=(10, 30), allow_redirects=False)
            else:
                # Match the existing OCP validator without using the anonymous REST quota.
                view = 'blob' if path is not None and kind == 'file' else 'tree'
                endpoint = f'https://github.com/{repository}/{view}/{quote(ref, safe="")}'
                if path is not None:
                    endpoint += '/' + quote(path, safe='/')
                response = self.session.head(endpoint, timeout=(10, 30), allow_redirects=False)
        except requests.RequestException:
            raise RemoteError(f'GitHub unavailable while checking {repository}; retry the job') from None
        if response.status_code not in (200, 404):
            details = []
            if response.status_code == 403 and self.authenticated:
                try:
                    body = response.json()
                except (ValueError, TypeError):
                    body = None
                message = body.get('message') if isinstance(body, dict) else None
                message = message.lower() if isinstance(message, str) else ''
                remaining = response.headers.get('X-RateLimit-Remaining')
                if 'secondary rate limit' in message:
                    details.append('secondary rate limit')
                elif remaining == '0' or 'api rate limit exceeded' in message:
                    details.append('rate limit exceeded')
                elif 'resource not accessible' in message:
                    details.append('access denied')
                for header, label in (
                    ('X-RateLimit-Remaining', 'remaining'),
                    ('X-RateLimit-Reset', 'reset'),
                    ('Retry-After', 'retry-after'),
                ):
                    value = response.headers.get(header)
                    if isinstance(value, str) and re.fullmatch(r'[0-9]{1,12}', value):
                        details.append(f'{label}={value}')
            rate_limited = response.status_code == 429 or 'rate limit' in ' '.join(details)
            diagnostic = f' ({", ".join(details)})' if details else ''
            message = (
                f'GitHub returned HTTP {response.status_code} for {repository}{diagnostic}; check access/rate limits'
            )
            if not rate_limited:
                raise RemoteError(message)
            raise RateLimitedError(message, retry_after=_github_retry_after(response))
        found = response.status_code == 200
        if found and kind is not None and self.authenticated:
            try:
                content = response.json()
            except requests.exceptions.JSONDecodeError:
                raise RemoteError(f'GitHub returned an invalid response for {repository}; retry the job') from None
            found = (kind == 'dir' and isinstance(content, list)) or (
                isinstance(content, dict) and content.get('type') == kind
            )
            if found and kind == 'file':
                self.file_contents[(repository, path, ref, 'file')] = content
        elif found and read_content:
            self.file_contents[(repository, path, ref, 'file')] = response.text
        return found


def validate_sources(
    data: dict,
    group: dict,
    client: GitHubClient,
    image: bool = True,
    *,
    resolved_sources: list[tuple[str, str]] | None = None,
) -> list[str]:
    """Check refs, Dockerfiles and manifests in both midstream and public upstream sources."""
    if errors := validate_source_paths(data, image=image):
        return errors
    source = data.get('content', {}).get('source', {})
    git = source.get('git', {})
    if not git.get('url'):
        return []
    branches = git.get('branch', {})
    variables = group.get('vars', {})

    def resolve(value):
        """Expand configured group variables in a metadata reference."""
        if not isinstance(value, str) or not value.strip():
            return None
        return value.format_map(variables)

    try:
        target, fallback = resolve(branches.get('target')), resolve(branches.get('fallback'))
        if not target and not fallback:
            return ['content.source.git.branch must specify target or fallback']
        errors = []
        for repository, public_branch in source_repositories(data, group):
            try:
                candidates = [resolve(public_branch)] if public_branch else [target, fallback]
                branch = next((ref for ref in candidates if ref and client.exists(repository, None, ref)), None)
                if not branch:
                    errors.append(
                        f'{repository}: no configured branch exists or is accessible ({", ".join(filter(None, candidates))})'
                    )
                    continue
                if resolved_sources is not None:
                    resolved_sources.append((repository, branch))
                paths = []
                if image:
                    paths.append((source.get('dockerfile', 'Dockerfile'), 'file'))
                if manifests := data.get('update-csv', {}).get('manifests-dir'):
                    paths.append((manifests, 'dir'))
                for path, kind in paths:
                    path = posixpath.join(source.get('path', ''), path)
                    if not client.exists(repository, path, branch, kind=kind):
                        errors.append(f'{repository}: {path} not found on branch {branch}')
            except RemoteError as error:
                errors.append(str(error))
        return errors
    except (KeyError, ValueError) as error:
        return [f'source validation: {error}']


def component_name(application: str, image: str, data: dict, *, bundle: bool = False) -> str:
    """Match Doozer component naming, including explicit image and bundle overrides."""
    override_key = 'bundle_name_override' if bundle else 'name_override'
    override = data.get('konflux', {}).get('component', {}).get(override_key)
    if override:
        return override
    if bundle:
        image = data.get('bundle_name_override') or f'{image}-bundle'
    name = f'{application}-{image}'.replace('.', '-').replace('_', '-')
    return f'ose-{name[10:]}' if name.startswith('openshift-') else name


def audit_source_labels(
    data: dict, image: str, client: GitHubClient, resolved_sources: list[tuple[str, str]], *, debug=None
) -> list[str]:
    """Audit resolved source labels without changing source or RPA validation failures."""
    if not resolved_sources:
        if debug:
            debug('label audit skipped: no resolved source branch')
        return []
    from artcommonlib.metadata import MetadataBase
    from artcommonlib.model import Model

    from .containerfile_labels import audit_labels

    source = data.get('content', {}).get('source', {})
    distgit = data.get('distgit', {})
    # The image rebaser writes the Brew/NVR component, not the Konflux resource name.
    name = distgit.get('name') or image.split('.')[0]
    _, component = MetadataBase.extract_component_info('image', name, Model(data))
    if not isinstance(component, str):
        return [f'cannot derive Containerfile component name for {image}']
    bundle_component = distgit.get('bundle_component') or component.replace('-container', '-metadata-container')
    filenames = (
        [source['dockerfile']]
        if source.get('dockerfile')
        else ['Dockerfile', 'Containerfile', 'konflux.Dockerfile', 'Containerfile.art']
    )
    warnings = []
    for repository, branch in dict.fromkeys(resolved_sources):
        for filename in filenames:
            path = posixpath.join(source.get('path', ''), filename)
            location = f'{repository}@{branch}:{path}'
            try:
                content = client.read_file(repository, path, branch)
                if content is None:
                    continue
                warnings.extend(
                    f'{location}: {warning}'
                    for warning in audit_labels(
                        content,
                        data,
                        component=component,
                        bundle_component=bundle_component,
                        debug=(lambda message: debug(f'{location}: {message}')) if debug else None,
                    )
                )
            except (RemoteError, ValueError) as error:
                warnings.append(f'{location}: label audit unavailable: {error}')
            break
        else:
            warnings.append(f'{repository}@{branch}: no supported Containerfile found for label audit')
    return warnings


def valid_admission_component(component: object) -> bool:
    """Accept container repositories and CDN files with their content gateway."""
    if not isinstance(component, dict) or not isinstance(component.get('name'), str):
        return False
    repositories = component.get('repositories')
    if 'repositories' in component and (
        not isinstance(repositories, list)
        or any(not isinstance(repo, dict) or not isinstance(repo.get('url'), str) for repo in repositories)
    ):
        return False
    if 'files' in component or 'contentGateway' in component:
        files = component.get('files')
        gateway = component.get('contentGateway')
        return (
            isinstance(files, list)
            and bool(files)
            and all(
                isinstance(item, dict)
                and isinstance(item.get('source'), str)
                and bool(item['source'].strip())
                and ('filename' not in item or relative_path(item['filename']))
                for item in files
            )
            and isinstance(gateway, dict)
            and all(
                isinstance(gateway.get(key), str) and gateway[key].strip()
                for key in ('productName', 'productCode', 'productVersionName', 'contentType')
            )
        )
    return repositories is not None


def validate_admission_tags(mapping: dict, component_names: set[str]) -> list[str]:
    """Find additive image-version tags that conflict with assembly shipment tags."""
    if not any(component['name'] in component_names for component in mapping['components']):
        return []
    sources = [('mapping.defaults', mapping.get('defaults') or {}, 'tags')]
    for component in mapping['components']:
        if component['name'] not in component_names:
            continue
        path = f"mapping.components[{component['name']}]"
        sources.append((path, component, 'componentTags'))
        for index, repository in enumerate(component.get('repositories', [])):
            sources.append((f'{path}.repositories[{index}]', repository, 'tags'))
    errors = []
    for path, source, field in sources:
        if not isinstance(source, dict):
            errors.append(f'{path} must be a mapping')
            continue
        tags = source.get(field, [])
        if not isinstance(tags, list) or any(not isinstance(tag, str) for tag in tags):
            errors.append(f'{path}.{field} must be a list of strings')
            continue
        for tag in tags:
            if re.search(r'\{\{\s*labels\.version\s*\}\}', tag):
                errors.append(
                    f'{path}.{field}: {tag!r} conflicts with assembly-based shipment tags; '
                    'remove the labels.version tag template'
                )
    return errors


def validate_admissions(images: dict[str, dict], root: Path, application: str) -> list[str]:
    """Require image and bundle delivery under their own components in stage and prod."""
    images = {name: data for name, data in images.items() if data.get('mode') not in {'disabled', 'wip'}}
    if not images:
        return []
    release_images = {name: data for name, data in images.items() if data.get('for_release') is not False}
    non_release_images = {name: data for name, data in images.items() if data.get('for_release') is False}
    non_release_components = {}
    non_release_repositories = {}
    for name, data in non_release_images.items():
        for bundle in (False, True) if 'update-csv' in data else (False,):
            component = component_name(application, name, data, bundle=bundle)
            non_release_components.setdefault(component, set()).add(name)
        delivery = data.get('delivery') or {}
        if not isinstance(delivery, dict):
            continue
        names = delivery.get('delivery_repo_names')
        repositories = [repo for repo in names if isinstance(repo, str)] if isinstance(names, list) else []
        bundle_repo = delivery.get('bundle_delivery_repo_name')
        if isinstance(bundle_repo, str) and bundle_repo:
            repositories.append(bundle_repo)
        for repository in repositories:
            non_release_repositories.setdefault(repository, set()).add(name)
    # prepare_release_lp supplies assembly tags for every LP image shipment.
    # OCP uses a separate release path and retains its own image-version tag policy.
    assembly_tags = bool(release_images) and not application.startswith('openshift-')
    component_names = {component_name(application, name, data) for name, data in release_images.items()}
    component_names.update(
        component_name(application, name, data, bundle=True)
        for name, data in release_images.items()
        if data.get('delivery', {}).get('bundle_delivery_repo_name')
    )
    admissions = {'stage': [], 'prod': []}
    errors = []
    for path in sorted(root.rglob('*.yaml')):
        try:
            rpa = load_mapping(path)
            if rpa.get('kind') != 'ReleasePlanAdmission' or application not in rpa.get('spec', {}).get(
                'applications', []
            ):
                continue
            data = rpa['spec'].get('data', {})
            intention = data.get('intention')
            environment = {'staging': 'stage', 'stage': 'stage', 'production': 'prod', 'prod': 'prod'}.get(intention)
            # Older OCP admissions use conventional names rather than intention.
            if not environment:
                name = rpa.get('metadata', {}).get('name', '')
                environment = (
                    'stage'
                    if re.search(r'-(?:stage|staging)(?:-|$)', name)
                    else ('prod' if re.search(r'-prod(?:-|$)', name) else None)
                )
            if environment:
                components = data.get('mapping', {}).get('components')
                if not isinstance(components, list) or not components:
                    errors.append(f'{path.name}: missing RPA mapping.components')
                elif any(not valid_admission_component(component) for component in components):
                    errors.append(f'{path.name}: invalid RPA component/repository mapping')
                else:
                    admissions[environment].extend((component, path.name) for component in components)
                    name = rpa.get('metadata', {}).get('name', '')
                    if assembly_tags and not re.search(r'-(?:stage|staging)-auto(?:-|$)', name):
                        errors.extend(
                            f'{path.name}: {error}'
                            for error in validate_admission_tags(data['mapping'], component_names)
                        )
        except (ValueError, TypeError, KeyError, AttributeError, YAMLError) as error:
            errors.append(f'{path.name}: invalid admission: {error}')
    for environment, components in admissions.items():
        if not components:
            if release_images:
                errors.append(f'{environment}: no usable RPA mapping for application {application}')
            continue
        component_repos = {}
        cdn_components = set()
        for component, source_file in components:
            if 'repositories' in component:
                component_repos.setdefault(component['name'], set()).update(
                    repo['url'].partition('/')[2] for repo in component['repositories']
                )
                if component['repositories']:
                    own_images = non_release_components.get(component['name'], set())
                    for name in sorted(own_images):
                        errors.append(
                            f"{name}: {environment} RPA {source_file} component {component['name']} "
                            'has delivery repositories but for_release is false'
                        )
                    for repo in component['repositories']:
                        repository = repo['url'].partition('/')[2]
                        for name in sorted(non_release_repositories.get(repository, set()) - own_images):
                            errors.append(
                                f"{name}: {environment} RPA {source_file} component {component['name']} "
                                f'contains delivery repository {repository} but for_release is false'
                            )
            if 'files' in component:
                cdn_components.add(component['name'])
        for name, data in release_images.items():
            delivery = data.get('delivery', {})
            expected = [(component_name(application, name, data), delivery.get('delivery_repo_names', []), False)]
            if bundle := delivery.get('bundle_delivery_repo_name'):
                expected.append((component_name(application, name, data, bundle=True), [bundle], True))
            for component, repositories, bundle in expected:
                if not bundle and component in cdn_components and component not in component_repos:
                    continue
                if component not in component_repos:
                    errors.append(f'{name}: {environment} RPA missing component {component}')
                for repository in repositories:
                    if repository not in component_repos.get(component, set()):
                        errors.append(
                            f'{name}: {environment} RPA component {component} missing delivery repository {repository}'
                        )
    return errors
