import asyncio
import base64
import datetime
import hashlib
import json
import logging
import os
import random
import re
import shutil
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, NamedTuple, Optional, Sequence, Union, cast
from urllib.parse import parse_qs, urlparse

import jinja2
from artcommonlib import exectools
from artcommonlib import util as art_util
from artcommonlib.conforma import (
    KONFLUX_EC_PIPELINE_GIT_URL,
    KONFLUX_EC_PIPELINE_PATH,
    KONFLUX_EC_PIPELINE_REVISION,
)
from artcommonlib.constants import KONFLUX_DEFAULT_NAMESPACE
from artcommonlib.github_auth import get_github_app_token_for_org
from async_lru import alru_cache
from doozerlib import constants
from doozerlib.backend.konflux_taskruns import collect_its_pipeline_run
from doozerlib.backend.konflux_watcher import KonfluxAuthenticationError, KonfluxWatcher
from doozerlib.backend.pipelinerun_utils import PipelineRunInfo
from kubernetes import config, watch
from kubernetes.client import ApiClient, ApiException, Configuration, CoreV1Api, V1ObjectMeta, V1Secret
from kubernetes.dynamic import DynamicClient, exceptions, resource
from ruamel.yaml import YAML

yaml = YAML(typ="safe")
LOGGER = logging.getLogger(__name__)

# Prefix and label for transient git-auth secrets created per doozer invocation.
# Each invocation mints a GitHub App installation token and stores it in a
# uniquely-named Secret so concurrent builds never contend on the same object.
_GIT_AUTH_SECRET_PREFIX = "art-transient-pipeline-auth-"
_GIT_AUTH_SECRET_LABEL_KEY = "art.openshift.io/git-auth"
_GIT_AUTH_SECRET_LABEL_VALUE = "true"
_GIT_AUTH_GENERATED_BY_LABEL_KEY = "art.openshift.io/generated-by"
_GIT_AUTH_GENERATED_BY_LABEL_VALUE = "art-automation"


@dataclass
class ImageBuildParams:
    """Optional build customization parameters for a Konflux PipelineRun."""

    hermetic: Optional[bool] = None
    enable_symlink_check: Optional[bool] = None
    enable_package_registry_proxy: Optional[bool] = None
    sast: Optional[bool] = None
    dockerfile: Optional[str] = None
    rebuild: Optional[bool] = None
    build_args: Optional[list[str]] = None
    additional_secret: Optional[str] = None
    privileged_nested: Optional[bool] = None
    allow_cross_platform_images: Optional[bool] = None
    build_step_resources: Optional[dict[str, str]] = None
    sbom_step_resources: Optional[dict[str, str]] = None
    workspace_storage: Optional[str] = None
    prefetch: Optional[list] = None
    prefetch_mode: Optional[str] = None
    artifact_type: Optional[str] = None
    service_account: Optional[str] = None
    annotations: Optional[dict[str, str]] = None
    build_priority: Optional[str] = None
    additional_tags: list[str] = field(default_factory=list)
    vm_override: Optional[dict] = None
    fetch_tags: Optional[bool] = None
    skip_checks: bool = False
    skip_fips_check: bool = False
    skip_tasks: Sequence[str] = ()


# Label key used to filter PipelineRuns for this process
_COMMON_RUNTIME_LABEL_KEY = "doozer-watch-id"
# Label value is set once on first use and remains fixed for the process lifetime
_COMMON_RUNTIME_LABEL_VALUE = None
_COMMON_RUNTIME_LABEL_LOCK = threading.Lock()


async def _report_check(callback, name, status, *, url='', reason=''):
    """Keep optional reporting failures out of verification decisions."""
    if callback is not None:
        try:
            await callback(name, status, url=url, reason=reason)
        except Exception:
            LOGGER.warning('Check reporting is incomplete')


def get_common_runtime_watcher_labels() -> Dict[str, str]:
    """
    Get the common runtime watcher labels that identify PipelineRuns for this doozer invocation.

    The label value is generated once on first call and remains fixed for the process lifetime.
    Uses nanoseconds since epoch for uniqueness.

    :return: Dict of label key-value pairs
    """
    global _COMMON_RUNTIME_LABEL_VALUE
    with _COMMON_RUNTIME_LABEL_LOCK:
        if _COMMON_RUNTIME_LABEL_VALUE is None:
            # Use nanoseconds since epoch for uniqueness
            _COMMON_RUNTIME_LABEL_VALUE = str(time.time_ns())
        return {_COMMON_RUNTIME_LABEL_KEY: _COMMON_RUNTIME_LABEL_VALUE}


@dataclass
class ECVerificationResult:
    """Result of an enterprise-contract verification run."""

    ec_pipeline_url: str
    ec_failed: bool
    pipeline_runs: List[PipelineRunInfo] = field(default_factory=list)


@dataclass
class CustomIntegrationTestResult:
    """Result of configured custom IntegrationTestScenario runs."""

    blocking_failed: bool
    blocking_failed_pipeline_url: str
    pipeline_urls: List[str]
    pipeline_runs: List[PipelineRunInfo] = field(default_factory=list)


class GitHubApiUrlInfo(NamedTuple):
    """Parsed GitHub API URL components."""

    owner: str
    repo: str
    file_path: str
    ref: str


def parse_github_api_url(api_url: str) -> GitHubApiUrlInfo:
    """Parse a GitHub API contents URL into its components.

    Expected format: https://api.github.com/repos/{owner}/{repo}/contents/{path}?ref={ref}

    :param api_url: GitHub API URL for file contents
    :return: GitHubApiUrlInfo with owner, repo, file_path, and ref
    :raises ValueError: If the URL doesn't match the expected format
    """
    parsed = urlparse(api_url)

    if parsed.netloc != 'api.github.com':
        raise ValueError(f'Expected api.github.com URL, got: {parsed.netloc}')

    # Path format: /repos/{owner}/{repo}/contents/{file_path}
    match = re.match(r'^/repos/([^/]+)/([^/]+)/contents/(.+)$', parsed.path)
    if not match:
        raise ValueError(f'URL path does not match expected format: {parsed.path}')

    owner, repo, file_path = match.groups()

    # Parse query string for ref
    query_params = parse_qs(parsed.query)
    ref = query_params.get('ref', ['main'])[0]

    return GitHubApiUrlInfo(owner=owner, repo=repo, file_path=file_path, ref=ref)


# Global lock and cache for template repository clones
_TEMPLATE_REPO_LOCK = threading.Lock()
_TEMPLATE_REPO_CACHE: Dict[str, Path] = {}  # Maps repo URL to local path


def _get_template_cache_dir() -> Path:
    """Get or create the cache directory for template repositories.

    Uses DOOZER_CACHE_DIR if set, otherwise uses system temp directory.

    :return: Path to the cache directory
    """
    cache_base = os.getenv('DOOZER_CACHE_DIR') or tempfile.gettempdir()
    cache_dir = Path(cache_base) / 'konflux-plr-templates'
    cache_dir.mkdir(parents=True, exist_ok=True)
    return cache_dir


def _clone_or_update_template_repo(git_url: str, ref: str) -> Path:
    """Clone or update a template repository locally.

    Uses a global cache to avoid cloning the same repo multiple times.
    The repo is cloned once and then fetched/checked out to the desired ref.

    :param git_url: HTTPS URL to the git repository
    :param ref: Branch, tag, or commit to checkout
    :return: Path to the local repository clone
    """
    # Create a unique directory name based on the repo URL
    repo_hash = hashlib.sha256(git_url.encode()).hexdigest()[:12]
    # Extract repo name for readability
    repo_name = git_url.rstrip('/').split('/')[-1].replace('.git', '')
    cache_key = f"{repo_name}-{repo_hash}"

    with _TEMPLATE_REPO_LOCK:
        if cache_key in _TEMPLATE_REPO_CACHE:
            repo_path = _TEMPLATE_REPO_CACHE[cache_key]
            if repo_path.exists():
                LOGGER.debug(f"Using cached template repo at {repo_path}")
                # Fetch latest and checkout the ref
                try:
                    exectools.cmd_assert(f'git -C {repo_path} fetch --all --prune', retries=3)
                    exectools.cmd_assert(f'git -C {repo_path} checkout {ref}', retries=3)
                    # If ref is a branch, pull latest
                    exectools.cmd_gather(f'git -C {repo_path} pull --ff-only 2>/dev/null || true')
                    return repo_path
                except Exception as e:
                    LOGGER.warning(f"Failed to update cached repo, will re-clone: {e}")
                    # Fall through to clone

        # Clone the repository with retries
        cache_dir = _get_template_cache_dir()
        repo_path = cache_dir / cache_key

        # Retry clone operation with deletion between attempts to handle race conditions
        max_retries = 3
        for attempt in range(max_retries):
            try:
                # Remove any existing directory to avoid "already exists" errors
                if repo_path.exists():
                    shutil.rmtree(repo_path, ignore_errors=True)

                LOGGER.info(f"Cloning template repo {git_url} to {repo_path} (attempt {attempt + 1}/{max_retries})")
                exectools.cmd_assert(f'git clone --no-single-branch {git_url} {repo_path}')
                exectools.cmd_assert(f'git -C {repo_path} checkout {ref}')
                break  # Success, exit retry loop
            except ChildProcessError as e:
                if attempt < max_retries - 1:
                    # Not the last attempt, wait and retry
                    LOGGER.warning(f"Clone attempt {attempt + 1} failed: {e}. Retrying in 5 seconds...")
                    time.sleep(5)
                    continue
                else:
                    # Last attempt failed, raise the error
                    LOGGER.error(f"All {max_retries} clone attempts failed for {git_url}")
                    raise

        _TEMPLATE_REPO_CACHE[cache_key] = repo_path
        return repo_path


API_VERSION = "appstudio.redhat.com/v1alpha1"
API_VERSION_V1BETA2 = "appstudio.redhat.com/v1beta2"
KIND_SNAPSHOT = "Snapshot"
KIND_COMPONENT = "Component"
KIND_APPLICATION = "Application"
K8S_NAME_MAX_LENGTH = 63
MINTMAKER_NAME_PREFIX = "mintmaker-"
KIND_RELEASE = "Release"
KIND_RELEASE_PLAN = "ReleasePlan"
KIND_INTEGRATION_TEST_SCENARIO = "IntegrationTestScenario"

DEFAULT_WAIT_HOURS_RELEASE = 5


@dataclass(frozen=True)
class MintMakerComponentSpec:
    """A public repository and branch that should have one MintMaker Component.

    ``candidate_names`` is the priority order used when creating a Component.
    An existing Component for the same repository and branch keeps its current name.
    """

    source_url: str
    revision: str
    candidate_names: tuple[str, ...]


def normalize_git_https_url(url: str) -> str:
    """Normalize a git remote to the https form used for public upstreams."""
    return art_util.convert_remote_git_to_https(url)


def _same_git_url(left: Optional[str], right: Optional[str]) -> bool:
    if not isinstance(left, str) or not isinstance(right, str) or not left or not right:
        return False
    return normalize_git_https_url(left) == normalize_git_https_url(right)


def _component_git_identity(data: dict) -> Optional[tuple[str, str]]:
    git = ((data.get("spec") or {}).get("source") or {}).get("git") or {}
    url = git.get("url")
    revision = git.get("revision")
    if not isinstance(url, str) or not url or not isinstance(revision, str) or not revision:
        return None
    return normalize_git_https_url(url), revision


class KonfluxClient:
    """
    KonfluxClient is a client for interacting with the Konflux API.
    """

    # https://konflux.pages.redhat.com/docs/users/getting-started/multi-platform-builds.html
    # The arch to Konflux VM name mapping. The specs for each of the VMs can be seen in the doc link shared above.
    SUPPORTED_ARCHES = {
        "x86_64": ["linux/x86_64"],
        "s390x": ["linux/s390x"],
        "ppc64le": ["linux/ppc64le"],
        "aarch64": ["linux/arm64"],
    }

    def __init__(
        self, default_namespace: str, config: Configuration, dry_run: bool = False, logger: logging.Logger = LOGGER
    ) -> None:
        self.api_client = ApiClient(configuration=config)
        self.dyn_client = DynamicClient(self.api_client)
        self.corev1_client = CoreV1Api(self.api_client)
        self.default_namespace = default_namespace
        self.dry_run = dry_run
        self._logger = logger
        self._config = config  # Store Configuration for watcher
        # In case of a network outage,  the client may hang indefinitely without raising any exception.
        # This is a workaround to set a timeout for the requests.
        # https://github.com/kubernetes-client/python/blob/master/examples/watch/timeout-settings.md
        self.request_timeout = 60 * 5  # 5 minutes
        # Cached per-invocation git-auth secret name (created once, reused for all PLRs)
        self._git_auth_secret_name: Optional[str] = None

    def verify_connection(self):
        try:
            self.corev1_client.get_api_resources(_request_timeout=self.request_timeout)
            self._logger.info("Successfully authenticated to the Kubernetes cluster.")
        except Exception as e:
            self._logger.error(f"Failed to authenticate to the Kubernetes cluster: {e}")
            raise

    async def ensure_git_auth_secret(self, namespace: Optional[str] = None, org: str = "openshift-priv") -> str:
        """Mint a GitHub App installation token and store it in a per-invocation
        Kubernetes Secret for use as a git-clone basic-auth credential.

        The secret is created once per KonfluxClient instance and reused for all
        PipelineRuns in the same doozer invocation — no contention between
        concurrent builds.

        Falls back to the static "pipelines-as-code-secret" when GitHub App
        credentials are not configured (GITHUB_APP_ID unset).

        :param namespace: Target namespace. Defaults to self.default_namespace.
        :param org: GitHub org whose installation token to mint.
                    Defaults to "openshift-priv" (where Konflux build sources live).
        :return: The secret name to wire into PipelineRun workspaces.
        """
        if self._git_auth_secret_name:
            return self._git_auth_secret_name

        if not os.environ.get("GITHUB_APP_ID"):
            self._logger.info("GITHUB_APP_ID not set; falling back to static pipelines-as-code-secret")
            return "pipelines-as-code-secret"

        namespace = namespace or self.default_namespace

        # Mint a short-lived installation token (valid ~1 hour).
        # A background refresh loop (token_refresh_loop) keeps the secret
        # up-to-date for PipelineRuns that sit in the Kueue queue longer than
        # the token's lifetime.
        token = await exectools.to_thread(get_github_app_token_for_org, org)

        # Nanosecond epoch avoids name collisions when multiple doozer
        # invocations start within the same second.  A human-readable
        # timestamp would need sanitising for k8s naming rules and still
        # risk collisions at second granularity, so raw nanoseconds are
        # the safest choice.  Use the helper below to decode:
        #   python3 -c "import datetime as d; print(d.datetime.fromtimestamp(<ns>/1e9, d.timezone.utc))"
        epoch_ns = time.time_ns()
        secret_name = f"{_GIT_AUTH_SECRET_PREFIX}{epoch_ns}"
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()

        secret = V1Secret(
            api_version="v1",
            kind="Secret",
            type="kubernetes.io/basic-auth",
            metadata=V1ObjectMeta(
                name=secret_name,
                namespace=namespace,
                labels={
                    _GIT_AUTH_SECRET_LABEL_KEY: _GIT_AUTH_SECRET_LABEL_VALUE,
                    _GIT_AUTH_GENERATED_BY_LABEL_KEY: _GIT_AUTH_GENERATED_BY_LABEL_VALUE,
                },
                annotations={
                    "art.openshift.io/created-at": now,
                    "art-jenkins-job-url": os.getenv("BUILD_URL", "n/a"),
                },
            ),
            # basic-auth secrets expect "username" and "password" keys
            data={
                "username": base64.b64encode(b"x-access-token").decode(),
                "password": base64.b64encode(token.encode()).decode(),
            },
        )

        if self.dry_run:
            self._logger.warning(f"[DRY RUN] Would have created git-auth Secret {namespace}/{secret_name}")
        else:
            await exectools.to_thread(
                self.corev1_client.create_namespaced_secret,
                namespace=namespace,
                body=secret,
                _request_timeout=self.request_timeout,
            )
            self._logger.info(f"Created git-auth Secret {namespace}/{secret_name}")

        self._git_auth_secret_name = secret_name
        return secret_name

    async def delete_git_auth_secret(self, namespace: Optional[str] = None) -> None:
        """Delete the transient git-auth secret created by this invocation.

        No-op when no transient secret was created (e.g. fallback to the static
        pipelines-as-code-secret).  A 404 from the API is silently ignored so
        that concurrent or repeated calls are safe.

        :param namespace: Target namespace. Defaults to self.default_namespace.
        """
        secret_name = self._git_auth_secret_name
        if not secret_name or not secret_name.startswith(_GIT_AUTH_SECRET_PREFIX):
            return

        namespace = namespace or self.default_namespace

        if self.dry_run:
            self._logger.warning(f"[DRY RUN] Would have deleted git-auth Secret {namespace}/{secret_name}")
        else:
            try:
                await exectools.to_thread(
                    self.corev1_client.delete_namespaced_secret,
                    name=secret_name,
                    namespace=namespace,
                    _request_timeout=self.request_timeout,
                )
                self._logger.info(f"Deleted git-auth Secret {namespace}/{secret_name}")
            except ApiException as e:
                if e.status == 404:
                    self._logger.debug(f"Secret {secret_name} already deleted by another process")
                else:
                    self._logger.warning(f"Failed to delete git-auth Secret {secret_name}: {e}")

        self._git_auth_secret_name = None

    async def refresh_git_auth_secret(self, namespace: Optional[str] = None, org: str = "openshift-priv") -> None:
        """Re-mint the GitHub App installation token and update the existing
        Kubernetes Secret in-place.

        This keeps the token valid for PipelineRuns that have been queued
        longer than the token's 1-hour lifetime. Tekton reads Secret data
        when the Pod is actually scheduled, so updating the Secret while a
        PipelineRun is Pending ensures the git-clone task gets a valid token.

        No-op when:
        - No transient secret was created (static fallback)
        - Running in dry-run mode

        :param namespace: Target namespace. Defaults to self.default_namespace.
        :param org: GitHub org whose installation token to mint.
        """
        secret_name = self._git_auth_secret_name
        if not secret_name or not secret_name.startswith(_GIT_AUTH_SECRET_PREFIX):
            return

        if self.dry_run:
            self._logger.warning(f"[DRY RUN] Would have refreshed git-auth Secret {secret_name}")
            return

        namespace = namespace or self.default_namespace

        token = await exectools.to_thread(get_github_app_token_for_org, org)
        now = datetime.datetime.now(datetime.timezone.utc).isoformat()

        try:
            existing = await exectools.to_thread(
                self.corev1_client.read_namespaced_secret,
                name=secret_name,
                namespace=namespace,
                _request_timeout=self.request_timeout,
            )
            existing.data["password"] = base64.b64encode(token.encode()).decode()
            existing.metadata.annotations["art.openshift.io/created-at"] = now
            await exectools.to_thread(
                self.corev1_client.replace_namespaced_secret,
                name=secret_name,
                namespace=namespace,
                body=existing,
                _request_timeout=self.request_timeout,
            )
            self._logger.info(f"Refreshed git-auth Secret {namespace}/{secret_name}")
        except ApiException as e:
            if e.status == 404:
                self._logger.debug(f"Secret {secret_name} already deleted; skipping refresh")
                self._git_auth_secret_name = None
            else:
                raise

    async def token_refresh_loop(
        self,
        namespace: Optional[str] = None,
        org: str = "openshift-priv",
        interval_seconds: int = 45 * 60,
    ) -> None:
        """Periodically refresh the transient git-auth secret.

        Runs until cancelled. Intended to be launched as an asyncio task
        alongside PipelineRun build tasks so that the token stays valid
        for jobs queued longer than the 1-hour token lifetime.

        :param namespace: Target namespace. Defaults to self.default_namespace.
        :param org: GitHub org whose installation token to mint.
        :param interval_seconds: Seconds between refreshes (default 45 min).
        """
        while True:
            await asyncio.sleep(interval_seconds)
            try:
                await self.refresh_git_auth_secret(namespace=namespace, org=org)
            except Exception as exc:
                self._logger.warning(f"Failed to refresh git-auth secret (will retry next cycle): {exc}")

    async def cleanup_stale_git_auth_secrets(self, namespace: Optional[str] = None, max_age_hours: int = 24) -> None:
        """Delete transient git-auth secrets older than *max_age_hours*.

        Safe to call from concurrent doozer invocations: if two jobs race to
        delete the same secret the loser simply gets a 404, which is ignored.

        :param namespace: Target namespace. Defaults to self.default_namespace.
        :param max_age_hours: Secrets older than this are deleted.
        """
        namespace = namespace or self.default_namespace
        label_selector = (
            f"{_GIT_AUTH_SECRET_LABEL_KEY}={_GIT_AUTH_SECRET_LABEL_VALUE},"
            f"{_GIT_AUTH_GENERATED_BY_LABEL_KEY}={_GIT_AUTH_GENERATED_BY_LABEL_VALUE}"
        )

        secrets = await exectools.to_thread(
            self.corev1_client.list_namespaced_secret,
            namespace=namespace,
            label_selector=label_selector,
            _request_timeout=self.request_timeout,
        )

        cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=max_age_hours)

        for secret in secrets.items:
            created = secret.metadata.creation_timestamp
            if created and created >= cutoff:
                continue

            if self.dry_run:
                self._logger.warning(f"[DRY RUN] Would have deleted stale git-auth Secret {secret.metadata.name}")
                continue

            try:
                await exectools.to_thread(
                    self.corev1_client.delete_namespaced_secret,
                    name=secret.metadata.name,
                    namespace=namespace,
                    _request_timeout=self.request_timeout,
                )
                self._logger.info(f"Deleted stale git-auth Secret {secret.metadata.name}")
            except ApiException as e:
                # Another concurrent invocation may have already deleted it
                if e.status == 404:
                    self._logger.debug(f"Secret {secret.metadata.name} already deleted by another process")
                else:
                    self._logger.warning(f"Failed to delete stale Secret {secret.metadata.name}: {e}")

    @staticmethod
    def _reconstruct_kubeconfig_from_flat(flat: str) -> dict:
        """Reconstruct a kubeconfig dict from a single-line (newline-stripped) string.

        ExternalSecrets can strip newlines from Vault values, producing a flat string that is
        not valid YAML. Extract key fields via regex and build a minimal kubeconfig dict.
        """
        server = re.search(r'server:\s+(\S+)', flat)
        token = re.search(r'token:\s+(\S+)', flat)
        ca_data = re.search(r'certificate-authority-data:\s+(\S+)', flat)
        namespace = re.search(r'namespace:\s+(\S+)', flat)
        if not server or not token:
            raise ValueError("Cannot reconstruct kubeconfig: missing server or token field")
        cluster: dict = {'server': server.group(1)}
        if ca_data:
            cluster['certificate-authority-data'] = ca_data.group(1)
        return {
            'apiVersion': 'v1',
            'kind': 'Config',
            'clusters': [{'cluster': cluster, 'name': 'cluster'}],
            'contexts': [
                {
                    'context': {
                        'cluster': 'cluster',
                        'namespace': namespace.group(1) if namespace else 'default',
                        'user': 'user',
                    },
                    'name': 'context',
                }
            ],
            'current-context': 'context',
            'users': [{'name': 'user', 'user': {'token': token.group(1)}}],
        }

    @staticmethod
    def from_kubeconfig(
        default_namespace: str,
        config_file: Optional[str],
        context: Optional[str],
        dry_run: bool = False,
        logger: logging.Logger | None = None,
    ) -> "KonfluxClient":
        """Create a KonfluxClient from a kubeconfig file.

        :param config_file: The path to the kubeconfig file.
        :param context: The context to use.
        :param default_namespace: The default namespace.
        :param dry_run: Whether to run in dry-run mode.
        :param logger: The logger.
        :return: The KonfluxClient.
        """
        cfg = Configuration()
        temp_file = None
        try:
            actual_config_file = config_file
            if config_file and os.path.exists(config_file):
                with open(config_file) as f:
                    content = f.read()
                try:
                    yaml.load(content)
                except Exception:
                    # File is not valid YAML (e.g., newlines stripped by ExternalSecrets/Vault).
                    # Reconstruct a proper kubeconfig from the flat string.
                    kubeconfig = KonfluxClient._reconstruct_kubeconfig_from_flat(content)
                    with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as tmp:
                        yaml.dump(kubeconfig, tmp)
                        temp_file = tmp.name
                    actual_config_file = temp_file
            config.load_kube_config(
                config_file=actual_config_file, context=context, persist_config=False, client_configuration=cfg
            )
        finally:
            if temp_file and os.path.exists(temp_file):
                os.unlink(temp_file)
        return KonfluxClient(default_namespace=default_namespace, config=cfg, dry_run=dry_run, logger=logger or LOGGER)

    @alru_cache
    async def _get_api(self, api_version: str, kind: str):
        """Get the API object for the given API version and kind.

        :param api_version: The API version.
        :param kind: The kind.
        :return: The API object.
        """
        api = await exectools.to_thread(
            self.dyn_client.resources.get,
            api_version=api_version,
            kind=kind,
        )
        return api

    async def _get_corev1(self):
        return self.corev1_client

    def _extract_manifest_metadata(self, manifest: dict):
        """Extract the metadata from a manifest.

        :param manifest: The manifest.
        :return: The API version, kind, name, and namespace.
        """
        api_version = manifest["apiVersion"]
        kind = manifest["kind"]
        name = manifest["metadata"].get("name")
        namespace = manifest["metadata"].get("namespace", self.default_namespace)
        return api_version, kind, name, namespace

    async def _get(self, api_version: str, kind: str, name: str, namespace: Optional[str] = None, strict: bool = True):
        """Get a resource by name and namespace.

        :param api_version: The API version.
        :param kind: The kind.
        :param name: The name of the resource.
        :param namespace: The namespace of the resource.
        :param strict: Whether to raise an exception if the resource is not found.
        :return: The resource.
        """
        api = await self._get_api(api_version, kind)
        resource = None
        try:
            resource = await exectools.to_thread(
                api.get, name=name, namespace=namespace or self.default_namespace, _request_timeout=self.request_timeout
            )
        except exceptions.NotFoundError:
            if strict:
                raise
        return resource

    async def list_releases(self, namespace: Optional[str] = None) -> list[resource.ResourceInstance]:
        """List Konflux Release resources in a namespace.

        Args:
            namespace: Namespace to inspect. Defaults to the client's namespace.

        Returns:
            Release resources returned by the Kubernetes API.
        """
        api = await self._get_api(API_VERSION, KIND_RELEASE)
        resources = await exectools.to_thread(
            api.get,
            namespace=namespace or self.default_namespace,
            _request_timeout=self.request_timeout,
        )
        return list(resources.items)

    async def list_components(self, namespace: Optional[str] = None) -> list[resource.ResourceInstance]:
        """List Konflux Component resources in a namespace.

        Args:
            namespace: Namespace to inspect. Defaults to the client's namespace.

        Returns:
            Component resources returned by the Kubernetes API.
        """
        api = await self._get_api(API_VERSION, KIND_COMPONENT)
        resources = await exectools.to_thread(
            api.get,
            namespace=namespace or self.default_namespace,
            _request_timeout=self.request_timeout,
        )
        return list(resources.items)

    @alru_cache
    async def _get__caching(
        self, api_version: str, kind: str, name: str, namespace: Optional[str] = None, strict: bool = True
    ):
        """Get a resource by name and namespace, with caching.

        :param api_version: The API version.
        :param kind: The kind.
        :param name: The name of the resource.
        :param namespace: The namespace of the resource.
        :param strict: Whether to raise an exception if the resource is not found.
        :return: The resource.
        """
        return await self._get(api_version, kind, name, namespace, strict)

    async def _create(self, manifest: dict, **kwargs):
        """Create a resource.

        :param manifest: The manifest.
        :param kwargs: Additional keyword arguments to pass to the API.
        :return: The resource.
        """
        api_version, kind, name, namespace = self._extract_manifest_metadata(manifest)
        api = await self._get_api(api_version, kind)
        if self.dry_run:
            self._logger.warning(f"[DRY RUN] Would have created {api_version}/{kind} {namespace}/{name}")
            return resource.ResourceInstance(self.dyn_client, manifest)
        self._logger.info(f"Creating {api_version}/{kind} {namespace}/{name or '<dynamic>'}...")
        new = await exectools.to_thread(
            api.create, namespace=namespace, body=manifest, _request_timeout=self.request_timeout, **kwargs
        )
        new = cast(resource.ResourceInstance, new)
        api_version, kind, name, namespace = self._extract_manifest_metadata(new.to_dict())
        self._logger.info(f"Created {api_version}/{kind} {namespace}/{name}")
        return new

    async def _patch(self, manifest: dict):
        """Patch a resource.

        :param manifest: The manifest.
        :return: The resource.
        """
        api_version, kind, name, namespace = self._extract_manifest_metadata(manifest)
        api = await self._get_api(api_version, kind)
        if self.dry_run:
            self._logger.warning(f"[DRY RUN] Would have patched {api_version}/{kind} {namespace}/{name}")
            return resource.ResourceInstance(self.dyn_client, manifest)
        self._logger.info(f"Patching {api_version}/{kind} {namespace}/{name}")
        new = await exectools.to_thread(
            api.patch,
            body=manifest,
            namespace=namespace,
            content_type="application/merge-patch+json",
            _request_timeout=self.request_timeout,
        )
        new = cast(resource.ResourceInstance, new)
        api_version, kind, name, namespace = self._extract_manifest_metadata(new.to_dict())
        self._logger.info(f"Patched {api_version}/{kind} {namespace}/{name}")
        return new

    async def _replace(self, manifest: dict):
        """Replace a resource.

        :param manifest: The manifest.
        :return: The resource.
        """
        api_version, kind, name, namespace = self._extract_manifest_metadata(manifest)
        api = await self._get_api(api_version, kind)
        if self.dry_run:
            self._logger.warning(f"[DRY RUN] Would have replaced {api_version}/{kind} {namespace}/{name}")
            return resource.ResourceInstance(self.dyn_client, manifest)
        self._logger.info(f"Replacing {api_version}/{kind} {namespace}/{name}")
        new = await exectools.to_thread(
            api.replace, body=manifest, namespace=namespace, _request_timeout=self.request_timeout
        )
        new = cast(resource.ResourceInstance, new)
        api_version, kind, name, namespace = self._extract_manifest_metadata(new.to_dict())
        self._logger.info(f"Replaced {api_version}/{kind} {namespace}/{name}")
        return new

    async def _delete(self, api_version: str, kind: str, name: str, namespace: str):
        """Delete a resource.

        :param api_version: The API version.
        :param kind: The kind.
        :param name: The name of the resource.
        :param namespace: The namespace of the resource.
        """
        api = await self._get_api(api_version, kind)
        if self.dry_run:
            self._logger.warning(f"[DRY RUN] Would have deleted {api_version}/{kind} {namespace}/{name}")
            return
        self._logger.info(f"Deleting {api_version}/{kind} {namespace}/{name}")
        await exectools.to_thread(api.delete, name=name, namespace=namespace, _request_timeout=self.request_timeout)
        self._logger.info(f"Deleted {api_version}/{kind} {namespace}/{name}")

    async def _create_or_patch(self, manifest: dict):
        """Create or patch a resource.

        :param manifest: The manifest.
        :return: The resource.
        """
        api_version, kind, name, namespace = self._extract_manifest_metadata(manifest)
        resource = await self._get(api_version, kind, name, namespace, strict=False)
        if not resource:
            try:
                return await self._create(manifest)
            except exceptions.ConflictError as e:
                if "already exists" in e.summary():
                    # This indicates this resource has been created by another process; ignore the error
                    LOGGER.debug(
                        "Error creating %s/%s %s/%s because it already exists; ignoring",
                        api_version,
                        kind,
                        namespace,
                        name,
                    )
                    return await self._get(api_version, kind, name, namespace, strict=True)
                raise
        return await self._patch(manifest)

    async def _create_or_replace(self, manifest: dict):
        """Create or replace a resource.

        :param manifest: The manifest.
        :return: The resource.
        """
        api_version, kind, name, namespace = self._extract_manifest_metadata(manifest)
        resource = await self._get(api_version, kind, name, namespace, strict=False)
        if not resource:
            return await self._create(manifest)
        if not manifest.get("metadata", {}).get("resourceVersion"):
            # resourceVersion is required for replace
            manifest.setdefault("metadata", {})["resourceVersion"] = resource.metadata.resourceVersion
        while True:
            try:
                return await self._replace(manifest)
            except exceptions.ConflictError:
                # If the resource has changed since we fetched it, retry
                resource = await self._get(api_version, kind, name, namespace, strict=False)
                manifest["metadata"]["resourceVersion"] = resource.metadata.resourceVersion
                continue

    @staticmethod
    def _new_application(name: str, display_name: str) -> dict:
        obj = {
            "apiVersion": API_VERSION,
            "kind": KIND_APPLICATION,
            "metadata": {
                "name": name,
            },
            "spec": {
                "displayName": display_name,
                "appModelRepository": {"url": ""},
                "gitOpsRepository": {"url": ""},
            },
        }
        return obj

    async def get_application(self, name: str, strict: bool = True) -> Optional[resource.ResourceInstance]:
        """Get an application by name.

        :param name: The name of the application.
        :param strict: Whether to raise an exception if the application is not found.
        :return: The application resource, or None if not found.
        :raises exceptions.NotFoundError: If the application is not found and strict is True.
        """
        try:
            return await self._get(API_VERSION, KIND_APPLICATION, name, strict=strict)
        except exceptions.NotFoundError as e:
            if strict:
                raise e
            return None

    async def get_application__caching(self, name: str, strict: bool = True) -> Optional[resource.ResourceInstance]:
        """Get an application by name with caching.

        :param name: The name of the application.
        :param strict: Whether to raise an exception if the application is not found.
        :return: The application resource, or None if not found.
        :raises exceptions.NotFoundError: If the application is not found and strict is True.
        """
        return await self._get__caching(API_VERSION, KIND_APPLICATION, name, strict=strict)

    async def ensure_application(self, name: str, display_name: str) -> resource.ResourceInstance:
        application = self._new_application(name, display_name)
        return await self._create_or_patch(application)

    @staticmethod
    def _new_component(
        name: str,
        application: str,
        component_name: str,
        image_repo: Optional[str],
        source_url: Optional[str],
        revision: Optional[str],
    ) -> dict:
        obj = {
            "apiVersion": API_VERSION,
            "kind": KIND_COMPONENT,
            "metadata": {
                "name": name,
                "annotations": {
                    "build.appstudio.openshift.io/pipeline": '{"name":"docker-build-multi-platform-oci-ta","bundle":"latest"}',
                    # will raise PRs to upstream repos (openshift-priv) if this is not set to false
                    "build.appstudio.openshift.io/status": '{"pac":{"state":"disabled"}}',
                    # "build.appstudio.openshift.io/request": "configure-pac",
                    # https://gitlab.cee.redhat.com/konflux/docs/users/-/blob/main/topics/mintmaker/user.md#offboarding-a-repository
                    "mintmaker.appstudio.redhat.com/disabled": "true",
                },
            },
            "spec": {
                "application": application,
                "componentName": component_name,
                "source": {
                    "git": {
                        "url": source_url,
                        "revision": revision,
                    },
                },
            },
        }
        if image_repo:
            obj["spec"]["containerImage"] = image_repo
        if source_url:
            obj["spec"].setdefault("source", {}).setdefault("git", {})["url"] = source_url
        if revision:
            obj["spec"].setdefault("source", {}).setdefault("git", {})["revision"] = revision
        return obj

    async def get_component(self, name: str, strict: bool = True) -> Optional[resource.ResourceInstance]:
        """Get a component by name.

        :param name: The name of the component.
        :param strict: Whether to raise an exception if the component is not found.
        :return: The component resource, or None if not found.
        :raises exceptions.NotFoundError: If the component is not found and strict is True.
        """
        try:
            return await self._get(API_VERSION, KIND_COMPONENT, name, strict=strict)
        except exceptions.NotFoundError as e:
            if strict:
                raise e
            return None

    async def get_component__caching(self, name: str, strict: bool = True) -> Optional[resource.ResourceInstance]:
        """Get a component by name with caching.

        :param name: The name of the component.
        :param strict: Whether to raise an exception if the component is not found.
        :return: The component resource, or None if not found.
        :raises exceptions.NotFoundError: If the component is not found and strict is True.
        """
        return await self._get__caching(API_VERSION, KIND_COMPONENT, name, strict=strict)

    @staticmethod
    def _component_matches(
        existing: resource.ResourceInstance,
        application: str,
        component_name: str,
        image_repo: Optional[str],
        source_url: Optional[str],
        revision: Optional[str],
    ) -> bool:
        """Return True if the existing component already has the desired spec values.

        Only spec fields are compared. Annotations are intentionally excluded because
        Konflux controllers (e.g. the PaC controller) may extend annotation values with
        extra metadata after creation, causing spurious mismatches and unnecessary replaces.
        """
        existing_dict = existing.to_dict()
        spec = existing_dict.get("spec", {})
        if spec.get("application") != application:
            return False
        if spec.get("componentName") != component_name:
            return False
        if image_repo and spec.get("containerImage") != image_repo:
            return False
        git = spec.get("source", {}).get("git", {})
        if source_url and git.get("url") != source_url:
            return False
        if revision and git.get("revision") != revision:
            return False
        return True

    async def ensure_component(
        self,
        name: str,
        application: str,
        component_name: str,
        image_repo: Optional[str],
        source_url: Optional[str],
        revision: Optional[str],
    ) -> resource.ResourceInstance:
        existing = await self.get_component(name, strict=False)
        if existing and self._component_matches(
            existing, application, component_name, image_repo, source_url, revision
        ):
            return existing
        # Konflux's admission webhook forbids changing spec.source.git.url via
        # a PUT/replace.  When the source URL changed we must delete the old
        # Component first so _create_or_replace creates a brand-new one.
        if existing and source_url:
            existing_url = existing.to_dict().get("spec", {}).get("source", {}).get("git", {}).get("url")
            if existing_url != source_url:
                existing_meta = existing.to_dict().get("metadata", {})
                comp_name = existing_meta.get("name", name)
                comp_ns = existing_meta.get("namespace", self.default_namespace)
                self._logger.info(
                    "Source URL changed for component %s (%s -> %s); deleting before recreate",
                    comp_name,
                    existing_url,
                    source_url,
                )
                await KonfluxClient._delete_component_and_wait(self, comp_name, comp_ns)
        component = self._new_component(name, application, component_name, image_repo, source_url, revision)
        return await self._create_or_replace(component)

    async def _wait_for_component_absence(self, name: str) -> None:
        """Wait until a Component is gone.

        Finalizers keep a deleted object visible. Creating or replacing it during
        that window observes the terminating object.
        """
        if self.dry_run:
            return
        namespace = self.default_namespace
        for _ in range(60):
            if await self.get_component(name, strict=False) is None:
                return
            await asyncio.sleep(1)
        raise TimeoutError(f"Component {namespace}/{name} still present 60 s after deletion")

    async def _delete_component_and_wait(self, name: str, namespace: str) -> None:
        """Delete a Component and wait until finalizers have removed it."""
        await self._delete(API_VERSION, KIND_COMPONENT, name, namespace)
        await KonfluxClient._wait_for_component_absence(self, name)

    @staticmethod
    def _mintmaker_application(existing: resource.ResourceInstance) -> Optional[str]:
        return (existing.to_dict().get("spec") or {}).get("application")

    @staticmethod
    def _mintmaker_is_terminating(existing: resource.ResourceInstance) -> bool:
        return bool((existing.to_dict().get("metadata") or {}).get("deletionTimestamp"))

    @staticmethod
    def _mintmaker_name_collision(name: str, existing: resource.ResourceInstance) -> str:
        owner = (existing.to_dict().get("spec") or {}).get("application")
        return (
            f"MintMaker component name '{name}' is already used by Application {owner!r}. "
            "Set 'konflux.component.name_override' so the mintmaker- prefixed name is unique."
        )

    @staticmethod
    def _new_mintmaker_component(name: str, application: str, source_url: str, revision: str) -> dict:
        """Component manifest for MintMaker.

        Pipelines-as-Code stays disabled so Konflux does not write .tekton files
        into the public repository. The docker-build pipeline annotation, the
        MintMaker disabled annotation, and containerImage are omitted. The
        Component is not added to a ReleasePlan.
        """
        return {
            "apiVersion": API_VERSION,
            "kind": KIND_COMPONENT,
            "metadata": {
                "name": name,
                "annotations": {
                    "build.appstudio.openshift.io/status": '{"pac":{"state":"disabled"}}',
                },
            },
            "spec": {
                "application": application,
                "componentName": name,
                "source": {
                    "git": {
                        "url": source_url,
                        "revision": revision,
                    },
                },
            },
        }

    @staticmethod
    def _mintmaker_component_matches(
        existing: resource.ResourceInstance,
        application: str,
        name: str,
        source_url: str,
        revision: str,
    ) -> bool:
        """Return True when the existing MintMaker Component already has the desired spec.

        Annotations are ignored because Konflux controllers extend them after creation.
        """
        spec = existing.to_dict().get("spec") or {}
        if spec.get("application") != application:
            return False
        if spec.get("componentName") != name:
            return False
        git = (spec.get("source") or {}).get("git") or {}
        if not _same_git_url(git.get("url"), source_url):
            return False
        if git.get("revision") != revision:
            return False
        return True

    async def ensure_mintmaker_component(
        self,
        name: str,
        application: str,
        source_url: str,
        revision: str,
    ) -> resource.ResourceInstance:
        """Create or reuse a MintMaker Component pointed at a public repository and branch.

        A repeated call with the same spec returns the existing Component.
        Konflux forbids changing ``spec.source.git.url`` via replace, so a URL
        change deletes the Component and creates it again. Equivalent https URLs
        keep the stored string so a trailing ``.git`` does not force a recreate.
        """
        if len(name) > K8S_NAME_MAX_LENGTH:
            raise ValueError(f"MintMaker component name '{name}' is {len(name)} chars, exceeding the 63-char limit.")
        source_url = normalize_git_https_url(source_url)
        for attempt in range(2):
            existing = await self.get_component(name, strict=False)
            if existing and KonfluxClient._mintmaker_is_terminating(existing):
                if KonfluxClient._mintmaker_application(existing) != application:
                    raise ValueError(KonfluxClient._mintmaker_name_collision(name, existing))
                self._logger.info("MintMaker component %s is terminating; waiting before recreate", name)
                await KonfluxClient._wait_for_component_absence(self, name)
                existing = None
            if existing:
                if KonfluxClient._mintmaker_application(existing) != application:
                    raise ValueError(KonfluxClient._mintmaker_name_collision(name, existing))
                existing_url = existing.to_dict().get("spec", {}).get("source", {}).get("git", {}).get("url")
                if _same_git_url(existing_url, source_url):
                    source_url = existing_url
                elif existing_url:
                    existing_meta = existing.to_dict().get("metadata", {})
                    comp_name = existing_meta.get("name", name)
                    comp_ns = existing_meta.get("namespace", self.default_namespace)
                    self._logger.info(
                        "Source URL changed for MintMaker component %s (%s -> %s); deleting before recreate",
                        comp_name,
                        existing_url,
                        source_url,
                    )
                    await KonfluxClient._delete_component_and_wait(self, comp_name, comp_ns)
                    existing = None
            if existing and KonfluxClient._mintmaker_component_matches(
                existing, application, name, source_url, revision
            ):
                return existing
            component = self._new_mintmaker_component(name, application, source_url, revision)
            try:
                return await KonfluxClient._create_or_replace_mintmaker_component(self, component, application)
            except exceptions.ConflictError as exc:
                summary = exc.summary() if hasattr(exc, "summary") else ""
                if attempt == 0 and "already exists" in str(summary):
                    self._logger.info("MintMaker component %s was created concurrently; rechecking it", name)
                    continue
                raise
        raise RuntimeError(f"MintMaker component {name} was not created")

    async def _create_or_replace_mintmaker_component(self, manifest: dict, application: str):
        """Create or replace a MintMaker Component without taking another Application's name.

        ``_create_or_replace`` replaces whatever object it finds. A Component
        created for another Application between the caller's lookup and this
        fetch must be rejected before that replace.
        """
        api_version, kind, name, namespace = KonfluxClient._extract_manifest_metadata(self, manifest)

        def reject_foreign(existing):
            if KonfluxClient._mintmaker_application(existing) != application:
                raise ValueError(KonfluxClient._mintmaker_name_collision(name, existing))

        existing = await self._get(api_version, kind, name, namespace, strict=False)
        if not existing:
            try:
                return await self._create(manifest)
            except exceptions.ConflictError as exc:
                summary = exc.summary() if hasattr(exc, "summary") else ""
                if "already exists" not in str(summary):
                    raise
                existing = await self._get(api_version, kind, name, namespace, strict=False)
                if existing:
                    reject_foreign(existing)
                raise
        reject_foreign(existing)
        if not manifest.get("metadata", {}).get("resourceVersion"):
            manifest.setdefault("metadata", {})["resourceVersion"] = existing.metadata.resourceVersion
        while True:
            try:
                return await self._replace(manifest)
            except exceptions.ConflictError:
                existing = await self._get(api_version, kind, name, namespace, strict=False)
                if not existing:
                    raise
                reject_foreign(existing)
                manifest["metadata"]["resourceVersion"] = existing.metadata.resourceVersion

    async def reconcile_mintmaker_components(
        self,
        application: str,
        components: Sequence[MintMakerComponentSpec],
    ) -> None:
        """Keep one MintMaker Component per requested repository and branch.

        Components in ``application`` whose repository and branch are no longer
        requested are deleted. A requested pair that already has a Component keeps
        that Component's name. Components in other Applications are left in place.
        """
        if not application.startswith(MINTMAKER_NAME_PREFIX):
            raise ValueError(
                f"MintMaker application name must start with {MINTMAKER_NAME_PREFIX!r}, got {application!r}"
            )
        if len(application) > K8S_NAME_MAX_LENGTH:
            raise ValueError(
                f"MintMaker application name '{application}' is {len(application)} chars, exceeding the 63-char limit."
            )

        if components:
            await self.ensure_application(application, application)
        else:
            existing_app = await self.get_application(application, strict=False)
            if existing_app is None:
                self._logger.info("MintMaker application %s is absent; nothing to remove", application)
                return

        by_pair: dict[Optional[tuple[str, str]], list[tuple[str, str]]] = {}
        foreign_names: set[str] = set()
        for component in await self.list_components():
            data = component.to_dict() if hasattr(component, "to_dict") else dict(component)
            spec = data.get("spec") or {}
            meta = data.get("metadata") or {}
            name = meta.get("name")
            if not name:
                continue
            if spec.get("application") != application:
                foreign_names.add(name)
                continue
            namespace = meta.get("namespace") or self.default_namespace
            by_pair.setdefault(_component_git_identity(data), []).append((name, namespace))

        claimed: set[str] = set()
        planned: list[tuple[str, str, str]] = []
        unmatched: list[MintMakerComponentSpec] = []
        for component in components:
            pair = (normalize_git_https_url(component.source_url), component.revision)
            available = [name for name, _namespace in by_pair.get(pair, []) if name not in claimed]
            if not available:
                unmatched.append(component)
                continue
            preferred = next((name for name in component.candidate_names if name in available), None)
            chosen = preferred or sorted(available)[0]
            claimed.add(chosen)
            planned.append((chosen, pair[0], pair[1]))

        for component in unmatched:
            pair = (normalize_git_https_url(component.source_url), component.revision)
            chosen = next(
                (name for name in component.candidate_names if name not in claimed and name not in foreign_names),
                None,
            )
            if chosen is None:
                if not component.candidate_names:
                    raise ValueError(
                        f"MintMaker component for {pair[0]}@{pair[1]} exceeds the 63-char limit and has no "
                        "existing Component. Set 'konflux.component.name_override' so the mintmaker- prefixed "
                        "name fits in 63 characters."
                    )
                raise ValueError(
                    f"No available MintMaker component name for {pair[0]}@{pair[1]}. "
                    "Set 'konflux.component.name_override' so the mintmaker- prefixed name is unique "
                    "and within 63 characters."
                )
            claimed.add(chosen)
            planned.append((chosen, pair[0], pair[1]))

        for _pair, entries in by_pair.items():
            for name, namespace in entries:
                if name in claimed:
                    continue
                self._logger.info("Deleting MintMaker component %s/%s", namespace, name)
                try:
                    await self._delete(API_VERSION, KIND_COMPONENT, name, namespace)
                except exceptions.NotFoundError:
                    self._logger.info("MintMaker component %s/%s is already absent", namespace, name)

        for name, source_url, revision in planned:
            await self.ensure_mintmaker_component(
                name=name,
                application=application,
                source_url=source_url,
                revision=revision,
            )

    @staticmethod
    def _new_integration_test_scenario(
        name: str,
        application_name: str,
        application_uid: str,
        policy_configuration: str,
        ec_pipeline_url: str = KONFLUX_EC_PIPELINE_GIT_URL,
        ec_pipeline_revision: str = KONFLUX_EC_PIPELINE_REVISION,
        ec_pipeline_path: str = KONFLUX_EC_PIPELINE_PATH,
    ) -> dict:
        """Create an IntegrationTestScenario manifest for enterprise-contract verification.

        :param name: The name of the ITS resource.
        :param application_name: The application name.
        :param application_uid: The UID of the Application resource (for ownerReference).
        :param policy_configuration: The EC policy configuration (e.g. rhtap-releng-tenant/registry-ocp-art-stage).
        :param ec_pipeline_url: The git URL for the EC pipeline.
        :param ec_pipeline_revision: The git revision for the EC pipeline.
        :param ec_pipeline_path: The path to the EC pipeline in the git repo.
        :return: The ITS manifest dict.
        """
        return {
            "apiVersion": API_VERSION_V1BETA2,
            "kind": KIND_INTEGRATION_TEST_SCENARIO,
            "metadata": {
                "name": name,
                "labels": {
                    "test.appstudio.openshift.io/optional": "true",
                },
                "annotations": {
                    "test.appstudio.openshift.io/kind": "enterprise-contract",
                },
                "ownerReferences": [
                    {
                        "apiVersion": API_VERSION,
                        "kind": KIND_APPLICATION,
                        "name": application_name,
                        "uid": application_uid,
                    }
                ],
            },
            "spec": {
                "application": application_name,
                "contexts": [
                    {
                        "name": "disabled",
                        "description": "disables the execution of the given integration test "
                        "if it's the only context that's defined",
                    },
                ],
                "params": [
                    {"name": "POLICY_CONFIGURATION", "value": policy_configuration},
                    {"name": "SINGLE_COMPONENT", "value": "true"},
                ],
                "resolverRef": {
                    "resolver": "git",
                    "params": [
                        {"name": "url", "value": ec_pipeline_url},
                        {"name": "revision", "value": ec_pipeline_revision},
                        {"name": "pathInRepo", "value": ec_pipeline_path},
                    ],
                    "resourceKind": "pipeline",
                },
            },
        }

    async def ensure_integration_test_scenario(
        self,
        name: str,
        application_name: str,
        policy_configuration: str,
    ) -> resource.ResourceInstance:
        """Ensure an IntegrationTestScenario exists for the given application.

        Creates or patches the ITS resource idempotently. Safe for concurrent calls.

        :param name: The name of the ITS resource.
        :param application_name: The application name.
        :param policy_configuration: The EC policy configuration.
        :return: The ITS resource.
        """
        app = await self.get_application(application_name, strict=True)
        application_uid = app.metadata.uid

        its = self._new_integration_test_scenario(
            name=name,
            application_name=application_name,
            application_uid=application_uid,
            policy_configuration=policy_configuration,
        )
        return await self._create_or_patch(its)

    async def get_integration_test_scenario(
        self,
        name: str,
        namespace: Optional[str] = None,
        strict: bool = True,
    ) -> Optional[resource.ResourceInstance]:
        """Get an existing IntegrationTestScenario without modifying it."""
        return await self._get(
            API_VERSION_V1BETA2,
            KIND_INTEGRATION_TEST_SCENARIO,
            name,
            namespace=namespace,
            strict=strict,
        )

    async def validate_integration_test_scenarios(
        self,
        scenario_names: Sequence[str],
        application_name: str,
        namespace: Optional[str] = None,
    ) -> set[str]:
        """Validate configured custom ITS resources and return the release-blocking scenario names."""
        if self.dry_run:
            self._logger.warning(
                "[DRY RUN] Would have validated custom IntegrationTestScenarios for application %s: %s",
                application_name,
                ", ".join(scenario_names),
            )
            return set()

        blocking_scenario_names = set()
        for scenario_name in scenario_names:
            scenario = await self.get_integration_test_scenario(
                scenario_name,
                namespace=namespace,
                strict=True,
            )
            scenario_dict = scenario.to_dict()
            actual_application = scenario_dict.get("spec", {}).get("application")
            if actual_application != application_name:
                raise ValueError(
                    f"IntegrationTestScenario {scenario_name!r} belongs to application "
                    f"{actual_application!r}, expected {application_name!r}"
                )
            contexts = scenario_dict.get("spec", {}).get("contexts", [])
            context_names = {context.get("name") for context in contexts if isinstance(context, dict)}
            if context_names != {"disabled"}:
                raise ValueError(
                    f"IntegrationTestScenario {scenario_name!r} must use only the 'disabled' context "
                    "for explicit ART triggering"
                )
            optional_label = (
                scenario_dict.get("metadata", {}).get("labels", {}).get("test.appstudio.openshift.io/optional")
            )
            if optional_label == "false":
                blocking_scenario_names.add(scenario_name)
                self._logger.info(
                    "Custom IntegrationTestScenario %s is release-blocking",
                    scenario_name,
                )
            else:
                self._logger.info(
                    "Custom IntegrationTestScenario %s is optional and will not block the build",
                    scenario_name,
                )

        return blocking_scenario_names

    @staticmethod
    def _new_custom_integration_test_snapshot(
        namespace: str,
        application_name: str,
        component_name: str,
        image_pullspec: str,
        source_url: str,
        commit_sha: str,
        annotations: Dict[str, str],
    ) -> dict:
        """Create a single-component Snapshot manifest for explicitly triggered integration tests."""
        application_prefix = art_util.normalize_k8s_dns_label(application_name, max_length=43)
        return {
            "apiVersion": API_VERSION,
            "kind": KIND_SNAPSHOT,
            "metadata": {
                "generateName": f"{application_prefix}-art-its-",
                "namespace": namespace,
                "labels": {
                    "appstudio.openshift.io/application": application_name,
                    "appstudio.openshift.io/component": component_name,
                    "art.openshift.io/custom-its": "true",
                },
                "annotations": dict(annotations),
            },
            "spec": {
                "application": application_name,
                "components": [
                    {
                        "name": component_name,
                        "containerImage": image_pullspec,
                        "source": {"git": {"url": source_url, "revision": commit_sha}},
                    }
                ],
            },
        }

    @staticmethod
    def _snapshot_test_statuses(snapshot: resource.ResourceInstance) -> Dict[str, dict]:
        annotation = (
            snapshot.to_dict().get("metadata", {}).get("annotations", {}).get("test.appstudio.openshift.io/status")
        )
        if not annotation:
            return {}
        try:
            status_entries = json.loads(annotation)
        except (TypeError, json.JSONDecodeError) as exc:
            raise ValueError(
                f"Snapshot {snapshot.metadata.name} has malformed integration test status annotation"
            ) from exc
        if not isinstance(status_entries, list) or not all(isinstance(entry, dict) for entry in status_entries):
            raise ValueError(f"Snapshot {snapshot.metadata.name} has malformed integration test status annotation")
        return {entry.get("scenario"): entry for entry in status_entries if entry.get("scenario")}

    async def _trigger_integration_test_scenario(
        self,
        snapshot_name: str,
        scenario_name: str,
        namespace: str,
        timeout_seconds: int,
        poll_interval_seconds: int,
    ) -> resource.ResourceInstance:
        """Request one scenario run and wait for Integration Service to record it."""
        await self._patch(
            {
                "apiVersion": API_VERSION,
                "kind": KIND_SNAPSHOT,
                "metadata": {
                    "name": snapshot_name,
                    "namespace": namespace,
                    "labels": {"test.appstudio.openshift.io/run": scenario_name},
                },
            }
        )
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            snapshot = await self._get(API_VERSION, KIND_SNAPSHOT, snapshot_name, namespace=namespace, strict=False)
            if snapshot is None:
                raise RuntimeError(f"Snapshot {snapshot_name} disappeared")
            statuses = self._snapshot_test_statuses(snapshot)
            run_label = snapshot.to_dict().get("metadata", {}).get("labels", {}).get("test.appstudio.openshift.io/run")
            if scenario_name in statuses and run_label != scenario_name:
                return snapshot
            await asyncio.sleep(poll_interval_seconds)
        raise TimeoutError(
            f"Timed out waiting for IntegrationTestScenario {scenario_name} to start for Snapshot {snapshot_name}"
        )

    @staticmethod
    def _custom_integration_test_pipeline_url(
        namespace: str,
        application_name: str,
        pipelinerun_name: str,
    ) -> str:
        if not pipelinerun_name:
            return ""
        return (
            f"{constants.KONFLUX_UI_HOST}/ns/{namespace}/applications/"
            f"{application_name}/pipelineruns/{pipelinerun_name}"
        )

    async def run_integration_test_scenarios(
        self,
        scenario_names: Sequence[str],
        application_name: str,
        component_name: str,
        image_pullspec: str,
        source_url: str,
        commit_sha: str,
        blocking_scenario_names: Optional[Sequence[str]] = None,
        snapshot_annotations: Optional[Dict[str, str]] = None,
        namespace: Optional[str] = None,
        trigger_timeout_seconds: int = 10 * 60,
        completion_timeout_seconds: int = 6 * 60 * 60,
        poll_interval_seconds: int = 10,
        on_check_update=None,
    ) -> CustomIntegrationTestResult:
        """Create a Snapshot, explicitly trigger configured scenarios, and wait for completion."""
        namespace = namespace or self.default_namespace
        pipeline_runs = []
        pipeline_run_names = set()
        scenario_names = tuple(dict.fromkeys(scenario_names))
        blocking_scenario_names = set(blocking_scenario_names or ()).intersection(scenario_names)
        if not scenario_names:
            return CustomIntegrationTestResult(False, "", [], pipeline_runs=pipeline_runs)
        if self.dry_run:
            self._logger.warning(
                "[DRY RUN] Would have created a Snapshot and triggered custom IntegrationTestScenarios: %s",
                ", ".join(scenario_names),
            )
            return CustomIntegrationTestResult(False, "", [], pipeline_runs=pipeline_runs)
        statuses_by_scenario: Dict[str, dict] = {}
        trigger_failed_scenarios = set()
        trigger_errors = {}
        timed_out_scenarios = set()
        failure_reason = ''

        async def publish_checks(*, final=False):
            pipeline_run_names.update(
                entry["testPipelineRunName"]
                for name, entry in statuses_by_scenario.items()
                if name in scenario_names and entry.get("testPipelineRunName")
            )
            if on_check_update is None:
                return
            for name in scenario_names:
                entry = statuses_by_scenario.get(name, {})
                native_status = str(entry.get('status') or '')
                status = (
                    'Succeeded'
                    if native_status in {'TestPassed', 'TestWarning'}
                    else 'Pending'
                    if native_status in {'', 'Pending'}
                    else 'Running'
                    if native_status in {'InProgress', 'BuildPLRInProgress'}
                    else 'Failed'
                )
                reason = str(entry.get('details') or native_status or '')
                if name in trigger_failed_scenarios:
                    status, reason = 'Failed', trigger_errors[name]
                elif name in timed_out_scenarios:
                    status, reason = 'Failed', 'Timed out waiting for IntegrationTestScenario completion'
                elif failure_reason and status in {'Pending', 'Running'}:
                    status, reason = 'Failed', failure_reason
                elif final and status in {'Pending', 'Running'}:
                    status, reason = (
                        ('Skipped', 'Not run because an earlier check failed')
                        if status == 'Pending' and not entry.get('testPipelineRunName')
                        else ('Unknown', 'Stopped waiting before a final check result was recorded')
                    )
                await _report_check(
                    on_check_update,
                    name,
                    status,
                    url=self._custom_integration_test_pipeline_url(
                        namespace, application_name, entry.get('testPipelineRunName', '')
                    ),
                    reason=reason,
                )

        try:
            snapshot_manifest = self._new_custom_integration_test_snapshot(
                namespace=namespace,
                application_name=application_name,
                component_name=component_name,
                image_pullspec=image_pullspec,
                source_url=source_url,
                commit_sha=commit_sha,
                annotations=snapshot_annotations or {},
            )
            snapshot = await self._create(snapshot_manifest)
            snapshot_name = snapshot.metadata.name
            self._logger.info("Created custom integration test Snapshot %s", snapshot_name)

            for scenario_name in scenario_names:
                try:
                    snapshot = await self._trigger_integration_test_scenario(
                        snapshot_name,
                        scenario_name,
                        namespace,
                        trigger_timeout_seconds,
                        poll_interval_seconds,
                    )
                except Exception as exc:
                    trigger_failed_scenarios.add(scenario_name)
                    trigger_errors[scenario_name] = str(exc)
                    if scenario_name in blocking_scenario_names:
                        self._logger.exception(
                            "Failed to trigger release-blocking custom IntegrationTestScenario %s",
                            scenario_name,
                        )
                        pipeline_urls = [
                            self._custom_integration_test_pipeline_url(
                                namespace,
                                application_name,
                                entry.get("testPipelineRunName", ""),
                            )
                            for entry in statuses_by_scenario.values()
                            if entry.get("testPipelineRunName")
                        ]
                        return CustomIntegrationTestResult(True, "", pipeline_urls, pipeline_runs=pipeline_runs)
                    self._logger.warning(
                        "Failed to trigger optional custom IntegrationTestScenario %s; continuing the build",
                        scenario_name,
                        exc_info=True,
                    )
                    continue
                statuses_by_scenario = self._snapshot_test_statuses(snapshot)
                await publish_checks()

            monitored_scenario_names = tuple(name for name in scenario_names if name not in trigger_failed_scenarios)
            if not monitored_scenario_names:
                return CustomIntegrationTestResult(False, "", [], pipeline_runs=pipeline_runs)

            completion_deadline = time.monotonic() + completion_timeout_seconds
            reported_failures = set()
            while True:
                await publish_checks()
                pipeline_urls = [
                    self._custom_integration_test_pipeline_url(
                        namespace,
                        application_name,
                        statuses_by_scenario.get(name, {}).get("testPipelineRunName", ""),
                    )
                    for name in monitored_scenario_names
                    if statuses_by_scenario.get(name, {}).get("testPipelineRunName")
                ]
                pending_statuses = {"Pending", "InProgress", "BuildPLRInProgress"}
                passing_statuses = {"TestPassed", "TestWarning"}
                failed_scenario_names = [
                    name
                    for name in monitored_scenario_names
                    if name in statuses_by_scenario
                    and statuses_by_scenario[name].get("status") not in pending_statuses | passing_statuses
                ]
                for name in failed_scenario_names:
                    if name in reported_failures:
                        continue
                    entry = statuses_by_scenario[name]
                    log = self._logger.error if name in blocking_scenario_names else self._logger.warning
                    log(
                        "%s custom IntegrationTestScenario %s finished with %s: %s",
                        "Release-blocking" if name in blocking_scenario_names else "Optional",
                        name,
                        entry.get("status"),
                        entry.get("details", ""),
                    )
                    reported_failures.add(name)

                blocking_failed_name = next(
                    (name for name in failed_scenario_names if name in blocking_scenario_names),
                    None,
                )
                if blocking_failed_name:
                    failed_entry = statuses_by_scenario[blocking_failed_name]
                    return CustomIntegrationTestResult(
                        True,
                        self._custom_integration_test_pipeline_url(
                            namespace,
                            application_name,
                            failed_entry.get("testPipelineRunName", ""),
                        ),
                        pipeline_urls,
                        pipeline_runs=pipeline_runs,
                    )

                pending_scenario_names = [
                    name
                    for name in monitored_scenario_names
                    if name not in statuses_by_scenario or statuses_by_scenario[name].get("status") in pending_statuses
                ]
                if not pending_scenario_names:
                    for name in monitored_scenario_names:
                        if name not in failed_scenario_names:
                            self._logger.info(
                                "Custom IntegrationTestScenario %s finished with %s",
                                name,
                                statuses_by_scenario[name].get("status"),
                            )
                    return CustomIntegrationTestResult(False, "", pipeline_urls, pipeline_runs=pipeline_runs)
                if time.monotonic() >= completion_deadline:
                    timed_out_scenarios.update(pending_scenario_names)
                    blocking_pending_name = next(
                        (name for name in pending_scenario_names if name in blocking_scenario_names),
                        None,
                    )
                    pending_name = blocking_pending_name or pending_scenario_names[0]
                    pending_entry = statuses_by_scenario.get(pending_name, {})
                    log = self._logger.error if blocking_pending_name else self._logger.warning
                    log(
                        "Timed out waiting for %s custom IntegrationTestScenario %s PipelineRun to complete",
                        "release-blocking" if blocking_pending_name else "optional",
                        pending_name,
                    )
                    return CustomIntegrationTestResult(
                        bool(blocking_pending_name),
                        self._custom_integration_test_pipeline_url(
                            namespace,
                            application_name,
                            pending_entry.get("testPipelineRunName", ""),
                        )
                        if blocking_pending_name
                        else "",
                        pipeline_urls,
                        pipeline_runs=pipeline_runs,
                    )

                await asyncio.sleep(poll_interval_seconds)
                snapshot = await self._get(API_VERSION, KIND_SNAPSHOT, snapshot_name, namespace=namespace, strict=False)
                if snapshot is None:
                    raise RuntimeError(f"Snapshot {snapshot_name} disappeared")
                all_statuses = self._snapshot_test_statuses(snapshot)
                statuses_by_scenario = {
                    name: all_statuses[name] for name in monitored_scenario_names if name in all_statuses
                }
        except Exception as exc:
            failure_reason = str(exc)
            passed_blocking_scenario_names = {
                name
                for name in blocking_scenario_names
                if statuses_by_scenario.get(name, {}).get("status") in {"TestPassed", "TestWarning"}
            }
            blocking_failed = bool(blocking_scenario_names - passed_blocking_scenario_names)
            if blocking_failed:
                self._logger.exception("Release-blocking custom IntegrationTestScenario verification error")
            else:
                self._logger.warning(
                    "Optional custom IntegrationTestScenario verification error; continuing the build",
                    exc_info=True,
                )
            pipeline_urls = [
                self._custom_integration_test_pipeline_url(
                    namespace,
                    application_name,
                    entry.get("testPipelineRunName", ""),
                )
                for entry in statuses_by_scenario.values()
                if entry.get("testPipelineRunName")
            ]
            blocking_pipeline_url = next(
                (
                    self._custom_integration_test_pipeline_url(
                        namespace,
                        application_name,
                        statuses_by_scenario[name].get("testPipelineRunName", ""),
                    )
                    for name in blocking_scenario_names
                    if statuses_by_scenario.get(name, {}).get("testPipelineRunName")
                ),
                "",
            )
            return CustomIntegrationTestResult(
                blocking_failed, blocking_pipeline_url, pipeline_urls, pipeline_runs=pipeline_runs
            )
        finally:
            await publish_checks(final=True)
            for name in sorted(pipeline_run_names):
                try:
                    pipeline_runs.append(await collect_its_pipeline_run(self, name, namespace))
                except Exception:
                    self._logger.exception('Failed collecting ITS logs for %s/%s', namespace, name)

    @staticmethod
    def _new_ec_pipelinerun(
        generate_name: str,
        namespace: str,
        application_name: str,
        component_name: str,
        snapshot_json: str,
        its_name: str,
        policy_configuration: str,
        watch_labels: dict,
        ec_pipeline_url: str = KONFLUX_EC_PIPELINE_GIT_URL,
        ec_pipeline_revision: str = KONFLUX_EC_PIPELINE_REVISION,
        ec_pipeline_path: str = KONFLUX_EC_PIPELINE_PATH,
        effective_time: str = "now",
    ) -> dict:
        """Create a PipelineRun manifest for enterprise-contract verification.

        :param generate_name: The generateName prefix for the PipelineRun.
        :param namespace: The namespace for the PipelineRun.
        :param application_name: The application name.
        :param component_name: The component name.
        :param snapshot_json: JSON-encoded snapshot spec for the SNAPSHOT param.
        :param its_name: The name of the IntegrationTestScenario.
        :param policy_configuration: The EC policy configuration.
        :param effective_time: Effective time passed to Enterprise Contract.
        :param watch_labels: Labels for the KonfluxWatcher to track this PLR.
        :param ec_pipeline_url: The git URL for the EC pipeline.
        :param ec_pipeline_revision: The git revision for the EC pipeline.
        :param ec_pipeline_path: The path to the EC pipeline in the git repo.
        :return: The PipelineRun manifest dict.
        """
        labels = {
            "appstudio.openshift.io/application": application_name,
            "appstudio.openshift.io/component": component_name,
            "test.appstudio.openshift.io/scenario": its_name,
            "kueue.x-k8s.io/priority-class": "build-priority-3",
        }
        labels.update(watch_labels)

        return {
            "apiVersion": "tekton.dev/v1",
            "kind": "PipelineRun",
            "metadata": {
                "generateName": generate_name,
                "namespace": namespace,
                "labels": labels,
                "annotations": {
                    "test.appstudio.openshift.io/kind": "enterprise-contract",
                    "art-jenkins-job-url": os.getenv("BUILD_URL", "n/a"),
                },
            },
            "spec": {
                "pipelineRef": {
                    "resolver": "git",
                    "params": [
                        {"name": "url", "value": ec_pipeline_url},
                        {"name": "revision", "value": ec_pipeline_revision},
                        {"name": "pathInRepo", "value": ec_pipeline_path},
                    ],
                },
                "params": [
                    {"name": "POLICY_CONFIGURATION", "value": policy_configuration},
                    {"name": "SINGLE_COMPONENT", "value": "true"},
                    {"name": "EFFECTIVE_TIME", "value": effective_time},
                    {"name": "SNAPSHOT", "value": snapshot_json},
                ],
                "taskRunTemplate": {
                    "serviceAccountName": f"build-pipeline-{component_name}",
                },
                "timeouts": {
                    "pipeline": "1h",
                },
            },
        }

    async def start_ec_pipeline_run(
        self,
        namespace: str,
        application_name: str,
        component_name: str,
        image_pullspec: str,
        source_url: str,
        commit_sha: str,
        its_name: str,
        policy_configuration: str,
        effective_time: str = "now",
    ) -> PipelineRunInfo:
        """Start an enterprise-contract verification PipelineRun.

        :param namespace: The namespace for the PipelineRun.
        :param application_name: The application name.
        :param component_name: The component name.
        :param image_pullspec: The built image pullspec (repo@digest).
        :param source_url: The source git URL.
        :param commit_sha: The source commit SHA.
        :param its_name: The name of the IntegrationTestScenario.
        :param policy_configuration: The EC policy configuration.
        :param effective_time: Effective time passed to Enterprise Contract.
        :return: The PipelineRunInfo for the created EC PipelineRun.
        """
        snapshot_spec = {
            "application": application_name,
            "components": [
                {
                    "name": component_name,
                    "containerImage": image_pullspec,
                    "source": {
                        "git": {
                            "url": source_url,
                            "revision": commit_sha,
                        }
                    },
                }
            ],
        }
        snapshot_json = json.dumps(snapshot_spec)

        watch_labels = get_common_runtime_watcher_labels()
        generate_name = f"{application_name}-ec-{component_name}-"
        # K8s names must be <= 253 chars; generateName adds 5 random chars
        if len(generate_name) > 248:
            generate_name = generate_name[:248]

        manifest = self._new_ec_pipelinerun(
            generate_name=generate_name,
            namespace=namespace,
            application_name=application_name,
            component_name=component_name,
            snapshot_json=snapshot_json,
            its_name=its_name,
            policy_configuration=policy_configuration,
            effective_time=effective_time,
            watch_labels=watch_labels,
        )

        if self.dry_run:
            fake_plr = resource.ResourceInstance(self.dyn_client, manifest)
            fake_plr.metadata.name = f"{component_name}-ec-dry-run"
            self._logger.warning(f"[DRY RUN] Would have created EC PipelineRun: {fake_plr.metadata.name}")
            return PipelineRunInfo(fake_plr, {})

        plr = await self._create(manifest, async_req=True)
        plr_info = PipelineRunInfo(plr, {})
        self._logger.info(f"Created EC PipelineRun: {self.resource_url(plr.to_dict())}")
        return plr_info

    async def verify_enterprise_contract(
        self,
        namespace: str,
        application_name: str,
        component_name: str,
        image_pullspec: str,
        source_url: str,
        commit_sha: str,
        ec_policy: str,
        logger: logging.Logger,
        effective_time: str = "now",
        on_check_update=None,
    ) -> ECVerificationResult:
        """Run enterprise-contract verification for a built image.

        Ensures an IntegrationTestScenario exists, starts an EC PipelineRun,
        waits for completion, and returns the result. This is the shared entry
        point used by image, FBC, and bundle builders.
        """
        from artcommonlib.konflux.konflux_build_record import KonfluxBuildOutcome

        ec_pipeline_url = ''
        check_pipeline_url = ''
        ec_failed = False
        ec_plr_info = None
        pipeline_runs = []

        await _report_check(on_check_update, 'Conforma', 'Running')
        try:
            policy_suffix = ec_policy.split('/')[-1]
            its_name = f"{application_name}-ec-{policy_suffix}"

            logger.info("Ensuring IntegrationTestScenario %s exists...", its_name)
            await self.ensure_integration_test_scenario(
                name=its_name,
                application_name=application_name,
                policy_configuration=ec_policy,
            )

            logger.info("Starting EC verification PipelineRun...")
            ec_plr_info = await self.start_ec_pipeline_run(
                namespace=namespace,
                application_name=application_name,
                component_name=component_name,
                image_pullspec=image_pullspec,
                source_url=source_url,
                commit_sha=commit_sha,
                its_name=its_name,
                policy_configuration=ec_policy,
                effective_time=effective_time,
            )
            ec_plr_name = ec_plr_info.name
            if on_check_update is not None:
                try:
                    check_pipeline_url = self.resource_url(ec_plr_info.to_dict())
                except Exception:
                    LOGGER.warning('Check PipelineRun link reporting is incomplete')
                await _report_check(on_check_update, 'Conforma', 'Running', url=check_pipeline_url)

            logger.info("Waiting for EC PipelineRun %s to complete...", ec_plr_name)
            ec_plr_info = await self.wait_for_pipelinerun(ec_plr_name, namespace=namespace)

            ec_pipeline_url = self.resource_url(ec_plr_info.to_dict())
            ec_condition = ec_plr_info.find_condition('Succeeded')
            ec_outcome = KonfluxBuildOutcome.extract_from_pipelinerun_succeeded_condition(ec_condition)
            if ec_outcome is not KonfluxBuildOutcome.SUCCESS:
                logger.error("EC verification failed. PLR: %s", ec_pipeline_url)
                ec_failed = True
            else:
                logger.info("EC verification passed. PLR: %s", ec_pipeline_url)
            check_status = 'Failed' if ec_failed else 'Succeeded'
            check_reason = getattr(ec_condition, 'reason', '') or ''
            if ec_failed and 'cancel' in str(check_reason).lower():
                check_status = 'Cancelled'
            await _report_check(
                on_check_update,
                'Conforma',
                check_status,
                url=ec_pipeline_url,
                reason=getattr(ec_condition, 'message', '') or check_reason,
            )

        except KonfluxAuthenticationError as exc:
            # A failed watcher cannot provide logs or support a new build attempt.
            ec_plr_info = None
            await _report_check(on_check_update, 'Conforma', 'Failed', url=check_pipeline_url, reason=str(exc))
            raise
        except Exception as exc:
            logger.exception("EC verification error")
            ec_failed = True
            await _report_check(on_check_update, 'Conforma', 'Failed', url=check_pipeline_url, reason=str(exc))

        finally:
            if ec_plr_info is not None and not self.dry_run:
                try:
                    pipeline_runs.append(
                        await collect_its_pipeline_run(self, ec_plr_info.name, namespace, fallback=ec_plr_info)
                    )
                except Exception:
                    logger.exception('Failed collecting EC logs for %s', ec_plr_info.name)

        return ECVerificationResult(ec_pipeline_url=ec_pipeline_url, ec_failed=ec_failed, pipeline_runs=pipeline_runs)

    @staticmethod
    @alru_cache
    async def _get_pipelinerun_template(template_url: str):
        """Get a PipelineRun template by cloning the repository locally.

        This method clones the template repository locally instead of using the GitHub API,
        which avoids authentication issues and rate limiting. The repository is cached
        for subsequent calls.

        :param template_url: The GitHub API URL to the template (for backwards compatibility).
                            Format: https://api.github.com/repos/{owner}/{repo}/contents/{path}?ref={ref}
        :return: The jinja2 template.
        :raises ValueError: If the URL format is invalid.
        :raises FileNotFoundError: If the template file doesn't exist in the repo.
        """
        LOGGER.info(f"Pulling Konflux PLR template from: {template_url}")

        # Parse the GitHub API URL to extract components
        if not template_url.startswith('https://api.github.com'):
            raise ValueError('Template URL must be a GitHub API URL (https://api.github.com/...)')

        url_info = parse_github_api_url(template_url)

        # Construct the git URL for cloning using HTTPS
        # For private repos, git will use credentials from git credential helper or GITHUB_TOKEN
        git_url = f'https://github.com/{url_info.owner}/{url_info.repo}.git'

        # Clone or update the repository
        # Run the blocking git operations in a thread pool to avoid blocking the event loop
        loop = asyncio.get_event_loop()
        repo_path = await loop.run_in_executor(None, _clone_or_update_template_repo, git_url, url_info.ref)

        # Read the template file from the local clone
        template_file = repo_path / url_info.file_path
        if not template_file.exists():
            raise FileNotFoundError(f'Template file not found: {template_file}')

        LOGGER.debug(f"Reading template from local file: {template_file}")
        template_text = template_file.read_text()
        template = jinja2.Template(template_text, autoescape=True)
        return template

    async def _new_pipelinerun_for_image_build(
        self,
        generate_name: str,
        namespace: Optional[str],
        application_name: str,
        component_name: str,
        git_url: str,
        commit_sha: str,
        target_branch: str,
        output_image: str,
        build_platforms: Sequence[str],
        git_auth_secret: str = "pipelines-as-code-secret",
        pipelinerun_template_url: str = constants.KONFLUX_DEFAULT_IMAGE_BUILD_PLR_TEMPLATE_URL,
        build_params: Optional[ImageBuildParams] = None,
    ) -> dict:
        if build_params is None:
            build_params = ImageBuildParams()
        additional_tags = build_params.additional_tags
        https_url = art_util.convert_remote_git_to_https(git_url)

        template = await self._get_pipelinerun_template(pipelinerun_template_url)
        rendered = template.render(
            {
                "source_url": https_url,
                "revision": commit_sha,
                "target_branch": target_branch,
                "git_auth_secret": git_auth_secret,
            }
        )
        obj = yaml.load(rendered)
        # Those fields in the template are specific to an image. They need to be removed.
        del obj["metadata"]["name"]
        del obj["metadata"]["annotations"]["pipelinesascode.tekton.dev/on-cel-expression"]
        # Override the generated name with the provided one
        if generate_name:
            obj["metadata"]["generateName"] = generate_name
        if namespace:
            obj["metadata"]["namespace"] = namespace
        else:
            del obj["metadata"]["namespace"]
        # Set the application and component names
        obj["metadata"]["annotations"]["build.appstudio.openshift.io/repo"] = f"{https_url}?rev={commit_sha}"
        obj["metadata"]["annotations"]["art-jenkins-job-url"] = os.getenv("BUILD_URL", "n/a")
        if build_params.annotations:
            obj["metadata"]["annotations"].update(build_params.annotations)
        obj["metadata"]["labels"]["appstudio.openshift.io/application"] = application_name
        obj["metadata"]["labels"]["appstudio.openshift.io/component"] = component_name

        # Add doozer watch labels for filtering by watcher
        watch_labels = get_common_runtime_watcher_labels()
        obj["metadata"]["labels"].update(watch_labels)

        # Add Kueue build priority label if specified
        if build_params.build_priority:
            priority_class = f"build-priority-{build_params.build_priority}"
            obj["metadata"]["labels"]["kueue.x-k8s.io/priority-class"] = priority_class
            self._logger.info(f"Set Kueue priority class label: {priority_class}")

        def _modify_param(plr_params: List, name: str, value: Union[str, bool, list[str]]):
            """Modify a parameter in the params list. If the parameter does not exist, it is added.

            :param plr_params: The list of parameters.
            :param name: The name of the parameter.
            :param value: The value of the parameter.
            """
            if isinstance(value, bool):
                value = "true" if value else "false"
            for param in plr_params:
                if param["name"] == name:
                    param["value"] = value
                    return
            plr_params.append({"name": name, "value": value})

        # PipelineRun parameters to override in the template
        plr_params = obj["spec"]["params"]
        _modify_param(plr_params, "output-image", output_image)
        _modify_param(plr_params, "skip-checks", build_params.skip_checks)
        _modify_param(
            plr_params, "build-source-image", "true"
        )  # Have to be true always to satisfy Enterprise Contract Policy
        _modify_param(plr_params, "build-platforms", list(build_platforms))
        if build_params.dockerfile:
            _modify_param(plr_params, "dockerfile", build_params.dockerfile)

        if build_params.prefetch:
            _modify_param(plr_params, "prefetch-input", build_params.prefetch)
        if build_params.hermetic is not None:
            _modify_param(plr_params, "hermetic", build_params.hermetic)
        if build_params.enable_symlink_check is not None:
            _modify_param(plr_params, "enable-symlink-check", build_params.enable_symlink_check)
        if build_params.enable_package_registry_proxy is not None:
            _modify_param(plr_params, "enable-package-registry-proxy", build_params.enable_package_registry_proxy)

        if build_params.rebuild is not None:
            _modify_param(plr_params, "rebuild", build_params.rebuild)

        if build_params.build_args:
            _modify_param(plr_params, "build-args", build_params.build_args)

        # See https://konflux-ci.dev/docs/how-tos/configuring/customizing-the-build/#configuring-timeouts
        obj["spec"]["timeouts"] = {"pipeline": "12h"}

        obj["spec"]["taskRunTemplate"]["serviceAccountName"] = (
            build_params.service_account or f"build-pipeline-{component_name}"
        )

        # Check if verbose prefetch is being used (RPM, generic, or yarn types)
        verbose_prefetch_enabled = build_params.prefetch and any(
            item.get("type") in ("rpm", "generic", "yarn") for item in build_params.prefetch
        )

        # Task specific parameters to override in the template
        has_build_images_task = False
        has_sast_task = False
        for task in obj["spec"]["pipelineSpec"]["tasks"]:
            match task["name"]:
                case "build-images":
                    has_build_images_task = True
                    task["timeout"] = "12h"
                    _modify_param(task["params"], "SBOM_TYPE", "spdx")
                    if build_params.additional_secret:
                        _modify_param(task["params"], "ADDITIONAL_SECRET", build_params.additional_secret)
                    if build_params.privileged_nested is not None:
                        _modify_param(task["params"], "PRIVILEGED_NESTED", str(build_params.privileged_nested).lower())
                    if build_params.allow_cross_platform_images is not None:
                        _modify_param(
                            task["params"],
                            "ALLOW_CROSS_PLATFORM_IMAGES",
                            str(build_params.allow_cross_platform_images).lower(),
                        )
                case "prefetch-dependencies":
                    _modify_param(task["params"], "sbom-type", "spdx")
                    if build_params.prefetch_mode:
                        _modify_param(task["params"], "mode", build_params.prefetch_mode)
                    if verbose_prefetch_enabled:
                        _modify_param(task["params"], "dev-package-managers", "true")
                        _modify_param(task["params"], "log-level", "debug")
                case "apply-tags":
                    _modify_param(task["params"], "ADDITIONAL_TAGS", list(additional_tags))
                case "sast-shell-check":
                    if namespace == "art-logging-tenant" and "vector" in component_name:
                        _modify_param(task["params"], "TARGET_DIRS", "./cluster-logging-operator")
                case "clone-repository":
                    _modify_param(
                        task["params"],
                        "refspec",
                        f"{commit_sha}:refs/remotes/origin/{target_branch}",
                    )
                    fetch_tags = "true" if (build_params is None or build_params.fetch_tags is not False) else "false"
                    _modify_param(task["params"], "fetchTags", fetch_tags)
                    if build_params.enable_symlink_check is not None:
                        _modify_param(task["params"], "enableSymlinkCheck", build_params.enable_symlink_check)
                case "sast-snyk-check":
                    has_sast_task = True
                case "ecosystem-cert-preflight-checks":
                    if build_params.artifact_type:
                        _modify_param(task["params"], "artifact-type", build_params.artifact_type)

        if build_params.sast and not has_sast_task:
            raise IOError(
                "SAST task is enabled, but the template does not contain it. Please ensure the template is up-to-date."
            )
        effective_skip: set[str] = set(build_params.skip_tasks)
        if build_params.sast is False and has_sast_task:
            effective_skip |= {"sast-unicode-check", "sast-shell-check"}
        if build_params.skip_fips_check:
            effective_skip.add("fbc-fips-check-oci-ta")

        if effective_skip:
            kept = []
            for task in obj["spec"]["pipelineSpec"]["tasks"]:
                task_name = task.get("name")
                if task_name in effective_skip:
                    self._logger.info("Removing task %s from PipelineRun (skip_tasks)", task_name)
                    continue
                kept.append(task)
            obj["spec"]["pipelineSpec"]["tasks"] = kept

        remaining_task_names = {t["name"] for t in obj["spec"]["pipelineSpec"]["tasks"]}
        has_build_images_task = "build-images" in remaining_task_names
        has_prefetch_task = "prefetch-dependencies" in remaining_task_names
        has_sast_task = "sast-shell-check" in remaining_task_names

        # https://konflux.pages.redhat.com/docs/users/how-tos/configuring/overriding-compute-resources.html
        # ose-installer-artifacts fails with OOM with default values, hence bumping memory limit
        task_run_specs = []
        if has_build_images_task:
            ephemeral_storage = (build_params.build_step_resources or {}).get("ephemeral-storage")

            build_images_step_specs: list[dict] = []

            # Default 8Gi memory for SBOM steps to prevent OOM on large images (e.g. driver-toolkit).
            # Per-component sbom_step_resources from ocp-build-data override these defaults.
            sbom_resources: dict[str, str] = {"memory": "8Gi"}
            if ephemeral_storage:
                sbom_resources["ephemeral-storage"] = "1Gi"
            if build_params.sbom_step_resources:
                sbom_resources.update(build_params.sbom_step_resources)
            for step_name in ("prepare-sboms", "upload-sbom"):
                build_images_step_specs.append(
                    {
                        "name": step_name,
                        "computeResources": {
                            "requests": dict(sbom_resources),
                            "limits": dict(sbom_resources),
                        },
                    }
                )

            if build_params.build_step_resources:
                build_images_step_specs.append(
                    {
                        "name": "build",
                        "computeResources": {
                            "requests": dict(build_params.build_step_resources),
                            "limits": dict(build_params.build_step_resources),
                        },
                    }
                )

            if build_images_step_specs:
                task_run_specs += [
                    {
                        "pipelineTaskName": "build-images",
                        "stepSpecs": build_images_step_specs,
                    }
                ]
        if has_prefetch_task:
            task_run_specs += [
                {
                    "pipelineTaskName": "prefetch-dependencies",
                    "computeResources": {
                        "requests": {
                            "memory": "10Gi",
                        },
                        "limits": {
                            "memory": "10Gi",
                        },
                    },
                }
            ]
        if has_sast_task:
            task_run_specs += [
                {
                    "pipelineTaskName": "sast-shell-check",
                    "computeResources": {
                        "requests": {
                            "memory": "10Gi",
                        },
                        "limits": {
                            "memory": "10Gi",
                        },
                    },
                }
            ]

        if "sast-unicode-check" in remaining_task_names:
            # Bundle 0.4.1 reduced the scanner's memory to 256Mi, which can OOM on large source trees.
            task_run_specs.append(
                {
                    "pipelineTaskName": "sast-unicode-check",
                    "stepSpecs": [
                        {
                            "name": "sast-unicode-check",
                            "computeResources": {
                                "requests": {"cpu": "600m", "memory": "4Gi"},
                                "limits": {"memory": "4Gi"},
                            },
                        }
                    ],
                }
            )

        if "fbc-fips-check-oci-ta" in remaining_task_names:
            task_run_specs.append(
                {
                    "pipelineTaskName": "fbc-fips-check-oci-ta",
                    "stepSpecs": [
                        {
                            "name": "get-unique-related-images",
                            "computeResources": {
                                "requests": {"memory": "10Gi"},
                                "limits": {"memory": "10Gi"},
                            },
                        }
                    ],
                }
            )

        has_rpms_signature_scan = "rpms-signature-scan" in remaining_task_names
        if has_rpms_signature_scan:
            task_run_specs += [
                {
                    "pipelineTaskName": "rpms-signature-scan",
                    "stepSpecs": [
                        {
                            "name": "rpms-signature-scan",
                            "computeResources": {
                                "requests": {"memory": "2Gi"},
                                "limits": {"memory": "2Gi"},
                            },
                        }
                    ],
                }
            ]

        obj["spec"]["taskRunSpecs"] = task_run_specs

        if build_params.workspace_storage:
            pipeline_workspaces = obj["spec"]["pipelineSpec"].setdefault("workspaces", [])
            if not any(ws.get("name") == "workspace" for ws in pipeline_workspaces):
                pipeline_workspaces.append({"name": "workspace", "optional": True})

            plr_workspaces = obj["spec"].setdefault("workspaces", [])
            if not any(ws.get("name") == "workspace" for ws in plr_workspaces):
                plr_workspaces.append(
                    {
                        "name": "workspace",
                        "volumeClaimTemplate": {
                            "spec": {
                                "accessModes": ["ReadWriteOnce"],
                                "resources": {
                                    "requests": {"storage": build_params.workspace_storage},
                                },
                            },
                        },
                    }
                )

        return obj

    async def start_pipeline_run_for_image_build(
        self,
        generate_name: str,
        namespace: Optional[str],
        application_name: str,
        component_name: str,
        git_url: str,
        commit_sha: str,
        target_branch: str,
        output_image: str,
        building_arches: Sequence[str],
        git_auth_secret: str = "pipelines-as-code-secret",
        pipelinerun_template_url: str = constants.KONFLUX_DEFAULT_IMAGE_BUILD_PLR_TEMPLATE_URL,
        build_params: Optional[ImageBuildParams] = None,
    ) -> PipelineRunInfo:
        """
        Start a PipelineRun for building an image.

        :param generate_name: The generateName for the PipelineRun.
        :param namespace: The namespace for the PipelineRun.
        :param application_name: The application name.
        :param component_name: The component name.
        :param git_url: The git URL.
        :param commit_sha: The commit SHA.
        :param target_branch: The target branch.
        :param output_image: The output image.
        :param building_arches: The architectures to build.
        :param git_auth_secret: The git auth secret.
        :param pipelinerun_template_url: The URL to the PipelineRun template.
        :param build_params: Optional build customization parameters bundled in an ImageBuildParams dataclass.
        :return: The PipelineRun resource as a PipelineRunInfo.
        """
        if build_params is None:
            build_params = ImageBuildParams()

        unsupported_arches = set(building_arches) - set(self.SUPPORTED_ARCHES)
        if unsupported_arches:
            raise ValueError(f"Unsupported architectures: {unsupported_arches}")

        vm_override = build_params.vm_override
        build_platforms = [
            vm_override[arch] if vm_override and arch in vm_override else random.choice(self.SUPPORTED_ARCHES[arch])
            for arch in building_arches
        ]

        pipelinerun_manifest = await self._new_pipelinerun_for_image_build(
            generate_name=generate_name,
            namespace=namespace,
            application_name=application_name,
            component_name=component_name,
            git_url=git_url,
            commit_sha=commit_sha,
            target_branch=target_branch,
            output_image=output_image,
            build_platforms=build_platforms,
            git_auth_secret=git_auth_secret,
            pipelinerun_template_url=pipelinerun_template_url,
            build_params=build_params,
        )
        if self.dry_run:
            fake_pipelinerun = resource.ResourceInstance(self.dyn_client, pipelinerun_manifest)
            fake_pipelinerun.metadata.name = f"{component_name}-dry-run"
            LOGGER.warning(f"[DRY RUN] Would have created PipelineRun: {fake_pipelinerun.metadata.name}")
            return PipelineRunInfo(fake_pipelinerun, {})

        pipelinerun = await self._create(pipelinerun_manifest, async_req=True)
        pipelinerun_info = PipelineRunInfo(pipelinerun, {})
        LOGGER.debug(f"Created PipelineRun: {self.resource_url(pipelinerun.to_dict())}")
        return pipelinerun_info

    @staticmethod
    def resource_url(resource_dict: Dict) -> str:
        """Returns the URL to the Konflux UI for the given resource dictionary.
        :param resource_dict: The resource dictionary (from PipelineRunInfo.to_dict(), ResourceInstance.to_dict(), etc).
        :return: The URL.
        """
        kind = resource_dict.get('kind', '').lower()
        metadata = resource_dict.get('metadata', {})
        name = metadata.get('name', '')
        namespace = metadata.get('namespace') or KONFLUX_DEFAULT_NAMESPACE
        labels = metadata.get('labels', {})
        application = labels.get("appstudio.openshift.io/application", "unknown-application")
        return f"{constants.KONFLUX_UI_HOST}/ns/{namespace}/applications/{application}/{kind}s/{name}"

    async def wait_for_pipelinerun(
        self,
        pipelinerun_name: str,
        namespace: Optional[str] = None,
    ) -> PipelineRunInfo:
        """
        Wait for a PipelineRun to complete. Timeout must be specified via the 'art-overall-timeout-minutes' annotation on the PipelineRun.
        :param pipelinerun_name: The name of the PipelineRun.
        :param namespace: The namespace of the PipelineRun.
        :return: The PipelineRunInfo object.
        """

        namespace = namespace or self.default_namespace
        if self.dry_run:
            await asyncio.sleep(3)
            pipelinerun = {
                "metadata": {"name": pipelinerun_name, "namespace": namespace},
                "apiVersion": "tekton.dev/v1",
                "kind": "PipelineRun",
                "status": {"conditions": [{"status": "True", "type": "Succeeded"}]},
            }
            self._logger.warning(f"[DRY RUN] Would have waited for PipelineRun {pipelinerun_name} to complete")
            return PipelineRunInfo(pipelinerun, {})

        # Get or create a shared watcher for this namespace
        watch_labels = get_common_runtime_watcher_labels()
        watcher = await KonfluxWatcher.get_shared_watcher(
            namespace=namespace,
            cfg=self._config,
            watch_labels=watch_labels,
        )

        # Use the watcher to wait for the PipelineRun to complete
        return await watcher.wait_for_pipelinerun_termination(
            pipelinerun_name=pipelinerun_name,
        )

    async def wait_for_release(
        self,
        release_name: str,
        namespace: Optional[str] = None,
        overall_timeout_timedelta: Optional[datetime.timedelta] = None,
    ) -> resource.ResourceInstance:
        f"""
        Wait for a Release to complete.

        :param release_name: The name of the Release.
        :param namespace: The namespace of the Release.
        :param overall_timeout_timedelta: Maximum time to wait for release to complete before exiting (defaults to {DEFAULT_WAIT_HOURS_RELEASE}
        hour)
        :return: The Release ResourceInstance
        """
        if overall_timeout_timedelta is None:
            overall_timeout_timedelta = datetime.timedelta(hours=DEFAULT_WAIT_HOURS_RELEASE)

        namespace = namespace or self.default_namespace
        api = await self._get_api(API_VERSION, KIND_RELEASE)

        if self.dry_run:
            await asyncio.sleep(3)
            release = {
                "metadata": {"name": release_name, "namespace": namespace},
                "apiVersion": API_VERSION,
                "kind": KIND_RELEASE,
                "status": {"conditions": [{"type": "Released", "status": "True", "reason": "Succeeded"}]},
            }
            self._logger.info(f"[DRY RUN] Would have waited for Release {release_name} to complete")
            return resource.ResourceInstance(self.dyn_client, release)

        release_obj = await self._get(API_VERSION, KIND_RELEASE, release_name)
        url = self.resource_url(release_obj.to_dict())
        self._logger.info("Found release at %s", url)

        def _inner():
            watcher = watch.Watch()
            released_status = "Not Found"
            released_reason = "Not Found"
            timeout_datetime = datetime.datetime.now(tz=datetime.timezone.utc) + overall_timeout_timedelta

            while True:
                try:
                    release_obj = watcher.stream(
                        api.get,
                        resource_version=0,
                        namespace=namespace,
                        serialize=False,
                        field_selector=f"metadata.name={release_name}",
                        timeout_seconds=60,
                        _request_timeout=self.request_timeout,
                    )
                    for event in release_obj:
                        assert isinstance(event, Dict)
                        obj = resource.ResourceInstance(api, event["object"])
                        # status takes some time to appear
                        try:
                            released_condition = art_util.KubeCondition.find_condition(obj, 'Released')
                            if released_condition:
                                released_status = released_condition.status
                                released_reason = released_condition.reason
                        except AttributeError:
                            pass

                        self._logger.info(
                            "Release %s [status=%s][reason=%s]", release_name, released_status, released_reason
                        )

                        if released_reason not in ["Unknown", "Not Found", "Progressing"]:
                            watcher.stop()
                            return obj

                        if datetime.datetime.now(tz=datetime.timezone.utc) > timeout_datetime:
                            self._logger.info("Timeout reached. Exiting..")
                            watcher.stop()
                            return obj

                    self._logger.info("No updates for Release %s during watch timeout period; requerying", release_name)
                except TimeoutError:
                    self._logger.error("Timeout waiting for Release %s to complete", release_name)
                    continue
                except exceptions.ApiException as e:
                    if e.status == 410:
                        # If the last result is too old, an `ApiException` exception will be thrown with
                        # `code` 410. In that case we have to recover by retrying without resource_version.
                        self._logger.debug("%s: Resource version is too old. Recovering...", release_name)
                        continue
                    raise

        return await exectools.to_thread(_inner)
