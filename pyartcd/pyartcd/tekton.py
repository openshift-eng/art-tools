import json
import logging
import os
import re
import subprocess
from contextvars import ContextVar
from functools import wraps
from typing import Optional

logger = logging.getLogger(__name__)

_warning_context: ContextVar[Optional[tuple[str, list[str]]]] = ContextVar('pipeline_warnings', default=None)

ART_PIPELINES_UI_URL = "https://art-pipelines-ui-art-pipelines-ui.apps.artc2023.pc3z.p1.openshiftapps.com"
ARTC2023_CONSOLE_URL = "https://console-openshift-console.apps.artc2023.pc3z.p1.openshiftapps.com"


def is_tekton_context() -> bool:
    """Detect if currently running inside a Tekton PipelineRun.

    Requires both TASKRUN_NAME (set by Task stepTemplate) and TEKTON_PIPELINERUN_NAME
    (set by Pipeline definition) to be present. This prevents false positives from
    environment pollution and ensures we're in a properly configured Tekton context.
    Falls back to Jenkins behavior if either is missing.
    """
    return bool(os.environ.get("TASKRUN_NAME") and os.environ.get("TEKTON_PIPELINERUN_NAME"))


def get_current_pipelinerun_name() -> Optional[str]:
    """Return the name of the current PipelineRun, or None if unavailable.

    Reads from TEKTON_PIPELINERUN_NAME which must be set via
    ``$(context.pipelineRun.name)`` in the Pipeline definition.
    """
    return os.environ.get("TEKTON_PIPELINERUN_NAME") or None


def _get_namespace() -> str:
    return os.environ.get("TASKRUN_NAMESPACE", "art-cd")


def _get_console_url() -> str:
    return os.environ.get("TEKTON_CONSOLE_URL", ARTC2023_CONSOLE_URL)


def _build_console_pipelinerun_url(pipelinerun_name: str, namespace: Optional[str] = None) -> str:
    ns = namespace or _get_namespace()
    return f"{ART_PIPELINES_UI_URL}/#/run/{ns}/{pipelinerun_name}?tab=logs"


def _get_propagatable_params() -> dict:
    """Collect parameters that should automatically propagate to downstream pipelines."""
    propagatable = {}
    art_tools_commit = os.environ.get("ART_TOOLS_COMMIT", "").strip()
    if art_tools_commit:
        propagatable["art-tools-commit"] = art_tools_commit
    plr_template_commit = os.environ.get("PLR_TEMPLATE_COMMIT", "").strip()
    if plr_template_commit:
        propagatable["plr-template-commit"] = plr_template_commit
    return propagatable


def _parse_created_name(oc_stdout: str) -> Optional[str]:
    """Extract the resource name from ``oc create`` output like ``pipelinerun.tekton.dev/build-fbc-xyz created``."""
    match = re.search(r"(?:pipelinerun\.tekton\.dev/)?(\S+)\s+created", oc_stdout)
    return match.group(1) if match else None


def annotate_current_pipelinerun(annotations: dict, *, strict: bool = False) -> None:
    """Annotate the current PipelineRun with the given key-value pairs.

    Silently skips if not running inside a Tekton context or if the
    PipelineRun name is unavailable. ``strict`` propagates annotation errors.
    """
    pr_name = get_current_pipelinerun_name()
    if not pr_name:
        if strict:
            raise RuntimeError('PipelineRun name is required to record a warning')
        return
    ns = _get_namespace()
    for key, value in annotations.items():
        try:
            result = subprocess.run(
                ["oc", "annotate", "pipelinerun", pr_name, f"{key}={value}", "-n", ns, "--overwrite"],
                check=False,
                capture_output=True,
                text=True,
                timeout=30,
            )
            if result.returncode != 0:
                if strict:
                    raise RuntimeError(f'Failed to annotate PipelineRun {ns}/{pr_name}: {result.stderr}')
                logger.debug("Failed to annotate pipelinerun %s with %s=%s: %s", pr_name, key, value, result.stderr)
        except Exception:
            if strict:
                raise
            logger.debug("Failed to annotate pipelinerun %s with %s=%s", pr_name, key, value, exc_info=True)


def record_pipeline_warning(message: str) -> None:
    """Persist a warning for the active command's Tekton warning handler."""
    context = _warning_context.get()
    if context is None:
        return
    annotation_key, warnings = context
    if message not in warnings:
        warnings.append(message)
    logger.warning('%s', message)
    annotate_current_pipelinerun({annotation_key: '\n'.join(warnings)}, strict=True)


def with_pipeline_warnings(annotation_key: str):
    """Convert reported command errors to annotated warnings inside Tekton only.

    Annotation errors remain fatal so an unreported failure cannot look successful.
    Cancellation and process termination retain Tekton's native status.
    """

    def decorate(command):
        @wraps(command)
        async def run(*args, **kwargs):
            if not is_tekton_context():
                return await command(*args, **kwargs)
            token = _warning_context.set((annotation_key, []))
            try:
                return await command(*args, **kwargs)
            except (Exception, SystemExit) as error:
                if isinstance(error, SystemExit) and error.code in (None, 0):
                    raise
                logger.exception('Pipeline command completed with an error')
                record_pipeline_warning(f'{type(error).__name__}: {error}')
            finally:
                _warning_context.reset(token)

        return run

    return decorate


def start_pipeline_run(
    pipeline_name: str,
    params: dict,
    namespace: Optional[str] = None,
    *,
    parent_run: Optional[dict] = None,
    rebuilt_from: Optional[dict] = None,
    use_current_parent: bool = True,
    kubeconfig: Optional[str] = None,
    run_name: Optional[str] = None,
    scheduler_job: Optional[str] = None,
    pipeline_timeout: Optional[str] = None,
    service_account: Optional[str] = None,
) -> Optional[str]:
    """Create a Tekton PipelineRun to trigger a downstream pipeline.

    Uses ``oc create -f -`` to submit a PipelineRun resource. Parameters with
    None or empty-string values are omitted. Automatically propagates
    ``ART_TOOLS_COMMIT`` from the environment as ``art-tools-commit``.

    When running inside a Tekton PipelineRun, the child PipelineRun is
    labelled with the parent pipeline/pipelinerun name and annotated with
    an ART Pipelines UI URL back to the parent for build-chain traceability.

    Recovery jobs can supply an explicit ``parent_run`` and ``rebuilt_from``
    ART attempt. Set ``use_current_parent=False`` to keep the recovery scan
    as provenance without making it the build-chain parent.

    ``kubeconfig`` selects the target cluster without changing process environment.
    ``run_name`` uses a deterministic name and reuses a matching existing run on
    AlreadyExists. Other failures propagate; deduplication lasts while the run exists.
    ``scheduler_job`` records the triggering Kubernetes Job as ``namespace/name``.
    ``pipeline_timeout`` overrides the cluster default PipelineRun timeout.
    ``service_account`` sets the TaskRun service account for the child PipelineRun.

    Returns the created PipelineRun name, or None if it could not be parsed.
    """
    if namespace is None:
        namespace = _get_namespace()

    merged_params = {**_get_propagatable_params(), **params}

    labels = {"app": "artcd"}
    annotations = {}
    if scheduler_job:
        annotations["art.openshift.io/scheduler-job"] = scheduler_job

    if params.get("group"):
        labels["art.openshift.io/group"] = params["group"]
    if params.get("assembly"):
        labels["art.openshift.io/assembly"] = params["assembly"]
    if params.get("ocp-target-version"):
        labels["art.openshift.io/ocp-version"] = params["ocp-target-version"]

    parent_pr_name = get_current_pipelinerun_name() if use_current_parent else None
    parent_pipeline = os.environ.get("TEKTON_PIPELINE_NAME", "")
    if parent_run is not None:
        if parent_run["metadata"]["namespace"] != namespace:
            raise ValueError("Parent PipelineRun must belong to the child's namespace")
        parent_pr_name = parent_run["metadata"]["name"]
        parent_pipeline = parent_run["spec"]["pipelineRef"]["name"]
    if parent_pr_name:
        if parent_pipeline:
            labels["art.openshift.io/parent-pipeline"] = parent_pipeline
        labels["art.openshift.io/parent-pipelinerun"] = parent_pr_name
        annotations["art.openshift.io/parent-pipelinerun-console-url"] = _build_console_pipelinerun_url(
            parent_pr_name, parent_run['metadata']['namespace'] if parent_run is not None else _get_namespace()
        )

    if rebuilt_from is not None:
        if (
            rebuilt_from["metadata"]["namespace"] != namespace
            or rebuilt_from["spec"]["pipelineRef"]["name"] != pipeline_name
        ):
            raise ValueError("Retry source must belong to the same namespace and pipeline")
        annotations["art.openshift.io/rebuilt-from"] = rebuilt_from["metadata"]["uid"]
        annotations["art.openshift.io/rebuilt-from-name"] = rebuilt_from["metadata"]["name"]
    if not use_current_parent and get_current_pipelinerun_name():
        annotations["art.openshift.io/recovery-scan"] = get_current_pipelinerun_name()
        if parent_run is None:
            annotations["art.openshift.io/recovery-lineage"] = "unresolved"

    generate_name = pipeline_name
    if params.get("group"):
        group = params["group"].replace(".", "-")
        generate_name = f"{pipeline_name}-{group}"
        # Include OCP target version in name for layered products with multiple OCP targets
        if params.get("ocp-target-version"):
            ocp_version = params["ocp-target-version"].replace(".", "-")
            generate_name = f"{pipeline_name}-{group}-ocp-{ocp_version}"

    pipeline_run = {
        "apiVersion": "tekton.dev/v1",
        "kind": "PipelineRun",
        "metadata": {
            "generateName": f"{generate_name}-",
            "namespace": namespace,
            "labels": labels,
            "annotations": annotations,
        },
        "spec": {
            "pipelineRef": {"name": pipeline_name},
            "params": [
                {"name": k, "value": str(v)} for k, v in merged_params.items() if v is not None and str(v) != ""
            ],
        },
    }

    if pipeline_timeout:
        pipeline_run['spec']['timeouts'] = {'pipeline': pipeline_timeout}
    if service_account:
        pipeline_run['spec']['taskRunTemplate'] = {'serviceAccountName': service_account}

    if run_name:
        pipeline_run['metadata'].pop('generateName')
        pipeline_run['metadata']['name'] = run_name
    oc_command = ['oc']
    if kubeconfig:
        oc_command.extend(['--kubeconfig', kubeconfig])

    pr_json = json.dumps(pipeline_run)
    logger.info("Creating PipelineRun for pipeline %s in namespace %s", pipeline_name, namespace)
    logger.debug("PipelineRun parameter names: %s", sorted(merged_params))

    try:
        result = subprocess.run(
            [*oc_command, "create", "-f", "-"],
            input=pr_json,
            capture_output=True,
            text=True,
            check=True,
            timeout=60,
        )
    except subprocess.CalledProcessError as e:
        if run_name and '(AlreadyExists)' in (e.stderr or ''):
            existing = subprocess.run(
                [*oc_command, 'get', 'pipelinerun', run_name, '-n', namespace, '-o', 'json'],
                capture_output=True,
                text=True,
                check=True,
                timeout=60,
            )
            spec = json.loads(existing.stdout)['spec']
            existing_params = {item['name']: item['value'] for item in spec.get('params', [])}
            expected_params = {item['name']: item['value'] for item in pipeline_run['spec']['params']}
            if spec.get('pipelineRef') != pipeline_run['spec']['pipelineRef'] or any(
                existing_params.get(key) != value for key, value in expected_params.items()
            ):
                raise ValueError(f'Existing PipelineRun {run_name} has different pipeline or parameters') from e
            logger.info('Reusing existing PipelineRun %s/%s', namespace, run_name)
            return run_name
        logger.error("Failed to create PipelineRun for %s: %s", pipeline_name, e.stderr)
        raise
    stdout = result.stdout.strip()
    logger.info("PipelineRun created: %s", stdout)

    created_name = _parse_created_name(stdout)
    if created_name:
        logger.info(
            "Child PipelineRun URL: %s/k8s/ns/%s/tekton.dev~v1~PipelineRun/%s/logs",
            _get_console_url().rstrip('/'),
            namespace,
            created_name,
        )
    return created_name
