"""Request-scoped clients for OpenShift and Tekton Results."""

import asyncio
import base64
import json
import os
from urllib.parse import quote, unquote

import httpx

KUBE_API = os.getenv("KUBE_API_URL", "https://kubernetes.default.svc").rstrip("/")
RESULTS_API = os.getenv("RESULTS_API_URL", "https://tekton-results-api-service.openshift-pipelines.svc:8080").rstrip(
    "/"
)
KUBE_CA = os.getenv("KUBE_CA_FILE", "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt")
RESULTS_CA = os.getenv("RESULTS_CA_FILE", "/var/run/secrets/service-ca/service-ca.crt")
RESULTS_PREFIX = "/apis/results.tekton.dev/v1alpha2/parents"
try:
    RESULTS_PAGE_SIZE = int(os.getenv("RESULTS_PAGE_SIZE", "1000"))
except ValueError as error:
    raise ValueError("RESULTS_PAGE_SIZE must be an integer between 1 and 10000") from error
if not 1 <= RESULTS_PAGE_SIZE <= 10000:
    raise ValueError("RESULTS_PAGE_SIZE must be an integer between 1 and 10000")


class UpstreamError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


class Gateway:
    def __init__(self, token: str, *, impersonate_group: str | None = None, results_token: str | None = None):
        headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
        kube_headers = list(headers.items())
        if impersonate_group:
            kube_headers.extend(
                [
                    ("Impersonate-User", "art-pipelines-ui-tenant-impersonation"),
                    ("Impersonate-Group", impersonate_group),
                    ("Impersonate-Group", "system:authenticated"),
                    ("Impersonate-Group", "system:authenticated:oauth"),
                ]
            )
        self.kube = httpx.AsyncClient(base_url=KUBE_API, headers=kube_headers, verify=KUBE_CA, timeout=30)
        self.results = httpx.AsyncClient(
            base_url=RESULTS_API,
            headers={**headers, "Authorization": f"Bearer {results_token or token}"},
            verify=RESULTS_CA,
            timeout=45,
        )
        self.impersonate_group = impersonate_group
        self._viewer_token = results_token or token
        self._results_permissions = set()
        self._session_check = None

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        if self._session_check is not None:
            if not self._session_check.done():
                self._session_check.cancel()
            await asyncio.gather(self._session_check, return_exceptions=True)
        await self.kube.aclose()
        await self.results.aclose()

    @staticmethod
    def _check(response: httpx.Response) -> httpx.Response:
        if response.is_error:
            try:
                body = response.json()
                message = (body.get("message") or body.get("error")) if isinstance(body, dict) else None
                message = message or response.reason_phrase
            except ValueError:
                message = response.reason_phrase
            raise UpstreamError(response.status_code, str(message))
        return response

    async def kube_json(self, method: str, path: str, **kwargs) -> dict:
        response = await self.kube.request(method, path, **kwargs)
        return self._check(response).json()

    async def results_json(self, path: str, **kwargs) -> dict:
        await self.authorize_results(path)
        response = await self.results.get(path, **kwargs)
        return (await self._check_results(response)).json()

    async def require_access(self, namespace: str, group: str, resource: str, verb: str):
        name, _, subresource = resource.partition("/")
        attributes = {"namespace": namespace, "group": group, "resource": name, "verb": verb}
        if subresource:
            attributes["subresource"] = subresource
        review = await self.kube_json(
            "POST",
            "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
            json={
                "apiVersion": "authorization.k8s.io/v1",
                "kind": "SelfSubjectAccessReview",
                "spec": {"resourceAttributes": attributes},
            },
        )
        status = review.get("status", {})
        if status.get("evaluationError"):
            raise UpstreamError(503, "Tenant group access could not be verified")
        if status.get("allowed") is not True:
            raise UpstreamError(403, "The impersonated tenant group does not have access to this resource")

    async def authorize_results(self, path: str):
        if not self.impersonate_group:
            return
        # Results authenticates bearer tokens rather than Kubernetes impersonation headers.
        # Check the effective group's permissions before delegating to the viewer's token.
        prefix = RESULTS_PREFIX + "/"
        if not path.startswith(prefix):
            raise UpstreamError(403, "Invalid impersonated Results request")
        namespace = unquote(path[len(prefix) :].split("/", 1)[0])
        logs = "/logs/" in path
        key = (namespace, logs)
        if key in self._results_permissions:
            return
        await self.require_access(namespace, "tekton.dev", "pipelineruns", "list")
        for resource in ("results", "records", *(("logs",) if logs else ())):
            for verb in ("get", "list"):
                await self.require_access(namespace, "results.tekton.dev", resource, verb)
        self._results_permissions.add(key)

    async def validate_viewer(self):
        if self.impersonate_group:
            async with Gateway(self._viewer_token) as gateway:
                return await gateway.kube_json("GET", "/apis/user.openshift.io/v1/users/~")
        return await self.kube_json("GET", "/apis/user.openshift.io/v1/users/~")

    async def _check_results(self, response: httpx.Response) -> httpx.Response:
        if response.status_code == 401:
            # Results returns 401 for both expired tokens and namespace RBAC denials.
            # Validate the session before allowing callers to skip an inaccessible tenant.
            if self._session_check is None:
                self._session_check = asyncio.create_task(self.validate_viewer())
            await self._session_check
            raise UpstreamError(403, "You do not have access to this Tekton Results history")
        return self._check(response)

    async def pipeline(self, namespace: str, name: str) -> dict:
        return await self.kube_json("GET", f"/apis/tekton.dev/v1/namespaces/{quote(namespace)}/pipelines/{quote(name)}")

    async def run(self, namespace: str, name: str) -> dict:
        return await self.kube_json(
            "GET", f"/apis/tekton.dev/v1/namespaces/{quote(namespace)}/pipelineruns/{quote(name)}"
        )

    async def cronjob(self, namespace: str, name: str) -> dict:
        return await self.kube_json(
            "GET", f"/apis/batch/v1/namespaces/{quote(namespace)}/cronjobs/{quote(name, safe='')}"
        )

    async def pod(self, namespace: str, name: str) -> dict:
        return await self.kube_json("GET", f"/api/v1/namespaces/{quote(namespace)}/pods/{quote(name)}")

    async def list_events(self, namespace: str, name: str):
        token = ""
        while True:
            params = {"limit": 200, "fieldSelector": f"involvedObject.name={name}"}
            if token:
                params["continue"] = token
            data = await self.kube_json("GET", f"/api/v1/namespaces/{quote(namespace)}/events", params=params)
            for event in data.get("items", []):
                yield event
            token = data.get("metadata", {}).get("continue", "")
            if not token:
                return

    async def list_kube(
        self, namespace: str, resource: str, *, api_group: str = "tekton.dev/v1", label_selector: str | None = None
    ):
        token = ""
        while True:
            params = {"limit": 500}
            if token:
                params["continue"] = token
            if label_selector:
                params["labelSelector"] = label_selector
            data = await self.kube_json(
                "GET", f"/apis/{api_group}/namespaces/{quote(namespace)}/{resource}", params=params
            )
            for item in data.get("items", []):
                yield item
            token = data.get("metadata", {}).get("continue", "")
            if not token:
                return

    async def list_records(
        self,
        namespace: str,
        *,
        filter_text: str,
        fields: tuple[str, ...] = (),
        page_size: int | None = None,
    ):
        token = ""
        while True:
            params = {
                "filter": filter_text,
                "page_size": RESULTS_PAGE_SIZE if page_size is None else page_size,
                "order_by": "create_time desc",
            }
            if fields:
                params["fields"] = ",".join(f"records.data.value.{field}" for field in fields) + ",next_page_token"
            if token:
                params["page_token"] = token
            data = await self.results_json(f"{RESULTS_PREFIX}/{quote(namespace)}/results/-/records", params=params)
            for record in data.get("records", []):
                try:
                    run = json.loads(base64.b64decode(record["data"]["value"]))
                except (KeyError, ValueError, TypeError):
                    continue
                yield record, run
            token = data.get("next_page_token") or data.get("nextPageToken") or ""
            if not token:
                return

    async def archived_run(self, namespace: str, name: str, uid: str | None = None):
        # Tekton Results permits multiple runs with the same name after pruning.
        escaped = name.replace("\\", "\\\\").replace("'", "\\'")
        query = f"data_type == PIPELINE_RUN && data.metadata.name == '{escaped}'"
        async for record, run in self.list_records(namespace, filter_text=query):
            if uid is None or run.get("metadata", {}).get("uid") == uid:
                return record, run
        raise UpstreamError(404, "PipelineRun was not found in Tekton Results")

    async def log_text(self, client: httpx.AsyncClient, path: str, *, params: dict | None = None):
        if client is self.results:
            await self.authorize_results(path)
        chunks = []
        length = 0
        truncated = False
        async with client.stream("GET", path, params=params) as response:
            if response.is_error:
                await response.aread()
            if client is self.results:
                await self._check_results(response)
            else:
                self._check(response)
            async for chunk in response.aiter_bytes():
                remaining = 8_000_000 - length
                if len(chunk) > remaining:
                    chunks.append(chunk[:remaining])
                    truncated = True
                    break
                chunks.append(chunk)
                length += len(chunk)
        return b"".join(chunks).decode("utf-8", errors="replace"), truncated

    async def archived_logs(self, record_name: str):
        log_name = record_name.replace("/records/", "/logs/", 1)
        return await self.log_text(self.results, f"{RESULTS_PREFIX}/{log_name}")

    async def live_logs(self, namespace: str, run_name: str):
        taskruns = []
        async for taskrun in self.list_kube(namespace, "taskruns", label_selector=f"tekton.dev/pipelineRun={run_name}"):
            taskruns.append(taskrun)
        taskruns.sort(key=lambda task: task.get("metadata", {}).get("creationTimestamp", ""))
        sections = []
        truncated = False
        missing = False
        for taskrun in taskruns:
            pod = taskrun.get("status", {}).get("podName")
            if not pod:
                missing = True
                continue
            for step in taskrun.get("status", {}).get("steps", []):
                container = step.get("container") or f"step-{step.get('name', '')}"
                try:
                    contents, clipped = await self.log_text(
                        self.kube,
                        f"/api/v1/namespaces/{quote(namespace)}/pods/{quote(pod)}/log",
                        params={"container": container},
                    )
                except UpstreamError as error:
                    if error.status in (400, 404):
                        missing = True
                        continue
                    raise
                sections.append(f"## {taskrun['metadata']['name']} / {step.get('name', container)}\n{contents}")
                truncated = truncated or clipped
        return "\n\n".join(sections), truncated, missing

    async def follow_step_logs(self, namespace: str, pod: str, container: str):
        path = f"/api/v1/namespaces/{quote(namespace)}/pods/{quote(pod)}/log"
        async with self.kube.stream(
            "GET", path, params={"container": container, "follow": "true"}, timeout=None
        ) as response:
            if response.is_error:
                await response.aread()
            self._check(response)
            async for chunk in response.aiter_text():
                yield chunk
