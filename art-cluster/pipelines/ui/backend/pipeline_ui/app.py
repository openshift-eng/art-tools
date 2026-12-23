"""ART Pipelines UI API and static frontend."""

import asyncio
import base64
import json
import logging
import os
import re
import secrets
import ssl
from contextlib import aclosing, asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryFile
from typing import Annotated, Literal
from uuid import UUID, uuid4

import asyncpg
import httpx
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import AnyHttpUrl, BaseModel, Field, ValidationError, field_validator, model_validator

from . import build_health, build_history, konflux_activity, loki, resource_usage
from .build_query_cache import BuildQueryCache
from .cluster import RESULTS_CA, Gateway, UpstreamError
from .components import component_details
from .documentation import pipeline_documentation
from .gitlab_read import GitLabReader, GitLabReadError, service_token
from .health import health_order, health_run
from .health_cache import HealthCache, encode_rows
from .health_history import load_namespace_health
from .health_shared import SharedHealthCache
from .messages import pipeline_warning, status_message
from .rebuild import (
    REBUILT_FROM_ANNOTATION,
    REBUILT_FROM_NAME_ANNOTATION,
    InvalidRun,
    build_run,
    parameter_form,
    pipeline_name,
)
from .release_cache import GITLAB_KEY, SharedReleaseCache
from .releases import (
    attach_preparation,
    discover_releases,
    group_owners,
    preparation_runs,
    release_catalog,
    release_detail,
    scoped_releases,
)
from .resource_averages import run_sample
from .run_cache import RUN_FIELDS, TENANT_CONCURRENCY, TENANT_TIMEOUT, SharedRunCache

NAMESPACES = tuple(
    namespace.strip() for namespace in os.getenv("PIPELINE_NAMESPACES", "").split(",") if namespace.strip()
)
PIPELINE_ORDER = (
    ("schedule-layered-products-scan",),
    ("layered-products-scan",),
    ("build-layered-products",),
    ("olm-bundle-konflux",),
    ("build-fbc",),
    ("release-from-fbc", "binary-release", "binary-release-konflux"),
    ("trigger-prod-release",),
)
PIPELINE_PRIORITY = {name: priority for priority, names in enumerate(PIPELINE_ORDER) for name in names}
SCHEDULER_JOB_ANNOTATION = "art.openshift.io/scheduler-job"
SCHEDULER_JOB_REF = re.compile(r"([a-z0-9](?:[-a-z0-9]*[a-z0-9])?)/([a-z0-9](?:[-.a-z0-9]*[a-z0-9])?)")
CSRF_COOKIE = "__Host-art-pipelines-csrf"
IMPERSONATION_COOKIE = "__Host-art-pipelines-impersonation"
INCIDENTS_FILE = Path(os.getenv("INCIDENTS_FILE", "/etc/incidents/incidents.json"))
MAX_INCIDENTS = 20
MAX_INCIDENT_HISTORY_ENTRIES = 50
MAX_INCIDENTS_JSON_BYTES = 900 * 1024
logger = logging.getLogger(__name__)


async def collect_health(namespaces):
    token = Path(os.environ["HEALTH_CACHE_TOKEN_FILE"]).read_text().strip()
    if not token:
        raise RuntimeError("The health collector token is empty")
    async with Gateway(token) as gateway:

        async def collect_namespace(namespace):
            errors = []
            items = await load_namespace_health(
                gateway, namespace, errors, lambda run, source: health_run(run, run_summary(run, source))
            )
            return namespace, {"items": items, "errors": errors}

        async with asyncio.TaskGroup() as tasks:
            collected = [tasks.create_task(collect_namespace(namespace)) for namespace in namespaces]
        return dict(task.result() for task in collected)


async def collect_runs(namespaces):
    token = Path(os.environ["HEALTH_CACHE_TOKEN_FILE"]).read_text().strip()
    if not token:
        raise RuntimeError("The run collector token is empty")
    semaphore = asyncio.Semaphore(TENANT_CONCURRENCY)
    async with Gateway(token) as gateway:

        async def collect_namespace(namespace):
            errors = []
            try:
                async with semaphore, asyncio.timeout(TENANT_TIMEOUT):
                    items = await read_run_summaries(gateway, namespace, errors, True, fields=RUN_FIELDS)
            except (httpx.RequestError, TimeoutError):
                logger.warning("PipelineRun collection unavailable for %s", namespace)
                items = []
                errors.append(
                    {
                        "namespace": namespace,
                        "source": "collector",
                        "status": 502,
                        "message": "PipelineRun history is temporarily unavailable",
                    }
                )
            return namespace, {"items": items, "errors": errors}

        return dict(await asyncio.gather(*(collect_namespace(namespace) for namespace in namespaces)))


@asynccontextmanager
async def lifespan(application):
    cache = release_cache = query_cache = run_cache = None
    dsn = os.getenv("HEALTH_CACHE_DATABASE_URL", "")
    try:
        if dsn:
            cache = await SharedHealthCache.connect(NAMESPACES, dsn)
            run_cache = SharedRunCache(NAMESPACES, cache.pool)
            query_cache = BuildQueryCache(cache.pool)
            await query_cache.initialize()
            if os.getenv("RELEASE_HEALTH_CACHE_ENABLED") == "true":
                release_cache = await SharedReleaseCache.connect((*NAMESPACES, GITLAB_KEY), dsn)
        elif os.getenv("HEALTH_CACHE_TOKEN_FILE", ""):
            cache = HealthCache(NAMESPACES, collect_health)
            cache.start()
        application.state.health_cache = cache
        application.state.release_cache = release_cache
        application.state.build_query_cache = query_cache
        application.state.run_cache = run_cache
        yield
    finally:
        if release_cache:
            await release_cache.close()
        if cache:
            await cache.close()
        application.state.health_cache = None
        application.state.release_cache = None
        application.state.build_query_cache = None
        application.state.run_cache = None


app = FastAPI(title="ART Pipelines UI", docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)


class SourceRun(BaseModel):
    name: str
    uid: str


class CreateRun(BaseModel):
    namespace: str
    pipeline: str
    resourceVersion: str
    values: dict[str, object] = Field(default_factory=dict)
    workspaces: list[dict] = Field(default_factory=list)
    sourceRun: SourceRun | None = None


class IncidentLink(BaseModel):
    label: str = Field(min_length=1, max_length=80)
    url: AnyHttpUrl


class IncidentHistoryEntry(BaseModel):
    timestamp: str = ""
    note: str = Field(min_length=1, max_length=500)
    details: str = Field(default="", max_length=4000)


class Incident(BaseModel):
    id: str = Field(min_length=1, max_length=100)
    title: str = Field(min_length=1, max_length=160)
    message: str = Field(min_length=1, max_length=240)
    severity: Literal["info", "warning", "danger"] = "warning"
    status: Literal["investigating", "identified", "monitoring", "resolved", "deleted"]
    started: str | None = None
    updated: str | None = None
    resolvedAt: str | None = None
    deletedAt: str | None = None
    description: str = Field(default="", max_length=4000)
    links: list[IncidentLink] = Field(default_factory=list, max_length=10)
    showOnBanner: bool = True
    history: list[IncidentHistoryEntry] = Field(default_factory=list, max_length=MAX_INCIDENT_HISTORY_ENTRIES)

    @model_validator(mode="before")
    @classmethod
    def normalize_legacy_record(cls, value):
        if not isinstance(value, dict):
            return value
        normalized = dict(value)
        normalized.setdefault("showOnBanner", True)
        if "history" not in normalized:
            normalized["history"] = [
                {
                    "timestamp": normalized.get("started") or normalized.get("updated") or "",
                    "note": "Incident created.",
                }
            ]
        return normalized

    @field_validator("history", mode="before")
    @classmethod
    def retain_recent_history(cls, value):
        return value[-MAX_INCIDENT_HISTORY_ENTRIES:] if isinstance(value, list) else value


class IncidentCreate(BaseModel):
    title: str = Field(min_length=1, max_length=160)
    message: str = Field(min_length=1, max_length=240)
    severity: Literal["info", "warning", "danger"] = "warning"
    status: Literal["investigating", "identified", "monitoring"] = "investigating"
    description: str = Field(default="", max_length=4000)
    links: list[IncidentLink] = Field(default_factory=list, max_length=10)
    showOnBanner: bool = True


class IncidentUpdate(BaseModel):
    title: str = Field(min_length=1, max_length=160)
    message: str = Field(min_length=1, max_length=240)
    severity: Literal["info", "warning", "danger"] = "warning"
    status: Literal["investigating", "identified", "monitoring"] = "investigating"
    description: str = Field(default="", max_length=4000)
    links: list[IncidentLink] = Field(default_factory=list, max_length=10)
    showOnBanner: bool | None = None
    updateNote: str = Field(min_length=1, max_length=500)

    @field_validator("updateNote", mode="before")
    @classmethod
    def trim_update_note(cls, value):
        return value.strip() if isinstance(value, str) else value


@app.exception_handler(UpstreamError)
async def upstream_error(_request: Request, error: UpstreamError):
    return JSONResponse(
        status_code=error.status, content={"detail": error.message}, headers={"Cache-Control": "no-store"}
    )


@app.exception_handler(httpx.RequestError)
async def network_error(_request: Request, _error: httpx.RequestError):
    return JSONResponse(
        status_code=502,
        content={"detail": "Cluster service is temporarily unavailable"},
        headers={"Cache-Control": "no-store"},
    )


def user_token(request: Request) -> str:
    token = request.headers.get("x-forwarded-access-token", "")
    if not token:
        raise HTTPException(
            status_code=401, detail="OpenShift login is required", headers={"Cache-Control": "no-store"}
        )
    return token


def impersonation_groups() -> tuple[str, ...]:
    if not os.getenv("IMPERSONATION_TOKEN_FILE"):
        return ()
    return tuple(
        sorted(
            {
                group.strip()
                for group in os.getenv("IMPERSONATION_GROUPS", "").split(",")
                if re.fullmatch(r"art-[a-z0-9-]+-team-members", group.strip())
            }
        )
    )


def check_impersonation(user: dict, group: str):
    groups = user.get("groups", []) if isinstance(user, dict) else None
    if not isinstance(groups, list) or not all(isinstance(item, str) for item in groups):
        raise UpstreamError(502, "Original user membership could not be verified")
    if "art-members" not in groups:
        raise HTTPException(status_code=403, detail="Only ART members can impersonate tenant groups")
    if group not in impersonation_groups():
        raise HTTPException(status_code=403, detail="This tenant group is not available for impersonation")


@asynccontextmanager
async def request_gateway(request: Request):
    token = user_token(request)
    group = getattr(request, "cookies", {}).get(IMPERSONATION_COOKIE)
    if not group:
        async with Gateway(token) as gateway:
            yield gateway
        return
    # Always verify the original OAuth identity, never forwarded user/group headers.
    async with Gateway(token) as identity_gateway:
        try:
            user = await identity_gateway.kube_json("GET", "/apis/user.openshift.io/v1/users/~")
        except ValueError:
            raise UpstreamError(502, "Original user identity could not be verified") from None
    check_impersonation(user, group)
    try:
        delegate_token = Path(os.environ["IMPERSONATION_TOKEN_FILE"]).read_text().strip()
        if not delegate_token:
            raise OSError("Empty impersonation credential")
    except OSError:
        raise HTTPException(status_code=503, detail="Tenant group impersonation is temporarily unavailable") from None
    async with Gateway(delegate_token, impersonate_group=group, results_token=token) as gateway:
        yield gateway


def allowed_namespace(namespace: str) -> str:
    if namespace not in NAMESPACES:
        raise HTTPException(status_code=404, detail="Namespace is not configured")
    return namespace


def selected_namespaces(namespace: str | None) -> tuple[str, ...]:
    return (allowed_namespace(namespace),) if namespace else NAMESPACES


def check_csrf(request: Request) -> None:
    cookie = request.cookies.get(CSRF_COOKIE)
    header = request.headers.get("x-csrf-token")
    if not cookie or not header or not secrets.compare_digest(cookie, header):
        raise HTTPException(status_code=403, detail="Refresh the page before starting a run")


def run_summary(run: dict, source: str) -> dict:
    metadata = run.get("metadata", {})
    status = run.get("status") or {}
    condition = (status.get("conditions") or [{}])[0]
    reason = condition.get("reason") or "Unknown"
    if condition.get("status") == "Unknown":
        reason = "Running"
    warning = pipeline_warning(run)
    return {
        "namespace": metadata.get("namespace"),
        "name": metadata.get("name"),
        "uid": metadata.get("uid"),
        "pipeline": pipeline_name(run),
        "status": "Warning" if warning else reason,
        "message": warning or status_message(condition.get("message")),
        "created": metadata.get("creationTimestamp"),
        "started": status.get("startTime"),
        "completed": status.get("completionTime"),
        "source": source,
    }


def pipeline_summary(pipeline: dict) -> dict:
    metadata = pipeline.get("metadata", {})
    return {
        "namespace": metadata.get("namespace"),
        "name": metadata.get("name"),
        "description": pipeline.get("spec", {}).get("description", ""),
        "parameterCount": len(pipeline.get("spec", {}).get("params", [])),
    }


def cronjob_summary(cronjob: dict) -> dict:
    metadata, spec = cronjob["metadata"], cronjob["spec"]
    status = cronjob.get("status") or {}
    return {
        "namespace": metadata["namespace"],
        "name": metadata["name"],
        "schedule": spec["schedule"],
        "timeZone": spec.get("timeZone"),
        "suspended": spec.get("suspend", False),
        "activeJobs": len(status.get("active") or []),
        "lastScheduled": status.get("lastScheduleTime"),
        "lastSuccessful": status.get("lastSuccessfulTime"),
    }


def job_summary(job: dict) -> dict:
    metadata = job["metadata"]
    status = job.get("status") or {}
    conditions = {item["type"]: item for item in status.get("conditions") or [] if item.get("status") == "True"}
    result = "Pending"
    completed = status.get("completionTime")
    if "Failed" in conditions:
        result = "Failed"
        completed = conditions["Failed"].get("lastTransitionTime")
    elif "Complete" in conditions:
        result = "Succeeded"
    elif job.get("spec", {}).get("suspend"):
        result = "Suspended"
    elif status.get("active"):
        result = "Running"
    return {
        "name": metadata["name"],
        "status": result,
        "created": metadata.get("creationTimestamp"),
        "started": status.get("startTime"),
        "completed": completed,
    }


def pipeline_sort_key(pipeline: dict) -> tuple[str, int, str]:
    name = pipeline["name"]
    return (pipeline["namespace"], PIPELINE_PRIORITY.get(name, len(PIPELINE_ORDER)), name)


def event_summary(event: dict) -> dict:
    metadata = event.get("metadata", {})
    involved = event.get("involvedObject", {})
    return {
        "uid": metadata.get("uid"),
        "kind": involved.get("kind"),
        "object": involved.get("name"),
        "type": event.get("type", "Normal"),
        "reason": event.get("reason", ""),
        "message": status_message(event.get("message")),
        "count": event.get("count", 1),
        "firstSeen": event.get("firstTimestamp") or event.get("eventTime"),
        "lastSeen": event.get("lastTimestamp") or event.get("eventTime") or metadata.get("creationTimestamp"),
    }


async def read_run_summaries(
    gateway: Gateway, namespace: str, errors: list, selected: bool, *, include_health: bool = False, fields=None
) -> list[dict]:
    items = {}
    try:
        async for _record, run in gateway.list_records(
            namespace, filter_text="data_type == PIPELINE_RUN", **({"fields": fields} if fields else {})
        ):
            summary = run_summary(run, "archive")
            if include_health:
                summary = health_run(run, summary)
            if summary["uid"]:
                items[summary["uid"]] = summary
    except UpstreamError as error:
        if error.status == 401:
            raise
        if error.status != 403 or selected or include_health:
            errors.append(
                {"namespace": namespace, "source": "archive", "message": error.message, "status": error.status}
            )
    try:
        async for run in gateway.list_kube(namespace, "pipelineruns"):
            summary = run_summary(run, "live")
            if include_health:
                summary = health_run(run, summary)
            if summary["uid"]:
                items[summary["uid"]] = summary
    except UpstreamError as error:
        if error.status == 401:
            raise
        if error.status != 403 or selected or include_health:
            errors.append({"namespace": namespace, "source": "live", "message": error.message, "status": error.status})
    return list(items.values())


async def can_read_cached_runs(gateway, namespace):
    # Check current permissions with the viewer's credential on every request.
    attributes = [("tekton.dev", "pipelineruns", "list")]
    attributes.extend(
        ("results.tekton.dev", resource, verb) for resource in ("results", "records") for verb in ("get", "list")
    )
    try:
        reviews = await asyncio.gather(
            *(
                gateway.kube_json(
                    "POST",
                    "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
                    json={
                        "apiVersion": "authorization.k8s.io/v1",
                        "kind": "SelfSubjectAccessReview",
                        "spec": {
                            "resourceAttributes": {
                                "namespace": namespace,
                                "group": group,
                                "resource": resource,
                                "verb": verb,
                            }
                        },
                    },
                )
                for group, resource, verb in attributes
            )
        )
        if any(review.get("status", {}).get("evaluationError") for review in reviews):
            raise UpstreamError(503, "Namespace authorization could not be verified")
        return all(review.get("status", {}).get("allowed") is True for review in reviews)
    except UpstreamError as error:
        if error.status != 403:
            raise
        return False


async def run_list_data(request, namespace, refresh):
    names = selected_namespaces(namespace)
    errors = []
    store = getattr(request.app.state, "run_cache", None)
    async with request_gateway(request) as gateway:
        if store is None:
            groups = await asyncio.gather(
                *(read_run_summaries(gateway, name, errors, namespace is not None) for name in names)
            )
            return groups, errors, None
        permissions = await asyncio.gather(*(can_read_cached_runs(gateway, name) for name in names))
        cached_names = tuple(name for name, allowed in zip(names, permissions) if allowed)
        try:
            cache = await store.read(cached_names) if cached_names else None
        except Exception:
            logger.exception("Shared PipelineRun cache read failed")
            raise HTTPException(status_code=503, detail="PipelineRun cache is temporarily unavailable") from None

        async def read(name, allowed):
            if not allowed:
                # Preserve partial live/archive access without exposing the collector's broader view.
                return await read_run_summaries(gateway, name, errors, namespace is not None)
            if name in cache.failures:
                errors.append(
                    {
                        "namespace": name,
                        "source": "cache",
                        "status": 502,
                        "message": "PipelineRun refresh failed; showing the last available snapshot",
                    }
                )
            return cache.entries.get(name, {}).get("items", [])

        groups = await asyncio.gather(*(read(name, allowed) for name, allowed in zip(names, permissions)))
        if cache is None:
            return groups, errors, None
        try:
            await store.track_demand(cache, cached_names, force=refresh)
        except Exception:
            logger.exception("Could not request PipelineRun refresh")
            cache.failures.update(cached_names)
        metadata = cache.metadata(cached_names)
        metadata["generations"] = {name: entry["generation"] for name, entry in cache.entries.items()}
        return groups, errors, metadata


async def cached_pipeline_health(gateway, cache, names, *, selected, refresh):
    store = cache if isinstance(cache, SharedHealthCache) else None
    if store:
        try:
            cache = await store.read(names)
        except Exception:
            logger.exception("Shared health cache read failed")
            raise HTTPException(status_code=503, detail="Shared health cache is temporarily unavailable") from None
    errors = []
    cached_names = []
    snapshots = {}

    async def read(namespace):
        if await can_read_cached_runs(gateway, namespace):
            cached_names.append(namespace)
            if namespace in cache.failures:
                errors.append(
                    {
                        "namespace": namespace,
                        "source": "cache",
                        "status": 502,
                        "message": "Background health refresh failed. Showing the previous snapshot.",
                    }
                )
            snapshot = cache.entries.get(namespace)
            if snapshot is not None:
                snapshots[namespace] = snapshot
                return snapshot["rows"]
            return []
        items = await load_namespace_health(
            gateway, namespace, errors, lambda run, source: health_run(run, run_summary(run, source))
        )
        return encode_rows(items)

    groups = await asyncio.gather(*(read(namespace) for namespace in names))
    if store:
        try:
            await store.track_demand(cache, cached_names, force=refresh)
        except Exception:
            logger.exception("Could not request shared health refresh")
            cache.failures.update(cached_names)
    else:
        cache.request(cached_names, force=refresh)
    rows = sorted((row for group in groups for row in group), key=lambda row: row[0])
    visible = {row[0][2] for row in rows}
    errors = [error for error in errors if selected or error["status"] != 403 or error["namespace"] in visible]
    metadata = cache.metadata(cached_names, snapshots=snapshots) if cached_names else None
    if store and metadata is not None:
        metadata["generations"] = {name: snapshot["generation"] for name, snapshot in snapshots.items()}
    body = b'{"items":[' + b",".join(row[1] for row in rows) + b'],"errors":' + json.dumps(errors).encode()
    if metadata is not None:
        body += b',"cache":' + json.dumps(metadata).encode()
    body += b'}'
    return Response(
        content=body,
        media_type="application/json",
        status_code=202 if metadata and metadata["warming"] else 200,
        headers={"Cache-Control": "no-store"},
    )


@app.get("/api/pipeline-health")
async def pipeline_health(
    request: Request,
    response: Response,
    namespace: str | None = None,
    group: str | None = Query(None, min_length=1, max_length=128),
    before: str | None = Query(None, max_length=1024),
    refresh: bool = False,
):
    if (group or before) and not namespace:
        raise HTTPException(status_code=400, detail="Select a namespace for group history")
    if before and not group:
        raise HTTPException(status_code=400, detail="Select a group for earlier chains")
    cursor = None
    if before:
        try:
            values = json.loads(base64.b64decode(before, altchars=b"-_", validate=True))
            if (
                not isinstance(values, list)
                or len(values) != 2
                or not all(isinstance(value, str) and value for value in values)
            ):
                raise ValueError("Invalid cursor")
            datetime.fromisoformat(values[0].replace("Z", "+00:00"))
            cursor = tuple(values)
        except (ValueError, TypeError):
            raise HTTPException(status_code=400, detail="Invalid history cursor") from None
    names = selected_namespaces(namespace)
    errors = []
    async with request_gateway(request) as gateway:
        cache = getattr(request.app.state, "health_cache", None)
        if cache is not None and group is None and before is None:
            return await cached_pipeline_health(gateway, cache, names, selected=namespace is not None, refresh=refresh)
        groups = await asyncio.gather(
            *(
                load_namespace_health(
                    gateway,
                    name,
                    errors,
                    lambda run, source: health_run(run, run_summary(run, source)),
                    group=group,
                    before=cursor,
                )
                for name in names
            )
        )
    visible = {run["namespace"] for group in groups for run in group}
    errors = [error for error in errors if namespace or error["status"] != 403 or error["namespace"] in visible]
    response.headers["Cache-Control"] = "no-store"
    return {
        "items": sorted(
            [item for items in groups for item in items],
            key=health_order,
        ),
        "errors": errors,
    }


async def cached_release_health(gateway, store, catalog, errors, *, cutoff, refresh, gitlab_configured):
    async def check(tenant):
        namespace = tenant["namespace"]
        if await can_read_cached_runs(gateway, namespace):
            return namespace, []
        return None, await preparation_runs(gateway, errors, namespace)

    checks = await asyncio.gather(*(check(tenant) for tenant in catalog))
    keys = [namespace for namespace, _runs in checks if namespace]
    if catalog and gitlab_configured:
        keys.append(GITLAB_KEY)
    try:
        cache = await store.read(keys)
        await store.track_demand(cache, keys, force=refresh)
    except Exception:
        logger.exception("Shared release status cache is unavailable")
        raise HTTPException(status_code=503, detail="Release Status cache is temporarily unavailable") from None

    runs = []
    # Match the catalog order, which the request-scoped path also uses.
    for namespace, accessible_runs in checks:
        runs.extend(cache.entries.get(namespace, {}).get("data", accessible_runs))
    gitlab_snapshot = cache.entries.get(GITLAB_KEY)
    items = []
    if gitlab_snapshot:
        items = scoped_releases(gitlab_snapshot["data"], group_owners(catalog), errors, cutoff=cutoff)
    for key in keys:
        if key in cache.failures:
            source = "GitLab release information" if key == GITLAB_KEY else f"{key}: preparation history"
            suffix = "showing the last snapshot" if key in cache.entries else "no snapshot is available yet"
            errors.append(f"{source} could not be refreshed; {suffix}")
    metadata = cache.metadata(keys)
    metadata["generations"] = {key: entry["generation"] for key, entry in cache.entries.items()}
    metadata["gitlabGeneration"] = gitlab_snapshot["generation"] if gitlab_snapshot else None
    return items, runs, metadata


@app.get("/api/releases")
async def releases(
    request: Request,
    response: Response,
    namespace: str | None = None,
    days: int = Query(7, ge=1, le=90),
    refresh: bool = False,
):
    response.headers["Cache-Control"] = "no-store"
    errors = []
    store = getattr(request.app.state, "release_cache", None)
    token = service_token()
    cutoff = (datetime.now(timezone.utc) - timedelta(days=days)).isoformat()
    metadata = None
    async with request_gateway(request) as gateway:
        catalog = await release_catalog(
            gateway, selected_namespaces(namespace), errors, selected=bool(namespace), include_runs=store is None
        )
        if store is not None:
            items, runs, metadata = await cached_release_health(
                gateway, store, catalog, errors, cutoff=cutoff, refresh=refresh, gitlab_configured=bool(token)
            )
        else:
            runs = [run for tenant in catalog for run in tenant["runs"]]
            items = []
            if catalog and token:
                try:
                    async with GitLabReader(token) as reader:
                        items = await discover_releases(reader, days, errors, group_owners(catalog))
                except GitLabReadError as error:
                    errors.append(str(error))
    if catalog and not token:
        errors.append("GitLab access is not configured; preparation runs are available")
    items = attach_preparation(items, runs)
    items = [
        item
        for item in items
        if item.get("mr") or (item.get("updated") or "") >= cutoff or item["preparation"]["status"] == "Running"
    ]
    result = {
        "items": items,
        "errors": errors,
        "gitlabConfigured": bool(token),
        "supportedNamespaces": [tenant["namespace"] for tenant in catalog],
        "observedAt": metadata["updatedAt"] if metadata is not None else datetime.now(timezone.utc).isoformat(),
        "days": days,
    }
    if metadata is not None:
        result["cache"] = metadata
    return result


@app.get("/api/releases/mrs/{iid}")
async def shipment_release_detail(
    request: Request,
    response: Response,
    iid: int,
    sha: str = Query(min_length=1, max_length=64),
    namespace: str | None = None,
):
    response.headers["Cache-Control"] = "no-store"
    errors = []
    async with request_gateway(request) as gateway:
        catalog = await release_catalog(gateway, selected_namespaces(namespace), errors, selected=bool(namespace))
    if not catalog:
        raise HTTPException(status_code=404, detail="No accessible release-from-fbc pipeline was found")
    token = service_token()
    if not token:
        raise HTTPException(status_code=503, detail="GitLab access is not configured")
    try:
        async with GitLabReader(token) as reader:
            detail = await release_detail(reader, iid, sha, group_owners(catalog))
            detail["issues"].extend(errors)
            return detail
    except GitLabReadError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error


async def find_run(gateway: Gateway, namespace: str, name: str, uid: str | None = None):
    uid = uid or None
    try:
        run = await gateway.run(namespace, name)
        if uid is None or run.get("metadata", {}).get("uid") == uid:
            return run, "live", None
    except UpstreamError as error:
        if error.status != 404:
            raise
    record, run = await gateway.archived_run(namespace, name, uid)
    return run, "archive", record["name"]


@app.get("/api/health")
async def health():
    return {"ready": True}


@app.get("/api/ready")
async def ready(request: Request):
    cache = getattr(request.app.state, "health_cache", None)
    is_ready = await cache.is_ready() if isinstance(cache, SharedHealthCache) else cache is None or cache.ready
    return JSONResponse({"ready": is_ready}, status_code=200 if is_ready else 503)


@app.get("/api/incidents")
async def incidents(request: Request, response: Response):
    response.headers["Cache-Control"] = "no-store"
    try:
        data = json.loads(INCIDENTS_FILE.read_text())
    except FileNotFoundError:
        data = {"incidents": []}
    except (OSError, json.JSONDecodeError) as error:
        logger.warning("Could not read incident data from %s: %s", INCIDENTS_FILE, error)
        raise HTTPException(status_code=503, detail="Incident information is temporarily unavailable") from error

    if not isinstance(data, dict) or not isinstance(data.get("incidents"), list):
        logger.warning("Incident data in %s must contain an incidents list", INCIDENTS_FILE)
        raise HTTPException(status_code=503, detail="Incident information is temporarily unavailable")

    items = []
    for entry in data["incidents"]:
        try:
            items.append(Incident.model_validate(entry).model_dump(mode="json"))
        except (ValidationError, TypeError) as error:
            logger.warning("Ignoring invalid incident entry in %s: %s", INCIDENTS_FILE, error)
    async with request_gateway(request) as gateway:
        can_manage = await can_manage_incidents(gateway)
        if can_manage:
            _configmap, current_items = await read_incident_configmap(gateway)
            items = [item.model_dump(mode="json") for item in current_items]
    return {"incidents": items, "canManage": can_manage}


INCIDENT_CONFIGMAP_PATH = "/api/v1/namespaces/art-pipelines-ui/configmaps/art-pipelines-incidents"


def incident_timestamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def append_incident_history(history: list[IncidentHistoryEntry], entry: IncidentHistoryEntry):
    return [*history, entry][-MAX_INCIDENT_HISTORY_ENTRIES:]


async def can_manage_incidents(gateway: Gateway) -> bool:
    try:
        review = await gateway.kube_json(
            "POST",
            "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
            json={
                "apiVersion": "authorization.k8s.io/v1",
                "kind": "SelfSubjectAccessReview",
                "spec": {
                    "resourceAttributes": {
                        "namespace": "art-pipelines-ui",
                        "verb": "patch",
                        "resource": "configmaps",
                        "name": "art-pipelines-incidents",
                    }
                },
            },
        )
        return bool(review.get("status", {}).get("allowed"))
    except UpstreamError as error:
        if error.status != 403:
            logger.warning("Could not check incident management permission: %s", error.message)
        return False


async def read_incident_configmap(gateway: Gateway):
    configmap = await gateway.kube_json("GET", INCIDENT_CONFIGMAP_PATH)
    try:
        content = json.loads(configmap.get("data", {}).get("incidents.json", '{"incidents":[]}'))
        if not isinstance(content, dict) or not isinstance(content.get("incidents"), list):
            raise ValueError("incidents.json must contain an incidents list")
        items = [Incident.model_validate(item) for item in content["incidents"]]
    except (json.JSONDecodeError, TypeError, ValueError, ValidationError) as error:
        logger.warning("Cannot update malformed incident ConfigMap: %s", error)
        raise HTTPException(
            status_code=503, detail="Incident data must be corrected before it can be edited"
        ) from error
    return configmap, items


async def write_incident_configmap(gateway: Gateway, configmap: dict, items: list[Incident]):
    while len(items) > MAX_INCIDENTS:
        removable = [
            (index, item.deletedAt or item.resolvedAt or item.updated or item.started or "")
            for index, item in enumerate(items)
            if item.status in ("deleted", "resolved")
        ]
        if not removable:
            raise HTTPException(
                status_code=409,
                detail=f"There are already {MAX_INCIDENTS} active incidents. Resolve an incident before creating another.",
            )
        deleted_items = [entry for entry in removable if items[entry[0]].status == "deleted"]
        oldest_index = min(deleted_items or removable, key=lambda entry: entry[1])[0]
        items.pop(oldest_index)

    serialized = [item.model_dump(mode="json") for item in items]
    incidents_json = json.dumps({"incidents": serialized}, indent=2, ensure_ascii=False)
    if len(incidents_json.encode("utf-8")) > MAX_INCIDENTS_JSON_BYTES:
        raise HTTPException(
            status_code=413,
            detail="Incident history is too large to save. Remove old resolved incidents or shorten their details.",
        )
    await gateway.kube_json(
        "PATCH",
        INCIDENT_CONFIGMAP_PATH,
        headers={"Content-Type": "application/merge-patch+json"},
        json={
            "metadata": {"resourceVersion": configmap["metadata"]["resourceVersion"]},
            "data": {"incidents.json": incidents_json},
        },
    )
    return {"incidents": serialized, "canManage": True}


@app.post("/api/incidents", status_code=201)
async def create_incident(request: Request, body: IncidentCreate):
    check_csrf(request)
    async with request_gateway(request) as gateway:
        configmap, items = await read_incident_configmap(gateway)
        now = incident_timestamp()
        items.append(
            Incident(
                id=str(uuid4()),
                started=now,
                updated=now,
                history=[IncidentHistoryEntry(timestamp=now, note="Incident created.", details=body.description)],
                **body.model_dump(),
            )
        )
        return await write_incident_configmap(gateway, configmap, items)


@app.put("/api/incidents/{incident_id}")
async def update_incident(request: Request, incident_id: str, body: IncidentUpdate):
    check_csrf(request)
    async with request_gateway(request) as gateway:
        configmap, items = await read_incident_configmap(gateway)
        for index, incident in enumerate(items):
            if incident.id == incident_id:
                now = incident_timestamp()
                changes = body.model_dump(exclude={"showOnBanner", "updateNote"})
                changes["links"] = body.links
                changes.update(
                    {
                        "showOnBanner": incident.showOnBanner if body.showOnBanner is None else body.showOnBanner,
                        "history": append_incident_history(
                            incident.history,
                            IncidentHistoryEntry(timestamp=now, note=body.updateNote, details=body.description),
                        ),
                        "updated": now,
                        "resolvedAt": None,
                    }
                )
                updated = incident.model_copy(update=changes)
                items[index] = updated
                return await write_incident_configmap(gateway, configmap, items)
    raise HTTPException(status_code=404, detail="Incident was not found")


@app.post("/api/incidents/{incident_id}/close")
async def close_incident(request: Request, incident_id: str):
    check_csrf(request)
    async with request_gateway(request) as gateway:
        configmap, items = await read_incident_configmap(gateway)
        for index, incident in enumerate(items):
            if incident.id == incident_id:
                if incident.status != "resolved":
                    now = incident_timestamp()
                    items[index] = incident.model_copy(
                        update={
                            "status": "resolved",
                            "updated": now,
                            "resolvedAt": now,
                            "history": append_incident_history(
                                incident.history, IncidentHistoryEntry(timestamp=now, note="Incident closed.")
                            ),
                        }
                    )
                return await write_incident_configmap(gateway, configmap, items)
    raise HTTPException(status_code=404, detail="Incident was not found")


@app.delete("/api/incidents/{incident_id}")
async def delete_incident(request: Request, incident_id: str):
    check_csrf(request)
    async with request_gateway(request) as gateway:
        configmap, items = await read_incident_configmap(gateway)
        for index, incident in enumerate(items):
            if incident.id == incident_id:
                if incident.status != "deleted":
                    now = incident_timestamp()
                    items[index] = incident.model_copy(
                        update={
                            "status": "deleted",
                            "updated": now,
                            "deletedAt": now,
                            "history": append_incident_history(
                                incident.history, IncidentHistoryEntry(timestamp=now, note="Incident marked deleted.")
                            ),
                        }
                    )
                return await write_incident_configmap(gateway, configmap, items)
    raise HTTPException(status_code=404, detail="Incident was not found")


@app.get("/api/session")
async def session(request: Request, response: Response):
    async with Gateway(user_token(request)) as gateway:
        user = await gateway.kube_json("GET", "/apis/user.openshift.io/v1/users/~")
    csrf = request.cookies.get(CSRF_COOKIE) or secrets.token_urlsafe(32)
    response.headers["Cache-Control"] = "no-store"
    response.set_cookie(CSRF_COOKIE, csrf, secure=True, httponly=False, samesite="strict", path="/")
    groups = impersonation_groups() if "art-members" in user.get("groups", []) else ()
    group = request.cookies.get(IMPERSONATION_COOKIE)
    if group and group not in groups:
        response.delete_cookie(IMPERSONATION_COOKIE, secure=True, httponly=True, samesite="strict")
        group = None
    return {
        "csrfToken": csrf,
        "user": user["metadata"]["name"],
        "isArtMember": "art-members" in user.get("groups", []) and not group,
        **(
            {"resourceDashboard": True}
            if resource_usage.deployment_enabled() and "art-members" in user.get("groups", []) and not group
            else {}
        ),
        "canImpersonate": bool(groups),
        "impersonationGroups": list(groups),
        "impersonatingGroup": group,
    }


class ImpersonationSelection(BaseModel):
    group: str = Field(min_length=1, max_length=253)


@app.post("/api/impersonation")
async def start_impersonation(request: Request, response: Response, body: ImpersonationSelection):
    check_csrf(request)
    async with Gateway(user_token(request)) as gateway:
        user = await gateway.kube_json("GET", "/apis/user.openshift.io/v1/users/~")
    check_impersonation(user, body.group)
    response.headers["Cache-Control"] = "no-store"
    response.set_cookie(IMPERSONATION_COOKIE, body.group, secure=True, httponly=True, samesite="strict", path="/")
    logger.info("Tenant group impersonation started: actor=%s group=%s", user["metadata"]["name"], body.group)
    return {"impersonatingGroup": body.group}


@app.delete("/api/impersonation")
async def stop_impersonation(request: Request, response: Response):
    check_csrf(request)
    async with Gateway(user_token(request)) as gateway:
        user = await gateway.kube_json("GET", "/apis/user.openshift.io/v1/users/~")
    response.headers["Cache-Control"] = "no-store"
    response.delete_cookie(IMPERSONATION_COOKIE, secure=True, httponly=True, samesite="strict", path="/")
    logger.info("Tenant group impersonation stopped: actor=%s", user["metadata"]["name"])
    return {"impersonatingGroup": None}


@app.get("/api/namespaces")
async def namespaces(request: Request):
    async with request_gateway(request) as gateway:

        async def visible(namespace: str):
            try:
                await gateway.kube_json(
                    "GET", f"/apis/tekton.dev/v1/namespaces/{namespace}/pipelines", params={"limit": 1}
                )
                return namespace
            except UpstreamError as error:
                if error.status == 403:
                    return None
                raise

        found = await asyncio.gather(*(visible(namespace) for namespace in NAMESPACES))
    return {"namespaces": [namespace for namespace in found if namespace]}


async def history_groups(request: Request, namespace: str | None):
    names = selected_namespaces(namespace)
    async with request_gateway(request) as gateway:

        async def enabled(current):
            try:
                return await build_history.tenant_groups(gateway, current)
            except UpstreamError as error:
                if not namespace and error.status == 403:
                    return []
                raise

        found = await asyncio.gather(*(enabled(current) for current in names))
    return build_history.sorted_groups(group for groups in found for group in groups)


@app.get("/api/build-history/groups")
async def build_history_groups(request: Request, response: Response, namespace: str | None = None):
    response.headers["Cache-Control"] = "no-store"
    return {"groups": await history_groups(request, namespace)}


@app.get("/api/build-health")
async def build_health_statistics(
    request: Request, response: Response, filters: Annotated[build_health.HealthQuery, Query()]
):
    response.headers["Cache-Control"] = "no-store"
    groups = await history_groups(request, filters.namespace)
    cache = getattr(request.app.state, "build_query_cache", None)
    if cache is not None:
        return await cache.statistics(filters, groups)
    return await build_health.statistics(filters, groups)


@app.get("/api/konflux-activity")
async def konflux_activity_snapshot(
    request: Request,
    response: Response,
    namespace: str | None = None,
    worker_usage: bool = False,
    worker_namespace: str | None = None,
):
    response.headers["Cache-Control"] = "no-store"
    names = selected_namespaces(namespace)
    worker_scope = worker_namespace or namespace or None
    if worker_scope:
        selected_namespaces(worker_scope)
    if worker_namespace and (not worker_usage or (namespace and namespace != worker_namespace)):
        raise HTTPException(
            status_code=400, detail="Worker usage must match the selected tenant", headers={"Cache-Control": "no-store"}
        )
    if worker_usage and not worker_scope and request.cookies.get(IMPERSONATION_COOKIE):
        raise HTTPException(
            status_code=403,
            detail="Shared ART worker usage is available only to ART members",
            headers={"Cache-Control": "no-store"},
        )
    deadline = asyncio.get_running_loop().time() + konflux_activity.SNAPSHOT_TIMEOUT
    try:
        async with asyncio.timeout_at(deadline):
            async with request_gateway(request) as gateway:
                options = {"deadline": deadline - konflux_activity.SNAPSHOT_CLEANUP_RESERVE}
                cache = getattr(request.app.state, "build_query_cache", None)
                if cache is not None:
                    options["cache"] = cache
                if worker_usage:
                    if not worker_scope:
                        try:
                            user = await gateway.kube_json("GET", "/apis/user.openshift.io/v1/users/~")
                        except ValueError:
                            raise UpstreamError(502, "ART membership could not be verified") from None
                        groups = user.get("groups") if isinstance(user, dict) else None
                        if not isinstance(groups, list) or not all(isinstance(group, str) for group in groups):
                            raise UpstreamError(502, "ART membership could not be verified")
                        if "art-members" not in groups:
                            raise HTTPException(
                                status_code=403,
                                detail="Shared ART worker usage is available only to ART members",
                                headers={"Cache-Control": "no-store"},
                            )
                    options.update(include_worker_usage=True, worker_namespace=worker_scope)
                try:
                    return await konflux_activity.snapshot(gateway, names, **options)
                except UpstreamError as error:
                    if error.status == 401 and request.cookies.get(IMPERSONATION_COOKIE):
                        raise UpstreamError(503, "Tenant group impersonation is temporarily unavailable") from None
                    raise
    except TimeoutError:
        raise UpstreamError(503, "Live build snapshot exceeded its request deadline") from None


@app.get("/api/konflux-load")
async def konflux_shared_load(request: Request, response: Response, access_namespace: str):
    response.headers["Cache-Control"] = "no-store"
    allowed_namespace(access_namespace)
    deadline = asyncio.get_running_loop().time() + konflux_activity.SNAPSHOT_TIMEOUT
    try:
        async with asyncio.timeout_at(deadline):
            async with request_gateway(request) as gateway:
                try:
                    options = {"deadline": deadline - konflux_activity.SNAPSHOT_CLEANUP_RESERVE}
                    cache = getattr(request.app.state, "build_query_cache", None)
                    if cache is not None:
                        options["cache"] = cache
                    return await konflux_activity.shared_load(gateway, access_namespace, NAMESPACES, **options)
                except UpstreamError as error:
                    if error.status == 401 and request.cookies.get(IMPERSONATION_COOKIE):
                        raise UpstreamError(503, "Tenant group impersonation is temporarily unavailable") from None
                    raise
    except TimeoutError:
        raise UpstreamError(503, "Shared cluster load exceeded its request deadline") from None


async def require_observability_member(request: Request):
    # Use the original session and disable access while impersonating a tenant.
    headers = {"Cache-Control": "no-store"}
    token = user_token(request)
    if request.cookies.get(IMPERSONATION_COOKIE):
        raise HTTPException(403, "Resource usage is available only to ART members", headers=headers)
    async with Gateway(token) as gateway:
        user = await gateway.kube_json("GET", "/apis/user.openshift.io/v1/users/~")
    groups = user.get("groups") if isinstance(user, dict) else None
    if not isinstance(groups, list) or "art-members" not in groups:
        raise HTTPException(403, "Resource usage is available only to ART members", headers=headers)
    if not resource_usage.deployment_enabled():
        raise HTTPException(503, "Observability is unavailable", headers=headers)


async def resource_usage_pool(request: Request):
    await require_observability_member(request)
    headers = {"Cache-Control": "no-store"}
    cache = getattr(request.app.state, "health_cache", None)
    if not isinstance(cache, SharedHealthCache):
        raise HTTPException(503, "Resource usage archive is unavailable", headers=headers)
    return cache.pool


@app.get("/api/resource-usage")
async def pipeline_resource_usage(
    request: Request,
    response: Response,
    namespace: str = "",
    pipeline: Annotated[str, Query(max_length=253)] = "",
    mode: Literal["normal", "dry-run", "mock", "all"] = "normal",
    days: Annotated[int, Query(ge=1, le=90)] = 30,
    before: datetime | None = None,
    before_uid: UUID | None = None,
):
    response.headers["Cache-Control"] = "no-store"
    pool = await resource_usage_pool(request)
    if namespace:
        allowed_namespace(namespace)
    if (before is None) != (before_uid is None) or (before and before.utcoffset() is None):
        raise HTTPException(
            400, "A timestamp with a time zone and a run UID are required", headers={"Cache-Control": "no-store"}
        )
    scope = [namespace] if namespace else list(NAMESPACES)
    try:
        async with pool.acquire() as connection, connection.transaction(isolation="repeatable_read", readonly=True):
            daily = await connection.fetch(
                """SELECT day, namespace, pipeline, mode, outcome, runs, covered,
                    cpu_request_pct, cpu_limit_pct, memory_request_pct, memory_limit_pct, oom_runs, averages
                FROM pipeline_resource_daily WHERE namespace=ANY($1::text[])
                    AND day >= (now() AT TIME ZONE 'UTC')::date - ($4::int - 1)
                    AND ($2='' OR pipeline=$2) AND ($3='all' OR mode=$3)
                ORDER BY day, namespace, pipeline, mode, outcome""",
                scope,
                pipeline,
                mode,
                days,
            )
            runs = await connection.fetch(
                """SELECT uid, namespace, pipeline, completed, outcome, mode,
                    jsonb_build_object('name', summary->'name', 'coverage', summary->'coverage',
                        'group', summary->'group', 'cpuRequestPct', summary->'cpuRequestPct',
                        'cpuLimitPct', summary->'cpuLimitPct', 'memoryRequestPct', summary->'memoryRequestPct',
                        'memoryLimitPct', summary->'memoryLimitPct', 'oom', summary->'oom') AS summary
                FROM pipeline_resource_runs WHERE namespace=ANY($1::text[]) AND ($2='' OR pipeline=$2)
                    AND ($3='all' OR mode=$3)
                    AND completed >= (((now() AT TIME ZONE 'UTC')::date - (least($4::int, 30) - 1))::timestamp
                                      AT TIME ZONE 'UTC')
                    AND ($5::timestamptz IS NULL OR (completed, uid) < ($5, $6::text))
                ORDER BY completed DESC, uid DESC LIMIT 100""",
                scope,
                pipeline,
                mode,
                days,
                before,
                str(before_uid) if before_uid else None,
            )
            collected = await connection.fetchval(
                """SELECT max(summary->>'averageCollectedAt') FROM pipeline_resource_runs
                WHERE namespace=ANY($1::text[]) AND ($2='' OR pipeline=$2)
                    AND ($3='all' OR mode=$3)""",
                scope,
                pipeline,
                mode,
            )
            samples = (
                await connection.fetch(
                    """SELECT uid, namespace, pipeline, completed, outcome,
                    jsonb_build_object('name',summary->'name','pods',
                        (SELECT jsonb_agg(jsonb_build_object('startedAt',pod->'startedAt',
                            'finishedAt',pod->'finishedAt','average',pod->'average'))
                         FROM jsonb_array_elements(summary->'pods') pod)) AS summary
                FROM pipeline_resource_runs WHERE namespace=ANY($1::text[])
                    AND ($2='' OR pipeline=$2) AND ($3='all' OR mode=$3)
                    AND completed >= (((now() AT TIME ZONE 'UTC')::date - ($4::int - 1))::timestamp
                                      AT TIME ZONE 'UTC')
                ORDER BY completed DESC, uid DESC LIMIT 5001""",
                    scope,
                    pipeline,
                    mode,
                    days,
                )
                if days <= 30
                else []
            )
    except (asyncpg.PostgresError, OSError, TimeoutError):
        raise HTTPException(
            503, "Resource usage archive is temporarily unavailable", headers={"Cache-Control": "no-store"}
        ) from None
    return {
        "averageCollectedAt": collected,
        "samples": [run_sample(row) for row in samples[:5000]],
        "samplesTruncated": len(samples) > 5000,
        "daily": [{**dict(row), "averages": json.loads(row["averages"])} for row in daily],
        "runs": [{**dict(row), "summary": json.loads(row["summary"])} for row in runs],
    }


@app.get("/api/resource-usage/runs/{uid}")
async def pipeline_resource_run(request: Request, response: Response, uid: UUID):
    response.headers["Cache-Control"] = "no-store"
    pool = await resource_usage_pool(request)
    try:
        row = await pool.fetchrow(
            """SELECT * FROM pipeline_resource_runs WHERE uid=$1 AND namespace=ANY($2::text[])
               AND completed >= (((now() AT TIME ZONE 'UTC')::date - 29)::timestamp AT TIME ZONE 'UTC')""",
            str(uid),
            list(NAMESPACES),
        )
    except (asyncpg.PostgresError, OSError, TimeoutError):
        raise HTTPException(
            503, "Resource usage archive is temporarily unavailable", headers={"Cache-Control": "no-store"}
        ) from None
    if not row:
        raise HTTPException(404, "Resource summary is unavailable", headers={"Cache-Control": "no-store"})
    return {**dict(row), "summary": json.loads(row["summary"])}


@app.get("/api/build-history")
async def build_history_search(
    request: Request, response: Response, filters: Annotated[build_history.HistoryQuery, Query()]
):
    response.headers["Cache-Control"] = "no-store"
    groups = await history_groups(request, filters.namespace)
    return await build_history.search(filters, groups)


@app.get("/api/build-history/{kind}/{record_id}")
async def build_history_detail(
    request: Request,
    response: Response,
    kind: Literal["image", "bundle", "fbc"],
    record_id: str,
    namespace: str | None = None,
):
    response.headers["Cache-Control"] = "no-store"
    return await build_history.detail(await history_groups(request, namespace), kind, record_id)


@app.get("/api/build-history/{kind}/{record_id}/logs")
async def build_history_logs(
    request: Request,
    response: Response,
    kind: Literal["image", "bundle", "fbc"],
    record_id: str,
    namespace: str | None = None,
):
    response.headers["Cache-Control"] = "no-store"
    return await build_history.logs(await history_groups(request, namespace), kind, record_id)


@app.get("/api/pipelines")
async def pipelines(request: Request, namespace: str | None = None, q: str = ""):
    names = selected_namespaces(namespace)
    async with request_gateway(request) as gateway:

        async def read(current: str):
            try:
                return [pipeline_summary(item) async for item in gateway.list_kube(current, "pipelines")]
            except UpstreamError as error:
                if error.status == 403 and namespace is None:
                    return []
                raise

        groups = await asyncio.gather(*(read(name) for name in names))
    items = [item for group in groups for item in group if q.lower() in item["name"].lower()]
    return {"items": sorted(items, key=pipeline_sort_key)}


@app.get("/api/cronjobs")
async def cronjobs(request: Request, response: Response, namespace: str | None = None):
    response.headers["Cache-Control"] = "no-store"
    names = selected_namespaces(namespace)
    async with request_gateway(request) as gateway:

        async def read(current: str):
            try:
                return [
                    cronjob_summary(item) async for item in gateway.list_kube(current, "cronjobs", api_group="batch/v1")
                ]
            except UpstreamError as error:
                if error.status == 403 and namespace is None:
                    return []
                raise

        groups = await asyncio.gather(*(read(name) for name in names))
    items = [item for group in groups for item in group]
    return {"items": sorted(items, key=lambda item: (item["namespace"], item["name"]))}


@app.get("/api/cronjobs/{namespace}/{name}")
async def cronjob_detail(request: Request, response: Response, namespace: str, name: str):
    response.headers["Cache-Control"] = "no-store"
    allowed_namespace(namespace)
    async with request_gateway(request) as gateway:
        cronjob = await gateway.cronjob(namespace, name)
        uid = cronjob["metadata"]["uid"]
        jobs = []
        try:
            async for job in gateway.list_kube(namespace, "jobs", api_group="batch/v1"):
                if any(
                    owner.get("kind") == "CronJob" and owner.get("uid") == uid
                    for owner in job["metadata"].get("ownerReferences") or []
                ):
                    jobs.append(job_summary(job))
        except UpstreamError as error:
            if error.status != 403:
                raise
            jobs = None

    if jobs is not None:
        jobs.sort(key=lambda job: (job["created"] or "", job["name"]), reverse=True)
    return {**cronjob_summary(cronjob), "jobs": jobs}


@app.get("/api/pipelines/latest-runs")
async def latest_pipeline_runs(
    request: Request, response: Response, namespace: str | None = None, refresh: bool = False
):
    response.headers["Cache-Control"] = "no-store"
    groups, errors, metadata = await run_list_data(request, namespace, refresh)
    if metadata and metadata["warming"]:
        response.status_code = 202
    latest = {}
    for group in groups:
        for run in group:
            if not run["pipeline"]:
                continue
            key = (run["namespace"], run["pipeline"])
            previous = latest.get(key)
            if previous is None or (run["created"] or "", run["source"] == "live") > (
                previous["created"] or "",
                previous["source"] == "live",
            ):
                latest[key] = run
    return {"items": list(latest.values()), "errors": errors, **({"cache": metadata} if metadata else {})}


@app.get("/api/pipelines/{namespace}/{name}")
async def pipeline_detail(request: Request, namespace: str, name: str):
    allowed_namespace(namespace)
    async with request_gateway(request) as gateway:
        pipeline = await gateway.pipeline(namespace, name)
    return {
        **pipeline_summary(pipeline),
        "documentation": pipeline_documentation(pipeline),
        "parameters": pipeline.get("spec", {}).get("params", []),
        "workspaces": pipeline.get("spec", {}).get("workspaces", []),
        "resourceVersion": pipeline["metadata"]["resourceVersion"],
    }


@app.get("/api/pipelines/{namespace}/{name}/form")
async def run_form(
    request: Request, namespace: str, name: str, source_run: str | None = None, source_uid: str | None = None
):
    allowed_namespace(namespace)
    async with request_gateway(request) as gateway:
        pipeline = await gateway.pipeline(namespace, name)
        source = None
        if source_run:
            source, _, _ = await find_run(gateway, namespace, source_run, source_uid)
            if pipeline_name(source) != name:
                raise HTTPException(status_code=400, detail="Source run belongs to another Pipeline")
    return parameter_form(pipeline, source)


@app.get("/api/runs")
async def runs(
    request: Request,
    response: Response,
    refresh: bool = False,
    namespace: str | None = None,
    pipeline: str = "",
    q: str = "",
    status: str = "",
    since: str = "",
    until: str = "",
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=100),
):
    response.headers["Cache-Control"] = "no-store"
    groups, errors, metadata = await run_list_data(request, namespace, refresh)
    if metadata and metadata["warming"]:
        response.status_code = 202
    items = [item for group in groups for item in group]
    if pipeline:
        items = [item for item in items if item["pipeline"] == pipeline]
    if q:
        items = [
            item
            for item in items
            if q.lower() in (item["name"] or "").lower() or q.lower() in (item["pipeline"] or "").lower()
        ]
    if status:
        items = [item for item in items if item["status"].lower() == status.lower()]
    if since:
        items = [item for item in items if (item["created"] or "") >= since]
    if until:
        items = [item for item in items if (item["created"] or "") <= until]
    items.sort(key=lambda item: item["created"] or "", reverse=True)
    start = (page - 1) * page_size
    return {
        "items": items[start : start + page_size],
        "total": len(items),
        "page": page,
        "errors": errors,
        **({"cache": metadata} if metadata else {}),
    }


@app.get("/api/runs/{namespace}/{name}")
async def run_detail(request: Request, namespace: str, name: str, uid: str | None = None):
    allowed_namespace(namespace)
    async with request_gateway(request) as gateway:
        run, source, _ = await find_run(gateway, namespace, name, uid)
    metadata = run.get("metadata", {})
    labels = metadata.get("labels") or {}
    annotations = metadata.get("annotations") or {}
    rebuilt_from_name = annotations.get(REBUILT_FROM_NAME_ANNOTATION)
    rebuilt_from_uid = annotations.get(REBUILT_FROM_ANNOTATION)
    scheduler_job = SCHEDULER_JOB_REF.fullmatch(annotations.get(SCHEDULER_JOB_ANNOTATION) or "")
    return {
        **run_summary(run, source),
        **component_details(run),
        "labels": labels,
        "annotations": annotations,
        "parentPipelineRun": labels.get("art.openshift.io/parent-pipelinerun"),
        "schedulerJob": {"namespace": scheduler_job[1], "name": scheduler_job[2]} if scheduler_job else None,
        "rebuiltFrom": (
            {"name": rebuilt_from_name, "uid": rebuilt_from_uid} if rebuilt_from_name and rebuilt_from_uid else None
        ),
        "parameters": run.get("spec", {}).get("params", []),
        "workspaces": run.get("spec", {}).get("workspaces", []),
        "tasks": run.get("status", {}).get("childReferences", []),
    }


@app.get("/api/runs/{namespace}/{name}/children")
async def run_children(request: Request, namespace: str, name: str):
    allowed_namespace(namespace)
    label = "art.openshift.io/parent-pipelinerun"
    escaped = name.replace("\\", "\\\\").replace("'", "\\'")
    query = f"data_type == PIPELINE_RUN && data.metadata.labels['{label}'] == '{escaped}'"

    async def archived_children(gateway: Gateway):
        found = []
        try:
            async for _record, run in gateway.list_records(namespace, filter_text=query):
                if (run.get("metadata", {}).get("labels") or {}).get(label) == name:
                    found.append(run_summary(run, "archive"))
        except UpstreamError as error:
            if error.status == 401:
                raise
            return found, {"source": "archive", "message": error.message}
        return found, None

    async def live_children(gateway: Gateway):
        found = []
        try:
            async for run in gateway.list_kube(namespace, "pipelineruns", label_selector=f"{label}={name}"):
                found.append(run_summary(run, "live"))
        except UpstreamError as error:
            if error.status == 401:
                raise
            return found, {"source": "live", "message": error.message}
        return found, None

    async with request_gateway(request) as gateway:
        (archived, archive_error), (live, live_error) = await asyncio.gather(
            archived_children(gateway), live_children(gateway)
        )
    items = {item["uid"]: item for item in archived + live if item["uid"]}
    children = sorted(items.values(), key=lambda item: item["created"] or "", reverse=True)
    return {"items": children, "errors": [error for error in (archive_error, live_error) if error]}


@app.get("/api/runs/{namespace}/{name}/logs")
async def run_logs(request: Request, namespace: str, name: str, uid: str | None = None):
    allowed_namespace(namespace)
    async with request_gateway(request) as gateway:
        run, source, record_name = await find_run(gateway, namespace, name, uid)
        if source == "live":
            logs, truncated, missing = await gateway.live_logs(namespace, name)
            if logs:
                return {"source": "live", "text": logs, "truncated": truncated, "missing": missing}
            if not run.get("status", {}).get("completionTime"):
                return {"source": "live", "text": "Logs are not available yet.", "truncated": False, "available": False}
            try:
                record, _ = await gateway.archived_run(namespace, name, run["metadata"]["uid"])
                record_name = record["name"]
            except UpstreamError as error:
                if error.status == 404:
                    return {"source": "live", "text": "Logs are not available.", "truncated": False, "available": False}
                raise
        if not run.get("status", {}).get("completionTime"):
            return {"source": "archive", "text": "Logs are not available yet.", "truncated": False, "available": False}
        try:
            logs, truncated = await gateway.archived_logs(record_name)
        except UpstreamError as error:
            if error.status in (404, 500):
                return {"source": "archive", "text": "Logs are not available.", "truncated": False, "available": False}
            raise
    return {"source": "archive", "text": logs, "truncated": truncated}


@app.get("/api/runs/{namespace}/{name}/logs/full")
async def full_console(request: Request, namespace: str, name: str, uid: UUID):
    allowed_namespace(namespace)
    token = user_token(request)
    async with request_gateway(request) as gateway:
        run, _, _ = await find_run(gateway, namespace, name, str(uid))
        if getattr(request, "cookies", {}).get(IMPERSONATION_COOKIE):
            await gateway.require_access(namespace, "", "pods/log", "get")
    # Finish paging before sending a response the Logs tab could mistake for complete.
    output = TemporaryFile()
    try:
        await loki.write_console(token, namespace, uid, run, output)
        size = output.tell()
        output.seek(0)
    except BaseException:
        output.close()
        raise

    async def read_output():
        with output:
            while chunk := output.read(65536):
                yield chunk

    return StreamingResponse(
        read_output(),
        media_type="text/plain",
        headers={
            "Cache-Control": "no-store",
            "Content-Length": str(size),
            "X-Content-Type-Options": "nosniff",
        },
    )


@app.get("/api/runs/{namespace}/{name}/logs/stream")
async def run_log_stream(request: Request, namespace: str, name: str, uid: str | None = None):
    allowed_namespace(namespace)
    async with request_gateway(request) as gateway:
        run, source, _ = await find_run(gateway, namespace, name, uid)

    def event(kind: str, payload: dict) -> str:
        return f"event: {kind}\ndata: {json.dumps(payload)}\n\n"

    async def stream_events():
        if source != "live" or run.get("status", {}).get("completionTime"):
            yield event("done", {})
            return

        queue = asyncio.Queue(maxsize=100)
        watchers = {}
        seen = set()
        async with request_gateway(request) as gateway:

            async def follow(key: str, title: str, pod: str, container: str):
                length = 0
                retry = False
                try:
                    async for chunk in gateway.follow_step_logs(namespace, pod, container):
                        if not chunk:
                            continue
                        encoded = chunk.encode("utf-8")
                        remaining = 8_000_000 - length
                        clipped = len(encoded) > remaining
                        if clipped:
                            chunk = encoded[:remaining].decode("utf-8", errors="ignore")
                        if chunk:
                            await queue.put(("chunk", {"key": key, "title": title, "text": chunk}))
                        length += len(chunk.encode("utf-8"))
                        if clipped:
                            await queue.put(("truncated", {}))
                            break
                except UpstreamError as error:
                    if error.status in (400, 404) and length == 0:
                        retry = True
                    else:
                        await queue.put(("failure", {"status": error.status, "message": error.message}))
                except httpx.RequestError:
                    if length == 0:
                        retry = True
                    else:
                        await queue.put(("failure", {"message": "Log stream temporarily unavailable"}))
                finally:
                    if not asyncio.current_task().cancelling():
                        await queue.put(("closed", {"key": key, "retry": retry}))

            yield "retry: 1000\n\n"
            yield event("reset", {})
            loop = asyncio.get_running_loop()
            next_scan = 0
            current = run
            retry_stream = False
            try:
                while not await request.is_disconnected():
                    if loop.time() >= next_scan:
                        try:
                            current = await gateway.run(namespace, name)
                            if uid and current.get("metadata", {}).get("uid") != uid:
                                break
                            async for taskrun in gateway.list_kube(
                                namespace, "taskruns", label_selector=f"tekton.dev/pipelineRun={name}"
                            ):
                                metadata = taskrun.get("metadata", {})
                                owners = metadata.get("ownerReferences", [])
                                if owners and not any(
                                    owner.get("uid") == current["metadata"]["uid"] for owner in owners
                                ):
                                    continue
                                pod = taskrun.get("status", {}).get("podName")
                                if not pod:
                                    continue
                                for step in taskrun.get("status", {}).get("steps", []):
                                    container = step.get("container") or f"step-{step.get('name', '')}"
                                    key = f"{metadata['uid']}/{container}"
                                    if key not in seen:
                                        seen.add(key)
                                        title = f"## {metadata['name']} / {step.get('name', container)}"
                                        watchers[key] = asyncio.create_task(follow(key, title, pod, container))
                        except UpstreamError as error:
                            if error.status != 404:
                                yield event("failure", {"status": error.status, "message": error.message})
                                if error.status == 401:
                                    return
                                retry_stream = error.status >= 500
                            break
                        except httpx.RequestError:
                            yield event("failure", {"message": "Cluster service is temporarily unavailable"})
                            retry_stream = True
                            break
                        next_scan = loop.time() + 2

                    try:
                        kind, payload = await asyncio.wait_for(queue.get(), timeout=max(0.01, next_scan - loop.time()))
                    except TimeoutError:
                        yield ": keepalive\n\n"
                    else:
                        if kind == "closed":
                            watchers.pop(payload["key"], None)
                            if payload["retry"]:
                                seen.discard(payload["key"])
                        else:
                            yield event(kind, payload)
                            if kind == "failure" and payload.get("status") == 401:
                                return
                    if current.get("status", {}).get("completionTime") and not watchers and queue.empty():
                        break
            finally:
                for watcher in watchers.values():
                    watcher.cancel()
                await asyncio.gather(*watchers.values(), return_exceptions=True)
            if not retry_stream:
                yield event("done", {})

    async def stream():
        try:
            async with aclosing(stream_events()) as events:
                async for message in events:
                    yield message
        except HTTPException as error:
            yield event("failure", {"status": error.status_code, "message": str(error.detail)})
        except UpstreamError as error:
            yield event("failure", {"status": error.status, "message": error.message})
        except httpx.RequestError:
            yield event("failure", {"status": 502, "message": "Cluster service is temporarily unavailable"})

    return StreamingResponse(
        stream(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    )


@app.get("/api/runs/{namespace}/{name}/events")
async def run_events(request: Request, namespace: str, name: str, uid: str | None = None):
    allowed_namespace(namespace)
    async with request_gateway(request) as gateway:
        run, source, _ = await find_run(gateway, namespace, name, uid)
        run_uid = run.get("metadata", {}).get("uid")
        targets = [("PipelineRun", name, run_uid)]
        if source == "live":
            tasks = [
                task
                async for task in gateway.list_kube(
                    namespace, "taskruns", label_selector=f"tekton.dev/pipelineRun={name}"
                )
            ]
            for task in tasks:
                metadata = task.get("metadata", {})
                owners = metadata.get("ownerReferences", [])
                if owners and not any(owner.get("uid") == run_uid for owner in owners):
                    continue
                targets.append(("TaskRun", metadata["name"], metadata["uid"]))
                pod_name = task.get("status", {}).get("podName")
                if pod_name:
                    try:
                        pod = await gateway.pod(namespace, pod_name)
                        targets.append(("Pod", pod_name, pod["metadata"]["uid"]))
                    except UpstreamError as error:
                        if error.status not in (403, 404):
                            raise

        async def read_events(kind: str, object_name: str, object_uid: str):
            return [
                event_summary(event)
                async for event in gateway.list_events(namespace, object_name)
                if event.get("involvedObject", {}).get("kind") == kind
                and event.get("involvedObject", {}).get("uid") == object_uid
            ]

        groups = await asyncio.gather(*(read_events(*target) for target in targets))
    items = [event for group in groups for event in group]
    items.sort(key=lambda event: (event["lastSeen"] or "", event["uid"] or ""), reverse=True)
    return {"items": items, "source": "cluster"}


@app.post("/api/runs", status_code=201)
async def create_run(request: Request, body: CreateRun):
    check_csrf(request)
    allowed_namespace(body.namespace)
    async with request_gateway(request) as gateway:
        pipeline = await gateway.pipeline(body.namespace, body.pipeline)
        if pipeline["metadata"]["resourceVersion"] != body.resourceVersion:
            raise HTTPException(status_code=409, detail="Pipeline changed; refresh the form and review its parameters")
        source = None
        if body.sourceRun:
            source, _, _ = await find_run(gateway, body.namespace, body.sourceRun.name, body.sourceRun.uid)
        try:
            manifest = build_run(pipeline, body.values, source_run=source, workspaces=body.workspaces)
        except InvalidRun as error:
            raise HTTPException(status_code=400, detail=str(error)) from error
        created = await gateway.kube_json(
            "POST", f"/apis/tekton.dev/v1/namespaces/{body.namespace}/pipelineruns", json=manifest
        )
    return run_summary(created, "live")


@app.get("/api/resource-usage/runs/{uid}/timeline")
async def pipeline_resource_timeline(request: Request, response: Response, uid: UUID, pod: str):
    response.headers["Cache-Control"] = "no-store"
    pool = await resource_usage_pool(request)
    row = await pool.fetchrow(
        "SELECT namespace, summary FROM pipeline_resource_runs WHERE uid=$1 AND namespace=ANY($2::text[]) "
        "AND completed >= (((now() AT TIME ZONE 'UTC')::date - 29)::timestamp AT TIME ZONE 'UTC')",
        str(uid),
        list(NAMESPACES),
    )
    if not row:
        raise HTTPException(404, "Resource summary is unavailable")
    summary = json.loads(row["summary"])
    index = next((index for index, item in enumerate(summary["pods"]) if item["name"] == pod), None)
    if index is None:
        raise HTTPException(404, "Pod is unavailable for this run")
    selected = summary["pods"][index]
    if selected.get("timeline", {}).get("version") == 2 and selected["timeline"].get("samples"):
        return selected["timeline"]
    if not selected.get("startedAt") or not selected.get("finishedAt"):
        return {"samples": [], "reason": "Execution timestamps are unavailable for this archived pod."}
    token = Path(os.environ["RESOURCE_MONITORING_TOKEN_FILE"]).read_text().strip()
    try:
        async with httpx.AsyncClient(
            base_url=os.environ["RESOURCE_MONITORING_URL"],
            headers={"Authorization": "Bearer " + token},
            verify=ssl.create_default_context(cafile=os.getenv("RESOURCE_MONITORING_CA", RESULTS_CA)),
            timeout=25,
        ) as client:
            timeline = await resource_usage.read_timeline(client, row["namespace"], selected)
    except (httpx.HTTPError, ValueError, OSError):
        raise HTTPException(503, "Pod usage history is temporarily unavailable") from None
    if timeline["samples"]:
        # Keep the live timeline usable if the optional cache is full or temporarily unavailable.
        try:
            async with pool.acquire() as connection, connection.transaction():
                if await resource_usage.archive_write_allowed(connection):
                    await connection.execute(
                        "UPDATE pipeline_resource_runs SET summary=jsonb_set(summary,$2::text[],$3::jsonb) "
                        "WHERE uid=$1 AND octet_length(jsonb_set(summary,$2::text[],$3::jsonb)::text)<=131072",
                        str(uid),
                        ["pods", str(index), "timeline"],
                        json.dumps(timeline),
                    )
        except (asyncpg.PostgresError, asyncpg.InterfaceError, OSError, TimeoutError) as error:
            logger.warning("Skipped optional timeline cache write (%s)", type(error).__name__)
    else:
        timeline["reason"] = "No samples remain in monitoring for this pod."
    return timeline


@app.get("/api/observability/nodes")
async def observability_nodes(request: Request, response: Response):
    return await cluster_observability_snapshot(request, response, "nodes")


@app.get("/api/observability/scaling")
async def observability_scaling(request: Request, response: Response):
    return await cluster_observability_snapshot(request, response, "scaling")


@app.get("/api/observability/rightsizing")
async def observability_rightsizing(
    request: Request,
    response: Response,
    namespace: str = "",
    pipeline: Annotated[str, Query(max_length=253)] = "",
    days: Annotated[int, Query(ge=1, le=30)] = 30,
):
    from . import resource_rightsizing

    pool = await resource_usage_pool(request)
    response.headers["Cache-Control"] = "no-store"
    if namespace:
        allowed_namespace(namespace)
    try:
        return await resource_rightsizing.load(pool, [namespace] if namespace else list(NAMESPACES), pipeline, days)
    except (asyncpg.PostgresError, OSError, TimeoutError):
        raise HTTPException(
            503, "Rightsizing evidence is temporarily unavailable", headers={"Cache-Control": "no-store"}
        ) from None


async def cluster_observability_snapshot(request: Request, response: Response, kind: str):
    from . import cluster_observability

    await require_observability_member(request)
    response.headers["Cache-Control"] = "no-store"
    try:
        return await cluster_observability.snapshot(kind, NAMESPACES)
    except (OSError, KeyError, ValueError, httpx.HTTPError, UpstreamError):
        raise HTTPException(
            503, "Cluster observability is temporarily unavailable", headers={"Cache-Control": "no-store"}
        ) from None


static_dir = Path(os.getenv("STATIC_DIR", Path(__file__).resolve().parents[2] / "frontend" / "dist"))
if static_dir.is_dir():
    app.mount("/", StaticFiles(directory=static_dir, html=True), name="frontend")
