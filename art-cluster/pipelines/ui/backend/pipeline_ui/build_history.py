"""Tenant-scoped reads from the Firestore MongoDB mirror of ART build events."""

import asyncio
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from functools import lru_cache
from time import monotonic
from typing import Literal

import google.auth
import httpx
import requests
from google.auth.transport.requests import Request
from pydantic import BaseModel, Field
from pymongo import MongoClient, timeout
from pymongo.auth_oidc import OIDCCallback, OIDCCallbackResult

from .cluster import UpstreamError

logger = logging.getLogger(__name__)
COLLECTIONS = {"image": "builds", "bundle": "bundles", "fbc": "fbcs"}
MAX_BUILDS = 1000
READ_TIMEOUT = 10
OPENSHIFT_BRANCH_URL = "https://api.github.com/repos/openshift-eng/ocp-build-data/git/matching-refs/heads/openshift-"
OPENSHIFT_BRANCH_CACHE_SECONDS = 900
OPENSHIFT_BRANCH_RETRY_SECONDS = 60
_openshift_group_cache = None
OUTCOMES = {
    "Success": ["Success", "success"],
    "Failure": [
        "BuildError",
        "PostBuildError",
        "ItsError",
        "ReleaseError",
        "build_error",
        "post_build_error",
        "its_error",
        "release_error",
        "failure",
        "timeout",
    ],
    "Cancelled": ["Cancelled", "Canceled", "cancelled", "canceled"],
    "Pending": ["Pending", "pending"],
}
# Do not infer product ownership from a tenant name or a user-supplied pattern.
BUILD_PIPELINES = {
    "layered-products-scan",
    "build-layered-products",
    "olm-bundle-konflux",
    "build-fbc",
    "release-from-fbc",
    "binary-release",
    "binary-release-konflux",
}


class HistoryQuery(BaseModel):
    namespace: str = Field(default="", max_length=128)
    group: str = Field(min_length=1, max_length=128)
    name: str = Field(default="", max_length=256)
    assembly: str = Field(default="", max_length=128)
    outcome: list[Literal["Success", "Failure", "Cancelled", "Pending"]] = Field(default_factory=list)
    build_type: list[Literal["image", "bundle", "fbc"]] = Field(default_factory=list)
    engine: Literal["both", "konflux", "brew"] = "konflux"
    hermetic: Literal["both", "true", "false"] = "true"
    after: datetime | None = None
    before: datetime | None = None
    nvr: str = Field(default="", max_length=512)
    record_id: str = Field(default="", max_length=256)
    image_sha_tag: str = Field(default="", max_length=512)
    source_repo: str = Field(default="", max_length=512)
    commitish: str = Field(default="", max_length=256)
    art_job_url: str = Field(default="", max_length=1024)


class _TokenRequest(Request):
    def __init__(self, session, deadline):
        super().__init__(session=session)
        self.deadline = deadline

    def __call__(self, *args, timeout=None, **kwargs):
        remaining = self.deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError("Firestore authentication deadline exceeded")
        return super().__call__(*args, timeout=min(timeout or remaining, remaining), **kwargs)


class _GoogleAuthCallback(OIDCCallback):
    def fetch(self, context):
        with requests.Session() as session:
            request = _TokenRequest(session, monotonic() + min(context.timeout_seconds, READ_TIMEOUT))
            credentials, _ = google.auth.default(
                scopes=["https://www.googleapis.com/auth/cloud-platform"], request=request
            )
            if not credentials.valid:
                credentials.refresh(request)
            expiry = credentials.expiry
            seconds = (
                max(0, (expiry.replace(tzinfo=timezone.utc) - datetime.now(timezone.utc)).total_seconds())
                if expiry
                else None
            )
            return OIDCCallbackResult(access_token=credentials.token, expires_in_seconds=seconds)


@lru_cache(maxsize=1)
def _client():
    # Same endpoint and refreshable ADC/OIDC authentication as artcommonlib.firestore.
    return MongoClient(
        os.getenv("BUILD_HISTORY_FIRESTORE_HOST", "6383da49-f36d-4f96-8ad3-3f6ace53a25a.nam5.firestore.goog"),
        port=443,
        tls=True,
        loadBalanced=True,
        retryWrites=False,
        retryReads=False,
        connect=False,
        authMechanism="MONGODB-OIDC",
        authMechanismProperties={"OIDC_CALLBACK": _GoogleAuthCallback()},
        timeoutMS=READ_TIMEOUT * 1000,
        serverSelectionTimeoutMS=READ_TIMEOUT * 1000,
        connectTimeoutMS=READ_TIMEOUT * 1000,
        socketTimeoutMS=READ_TIMEOUT * 1000,
        tz_aware=True,
    )


def _database():
    return _client()[os.getenv("BUILD_HISTORY_FIRESTORE_DATABASE", "art-builds-firestore")]


async def tenant_groups(gateway, namespace):
    """Use the viewer's cluster token before querying with a Google service credential."""
    groups = set()
    async for pipeline in gateway.list_kube(namespace, "pipelines"):
        if pipeline.get("metadata", {}).get("name") not in BUILD_PIPELINES:
            continue
        for param in pipeline.get("spec", {}).get("params", []):
            if param.get("name") == "group":
                groups.update(
                    value
                    for value in [param.get("default"), *param.get("enum", [])]
                    if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", value)
                )
    if namespace == "art-openshift-tenant":
        # This tenant accepts free-form OpenShift groups rather than a fixed enum.
        # Complete the viewer-authorized Pipeline read before consulting public refs.
        groups.update(await openshift_branch_groups())
    return sorted_groups(groups)


async def openshift_branch_groups():
    global _openshift_group_cache
    if _openshift_group_cache is not None and monotonic() < _openshift_group_cache[0]:
        return list(_openshift_group_cache[1])
    try:
        async with httpx.AsyncClient(timeout=READ_TIMEOUT, headers={"Accept": "application/vnd.github+json"}) as client:
            response = await client.get(OPENSHIFT_BRANCH_URL)
            response.raise_for_status()
        if len(response.content) > 2_000_000:
            raise ValueError("Branch response exceeds size limit")
        refs = response.json()
        if not isinstance(refs, list) or any(not isinstance(item, dict) for item in refs):
            raise ValueError("Invalid branch response")
        prefix = "refs/heads/"
        groups = sorted_groups(
            item["ref"][len(prefix) :]
            for item in refs
            if isinstance(item.get("ref"), str)
            and item["ref"].startswith(prefix)
            and re.fullmatch(r"openshift-[0-9]+\.[0-9]+", item["ref"][len(prefix) :])
        )
    except (httpx.HTTPError, ValueError, TypeError):
        if _openshift_group_cache is not None:
            logger.warning("OpenShift branch refresh failed; retaining the last successful branch list")
            _openshift_group_cache = (monotonic() + OPENSHIFT_BRANCH_RETRY_SECONDS, _openshift_group_cache[1])
            return list(_openshift_group_cache[1])
        raise UpstreamError(503, "OpenShift build-data branches are temporarily unavailable. Retry shortly.") from None
    _openshift_group_cache = (monotonic() + OPENSHIFT_BRANCH_CACHE_SECONDS, tuple(groups))
    return groups


def sorted_groups(groups):
    return sorted(
        set(groups),
        key=lambda value: tuple(int(part) if part.isdigit() else part for part in re.split(r"(\d+)", value)),
        reverse=True,
    )


def scope_query(groups, group=""):
    if not groups:
        raise UpstreamError(404, "No build groups are configured for this tenant")
    if group and group not in groups:
        raise UpstreamError(404, "Build group is not configured for this tenant")
    return {"group": {"$in": [group] if group else sorted(groups)}, "embargoed": {"$ne": True}}


def _pattern(value, *, prefix=False):
    # Accept shell wildcards, never Mongo operators or arbitrary regular expressions.
    return {"$regex": ("^" if prefix else "") + re.escape(value).replace(r"\*", ".*"), "$options": "i"}


def search_pipeline(filters, groups, *, now=None, kind="image"):
    now = now or datetime.now(timezone.utc)

    def utc(value):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)

    after = utc(filters.after) if filters.after else now - timedelta(days=7)
    before = utc(filters.before) if filters.before else now
    if after >= before or before - after > timedelta(days=180) or after < now - timedelta(days=180):
        raise UpstreamError(400, "Choose a date range within the last 180 days, with From before To")
    query = scope_query(groups, filters.group)
    query["$or"] = [
        {"end_time": {"$gte": after}},
        {"end_time": None, "start_time": {"$gte": after}},
    ]
    for field in ("name", "assembly", "nvr", "source_repo", "art_job_url"):
        value = getattr(filters, field).strip()
        if value and value != "*":
            query[field] = _pattern(value)
    if filters.commitish:
        query["commitish"] = _pattern(filters.commitish.strip(), prefix=True)
    if filters.record_id:
        query["record_id"] = filters.record_id
    if filters.engine != "both":
        query["engine"] = filters.engine
    final = {"$or": [{"end_time": {"$lt": before}}, {"end_time": None, "start_time": {"$lt": before}}]}
    if kind == "image" and filters.hermetic != "both":
        final["hermetic"] = filters.hermetic == "true"
    if filters.image_sha_tag:
        final["$and"] = [
            {"$or": [{field: _pattern(filters.image_sha_tag)} for field in ("image_pullspec", "image_tag", "nvr")]}
        ]
    pipeline = [
        {"$match": query},
        {"$sort": {"ingestion_time": -1}},
        # Pending and final events share build_id. Apply mutable filters and the upper date bound afterward.
        {"$group": {"_id": {"$ifNull": ["$build_id", "$record_id"]}, "record": {"$first": "$$ROOT"}}},
        {"$replaceRoot": {"newRoot": "$record"}},
    ]
    if filters.outcome:
        final["outcome"] = {"$in": [value for selection in filters.outcome for value in OUTCOMES[selection]]}
    pipeline.append({"$match": final})
    pipeline.extend(
        [
            {"$addFields": {"_history_time": {"$ifNull": ["$end_time", "$start_time"]}}},
            {"$sort": {"_history_time": -1, "record_id": -1}},
            {"$limit": MAX_BUILDS + 1},
            {"$project": {"_id": 0, "_history_time": 0, "installed_packages": 0, "installed_rpms": 0}},
        ]
    )
    return pipeline


async def _read(operation):
    def run():
        with timeout(READ_TIMEOUT):
            return operation(_database())

    try:
        return await asyncio.to_thread(run)
    except Exception as error:
        # Driver exceptions can contain queries or authentication details.
        logger.warning("Build history read failed (%s)", type(error).__name__)
        raise UpstreamError(
            503, "Build history is temporarily unavailable. Check Firestore access and retry."
        ) from None


async def search(filters, groups):
    types = filters.build_type or list(COLLECTIONS)
    pipelines = {kind: search_pipeline(filters, groups, kind=kind) for kind in types}

    def read(db):
        records = [
            {**record, "type": kind} for kind in types for record in db[COLLECTIONS[kind]].aggregate(pipelines[kind])
        ]
        records.sort(
            key=lambda record: (
                record.get("end_time") or record.get("start_time") or datetime.min.replace(tzinfo=timezone.utc),
                record.get("record_id", ""),
            ),
            reverse=True,
        )
        return {"items": records[:MAX_BUILDS], "truncated": len(records) > MAX_BUILDS, "limit": MAX_BUILDS}

    return await _read(read)


async def detail(groups, kind, record_id):
    query = {**scope_query(groups), "record_id": record_id}
    record = await _read(lambda db: db[COLLECTIONS[kind]].find_one(query, {"_id": 0}))
    if record is None:
        raise UpstreamError(404, "Build record was not found in this tenant")
    return {**record, "type": kind}


async def logs(groups, kind, record_id):
    # Resolve and authorize the parent build before reading TaskRuns, which have no group field.
    await detail(groups, kind, record_id)

    def read(db):
        with db["taskruns"].find({"record_id": record_id}, {"_id": 0}).sort("capture_time", -1).limit(501) as cursor:
            records = list(cursor)
        latest = {}
        for record in records[:500]:
            key = record.get("task_run_uid") or record.get("task_run") or record.get("pod_name")
            if key and key not in latest:
                latest[key] = record
        return {"items": list(latest.values()), "truncated": len(records) > 500}

    return await _read(read)
