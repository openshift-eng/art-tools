"""Shared release preparation and GitLab snapshots."""

import asyncio
import logging
import os
from pathlib import Path

from .cluster import Gateway, UpstreamError
from .gitlab_read import GitLabReader, GitLabReadError, service_token
from .health_shared import SharedHealthCache
from .releases import discover_shipments, group_owners, preparation_runs, release_pipeline_groups

GITLAB_KEY = "@gitlab"
logger = logging.getLogger(__name__)


class SharedReleaseCache(SharedHealthCache):
    table = "release_health_snapshots"
    lock = 4182076302
    decode = staticmethod(lambda payload: {"data": payload})
    collection_timeout = 150


async def collect_release_health(namespaces, keys):
    token = Path(os.environ["HEALTH_CACHE_TOKEN_FILE"]).read_text().strip()
    if not token:
        raise RuntimeError("The collector token is empty")
    async with Gateway(token) as gateway:
        semaphore = asyncio.Semaphore(4)

        async def load_pipeline(namespace):
            errors = []
            try:
                async with semaphore:
                    groups = await release_pipeline_groups(gateway, namespace, errors, selected=True)
            except UpstreamError:
                errors.append(f"{namespace}: release pipeline is unavailable")
                groups = None
            return namespace, groups, errors

        pipelines = await asyncio.gather(
            *(load_pipeline(namespace) for namespace in namespaces if namespace in keys or GITLAB_KEY in keys)
        )
        owners = group_owners(
            {"namespace": namespace, "groups": groups} for namespace, groups, _errors in pipelines if groups is not None
        )

        async def collect_gitlab():
            errors = []
            gitlab = {}
            token = service_token()
            if any(issues for _namespace, _groups, issues in pipelines):
                errors.append("Release tenant ownership could not be verified")
            elif not token:
                errors.append("GitLab access is not configured")
            elif owners:
                try:
                    async with asyncio.timeout(90), GitLabReader(token) as reader:
                        gitlab = await discover_shipments(reader, 90, errors, owners)
                except (GitLabReadError, TimeoutError) as error:
                    logger.warning("GitLab release discovery failed: %s", error)
                    errors.append("GitLab release discovery failed")
            else:
                gitlab = {"shipments": [], "truncation": {}}
            return GITLAB_KEY, {"items": gitlab, "errors": errors}

        async def collect_preparation(namespace, groups, errors):
            runs = []
            if groups is not None:
                try:
                    async with asyncio.timeout(90), semaphore:
                        runs = await preparation_runs(gateway, errors, namespace)
                except (UpstreamError, TimeoutError):
                    errors.append(f"{namespace}: release preparation history is unavailable")
            return namespace, {"items": runs, "errors": errors}

        pending = [
            collect_preparation(namespace, groups, errors)
            for namespace, groups, errors in pipelines
            if namespace in keys
        ]
        if GITLAB_KEY in keys:
            pending.append(collect_gitlab())
        return dict(await asyncio.gather(*pending))
