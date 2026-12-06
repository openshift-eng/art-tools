"""Shared release preparation and GitLab snapshots."""

import asyncio
import logging
import os
from math import ceil
from pathlib import Path

from .cluster import Gateway
from .gitlab_read import GitLabReader, service_token
from .health_shared import SharedHealthCache
from .releases import discover_shipments, group_owners, preparation_runs, release_pipeline_groups

GITLAB_KEY = "@gitlab"
TENANT_CONCURRENCY = 4
PIPELINE_LOOKUP_TIMEOUT = 60
PREPARATION_TIMEOUT = 90
GITLAB_TIMEOUT = 90
COLLECTION_GRACE = 10
logger = logging.getLogger(__name__)


class SharedReleaseCache(SharedHealthCache):
    table = "release_health_snapshots"
    lock = 4182076302
    decode = staticmethod(lambda payload: {"data": payload})

    @property
    def collection_timeout(self):
        tenant_count = sum(key != GITLAB_KEY for key in self.namespaces)
        preparation_batches = ceil(tenant_count / TENANT_CONCURRENCY)
        # GitLab and preparation run concurrently after pipeline lookups.
        return (
            PIPELINE_LOOKUP_TIMEOUT + max(GITLAB_TIMEOUT, preparation_batches * PREPARATION_TIMEOUT) + COLLECTION_GRACE
        )


async def collect_release_health(namespaces, keys):
    token = Path(os.environ["HEALTH_CACHE_TOKEN_FILE"]).read_text().strip()
    if not token:
        raise RuntimeError("The collector token is empty")
    async with Gateway(token) as gateway:
        semaphore = asyncio.Semaphore(TENANT_CONCURRENCY)
        pipelines = {
            namespace: (None, [f"{namespace}: release pipeline is unavailable"])
            for namespace in namespaces
            if namespace in keys or GITLAB_KEY in keys
        }

        async def load_pipeline(namespace):
            errors = []
            try:
                async with semaphore:
                    groups = await release_pipeline_groups(gateway, namespace, errors, selected=True)
            except Exception as error:
                logger.warning("Release pipeline lookup failed for %s (%s)", namespace, type(error).__name__)
                return
            pipelines[namespace] = (groups, errors)

        try:
            async with asyncio.timeout(PIPELINE_LOOKUP_TIMEOUT):
                await asyncio.gather(*(load_pipeline(namespace) for namespace in pipelines))
        except TimeoutError:
            logger.warning("Release pipeline lookups exceeded the collection deadline")
        owners = group_owners(
            {"namespace": namespace, "groups": groups}
            for namespace, (groups, _errors) in pipelines.items()
            if groups is not None
        )

        async def collect_gitlab():
            errors = []
            gitlab = {}
            if any(issues for _groups, issues in pipelines.values()):
                errors.append("Release tenant ownership could not be verified")
            else:
                try:
                    token = service_token()
                    if not token:
                        errors.append("GitLab access is not configured")
                    elif owners:
                        async with asyncio.timeout(GITLAB_TIMEOUT), GitLabReader(token) as reader:
                            gitlab = await discover_shipments(reader, 90, owners)
                    else:
                        gitlab = {"shipments": [], "truncation": {}}
                except Exception as error:
                    logger.warning("GitLab release discovery failed (%s)", type(error).__name__)
                    errors.append("GitLab release discovery failed")
            return GITLAB_KEY, {"items": gitlab, "errors": errors}

        async def collect_preparation(namespace, groups, errors):
            runs = []
            if groups is not None:
                try:
                    async with semaphore, asyncio.timeout(PREPARATION_TIMEOUT):
                        runs = await preparation_runs(gateway, errors, namespace)
                except Exception as error:
                    logger.warning("Preparation history failed for %s (%s)", namespace, type(error).__name__)
                    errors.append(f"{namespace}: release preparation history is unavailable")
            return namespace, {"items": runs, "errors": errors}

        pending = [
            collect_preparation(namespace, groups, errors)
            for namespace, (groups, errors) in pipelines.items()
            if namespace in keys
        ]
        if GITLAB_KEY in keys:
            pending.append(collect_gitlab())
        return dict(await asyncio.gather(*pending))
