"""Dedicated shared health collector. Run with python -m pipeline_ui.health_collector."""

import asyncio
import logging
import os
from functools import partial

from . import resource_usage
from .app import NAMESPACES, collect_health, collect_runs
from .cluster import Gateway
from .health_shared import SharedHealthCache
from .release_cache import GITLAB_KEY, SharedReleaseCache, collect_release_health
from .run_cache import SharedRunCache


async def main():
    dsn = os.environ["HEALTH_CACHE_DATABASE_URL"]
    refresh_on_start = os.getenv("HEALTH_CACHE_REFRESH_ON_START") == "true"
    build_cache = await SharedHealthCache.connect(NAMESPACES, dsn)
    run_cache = SharedRunCache(NAMESPACES, build_cache.pool)
    release_cache = None
    try:
        if os.getenv("RELEASE_HEALTH_CACHE_ENABLED") == "true":
            release_cache = await SharedReleaseCache.connect((*NAMESPACES, GITLAB_KEY), dsn)
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(build_cache.run(collect_health, refresh_on_start=refresh_on_start))
            tasks.create_task(run_cache.run(collect_runs, refresh_on_start=refresh_on_start))
            if resource_usage.deployment_enabled() and os.getenv("RESOURCE_MONITORING_URL"):
                tasks.create_task(resource_usage.archive(build_cache.pool, Gateway, NAMESPACES))
            if release_cache:
                tasks.create_task(
                    release_cache.run(partial(collect_release_health, NAMESPACES), refresh_on_start=refresh_on_start)
                )
    finally:
        if release_cache:
            await release_cache.close()
        await build_cache.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
