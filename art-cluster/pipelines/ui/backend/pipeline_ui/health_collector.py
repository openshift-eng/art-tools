"""Dedicated shared health collector. Run with python -m pipeline_ui.health_collector."""

import asyncio
import logging
import os

from .app import NAMESPACES, collect_health
from .health_shared import SharedHealthCache


async def main():
    cache = await SharedHealthCache.connect(NAMESPACES, os.environ["HEALTH_CACHE_DATABASE_URL"])
    try:
        await cache.run(collect_health, refresh_on_start=os.getenv("HEALTH_CACHE_REFRESH_ON_START") == "true")
    finally:
        await cache.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    asyncio.run(main())
