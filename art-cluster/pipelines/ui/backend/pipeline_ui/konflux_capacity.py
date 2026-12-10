"""Configured remote-worker capacity for the Konflux OCP cluster."""

import asyncio
import re
from datetime import datetime, timezone

import httpx
import yaml

ROOT = "components/multi-platform-controller/rings/ring-2"
VALUES_PATH = f"{ROOT}/kflux-ocp-p01/host-values.yaml"
TEMPLATE_PATH = f"{ROOT}/base/host-config-chart/templates/host-config.yaml"
REPOSITORY = "https://github.com/redhat-appstudio/infra-deployments/blob/main"
RAW = "https://raw.githubusercontent.com/redhat-appstudio/infra-deployments/main"
SOURCE_URL = f"{REPOSITORY}/{VALUES_PATH}"
TEMPLATE_URL = f"{REPOSITORY}/{TEMPLATE_PATH}"
ARCHITECTURES = ("x86_64", "arm64", "ppc64le", "s390x")
ALIASES = {"amd64": "x86_64", "aarch64": "arm64"}


def slots(value):
    if isinstance(value, bool) or not re.fullmatch(r"\d+", str(value)):
        raise ValueError("Invalid worker capacity")
    return int(value)


def parse_capacity(values, template):
    defaults = dict(re.findall(r'^\s*dynamic\.([\w-]+)\.max-instances:.*?\|\s*default\s+"(\d+)"', template, re.M))
    totals = {arch: {"architecture": arch, "slots": 0, "staticHosts": 0, "dynamicPools": 0} for arch in ARCHITECTURES}
    pool_limits = {arch: [] for arch in ARCHITECTURES}
    platforms = {}
    for host in values.get("staticHosts", {}).values():
        platform = host.get("platform", "")
        suffix = platform.rsplit("/", 1)[-1]
        arch = ALIASES.get(suffix, suffix)
        if platform.startswith("linux/") and arch in totals:
            totals[arch]["slots"] += slots(host["concurrency"])
            totals[arch]["staticHosts"] += 1
            row = platforms.setdefault(
                platform, {"platform": platform, "architecture": arch, "limit": 0, "kind": "static"}
            )
            row["limit"] += slots(host["concurrency"])
    for name, config in values.get("dynamicConfigs", {}).items():
        suffix = name.rsplit("-", 1)[-1]
        arch = ALIASES.get(suffix, suffix)
        # Only count Linux pools actually rendered by the inherited chart.
        if not name.startswith("linux-") or arch not in totals or name not in defaults:
            continue
        config = config or {}
        # Helm's default also replaces empty scalar values (including numeric zero).
        maximum = config.get("max-instances") or defaults[name]
        pool_limits[arch].append(slots(maximum))
        totals[arch]["dynamicPools"] += 1
        prefix, suffix = name.rsplit("-", 1)
        platform = f"{prefix}/{suffix}"
        platforms[platform] = {"platform": platform, "architecture": arch, "limit": slots(maximum), "kind": "cloud"}
    if any(not row["staticHosts"] and not row["dynamicPools"] for row in totals.values()):
        raise ValueError("Capacity is not defined for every architecture")
    for arch, row in totals.items():
        row["scope"] = "static-slots"
        if pool_limits[arch]:
            pool_minimum = min(pool_limits[arch])
            # Platform-specific cloud limits are not interchangeable capacity.
            if not row["staticHosts"] or pool_minimum <= row["slots"]:
                row["slots"] = pool_minimum
                row["scope"] = "per-pool"
    minimum = min(row["slots"] for row in totals.values())
    local = values.get("localPlatforms")
    if local is None:
        match = re.search(r'local-platforms:.*?\(list\s+([^)]*)\)', template, re.S)
        local = re.findall(r'"([^"]+)"', match[1]) if match else []
    if not isinstance(local, list) or any(not isinstance(platform, str) for platform in local):
        raise ValueError("Invalid local platform configuration")
    return {
        "byArchitecture": list(totals.values()),
        "minimum": minimum,
        "bottlenecks": [arch for arch, row in totals.items() if row["slots"] == minimum],
        "byPlatform": list(platforms.values()),
        "localPlatforms": local,
    }


async def read_capacity():
    metadata = {"sourceUrl": SOURCE_URL, "templateUrl": TEMPLATE_URL}
    try:
        async with httpx.AsyncClient(timeout=6, headers={"Cache-Control": "no-cache"}) as client:
            requests = [asyncio.create_task(client.get(f"{RAW}/{path}")) for path in (VALUES_PATH, TEMPLATE_PATH)]
            try:
                values, template = await asyncio.gather(*requests)
            except BaseException:
                for request in requests:
                    request.cancel()
                await asyncio.gather(*requests, return_exceptions=True)
                raise
            values.raise_for_status()
            template.raise_for_status()
            result = parse_capacity(yaml.safe_load(values.text), template.text)
        return {**metadata, **result, "available": True, "fetchedAt": datetime.now(timezone.utc).isoformat()}
    except (httpx.HTTPError, yaml.YAMLError, ValueError, TypeError, KeyError, AttributeError):
        return {**metadata, "available": False, "error": "Configured worker capacity could not be read"}
