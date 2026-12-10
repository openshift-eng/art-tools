"""Current worker allocations in viewer-authorized, tracked ART namespaces."""

from collections import defaultdict
from urllib.parse import quote

from .cluster import UpstreamError
from .konflux_capacity import ALIASES, ARCHITECTURES

ASSIGNED = "build.appstudio.redhat.com/assigned-host"
TARGET = "build.appstudio.redhat.com/target-platform"
WAITING = "build.appstudio.redhat.com/waiting-for-platform"
LOCAL_HOSTS = {"localhost", "local", "127.0.0.1", "::1"}


def normalize_platform(value):
    if not isinstance(value, str) or not value.strip():
        return None
    value = value.strip()
    if "/" in value:
        return value
    if "-" in value:
        prefix, suffix = value.rsplit("-", 1)
        return f"{prefix}/{suffix}"
    return value


def architecture(platform):
    suffix = platform.rsplit("/", 1)[-1]
    result = ALIASES.get(suffix, suffix)
    return result if result in ARCHITECTURES else "unreported"


def classify(task):
    status = task.get("status") or {}
    condition = next((c for c in status.get("conditions") or [] if c.get("type") == "Succeeded"), {})
    if status.get("completionTime") or condition.get("status") in ("True", "False"):
        return None
    metadata = task.get("metadata") or {}
    labels = metadata.get("labels") or {}
    host, waiting = labels.get(ASSIGNED), labels.get(WAITING)
    state = "assigned" if host else "waiting" if waiting else None
    if state is None:
        return None
    if state == "waiting" and (metadata.get("deletionTimestamp") or task.get("spec", {}).get("status")):
        return None
    parameter = next(
        (p.get("value") for p in task.get("spec", {}).get("params", []) if p.get("name") == "PLATFORM"), None
    )
    platform = normalize_platform((labels.get(TARGET) if state == "assigned" else waiting) or parameter) or "unreported"
    return {"platform": platform, "state": state, "local": host in LOCAL_HOSTS}


async def read_tenant(client, namespace):
    records = {}
    resource_version = None
    for selector in (ASSIGNED, WAITING):
        continuation = ""
        seen = set()
        while True:
            params = {"limit": 200, "labelSelector": selector}
            if continuation:
                params["continue"] = continuation
            elif resource_version:
                params.update(resourceVersion=resource_version, resourceVersionMatch="Exact")
            response = await client.get(f"/apis/tekton.dev/v1/namespaces/{quote(namespace)}/taskruns", params=params)
            if response.status_code in (401, 403):
                raise UpstreamError(503, "Konflux credentials do not allow reading worker allocations in this tenant")
            if response.is_error:
                raise UpstreamError(502, "Konflux worker allocations could not be read")
            data = response.json()
            if (
                not isinstance(data, dict)
                or not isinstance(data.get("items"), list)
                or not isinstance(data.get("metadata"), dict)
            ):
                raise UpstreamError(502, "Konflux returned an invalid worker allocation page")
            version = data["metadata"].get("resourceVersion")
            if not isinstance(version, str) or not version or (resource_version and version != resource_version):
                raise UpstreamError(502, "Konflux returned an inconsistent worker allocation snapshot")
            resource_version = version
            for task in data["items"]:
                metadata = task.get("metadata") or {}
                uid = metadata.get("uid") or metadata.get("name")
                if not isinstance(uid, str) or not uid.strip():
                    raise ValueError("TaskRun identity is missing or invalid")
                records[uid] = task
            continuation = data.get("metadata", {}).get("continue", "")
            if not isinstance(continuation, str):
                raise UpstreamError(502, "Konflux returned an invalid worker continuation token")
            if not continuation:
                break
            if continuation in seen:
                raise UpstreamError(502, "Konflux repeated a worker allocation continuation token")
            seen.add(continuation)
    counts = defaultdict(lambda: {"assigned": 0, "waiting": 0})
    for task in records.values():
        item = classify(task)
        if item:
            counts[(item["platform"], item["local"])][item["state"]] += 1
    return {
        "available": True,
        "byPlatform": [
            {"platform": platform, "local": local, **counts[key]} for key in sorted(counts) for platform, local in [key]
        ],
    }


def summarize(tenants, capacity):
    available = [row for row in tenants if row.get("workerUsage", {}).get("available")]
    known = {row["platform"]: row for row in capacity.get("byPlatform", [])} if capacity.get("available") else {}
    local_platforms = set(capacity.get("localPlatforms", [])) if capacity.get("available") else set()
    pools = {platform: {**row, "assigned": 0, "waiting": 0, "local": False} for platform, row in known.items()}
    for tenant in available:
        for item in tenant["workerUsage"]["byPlatform"]:
            platform = item["platform"]
            local = item["local"] or platform in local_platforms
            key = f"local:{platform}" if local else platform
            pool = pools.setdefault(
                key,
                {
                    "platform": platform,
                    "architecture": architecture(platform),
                    "limit": None,
                    "kind": "local" if local else "unreported",
                    "assigned": 0,
                    "waiting": 0,
                    "local": local,
                },
            )
            if local:
                pool.update({"local": True, "kind": "local", "limit": None})
            pool["assigned"] += item["assigned"]
            pool["waiting"] += item["waiting"]
    rows = sorted(
        pools.values(),
        key=lambda row: (
            ARCHITECTURES.index(row["architecture"]) if row["architecture"] in ARCHITECTURES else len(ARCHITECTURES),
            not row["local"],
            row["platform"],
        ),
    )
    return {
        "available": bool(available),
        "coverage": {
            "configured": len(tenants),
            "available": len(available),
            "complete": len(available) == len(tenants),
        },
        "byPlatform": rows if available else [],
        "assigned": sum(row["assigned"] for row in rows if not row["local"]) if available else None,
        "localAssigned": sum(row["assigned"] for row in rows if row["local"]) if available else None,
        "waiting": sum(row["waiting"] for row in rows) if available else None,
        "errors": [
            {
                "name": row["name"],
                "error": row.get("workerUsage", {}).get("error", row.get("error", "Worker usage unavailable")),
            }
            for row in tenants
            if not row.get("workerUsage", {}).get("available")
        ],
    }
