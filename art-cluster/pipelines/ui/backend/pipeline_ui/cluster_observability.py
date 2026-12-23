"""Read-only worker capacity and scaling evidence from OpenShift and Thanos."""

import asyncio
import json
import math
import os
import re
import ssl
import time
from datetime import datetime, timezone
from pathlib import Path

import httpx
import yaml

from .cluster import RESULTS_CA, Gateway, UpstreamError
from .resource_usage import quantity

_cache = {}
_locks = {"nodes": asyncio.Lock(), "scaling": asyncio.Lock()}


async def query(client, expression, now, *, history=False):
    params = {"query": expression, "timeout": "20s"}
    path = "/api/v1/query"
    if history:
        path += "_range"
        params.update(start=now - 86400, end=now, step=1200)
    else:
        params["time"] = now
    response = await client.get(path, params=params)
    response.raise_for_status()
    data = response.json()
    if data.get("status") != "success" or data.get("warnings") or data.get("infos"):
        raise ValueError("Monitoring returned incomplete data")
    return data["data"]["result"]


def values_by_node(rows):
    result = {}
    for row in rows:
        value = float(row["value"][1])
        if math.isfinite(value) and value >= 0:
            label = row["metric"]
            result[label.get("instance") or label.get("node")] = value
    return result


def compute_workers(items):
    return [
        node
        for node in items
        if "node-role.kubernetes.io/worker" in node["metadata"].get("labels", {})
        and "node-role.kubernetes.io/infra" not in node["metadata"]["labels"]
        and "node-role.kubernetes.io/master" not in node["metadata"]["labels"]
        and "node-role.kubernetes.io/control-plane" not in node["metadata"]["labels"]
    ]


async def node_usage(gateway, client, now):
    nodes = compute_workers((await gateway.kube_json("GET", "/api/v1/nodes"))["items"])
    if not nodes:
        return {"nodes": [], "history": {}, "errors": ["No compute worker nodes were visible"]}
    names = [node["metadata"]["name"] for node in nodes]
    match = json.dumps("|".join(re.escape(name) for name in names))
    cpu = (
        'sum by(instance)(1-rate(node_cpu_seconds_total{job="node-exporter",mode="idle",instance=~' + match + '}[5m]))'
    )
    memory = (
        'max by(instance)(node_memory_MemTotal_bytes{job="node-exporter",instance=~'
        + match
        + '}-node_memory_MemAvailable_bytes{job="node-exporter",instance=~'
        + match
        + '})'
    )
    request = 'sum by(node)(max by(namespace,pod,node)(kube_pod_resource_request{node=~' + match + ',resource="%s"}))'
    expressions = {
        "cpu": cpu,
        "memory": memory,
        "cpuRequests": request % "cpu",
        "memoryRequests": request % "memory",
        "cpuP95": "quantile_over_time(0.95,(" + cpu + ")[7d:5m])",
        "memoryP95": "quantile_over_time(0.95,(" + memory + ")[7d:5m])",
    }
    result = {}
    errors = []

    async def load_measurement(key, expression):
        try:
            result[key] = values_by_node(await query(client, expression, now))
        except (httpx.HTTPError, ValueError, KeyError):
            result[key] = {}
            errors.append(f"{key} measurements are temporarily unavailable")

    await asyncio.gather(*(load_measurement(key, expression) for key, expression in expressions.items()))
    rows = []
    for node in nodes:
        name = node["metadata"]["name"]
        ready = next(
            (c.get("status") == "True" for c in node["status"].get("conditions", []) if c["type"] == "Ready"), False
        )
        row = {
            "name": name,
            "ready": ready,
            "cordoned": bool(node["spec"].get("unschedulable")),
            "cpuCapacity": quantity(node["status"]["capacity"]["cpu"]),
            "memoryCapacity": quantity(node["status"]["capacity"]["memory"]),
            "cpuAllocatable": quantity(node["status"]["allocatable"]["cpu"]),
            "memoryAllocatable": quantity(node["status"]["allocatable"]["memory"]),
        }
        row.update({key: data.get(name) for key, data in result.items()})
        rows.append(row)
    history = {}

    async def load_history(key, expression):
        try:
            series = await query(client, expression, now, history=True)
            # Aggregate only timestamps with a sample from every current worker.
            points = {}
            for series_row in series:
                for timestamp, raw in series_row["values"]:
                    value = float(raw)
                    if math.isfinite(value) and value >= 0:
                        point = points.setdefault(timestamp, {"time": timestamp, "usage": 0, "nodes": 0})
                        point["usage"] += value
                        point["nodes"] += 1
            history[key] = [point for _, point in sorted(points.items()) if point["nodes"] == len(rows)]
        except (httpx.HTTPError, ValueError, KeyError):
            history[key] = []
            errors.append(f"{key} history is temporarily unavailable")

    await asyncio.gather(load_history("cpu", cpu), load_history("memory", memory))
    return {"nodes": rows, "history": history, "errors": errors}


async def scaling(gateway, namespaces, now):
    errors = []
    status = {}
    try:
        config = await gateway.kube_json(
            "GET",
            "/api/v1/namespaces/openshift-machine-api/configmaps/cluster-autoscaler-status",
        )
        status = yaml.safe_load(config["data"]["status"]) or {}
    except (UpstreamError, KeyError, yaml.YAMLError, httpx.HTTPError):
        errors.append("Cluster Autoscaler status is temporarily unavailable")
    try:
        groups = await gateway.kube_json("GET", "/apis")
        vpa = any(group["name"] == "autoscaling.k8s.io" for group in groups.get("groups", []))
    except (UpstreamError, httpx.HTTPError, KeyError):
        vpa = None
        errors.append("VPA API availability could not be verified")
    semaphore = asyncio.Semaphore(4)

    async def pending(namespace):
        async with semaphore:
            result = []
            token = ""
            try:
                while True:
                    params = {
                        "fieldSelector": "status.phase=Pending",
                        "labelSelector": "tekton.dev/pipelineRunUID",
                        "limit": 250,
                    }
                    if token:
                        params["continue"] = token
                    data = await gateway.kube_json("GET", f"/api/v1/namespaces/{namespace}/pods", params=params)
                    for pod in data["items"]:
                        scheduled = next(
                            (c for c in pod.get("status", {}).get("conditions", []) if c["type"] == "PodScheduled"), {}
                        )
                        created = datetime.fromisoformat(pod["metadata"]["creationTimestamp"])
                        statuses = [
                            *pod["status"].get("initContainerStatuses", []),
                            *pod["status"].get("containerStatuses", []),
                        ]
                        waiting = next(
                            (
                                item.get("state", {}).get("waiting")
                                for item in statuses
                                if item.get("state", {}).get("waiting")
                            ),
                            {},
                        )
                        blocked = scheduled.get("status") == "False"
                        result.append(
                            {
                                "namespace": namespace,
                                "name": pod["metadata"]["name"],
                                "run": pod["metadata"].get("labels", {}).get("tekton.dev/pipelineRun"),
                                "node": pod["spec"].get("nodeName"),
                                "waitingSeconds": max(0, now - created.timestamp()),
                                "schedulingBlocked": blocked,
                                "reason": scheduled.get("reason")
                                or waiting.get("reason")
                                or pod["status"].get("reason")
                                or "Pending",
                                "message": scheduled.get("message")
                                or waiting.get("message")
                                or pod["status"].get("message")
                                or "",
                            }
                        )
                    token = data.get("metadata", {}).get("continue", "")
                    if not token:
                        return result, True
            except (UpstreamError, httpx.HTTPError, KeyError, ValueError):
                errors.append(f"Pending pods in {namespace} are temporarily unavailable")
                return result, False

    scans = await asyncio.gather(*(pending(ns) for ns in namespaces))
    found = [pod for pods, _ in scans for pod in pods]
    # A failed continuation can still leave useful rows from earlier pages.
    available = bool(found) or any(complete for _, complete in scans)
    partial = available and not all(complete for _, complete in scans)
    found.sort(key=lambda pod: pod["waitingSeconds"], reverse=True)
    events = await scale_down_events(gateway, now, errors)
    return {
        "autoscaler": status,
        "vpaInstalled": vpa,
        "pending": found[:100],
        "pendingTotal": len(found) if available else None,
        "pendingPartial": partial,
        "scaleDownEvents": events,
        "errors": errors,
    }


async def scale_down_events(gateway, now, errors):
    """Report actual autoscaler node events, never infer candidate identities."""
    result = {"available": False, "items": [], "truncated": False, "namespace": "default"}
    token = ""
    try:
        for _ in range(8):
            params = {"fieldSelector": "involvedObject.kind=Node", "limit": 250}
            if token:
                params["continue"] = token
            data = await gateway.kube_json("GET", "/api/v1/namespaces/default/events", params=params)
            for event in data.get("items", []):
                source = event.get("reportingComponent") or event.get("source", {}).get("component", "")
                obj = event.get("involvedObject", {})
                reason = event.get("reason", "")
                if source != "cluster-autoscaler" or obj.get("kind") != "Node" or not reason.startswith("ScaleDown"):
                    continue
                timestamp = (
                    (event.get("series") or {}).get("lastObservedTime")
                    or event.get("lastTimestamp")
                    or event.get("eventTime")
                    or event.get("metadata", {}).get("creationTimestamp")
                )
                try:
                    instant = datetime.fromisoformat(timestamp)
                    if instant.utcoffset() is None or not 0 <= now - instant.timestamp() <= 86400:
                        continue
                except (ValueError, TypeError):
                    continue
                message = event.get("message", "")
                text = (reason + " " + message).lower()
                if any(word in text for word in ("failed", "unable", "could not")):
                    outcome = "Failed"
                elif "blocked" in text or "cannot" in text:
                    outcome = "Blocked"
                elif "removed by cluster autoscaler" in text or "successfully removed" in text:
                    outcome = "Removed"
                elif "tobedeleted" in text or "removing" in text or "drain" in text:
                    outcome = "Removal started"
                else:
                    outcome = "Warning" if event.get("type") == "Warning" else "Reported"
                result["items"].append(
                    {
                        "uid": event["metadata"]["uid"],
                        "node": obj["name"],
                        "timestamp": instant.astimezone(timezone.utc).isoformat(),
                        "outcome": outcome,
                        "reason": reason,
                        "message": message,
                        "count": (event.get("series") or {}).get("count") or event.get("count") or 1,
                    }
                )
            token = data.get("metadata", {}).get("continue", "")
            if not token:
                break
        result["truncated"] = bool(token)
        result["available"] = True
    except (UpstreamError, httpx.HTTPError, KeyError):
        errors.append("Recent scale-down events are temporarily unavailable")
    result["items"].sort(key=lambda row: row["timestamp"], reverse=True)
    result["truncated"] |= len(result["items"]) > 100
    result["items"] = result["items"][:100]
    return result


async def snapshot(kind, namespaces):
    async with _locks[kind]:
        cached = _cache.get(kind)
        if cached and time.monotonic() - cached[0] < 60:
            return cached[1]
        token = Path(os.environ["RESOURCE_MONITORING_TOKEN_FILE"]).read_text().strip()
        now = datetime.now(timezone.utc)
        async with Gateway(token) as gateway:
            if kind == "scaling":
                data = await scaling(gateway, namespaces, now.timestamp())
            else:
                ca = ssl.create_default_context(cafile=os.getenv("RESOURCE_MONITORING_CA", RESULTS_CA))
                async with httpx.AsyncClient(
                    base_url=os.getenv(
                        "RESOURCE_CLUSTER_MONITORING_URL", "https://thanos-querier.openshift-monitoring.svc:9091"
                    ),
                    headers={"Authorization": "Bearer " + token},
                    verify=ca,
                    timeout=25,
                ) as client:
                    data = await node_usage(gateway, client, now.timestamp())
        data["collectedAt"] = now.isoformat()
        _cache[kind] = (time.monotonic(), data)
        return data
