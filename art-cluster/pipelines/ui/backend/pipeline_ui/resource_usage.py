"""Collector and query model for ART PipelineRun resource evidence."""

import asyncio
import json
import logging
import math
import os
import re
import ssl
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

import httpx

from .cluster import RESULTS_CA
from .health_shared import MAX_DATABASE_BYTES

logger = logging.getLogger(__name__)
METRICS = {
    "cpu": ("node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate", "max"),
    "memory": ("container_memory_working_set_bytes", "max"),
    "memoryLifetime": ("container_memory_max_usage_bytes", "max"),
    "memorySamples": ("container_memory_working_set_bytes", "count"),
    "cpuSamples": ("node_namespace_pod_container:container_cpu_usage_seconds_total:sum_irate", "count"),
    "throttledPeriods": ("container_cpu_cfs_throttled_periods_total", "increase"),
}
LOCK = 46027575
DETAIL_DAYS = 30
DAILY_DAYS = 90
PERIOD_SECONDS = 900
QUERY_BATCH = 10
BACKFILL_DAYS = 7
SCHEMA = """
CREATE TABLE IF NOT EXISTS pipeline_resource_runs (
    uid text PRIMARY KEY,
    namespace text NOT NULL,
    pipeline text NOT NULL,
    completed timestamptz NOT NULL,
    outcome text NOT NULL,
    mode text NOT NULL,
    summary jsonb NOT NULL CHECK (octet_length(summary::text) <= 131072)
);
ALTER TABLE pipeline_resource_runs ADD COLUMN IF NOT EXISTS average_rejected boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS pipeline_resource_completed ON pipeline_resource_runs (completed);
CREATE INDEX IF NOT EXISTS pipeline_resource_scope ON pipeline_resource_runs (namespace, pipeline, completed DESC);
CREATE TABLE IF NOT EXISTS pipeline_resource_daily (
    day date NOT NULL,
    namespace text NOT NULL,
    pipeline text NOT NULL,
    mode text NOT NULL,
    outcome text NOT NULL,
    runs bigint NOT NULL,
    covered bigint NOT NULL,
    cpu_request_pct double precision,
    cpu_limit_pct double precision,
    memory_request_pct double precision,
    memory_limit_pct double precision,
    oom_runs bigint NOT NULL,
    PRIMARY KEY (day, namespace, pipeline, mode, outcome)
);
ALTER TABLE pipeline_resource_daily ADD COLUMN IF NOT EXISTS averages jsonb NOT NULL DEFAULT '{}';
"""
RATIO_FIELDS = ("cpuRequestPct", "cpuLimitPct", "memoryRequestPct", "memoryLimitPct")
PREFIX = {"n": 1e-9, "u": 1e-6, "m": 1e-3}
PREFIX.update({p: 1000**i for i, p in enumerate("kMGTPE", 1)})
PREFIX.update({p + "i": 1024**i for i, p in enumerate("KMGTPE", 1)})


def quantity(value):
    match = re.fullmatch(r"([+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?)([A-Za-z]*)", str(value))
    if not match:
        return None
    number, suffix = match.groups()
    result = float(number) * PREFIX.get(suffix, 1 if not suffix else math.nan)
    return result if math.isfinite(result) and result >= 0 else None


def ratio(value, denominator):
    return round(100 * value / denominator, 2) if value is not None and denominator else None


def max_observed(values):
    return max((value for value in values if value is not None), default=None)


def pod_execution_window(statuses):
    """Use Tekton step container transitions, excluding init containers and sidecars."""
    starts = []
    finishes = []
    for status in statuses:
        state = status.get("state") or {}
        last_state = status.get("lastState") or {}
        for transition in (state.get("running"), state.get("terminated"), last_state.get("terminated")):
            if transition and transition.get("startedAt"):
                starts.append(datetime.fromisoformat(transition["startedAt"]))
        if (terminated := state.get("terminated")) and terminated.get("finishedAt"):
            finishes.append(datetime.fromisoformat(terminated["finishedAt"]))
        elif state.get("running") or last_state.get("terminated"):
            finishes.append(None)
    return {
        "startedAt": min(starts).isoformat() if starts else None,
        "finishedAt": max(finishes).isoformat() if finishes and None not in finishes else None,
    }


def summarize_pod(pod, metrics):
    metadata = pod["metadata"]
    pod_status = pod.get("status") or {}
    statuses = {entry["name"]: entry for entry in pod_status.get("containerStatuses") or []}
    containers = []
    for container in pod["spec"]["containers"]:
        name = container["name"]
        if not name.startswith("step-"):
            continue
        usage = metrics.get(name, {})
        resources = container.get("resources") or {}
        status = statuses.get(name, {})
        oom = any(
            (status.get(state) or {}).get("terminated", {}).get("reason") == "OOMKilled"
            for state in ("state", "lastState")
        )
        entry = {"name": name, **usage, "oom": oom, "restarts": status.get("restartCount", 0)}
        for resource in ("cpu", "memory"):
            for field in ("request", "limit"):
                effective = quantity((resources.get(field + "s") or {}).get(resource))
                entry[resource + field.title()] = effective
                entry[resource + field.title() + "Pct"] = ratio(usage.get(resource), effective)
        containers.append(entry)
    scheduled = next(
        (
            item.get("lastTransitionTime")
            for item in pod_status.get("conditions", [])
            if item.get("type") == "PodScheduled" and item.get("status") == "True"
        ),
        None,
    )
    created = metadata.get("creationTimestamp")
    return {
        "name": metadata["name"],
        "task": metadata.get("labels", {}).get("tekton.dev/taskRun"),
        "pipelineTask": metadata.get("labels", {}).get("tekton.dev/pipelineTask"),
        "schedulingSeconds": max(
            0, (datetime.fromisoformat(scheduled) - datetime.fromisoformat(created)).total_seconds()
        )
        if created and scheduled
        else None,
        "containers": containers,
        **pod_execution_window(statuses.get(container["name"], {}) for container in containers),
    }


def deployment_enabled():
    return os.getenv("RESOURCE_DASHBOARD_ENABLED") == "true"


def eligible_runs(runs, now):
    for run in runs:
        status = run.get("status") or {}
        completed = status.get("completionTime")
        terminal = next((c for c in status.get("conditions", []) if c.get("type") == "Succeeded"), {})
        if completed and terminal.get("status") in ("True", "False"):
            end = datetime.fromisoformat(completed)
            if now - timedelta(days=BACKFILL_DAYS) < end <= now - timedelta(minutes=10):
                yield run, end, terminal.get("reason") or terminal["status"]


async def list_pods(gateway, namespace):
    token = ""
    while True:
        params = {"limit": 250, "labelSelector": "tekton.dev/pipelineRunUID"}
        if token:
            params["continue"] = token
        response = await gateway.kube_json("GET", f"/api/v1/namespaces/{quote(namespace, safe='')}/pods", params=params)
        for pod in response["items"]:
            yield pod
        token = response.get("metadata", {}).get("continue")
        if not token:
            break


async def read_metrics(client, namespace, pods, now):
    """Batch exact pod windows. The backfill cut-off applies to completed runs, not their start times."""
    measurements = defaultdict(lambda: defaultdict(dict))
    selectors = []
    for pod in pods:
        if not pod.get("startedAt") or not pod.get("finishedAt"):
            continue
        start = datetime.fromisoformat(pod["startedAt"])
        end = datetime.fromisoformat(pod["finishedAt"])
        seconds = math.ceil((end - start).total_seconds())
        if seconds <= 0 or end > now:
            continue
        selectors.append(
            '{namespace='
            + json.dumps(namespace)
            + ',pod='
            + json.dumps(pod["name"])
            + ',container=~"step-.*"}'
            + f"[{seconds}s] @ {end.timestamp()}"
        )
    for offset in range(0, len(selectors), QUERY_BATCH):
        batch = selectors[offset : offset + QUERY_BATCH]
        for field, (metric, operation) in METRICS.items():
            function = "increase" if operation == "increase" else operation + "_over_time"
            expressions = " or ".join(f"{function}({metric}{selector})" for selector in batch)
            query = f"max by (pod, container) ({expressions})"
            response = await client.get(
                "/api/v1/query",
                params={"namespace": namespace, "query": query, "time": now.timestamp(), "timeout": "20s"},
            )
            response.raise_for_status()
            data = response.json()
            if data["status"] != "success" or data.get("warnings") or data.get("infos"):
                raise ValueError("Monitoring query returned an incomplete result")
            for row in data["data"]["result"]:
                labels = row["metric"]
                value = float(row["value"][1])
                if math.isfinite(value) and value >= 0:
                    measurements[labels["pod"]][labels["container"]][field] = value
    return measurements


def run_row(run, namespace, end, outcome, pods, measurements):
    metadata = run["metadata"]
    spec = run.get("spec") or {}
    params = {p["name"]: p.get("value") for p in spec.get("params", [])}
    mode = next((flag for flag in ("mock", "dry-run") if str(params.get(flag)).lower() == "true"), "normal")
    group = (metadata.get("labels") or {}).get("art.openshift.io/group") or params.get("group")
    summaries = [summarize_pod(pod, measurements.get(pod["metadata"]["name"], {})) for pod in pods]
    containers = [step for pod in summaries for step in pod["containers"]]
    peaks = {metric: max_observed(step[metric] for step in containers) for metric in RATIO_FIELDS}
    expected = {
        child["name"]
        for child in (run.get("status") or {}).get("childReferences", [])
        if child.get("kind") == "TaskRun"
    }
    observed = {pod["task"] for pod in summaries}
    sampled = sum("memory" in step and "cpu" in step for step in containers)
    complete = bool(expected and expected <= observed and sampled and sampled == len(containers))
    summary = {
        "name": metadata["name"],
        "group": group if isinstance(group, str) else None,
        "metricsWindow": "pod",
        "pods": summaries,
        "expectedTasks": len(expected),
        "observedTasks": len(observed),
        "coverage": "complete"
        if complete
        else "partial"
        if any(step.get("memory") is not None or step.get("cpu") is not None for step in containers)
        else "missing",
        "oom": any(step["oom"] for step in containers),
        **peaks,
    }
    return metadata["uid"], namespace, spec.get("pipelineRef", {}).get("name"), end, outcome, mode, json.dumps(summary)


UPSERT = """
INSERT INTO pipeline_resource_runs (uid,namespace,pipeline,completed,outcome,mode,summary)
SELECT $1,$2,$3,$4,$5,$6,$7::jsonb WHERE octet_length(($7::jsonb)::text) <= 131072
ON CONFLICT (uid) DO NOTHING
"""
ROLLUP = """
INSERT INTO pipeline_resource_daily
(day,namespace,pipeline,mode,outcome,runs,covered,cpu_request_pct,cpu_limit_pct,
 memory_request_pct,memory_limit_pct,oom_runs)
SELECT (completed AT TIME ZONE 'UTC')::date, namespace, pipeline, mode, outcome,
    count(*), count(*) FILTER (WHERE summary->>'coverage' = 'complete'),
    max((summary->>'cpuRequestPct')::double precision),
    max((summary->>'cpuLimitPct')::double precision),
    max((summary->>'memoryRequestPct')::double precision),
    max((summary->>'memoryLimitPct')::double precision),
    count(*) FILTER (WHERE (summary->>'oom')::boolean)
FROM pipeline_resource_runs
WHERE namespace=$1 AND completed >= ($2::date::timestamp AT TIME ZONE 'UTC')
                   AND completed < (($2::date + 1)::timestamp AT TIME ZONE 'UTC')
GROUP BY 1,2,3,4,5
ON CONFLICT (day,namespace,pipeline,mode,outcome) DO UPDATE SET
    runs=excluded.runs, covered=excluded.covered, cpu_request_pct=excluded.cpu_request_pct,
    cpu_limit_pct=excluded.cpu_limit_pct, memory_request_pct=excluded.memory_request_pct,
    memory_limit_pct=excluded.memory_limit_pct, oom_runs=excluded.oom_runs
"""


async def archive_write_allowed(connection):
    """Serialize the size check and write across all resource writers in the caller's transaction."""
    await connection.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
    size = await connection.fetchval("SELECT pg_database_size(current_database())")
    if size >= MAX_DATABASE_BYTES * 3 // 4:
        logger.warning("Resource archive reached its shared database write budget")
        return False
    return True


async def save_batch(connection, namespace, rows):
    if not rows:
        return
    async with connection.transaction():
        if not await archive_write_allowed(connection):
            return
        await connection.executemany(UPSERT, rows)
        for day in sorted({row[3].astimezone(timezone.utc).date() for row in rows}):
            await connection.execute(ROLLUP, namespace, day)


def run_batches(candidates, by_run):
    """Checkpoint between query batches without splitting one run across commits."""
    batch = []
    pods = 0
    for candidate in candidates:
        count = len(by_run[candidate[0]["metadata"]["uid"]])
        if batch and (pods + count > QUERY_BATCH or len(batch) >= 50):
            yield batch
            batch = []
            pods = 0
        batch.append(candidate)
        pods += count
    if batch:
        yield batch


async def collect_namespace(pool, gateway, metrics, namespace, now):
    live = [run async for run in gateway.list_kube(namespace, "pipelineruns")]
    candidates = [
        (run, end, reason)
        for run, end, reason in eligible_runs(live, now)
        if run.get("spec", {}).get("pipelineRef", {}).get("name")
    ]
    if not candidates:
        return
    archived = {
        r["uid"]
        for r in await pool.fetch(
            "SELECT uid FROM pipeline_resource_runs WHERE uid = ANY($1::text[])",
            [run["metadata"]["uid"] for run, _, _ in candidates],
        )
    }
    candidates = [(run, end, reason) for run, end, reason in candidates if run["metadata"]["uid"] not in archived]
    candidates.sort(key=lambda candidate: candidate[1], reverse=True)
    if not candidates:
        return
    uids = {run["metadata"]["uid"] for run, _, _ in candidates}
    by_run = defaultdict(list)
    async for pod in list_pods(gateway, namespace):
        uid = pod["metadata"].get("labels", {}).get("tekton.dev/pipelineRunUID")
        if uid in uids:
            by_run[uid].append(pod)
    # Bound both the number of summaries and the size of the PromQL requests.
    for batch in run_batches(candidates, by_run):
        windows = [summarize_pod(pod, {}) for run, _, _ in batch for pod in by_run[run["metadata"]["uid"]]]
        measurements = await read_metrics(metrics, namespace, windows, now)
        rows = [
            run_row(run, namespace, end, reason, by_run[run["metadata"]["uid"]], measurements)
            for run, end, reason in batch
        ]
        bounded = [row for row in rows if len(row[-1].encode()) <= 131072]
        if len(bounded) != len(rows):
            logger.warning("Skipped %d oversized resource summaries in %s", len(rows) - len(bounded), namespace)
        async with pool.acquire() as connection:
            await save_batch(connection, namespace, bounded)


async def prune(connection):
    # Keep all source rows for midnight rollups until the day falls outside detail retention.
    await connection.execute(
        "DELETE FROM pipeline_resource_runs WHERE completed < "
        "((now() AT TIME ZONE 'UTC')::date - 29)::timestamp AT TIME ZONE 'UTC'"
    )
    await connection.execute("DELETE FROM pipeline_resource_daily WHERE day < (now() AT TIME ZONE 'UTC')::date - 89")


async def archive(pool, gateway_factory, namespaces):
    from .resource_averages import collect_averages

    url = os.environ["RESOURCE_MONITORING_URL"]
    while True:
        try:
            ca = ssl.create_default_context(cafile=os.getenv("RESOURCE_MONITORING_CA", RESULTS_CA))
            # Pruning remains available even when the resource write budget is exhausted.
            async with pool.acquire() as connection, connection.transaction():
                await connection.execute("SELECT pg_advisory_xact_lock($1)", LOCK)
                await connection.execute(SCHEMA)
                await prune(connection)
            token = Path(os.environ["HEALTH_CACHE_TOKEN_FILE"]).read_text().strip()
            now = datetime.now(timezone.utc)
            async with (
                gateway_factory(token) as gateway,
                httpx.AsyncClient(
                    base_url=url,
                    headers={"Authorization": f"Bearer {token}"},
                    verify=ca,
                    timeout=25,
                ) as metrics,
            ):
                for namespace in namespaces:
                    # Independent deadlines keep a slow backfill from starving averages.
                    for collect, args in ((collect_namespace, (pool, gateway)), (collect_averages, (pool,))):
                        try:
                            async with asyncio.timeout(120):
                                await collect(*args, metrics, namespace, now)
                        except Exception as error:
                            logger.warning(
                                "Resource collection %s failed for %s (%s)",
                                collect.__name__,
                                namespace,
                                type(error).__name__,
                            )
        except Exception as error:
            logger.warning("Resource archive pass failed (%s)", type(error).__name__)
        await asyncio.sleep(PERIOD_SECONDS)


async def read_timeline(client, namespace, pod):
    """Read bounded, namespace-scoped CPU and memory samples over a completed pod window."""
    start = datetime.fromisoformat(pod["startedAt"])
    end = datetime.fromisoformat(pod["finishedAt"])
    duration = (end - start).total_seconds()
    if duration <= 0:
        return {"samples": [], "stepSeconds": 30, "version": 2}
    step = max(30, math.ceil(duration / 2047))
    selector = '{namespace=' + json.dumps(namespace) + ',pod=' + json.dumps(pod["name"]) + ',container=~"step-.*"}'
    samples = {}
    for field, metric in (("cpu", METRICS["cpu"][0]), ("memory", METRICS["memory"][0])):
        response = await client.get(
            "/api/v1/query_range",
            params={
                "namespace": namespace,
                "query": "sum(max by (pod, container) (" + metric + selector + "))",
                "start": start.timestamp(),
                "end": end.timestamp(),
                "step": step,
                "timeout": "20s",
            },
        )
        response.raise_for_status()
        result = response.json()
        if result.get("status") != "success" or result.get("warnings") or result.get("infos"):
            raise ValueError("Monitoring returned incomplete timeline data")
        for series in result["data"]["result"]:
            for timestamp, raw in series["values"]:
                value = float(raw)
                if math.isfinite(value) and value >= 0:
                    samples.setdefault(timestamp, {"time": timestamp})[field] = value
    ordered = [samples[key] for key in sorted(samples)]
    return {"samples": reduce_timeline(ordered, step), "stepSeconds": step, "version": 2}


def reduce_timeline(samples, step_seconds):
    """Bound payloads while preserving sampled extrema and visible data gaps."""
    selected = set(range(len(samples)))
    if len(samples) > 240:
        selected = {0, len(samples) - 1}
        bucket_size = math.ceil(len(samples) / 20)
        for start in range(0, len(samples), bucket_size):
            stop = min(start + bucket_size, len(samples))
            selected.update((start, stop - 1))
            for resource in ("cpu", "memory"):
                measured = [index for index in range(start, stop) if resource in samples[index]]
                if measured:
                    selected.add(min(measured, key=lambda index: samples[index][resource]))
                    selected.add(max(measured, key=lambda index: samples[index][resource]))
                gaps = [index for index in range(start, stop) if resource not in samples[index]]
                if gaps:
                    selected.update((gaps[0], gaps[-1]))
    result = []
    previous = None
    for index in sorted(selected):
        point = dict(samples[index])
        if previous is not None:
            breaks = [
                resource
                for resource in ("cpu", "memory")
                if any(
                    resource not in samples[cursor]
                    or resource not in samples[cursor - 1]
                    or samples[cursor]["time"] - samples[cursor - 1]["time"] > step_seconds * 1.6
                    for cursor in range(previous + 1, index + 1)
                )
            ]
            if breaks:
                point["breakBefore"] = breaks
        result.append(point)
        previous = index
    return result
