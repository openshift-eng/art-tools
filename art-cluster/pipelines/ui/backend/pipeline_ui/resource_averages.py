"""Sampled per-pod averages and daily pipeline aggregates."""

import asyncio
import json
import logging
import math
from datetime import datetime, timedelta, timezone

from .resource_usage import BACKFILL_DAYS, METRICS, archive_write_allowed

logger = logging.getLogger(__name__)

ROLLUP = """
WITH measurements AS (
    SELECT (r.completed AT TIME ZONE 'UTC')::date AS day,
        r.namespace, r.pipeline, r.mode, r.outcome, metric.resource,
        avg((pod->'average'->>metric.resource)::double precision) AS usage,
        count(pod->'average'->>metric.resource) AS pods,
        avg((pod->'average'->>metric.request)::double precision)
            FILTER (WHERE pod->'average'->>metric.resource IS NOT NULL) AS request,
        count(pod->'average'->>metric.request)
            FILTER (WHERE pod->'average'->>metric.resource IS NOT NULL) AS request_pods,
        avg((pod->'average'->>metric.lim)::double precision)
            FILTER (WHERE pod->'average'->>metric.resource IS NOT NULL) AS lim,
        count(pod->'average'->>metric.lim)
            FILTER (WHERE pod->'average'->>metric.resource IS NOT NULL) AS limit_pods
    FROM pipeline_resource_runs r
    CROSS JOIN LATERAL jsonb_array_elements(r.summary->'pods') pod
    CROSS JOIN (VALUES ('cpu','cpuRequest','cpuLimit'),
        ('memory','memoryRequest','memoryLimit')) metric(resource,request,lim)
    WHERE r.namespace=$1
        AND r.completed >= ($2::date::timestamp AT TIME ZONE 'UTC')
        AND r.completed < (($2::date + 1)::timestamp AT TIME ZONE 'UTC')
    GROUP BY 1,2,3,4,5,6
), grouped AS (
    SELECT day,namespace,pipeline,mode,outcome,
        jsonb_object_agg(resource,jsonb_build_object(
            'usage',usage,'pods',pods,'request',request,'requestPods',request_pods,
            'limit',lim,'limitPods',limit_pods)) AS averages
    FROM measurements GROUP BY 1,2,3,4,5
)
UPDATE pipeline_resource_daily d SET averages=g.averages FROM grouped g
WHERE (d.day,d.namespace,d.pipeline,d.mode,d.outcome) =
      (g.day,g.namespace,g.pipeline,g.mode,g.outcome)
"""


def run_sample(row):
    """Keep each run identifiable without calling its pod means a concurrent total."""
    result = dict(row)
    summary = result.pop("summary")
    if isinstance(summary, str):
        summary = json.loads(summary)
    pods = summary.get("pods") or []
    result.update(name=summary["name"], pods=len(pods))
    for field, choose in (("startedAt", min), ("finishedAt", max)):
        times = [pod[field] for pod in pods if pod.get(field)]
        result[field] = choose(times, key=datetime.fromisoformat) if times else None
    for resource in ("cpu", "memory"):
        measured = [pod["average"] for pod in pods if (pod.get("average") or {}).get(resource) is not None]
        value = {
            "usage": sum(p[resource] for p in measured) / len(measured) if measured else None,
            "pods": len(measured),
        }
        for suffix in ("Request", "Limit"):
            configured = [pod.get(resource + suffix) for pod in measured]
            value[suffix.lower()] = (
                sum(configured) / len(configured)
                if configured and all(v is not None and v > 0 for v in configured)
                else None
            )
        result[resource] = value
    return result


async def read_average(client, namespace, pod):
    if not pod.get("startedAt") or not pod.get("finishedAt") or not pod.get("containers"):
        return {}
    start = datetime.fromisoformat(pod["startedAt"])
    end = datetime.fromisoformat(pod["finishedAt"])
    seconds = math.ceil((end - start).total_seconds())
    if seconds <= 0:
        return {}
    step = max(30, math.ceil(seconds / 2047))
    selector = "{namespace=" + json.dumps(namespace) + ",pod=" + json.dumps(pod["name"]) + ',container=~"step-.*"}'
    average = {"stepSeconds": step}
    for resource in ("cpu", "memory"):
        series = METRICS[resource][0] + selector
        if seconds < step:
            # Short executions can fall entirely between two subquery grid points.
            query = f"sum(max by (pod,container) (avg_over_time({series}[{seconds}s])))"
        else:
            query = f"avg_over_time((sum(max by (pod,container) ({series})))[{seconds}s:{step}s])"
        # An entirely unsampled step would otherwise make the pod average look too low.
        query += (
            " and on() (count(max by(container)(count_over_time("
            + METRICS[resource][0]
            + selector
            + "["
            + str(seconds)
            + "s]))) == "
            + str(len(pod["containers"]))
            + ")"
        )
        response = await client.get(
            "/api/v1/query",
            params={
                "namespace": namespace,
                "query": query,
                "time": end.timestamp(),
                "timeout": "20s",
            },
        )
        response.raise_for_status()
        result = response.json()
        if result.get("status") != "success" or result.get("warnings") or result.get("infos"):
            raise ValueError("Monitoring returned incomplete average data")
        values = result["data"]["result"]
        if not values:
            continue
        value = float(values[0]["value"][1])
        if not math.isfinite(value) or value < 0:
            continue
        average[resource] = value
        for suffix in ("Request", "Limit"):
            configured = [container.get(resource + suffix) for container in pod["containers"]]
            if configured and all(value is not None and value > 0 for value in configured):
                average[resource + suffix] = sum(configured)
    return average


async def collect_averages(pool, client, namespace, now):
    rows = await pool.fetch(
        """SELECT uid,completed,summary FROM (
            SELECT uid,completed,summary,
                row_number() OVER (PARTITION BY pipeline ORDER BY completed DESC) AS rank
            FROM pipeline_resource_runs WHERE namespace=$1 AND completed>$2 AND NOT average_rejected
                AND summary->>'averageVersion' IS DISTINCT FROM '1'
        ) pending ORDER BY rank,completed DESC LIMIT 40""",
        namespace,
        now - timedelta(days=BACKFILL_DAYS),
    )
    semaphore = asyncio.Semaphore(4)

    async def measure(row):
        async with semaphore:
            summary = json.loads(row["summary"])
            pending = [pod for pod in summary["pods"] if "pendingAverage" not in pod]
            # Persist each measured pod before starting the next network request. A namespace
            # timeout can then resume without publishing a partial run in the graph or rollup.
            for pod in pending or [None]:
                value = await read_average(client, namespace, pod) if pod else None
                async with pool.acquire() as connection, connection.transaction():
                    if not await archive_write_allowed(connection):
                        return
                    current = await connection.fetchval(
                        "SELECT summary FROM pipeline_resource_runs WHERE uid=$1 AND NOT average_rejected "
                        "AND summary->>'averageVersion' IS DISTINCT FROM '1' FOR UPDATE",
                        row["uid"],
                    )
                    if current is None:
                        return
                    updated = json.loads(current)
                    if pod:
                        for item in updated["pods"]:
                            if item["name"] == pod["name"]:
                                item["pendingAverage"] = value
                    complete = all("pendingAverage" in item for item in updated["pods"])
                    if complete:
                        for item in updated["pods"]:
                            item["average"] = item.pop("pendingAverage")
                        updated["averageVersion"] = 1
                        updated["averageCollectedAt"] = now.isoformat()
                    result = await connection.execute(
                        "UPDATE pipeline_resource_runs SET summary=$2::jsonb "
                        "WHERE uid=$1 AND octet_length(($2::jsonb)::text)<=131072",
                        row["uid"],
                        json.dumps(updated),
                    )
                    if result == "UPDATE 0":
                        await connection.execute(
                            "UPDATE pipeline_resource_runs SET average_rejected=true WHERE uid=$1", row["uid"]
                        )
                        logger.warning("Skipped oversized resource averages for run %s", row["uid"])
                        return
                    if complete:
                        await connection.execute(ROLLUP, namespace, row["completed"].astimezone(timezone.utc).date())
                        return

    results = await asyncio.gather(*(measure(row) for row in rows), return_exceptions=True)
    for result in results:
        if isinstance(result, asyncio.CancelledError):
            raise result
    failures = [result for result in results if isinstance(result, Exception)]
    if failures:
        raise RuntimeError(f"Average collection failed for {len(failures)} runs") from failures[0]
