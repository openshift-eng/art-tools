"""Advisory step-level resource estimates from archived executions."""

import json
import math
from datetime import datetime, timezone

MAX_OBSERVATIONS = 20000
POLICY = {
    "headroomPercent": 20,
    "cpuIncrementMillicores": 50,
    "memoryIncrementMiB": 32,
    "broaderHistoryRuns": 30,
    "broaderHistoryDays": 7,
    "minimumCoverage": 0.9,
    "minimumSamplesPerExecution": 3,
    "minimumChangePercent": 10,
    "description": "We add 20% to the highest observed step usage and round up to the next 50 mCPU or 32 MiB. "
    "After an OOM, memory uses the highest of the peak, request and limit as a lower bound. "
    "Otherwise memory uses the larger working-set or lifetime high-water reading. Requests within 10% of the estimate stay unchanged. These are advisory estimates from archived measurements.",
}

OBSERVATIONS_SQL = """
SELECT r.uid,r.namespace,r.pipeline,r.completed,r.outcome,
    r.summary->>'metricsWindow' = 'pod' AS window_verified,
    r.summary->>'name' AS run_name,r.summary->>'group' AS group_name,
    pod->>'name' AS pod_name,pod->>'task' AS task_run,pod->>'pipelineTask' AS pipeline_task,step
FROM pipeline_resource_runs r
CROSS JOIN LATERAL jsonb_array_elements(r.summary->'pods') pod
CROSS JOIN LATERAL jsonb_array_elements(pod->'containers') step
WHERE r.namespace=ANY($1::text[]) AND ($2='' OR r.pipeline=$2) AND r.mode='normal'
    AND r.completed >= (((now() AT TIME ZONE 'UTC')::date - ($3::int - 1))::timestamp AT TIME ZONE 'UTC')
ORDER BY r.completed DESC,r.uid,pod->>'name',step->>'name' LIMIT 20001
"""
STATS_SQL = """
SELECT namespace,pipeline,count(*) AS runs,
    count(*) FILTER (WHERE summary->>'coverage'='complete') AS complete_runs
FROM pipeline_resource_runs WHERE namespace=ANY($1::text[]) AND ($2='' OR pipeline=$2) AND mode='normal'
    AND completed >= (((now() AT TIME ZONE 'UTC')::date - ($3::int - 1))::timestamp AT TIME ZONE 'UTC')
GROUP BY namespace,pipeline
"""


def number(value):
    if isinstance(value, bool):
        return None
    return value if isinstance(value, (int, float)) and math.isfinite(value) and value >= 0 else None


def rounded(value, resource):
    increment = 0.05 if resource == "cpu" else 32 * 2**20
    return round(max(1, math.ceil(value / increment - 1e-9)) * increment, 6)


def recommendations(observations, stats, truncated=False):
    groups = {}
    for raw in observations:
        row = dict(raw)
        step = json.loads(row["step"]) if isinstance(row["step"], str) else row["step"]
        prefix = (row.get("run_name") or "") + "-"
        task_run = row.get("task_run") or ""
        task = row.get("pipeline_task") or (task_run[len(prefix) :] if task_run.startswith(prefix) else task_run)
        task = task or row.get("pod_name") or "Unknown task " + row["uid"]
        profile = tuple(number(step.get(name)) for name in ("cpuRequest", "cpuLimit", "memoryRequest", "memoryLimit"))
        key = (row["namespace"], row["pipeline"], row.get("group_name") or "", task, step["name"], profile)
        if key not in groups:
            groups[key] = {
                "id": json.dumps(key),
                "namespace": key[0],
                "pipeline": key[1],
                "group": key[2],
                "task": task,
                "step": step["name"],
                "profile": profile,
                "entries": [],
                "verified": True,
                "runs": set(),
                "failed": set(),
                "days": set(),
                "firstSeen": row["completed"],
                "lastSeen": row["completed"],
            }
        group = groups[key]
        group["verified"] = group["verified"] and bool(row.get("window_verified"))
        group["entries"].append(step)
        group["runs"].add(row["uid"])
        if row["outcome"] not in {"Succeeded", "Completed", "True"}:
            group["failed"].add(row["uid"])
        completed = row["completed"]
        if isinstance(completed, str):
            completed = datetime.fromisoformat(completed)
        group["days"].add(completed.astimezone(timezone.utc).date())
        group["firstSeen"] = min(group["firstSeen"], row["completed"])
        group["lastSeen"] = max(group["lastSeen"], row["completed"])

    result = []
    for group in groups.values():
        entries = group.pop("entries")
        runs = group.pop("runs")
        failed = group.pop("failed")
        days = group.pop("days")
        profile = group.pop("profile")
        oom = sum(bool(entry.get("oom")) for entry in entries)
        restarted = sum((number(entry.get("restarts")) or 0) > 0 for entry in entries)
        pipeline_stats = stats.get((group["namespace"], group["pipeline"]))
        pipeline_coverage = (
            pipeline_stats["complete_runs"] / pipeline_stats["runs"]
            if pipeline_stats and pipeline_stats["runs"]
            else None
        )
        group.update(
            observations=len(entries),
            runs=len(runs),
            failedRuns=len(failed),
            days=len(days),
            oomObservations=oom,
            restartedObservations=restarted,
            pipelineCoverage=pipeline_coverage,
        )
        for resource, request, limit in (("cpu", profile[0], profile[1]), ("memory", profile[2], profile[3])):
            readings = [number(entry.get(resource)) for entry in entries]
            if resource == "memory":
                readings = [
                    max(
                        (v for v in (number(e.get("memory")), number(e.get("memoryLifetime"))) if v is not None),
                        default=None,
                    )
                    for e in entries
                ]
            measured = [value for value in readings if value is not None]
            peak = max(measured, default=None)
            coverage = len(measured) / len(entries)
            warnings = []
            if not group["verified"]:
                warnings.append("Older measurements have an unverified execution window. Reductions are withheld.")
            if any(
                reading is not None and (number(entry.get(resource + "Samples")) or 0) < 3
                for reading, entry in zip(readings, entries)
            ):
                warnings.append(
                    "Some executions have fewer than three raw samples. Short bursts may be missed and reductions are withheld."
                )
            if coverage < 0.9:
                warnings.append("Some step executions have no measurements. Reductions are withheld.")
            if pipeline_coverage is not None and pipeline_coverage < 0.9:
                warnings.append("Some pipeline runs have incomplete metrics. Reductions are withheld.")
            if truncated:
                warnings.append("The analysis was truncated. Narrow the filters before considering reductions.")
            if restarted:
                warnings.append("Container restarts may hide earlier usage. Reductions are withheld.")
            if oom:
                warnings.append(
                    "OOM observed. Memory demand may exceed the recorded peak. Resolve this before reducing resources."
                )
            if resource == "cpu":
                if any((number(entry.get("throttledPeriods")) or 0) > 0 for entry in entries):
                    warnings.append("CPU throttling observed. Demand may be capped and reductions are withheld.")
                elif limit and any(number(entry.get("throttledPeriods")) is None for entry in entries):
                    warnings.append("CPU throttling measurements are missing. Reductions are withheld.")
            if limit and peak is not None and peak >= 0.9 * limit:
                warnings.append("Observed usage approached the limit. Actual demand may be higher.")
            floor = peak
            if resource == "memory" and oom:
                floor = max((v for v in (peak, request, limit) if v is not None), default=None)
            estimate = rounded(floor * 1.2, resource) if floor is not None else None
            target = estimate
            if target is not None and request is not None and target < request and warnings:
                target = None
            if resource == "cpu" and limit and target is not None and target > limit:
                warnings.append("The estimate exceeds the observed CPU limit. Review that limit first.")
                target = None
            if target is not None and request and abs(target - request) / request <= 0.1:
                target = request
            direction = (
                "Unavailable"
                if estimate is None
                else "Review"
                if target is None
                else "Set request"
                if request is None
                else "Increase"
                if target > request
                else "Decrease"
                if target < request
                else "Keep"
            )
            memory_limit = (
                max(estimate, target if target is not None else request or 0)
                if resource == "memory" and estimate is not None and limit is not None
                else None
            )
            if memory_limit is not None and limit is not None and memory_limit < limit and warnings:
                memory_limit = None
            group[resource] = {
                "request": request,
                "limit": limit,
                "peak": peak,
                "basis": floor,
                "estimate": estimate,
                "suggestedRequest": target,
                "suggestedLimit": memory_limit,
                "sampledObservations": len(measured),
                "coverage": coverage,
                "direction": direction,
                "warnings": warnings,
            }
        clean = all(
            not group[resource]["warnings"] and group[resource]["coverage"] >= 0.9 for resource in ("cpu", "memory")
        )
        group["confidence"] = "Broader history" if len(runs) >= 30 and len(days) >= 7 and clean else "Provisional"
        result.append(group)
    return sorted(
        result,
        key=lambda row: (
            row["namespace"],
            row["pipeline"],
            row["group"],
            row["task"],
            row["step"],
            str(row["cpu"]["request"]),
        ),
    )


async def load(pool, scope, pipeline, days):
    async with pool.acquire() as connection, connection.transaction(isolation="repeatable_read", readonly=True):
        observations = await connection.fetch(OBSERVATIONS_SQL, scope, pipeline, days)
        totals = await connection.fetch(STATS_SQL, scope, pipeline, days)
    truncated = len(observations) > MAX_OBSERVATIONS
    stats = {(row["namespace"], row["pipeline"]): row for row in totals}
    return {
        "collectedAt": datetime.now(timezone.utc).isoformat(),
        "policy": POLICY,
        "days": days,
        "truncated": truncated,
        "observations": min(len(observations), MAX_OBSERVATIONS),
        "archivedRuns": sum(row["runs"] for row in totals),
        "analysedRuns": len({row["uid"] for row in observations[:MAX_OBSERVATIONS]}),
        "pipelines": sorted({row["pipeline"] for row in totals}),
        "items": recommendations(observations[:MAX_OBSERVATIONS], stats, truncated),
    }
