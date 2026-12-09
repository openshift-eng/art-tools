"""Build-attempt statistics from tenant-authorized Firestore metadata."""

from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from heapq import heappush, heappushpop
from math import ceil
from typing import Literal

from pydantic import BaseModel, Field, field_validator

from . import build_history


class HealthQuery(BaseModel):
    namespace: str = Field(default="", max_length=128)
    group: str = Field(default="", max_length=128)
    days: int = Field(default=7, ge=1, le=30)
    assembly: str = Field(default="", max_length=128)
    build_type: list[Literal["image", "bundle", "fbc"]] = Field(default_factory=list)
    name: str = Field(default="", max_length=256)
    component: str = Field(default="", max_length=256)
    after: datetime | None = None
    before: datetime | None = None
    bucket: Literal["auto", "day", "hour"] = "auto"
    outcome: Literal[
        "",
        "success",
        "failure",
        "pending",
        "build_error",
        "post_build_error",
        "its_error",
        "release_error",
        "cancelled",
        "timeout",
        "unknown",
    ] = ""
    page: int = Field(default=0, ge=0, le=999)

    @field_validator("build_type", mode="before")
    @classmethod
    def selected_types(cls, value):
        values = [value] if isinstance(value, str) else value
        return list(dict.fromkeys(item for item in values if item != "all"))

    @field_validator("days")
    @classmethod
    def supported_period(cls, value):
        if value not in (1, 7, 30):
            raise ValueError("Choose a 1, 7, or 30 day period")
        return value


DETAIL_OUTCOMES = {
    "success": ["Success", "success"],
    "pending": ["Pending", "pending"],
    "build_error": ["BuildError", "build_error", "failure"],
    "post_build_error": ["PostBuildError", "post_build_error"],
    "its_error": ["ItsError", "its_error"],
    "release_error": ["ReleaseError", "release_error"],
    "cancelled": ["Cancelled", "Canceled", "cancelled", "canceled"],
    "timeout": ["timeout"],
}
PAGE_SIZE = 50


def outcome_key(value):
    return next((name for name, values in DETAIL_OUTCOMES.items() if value in values), "unknown")


def time_window(filters, now):
    before = utc(filters.before) if filters.before else now
    after = utc(filters.after) if filters.after else before - timedelta(days=filters.days)
    if after >= before or before - after > timedelta(days=30) or before > now or after < now - timedelta(days=180):
        raise build_history.UpstreamError(400, "Choose a valid date range of at most 30 days within the last 180 days")
    granularity = (
        filters.bucket if filters.bucket != "auto" else "hour" if before - after <= timedelta(days=1) else "day"
    )
    return after, before, granularity


def metadata_pipeline(filters, groups, now):
    query = build_history.scope_query(groups, filters.group)
    after, before, _ = time_window(filters, now)
    query["start_time"] = {"$gte": after, "$lt": before}
    query["ingestion_time"] = {"$lte": now}
    if filters.assembly:
        query["assembly"] = filters.assembly
    if filters.name.strip():
        query["name"] = build_history._pattern(filters.name.strip())
    if filters.component:
        query["name"] = filters.component
    query["engine"] = "konflux"
    return [
        {"$match": query},
        {
            "$project": {
                field: 1
                for field in (
                    "build_id",
                    "record_id",
                    "ingestion_time",
                    "name",
                    "group",
                    "outcome",
                    "start_time",
                    "end_time",
                    "nvr",
                    "assembly",
                    "engine",
                )
            }
        },
        {"$sort": {"ingestion_time": -1, "record_id": -1}},
        {"$group": {"_id": {"$ifNull": ["$build_id", "$record_id"]}, "record": {"$first": "$$ROOT"}}},
        {"$replaceRoot": {"newRoot": "$record"}},
    ]


def outcome(value):
    for name, values in build_history.OUTCOMES.items():
        if value in values:
            return name
    return "Unknown"


def utc(value):
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def percentile(values, fraction):
    return sorted(values)[max(0, ceil(len(values) * fraction) - 1)] if values else None


def bucket():
    return {"counts": Counter(), "detailCounts": Counter(), "durations": [], "latest": None}


def add(target, record):
    target["counts"][outcome(record.get("outcome"))] += 1
    target["detailCounts"][outcome_key(record.get("outcome"))] += 1
    start, end = record.get("start_time"), record.get("end_time")
    if start and end and outcome(record.get("outcome")) in ("Success", "Failure"):
        duration = (utc(end) - utc(start)).total_seconds()
        if duration >= 0:
            target["durations"].append(duration)
    if start and (target["latest"] is None or utc(start) > utc(target["latest"]["start_time"])):
        target["latest"] = record


def metrics(target):
    counts = {name: target["counts"][name] for name in (*build_history.OUTCOMES, "Unknown")}
    finished = counts["Success"] + counts["Failure"]
    return {
        "total": sum(counts.values()),
        "detailCounts": {name: target["detailCounts"][name] for name in (*DETAIL_OUTCOMES, "unknown")},
        "counts": counts,
        "successRate": round(100 * counts["Success"] / finished, 1) if finished else None,
        "medianSeconds": percentile(target["durations"], 0.5),
        "p95Seconds": percentile(target["durations"], 0.95),
        "timedBuilds": len(target["durations"]),
    }


def summarize(records, filters, groups, now):
    after, before, granularity = time_window(filters, now)
    summary = bucket()
    attempts = []
    retain = (filters.page + 1) * PAGE_SIZE + 1
    components, by_group, by_type, by_time = (defaultdict(bucket) for _ in range(4))
    failures = Counter()
    recent = []
    first = None
    for sequence, record in enumerate(records):
        if filters.outcome == "failure":
            if outcome(record.get("outcome")) != "Failure":
                continue
        elif filters.outcome and outcome_key(record.get("outcome")) != filters.outcome:
            continue
        if record.get("start_time"):
            entry = (utc(record["start_time"]), record.get("record_id") or "", record["type"], sequence, record)
            if len(attempts) < retain:
                heappush(attempts, entry)
            else:
                heappushpop(attempts, entry)
        add(summary, record)
        add(components[(record.get("group", ""), record["type"], record.get("name", "Unknown"))], record)
        add(by_group[record.get("group", "")], record)
        add(by_type[record["type"]], record)
        start = record.get("start_time")
        if start:
            start = utc(start)
            first = min(first, start) if first else start
            time = (
                start.replace(minute=0, second=0, microsecond=0)
                if granularity == "hour"
                else start.replace(hour=0, minute=0, second=0, microsecond=0)
            )
            add(by_time[time], record)
        if outcome(record.get("outcome")) == "Failure":
            failures[record.get("outcome") or "Unknown"] += 1
            recent.append(
                {
                    key: record.get(key)
                    for key in ("name", "group", "type", "record_id", "outcome", "start_time", "end_time")
                }
            )
    step = timedelta(hours=1) if granularity == "hour" else timedelta(days=1)
    current = after.replace(minute=0, second=0, microsecond=0)
    if granularity != "hour":
        current = current.replace(hour=0)
    timeline = []
    while current < before:
        timeline.append({"time": current.isoformat(), **metrics(by_time[current])})
        current += step
    component_rows = []
    for (group, kind, name), value in components.items():
        latest = value["latest"] or {}
        component_rows.append(
            {
                "name": name,
                "group": group,
                "type": kind,
                **metrics(value),
                "latestOutcome": outcome(latest.get("outcome")),
                "latestRecordId": latest.get("record_id"),
            }
        )
    component_rows.sort(key=lambda row: (-row["counts"]["Failure"], -row["total"], row["name"]))
    recent.sort(key=lambda row: utc(row.get("end_time") or row["start_time"]), reverse=True)
    return {
        "summary": metrics(summary),
        "builds": [
            entry[4]
            for entry in sorted(attempts, reverse=True)[filters.page * PAGE_SIZE : (filters.page + 1) * PAGE_SIZE]
        ],
        "page": filters.page,
        "pageSize": PAGE_SIZE,
        "hasMore": summary["counts"].total() > (filters.page + 1) * PAGE_SIZE,
        "granularity": granularity,
        "latestBuildTime": utc(summary["latest"]["start_time"]).isoformat() if summary["latest"] else None,
        "components": component_rows,
        "groups": [{"name": name, **metrics(value)} for name, value in sorted(by_group.items())],
        "types": [{"name": name, **metrics(value)} for name, value in sorted(by_type.items())],
        "timeline": timeline,
        "failureReasons": [{"name": name, "count": count} for name, count in failures.most_common()],
        "recentFailures": recent[:10],
        "availableGroups": groups,
        "observedAt": now.isoformat(),
        "firstObservedBuild": first.isoformat() if first else None,
        "after": after.isoformat(),
        "before": before.isoformat(),
    }


async def statistics(filters, groups):
    now = datetime.now(timezone.utc)
    # Build the authorized query before opening a service-account connection.
    pipeline = metadata_pipeline(filters, groups, now)
    types = filters.build_type or list(build_history.COLLECTIONS)

    def read(db):
        def records():
            for kind in types:
                with db[build_history.COLLECTIONS[kind]].aggregate(pipeline) as cursor:
                    for record in cursor:
                        yield {**{key: value for key, value in record.items() if key != "_id"}, "type": kind}

        return summarize(records(), filters, groups, now)

    # No BuildHistory result limit: all matching attempts contribute to statistics.
    # Logs, package lists, and pullspecs are never selected or sent to the browser.
    return await build_history._read(read)
