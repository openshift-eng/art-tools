"""Load recent health chains, extending history to resolve completed results and retries."""

import asyncio
import json

import httpx

from .cluster import UpstreamError
from .health import PIPELINES, build_health, completed_order

HEALTH_FIELDS = (
    "metadata.name",
    "metadata.uid",
    "metadata.namespace",
    "metadata.creationTimestamp",
    "metadata.labels",
    "metadata.annotations",
    "spec.params",
    "spec.pipelineRef",
    "status.conditions",
    "status.startTime",
    "status.completionTime",
)
SCAN_FILTER = "data_type == PIPELINE_RUN && (data.spec.pipelineRef.name == 'layered-products-scan' || data.metadata.labels['tekton.dev/pipeline'] == 'layered-products-scan')"
RUN_FILTER = f"data_type == PIPELINE_RUN && (data.spec.pipelineRef.name in {json.dumps(PIPELINES)} || data.metadata.labels['tekton.dev/pipeline'] in {json.dumps(PIPELINES)})"


def order(run):
    return run["created"] or "", run["uid"]


def source_error(errors, namespace, source, error):
    if isinstance(error, UpstreamError) and error.status == 401:
        raise error
    status = error.status if isinstance(error, UpstreamError) else 502
    message = error.message if isinstance(error, UpstreamError) else "Cluster history is temporarily unavailable"
    entry = {"namespace": namespace, "source": source, "message": message, "status": status}
    if entry not in errors:
        errors.append(entry)


async def load_namespace_health(gateway, namespace, errors, summarize, *, group=None, before=None):
    scans = {}
    live = {}

    async def read_scans():
        try:
            scan_filter = SCAN_FILTER
            if group:
                scan_filter += f" && (data.metadata.labels['art.openshift.io/group'] == {json.dumps(group)} || !data.metadata.labels.contains('art.openshift.io/group'))"
            async for _record, raw in gateway.list_records(
                namespace, filter_text=scan_filter, fields=HEALTH_FIELDS, page_size=5000
            ):
                summary = summarize(raw, "archive")
                if summary["uid"] and summary["pipeline"] == PIPELINES[0]:
                    scans[summary["uid"]] = summary
        except (UpstreamError, httpx.RequestError) as error:
            source_error(errors, namespace, "archive", error)

    async def read_live():
        try:
            async for raw in gateway.list_kube(namespace, "pipelineruns"):
                summary = summarize(raw, "live")
                if summary["uid"] and summary["pipeline"] in PIPELINES:
                    live[summary["uid"]] = summary
        except (UpstreamError, httpx.RequestError) as error:
            source_error(errors, namespace, "live", error)

    await asyncio.gather(read_scans(), read_live())
    # Apply live scans after both reads so completion order cannot restore an
    # older archived snapshot over the current run state.
    scans.update({uid: run for uid, run in live.items() if run["pipeline"] == PIPELINES[0]})
    groups = sorted({run["group"] for run in scans.values() if run["group"] and run["assembly"] == "stream"})
    if group:
        groups = [name for name in groups if name == group]
    # Bound database query concurrency when a tenant has many product groups.
    semaphore = asyncio.Semaphore(8)

    async def load(name):
        async with semaphore:
            return await load_group_health(gateway, namespace, name, scans, live, errors, summarize, before=before)

    items = await asyncio.gather(*(load(name) for name in groups))
    incomplete = any(error["namespace"] == namespace for error in errors)
    for item in items:
        item["active"] |= any(
            run["group"] == item["group"] and run["assembly"] == "stream" and run["status"] == "Running"
            for run in live.values()
        )
        if incomplete:
            item["incompleteHistory"] = True
            if item["health"] == "Succeeded":
                item["health"] = "Unknown"
    return items


async def load_group_health(gateway, namespace, group, scans, live, errors, summarize, *, before=None):
    group_scans = sorted(
        (run for run in scans.values() if run["group"] == group and run["assembly"] == "stream"),
        key=order,
        reverse=True,
    )
    # Scan metadata is the discovery index. Fetch downstream runs only for the
    # recent window, expanding it when older health or recovery evidence is needed.
    end = 2
    if before:
        end = next((index + 2 for index, run in enumerate(group_scans) if order(run) < before), len(group_scans))
    anchors = [
        index + 1
        for index, run in enumerate(group_scans)
        if (run["triggered"] or run["status"] in ("Failed", "Cancelled")) and (before is None or order(run) < before)
    ]
    if anchors:
        # Include one extra likely chain to determine whether Show more is useful.
        end = max(end, anchors[min(2, len(anchors) - 1)])
    end = min(end, len(group_scans))
    loaded = {}
    attempted = set()
    cutoff = None
    checked_completions_since = None
    failed = False
    group_filter = (
        f"{RUN_FILTER} && (data.metadata.labels['art.openshift.io/group'] == {json.dumps(group)}"
        " || !data.metadata.labels.contains('art.openshift.io/group'))"
    )

    async def fetch(query):
        nonlocal failed
        try:
            async for _record, raw in gateway.list_records(namespace, filter_text=query, fields=HEALTH_FIELDS):
                summary = summarize(raw, "archive")
                if summary["uid"] and summary["group"] == group and summary["assembly"] == "stream":
                    loaded[summary["uid"]] = summary
        except (UpstreamError, httpx.RequestError) as error:
            source_error(errors, namespace, "archive", error)
            failed = True

    while True:
        new_cutoff = group_scans[end - 1]["created"]
        if not new_cutoff:
            new_cutoff = ""
        time_filter = (
            f" && data.metadata.creationTimestamp >= timestamp({json.dumps(new_cutoff)})" if new_cutoff else ""
        )
        if cutoff:
            time_filter += f" && data.metadata.creationTimestamp < timestamp({json.dumps(cutoff)})"
        if new_cutoff != cutoff:
            await fetch(group_filter + time_filter)
        cutoff = new_cutoff
        loaded.update({run["uid"]: run for run in group_scans if (run["created"] or "") >= cutoff})
        loaded.update(
            {
                uid: run
                for uid, run in live.items()
                if run["group"] == group
                and run["assembly"] == "stream"
                and ((run["created"] or "") >= cutoff or run["status"] == "Running")
            }
        )

        # Pull ancestors and named targets outside the window. Expanding to their
        # date also captures later children and retries of those older runs.
        missing = set()
        legacy_recovery = False
        for run in loaded.values():
            uids = set(run.get("rebuiltFromUids") or [])
            if run["rebuiltFrom"]:
                uids.add(run["rebuiltFrom"])
            missing.update(("uid", uid) for uid in uids if uid not in loaded)
            names = list(run["triggered"]) + list(run.get("recoveredRuns", []))
            if run["parent"] and run["pipeline"] != PIPELINES[0]:
                names.append(run["parent"])
            if run.get("recoveryScan"):
                names.append(run["recoveryScan"])
                legacy_recovery |= not uids and not run["parent"]
            # Verify named links even when one match is already in the window.
            # An older run with a reused name makes that relationship ambiguous.
            missing.update(("name", name) for name in names)
        missing -= attempted
        indexed = [run for run in group_scans if ("uid", run["uid"]) in missing or ("name", run["name"]) in missing]
        for run in indexed:
            loaded[run["uid"]] = run
            missing.discard(("uid", run["uid"]))
            missing.discard(("name", run["name"]))
        if missing and not failed:
            attempted.update(missing)
            references = sorted(missing)
            queries = []
            for offset in range(0, len(references), 100):
                batch = references[offset : offset + 100]
                clauses = [
                    f"data.metadata.{field} in {json.dumps([value for kind, value in batch if kind == field])}"
                    for field in ("uid", "name")
                    if any(kind == field for kind, _value in batch)
                ]
                queries.append(f"{group_filter} && ({' || '.join(clauses)})")
            await asyncio.gather(*(fetch(query) for query in queries))
            loaded.update({uid: run for uid, run in live.items() if uid in loaded})
        earliest = min((run["created"] or "" for run in loaded.values()), default=cutoff)
        if legacy_recovery:
            earliest = ""
        if earliest < cutoff and not failed:
            # Include the root immediately preceding a fetched ancestor.
            end = next(
                (index + 1 for index, run in enumerate(group_scans) if (run["created"] or "") <= earliest),
                len(group_scans),
            )
            if end == len(group_scans) and earliest < (group_scans[-1]["created"] or ""):
                await fetch(group_filter + f" && data.metadata.creationTimestamp < timestamp({json.dumps(cutoff)})")
                cutoff = ""
                loaded.update(
                    {uid: run for uid, run in live.items() if run["group"] == group and run["assembly"] == "stream"}
                )
            else:
                continue
        if missing and not failed:
            # A dependency may introduce another older ancestor.
            continue
        incomplete = {namespace} if any(error["namespace"] == namespace for error in errors) else set()
        result = build_health(list(loaded.values()), incomplete, history_limit=2, before=before)[0]
        enough = result["hasMore"] and result["lastCompletedChain"]
        if end == len(group_scans) or not cutoff or failed:
            return result
        if enough:
            # Creation-based history windows can miss an older run that just
            # finished. Fetch possible winners and resolve their ancestry before
            # returning the summary. Retain the separate root-ordered cursor.
            completion_floor = min(
                completed_order(chain)[0]
                for chain in (result["lastCompletedChain"], result["lastSuccessfulChain"])
                if chain is not None
            )
            if completion_floor and (checked_completions_since is None or completion_floor < checked_completions_since):
                checked_completions_since = completion_floor
                # Results translates has(completionTime) into a text SQL operand.
                # The timestamp comparison already excludes missing completions.
                await fetch(
                    group_filter
                    + f" && data.metadata.creationTimestamp < timestamp({json.dumps(cutoff)})"
                    + f" && data.status.completionTime >= timestamp({json.dumps(completion_floor)})"
                )
                loaded.update(
                    {
                        uid: run
                        for uid, run in live.items()
                        if run["group"] == group
                        and run["assembly"] == "stream"
                        and (run["created"] or "") < cutoff
                        and (run["completed"] or "") >= completion_floor
                    }
                )
                continue
            return result
        end = min(max(end + 2, end * 2), len(group_scans))
