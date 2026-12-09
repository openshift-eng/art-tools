"""Reconstruct scan-to-FBC build chains and identify matching scan recoveries."""

import base64
import json
from collections import defaultdict

from .messages import lp_rebase_warning

PIPELINES = ("layered-products-scan", "build-layered-products", "olm-bundle-konflux", "build-fbc")
LABEL_PREFIX = "art.openshift.io/"
TRIGGER_ANNOTATIONS = tuple(f"{LABEL_PREFIX}triggered-{name}" for name in PIPELINES[1:])
TRIGGER_PREFIXES = tuple(f"{key}-" for key in TRIGGER_ANNOTATIONS)


def health_order(item):
    return item["health"] != "Failed", not item["active"], item["namespace"], item["group"], item["assembly"]


def completed_order(chain):
    root = chain["root"]
    return chain["completed"] or root["created"] or "", root["created"] or "", root["uid"]


def activity_order(chain):
    root = chain["root"]
    return bool(chain["active"]), chain["lastActivity"], root["created"] or "", root["uid"]


def health_run(run: dict, summary: dict) -> dict:
    metadata = run.get("metadata", {})
    labels = metadata.get("labels") or {}
    annotations = metadata.get("annotations") or {}
    params = {param["name"]: param.get("value") for param in run.get("spec", {}).get("params", [])}
    image_list = params.get("image-list")
    operator_nvrs = params.get("operator-nvrs")
    conditions = (run.get("status") or {}).get("conditions") or []
    condition = next((item for item in conditions if item.get("type") == "Succeeded"), {})
    outcome = {"True": "Succeeded", "Unknown": "Running", "False": "Failed"}.get(condition.get("status"), "Unknown")
    if outcome == "Failed" and "cancel" in (condition.get("reason") or "").lower():
        outcome = "Cancelled"
    if lp_rebase_warning(run):
        outcome = "Warning"
    try:
        retry_sources = json.loads(annotations.get(f"{LABEL_PREFIX}rebuilt-from-uids", "[]"))
    except (ValueError, TypeError):
        retry_sources = []
    if not isinstance(retry_sources, list) or any(not isinstance(uid, str) or not uid for uid in retry_sources):
        retry_sources = []
    return {
        **summary,
        "status": outcome,
        "group": labels.get(f"{LABEL_PREFIX}group") or params.get("group") or "",
        "assembly": labels.get(f"{LABEL_PREFIX}assembly") or params.get("assembly") or "stream",
        "target": labels.get(f"{LABEL_PREFIX}ocp-version") or params.get("ocp-target-version") or "",
        "parent": labels.get(f"{LABEL_PREFIX}parent-pipelinerun"),
        "rebuiltFrom": annotations.get(f"{LABEL_PREFIX}rebuilt-from"),
        "rebuiltFromUids": list(dict.fromkeys(retry_sources)),
        "recoveryScan": annotations.get(f"{LABEL_PREFIX}recovery-scan"),
        "forceRelease": str(params.get("force-release", "false")).lower() == "true",
        "recoveredRuns": sorted(
            {value for key, value in annotations.items() if key.startswith(f"{LABEL_PREFIX}recovered-") and value}
        ),
        "hasOlmOperators": {"true": True, "false": False}.get(annotations.get(f"{LABEL_PREFIX}has-olm-operators")),
        "imageList": (
            sorted({name.strip() for name in image_list.split(",") if name.strip()})
            if isinstance(image_list, str) and params.get("image-build-strategy", "only") == "only"
            else []
        ),
        "operatorNvrs": (
            sorted({nvr.strip() for nvr in operator_nvrs.split(",") if nvr.strip()})
            if isinstance(operator_nvrs, str)
            else []
        ),
        "triggered": sorted(
            {
                value
                for key, value in annotations.items()
                if key in TRIGGER_ANNOTATIONS or key.startswith(TRIGGER_PREFIXES)
            }
        ),
        "dryRun": str(params.get("dry-run", "false")).lower() == "true",
    }


def build_health(
    runs: list[dict],
    incomplete_namespaces: set[str] | None = None,
    *,
    history_limit: int = 10,
    before: tuple[str, str] | None = None,
) -> list[dict]:
    """A group is green only when a complete, unambiguous, non-dry-run chain succeeded."""
    incomplete_namespaces = incomplete_namespaces or set()
    runs = [
        dict(run)
        for run in runs
        if run["pipeline"] in PIPELINES and run["group"] and run["uid"] and run["assembly"] == "stream"
    ]
    by_uid = {run["uid"]: run for run in runs}
    by_name = defaultdict(list)
    retries = defaultdict(list)
    retry_sources = defaultdict(list)
    same_image_retry_sources = {}
    children = defaultdict(dict)
    issues = defaultdict(set)

    def identity(run):
        return run["namespace"], run["group"], run["assembly"]

    def order(run):
        return run["created"] or "", run["uid"]

    for run in runs:
        by_name[(run["namespace"], run["name"])].append(run)
    for run in runs:
        sources = set(run.get("rebuiltFromUids") or [])
        if sources and not run["rebuiltFrom"]:
            run["rebuiltFrom"] = sorted(sources)[0]
        if run["rebuiltFrom"]:
            sources.add(run["rebuiltFrom"])
        for uid in sources:
            source = by_uid.get(uid)
            valid = source and identity(source) == identity(run) and source["pipeline"] == run["pipeline"]
            if valid and run.get("rebuiltFromUids"):
                valid = (
                    run["pipeline"] in PIPELINES[2:]
                    and not source["dryRun"]
                    and not run["dryRun"]
                    and source["target"] == run["target"]
                    and bool(source.get("operatorNvrs"))
                    and set(source["operatorNvrs"]).issubset(run.get("operatorNvrs") or [])
                    and bool(source["created"])
                    and bool(run["created"])
                    and source["created"] < run["created"]
                    and bool(source["completed"])
                    and source["completed"] <= run["created"]
                )
            if valid:
                retries[source["uid"]].append(run)
                retry_sources[run["uid"]].append(source["uid"])
                if (
                    run["pipeline"] == PIPELINES[1]
                    and run.get("imageList")
                    and run["imageList"] == source.get("imageList")
                    and source.get("hasOlmOperators") is not True
                    and not source["dryRun"]
                    and not run["dryRun"]
                ):
                    same_image_retry_sources[run["uid"]] = uid
            else:
                issues[run["uid"]].add("Retry source is missing or does not match the recovery workload")
        if run["parent"] and run["pipeline"] != PIPELINES[0]:
            parents = by_name[(run["namespace"], run["parent"])]
            if len(parents) == 1 and identity(parents[0]) == identity(run):
                children[parents[0]["uid"]][run["uid"]] = run
            elif len(parents) > 1:
                for parent in parents:
                    issues[parent["uid"]].add("Parent name was reused; the relationship is ambiguous")
        for name in run["triggered"]:
            targets = by_name[(run["namespace"], name)]
            if len(targets) == 1 and identity(targets[0]) == identity(run):
                target = targets[0]
                if target["parent"] and target["parent"] != run["name"]:
                    issues[run["uid"]].add("Triggered run has a different parent")
                else:
                    children[run["uid"]][target["uid"]] = target
            else:
                issues[run["uid"]].add("A triggered PipelineRun is missing or ambiguous")

    # Older scan recovery runs can lack rebuilt-from and parent labels. Match
    # only an explicitly recorded recovery scan and an unambiguous FBC input set.
    def fbc_inputs(run):
        return identity(run), run["target"], tuple(sorted(set(run.get("operatorNvrs") or [])))

    fbc_sources = defaultdict(dict)
    for parent_uid, linked in children.items():
        if by_uid[parent_uid]["pipeline"] not in (PIPELINES[0], PIPELINES[2]):
            continue
        for source in linked.values():
            if (
                source["pipeline"] == PIPELINES[-1]
                and source["target"]
                and source.get("operatorNvrs")
                and not source["dryRun"]
                and not source["rebuiltFrom"]
                and not source.get("recoveryScan")
            ):
                fbc_sources[fbc_inputs(source)][source["uid"]] = source
    for run in runs:
        if run["pipeline"] != PIPELINES[-1] or run["rebuiltFrom"] or run["parent"] or run["dryRun"]:
            continue
        scans = by_name.get((run["namespace"], run.get("recoveryScan")), [])
        if len(scans) != 1:
            continue
        scan = scans[0]
        if (
            scan["pipeline"] != PIPELINES[0]
            or identity(scan) != identity(run)
            or scan["dryRun"]
            or not scan["created"]
            or not run["created"]
            or scan["created"] > run["created"]
        ):
            continue
        sources = [
            source
            for source in fbc_sources.get(fbc_inputs(run), {}).values()
            if source["created"] and source["created"] < scan["created"]
        ]
        if len(sources) == 1:
            source = sources[0]
            run["rebuiltFrom"] = source["uid"]
            retries[source["uid"]].append(run)
            retry_sources[run["uid"]].append(source["uid"])

    family_cache = {}

    def family(run):
        if run["uid"] not in family_cache:
            found = {}
            pending = [run]
            while pending:
                item = pending.pop()
                if item["uid"] in found:
                    continue
                found[item["uid"]] = item
                pending.extend(retries[item["uid"]])
            family_cache[run["uid"]] = sorted(found.values(), key=order, reverse=True)
        return family_cache[run["uid"]]

    def note_successful_retries(version, repaired):
        sources = version["retrySources"]
        if not sources:
            return
        for stage in version["stages"]:
            operand_only = stage["pipeline"] == PIPELINES[1] and version["operatorStages"] == "not-required"
            for run in stage["runs"]:
                if run["status"] != "Succeeded" or run["dryRun"] or not run["completed"]:
                    continue
                pending = [run["uid"]]
                while pending:
                    uid = pending.pop()
                    for source in sources.get(uid, ()):
                        if (
                            source in repaired
                            or by_uid[source]["target"] != by_uid[uid]["target"]
                            or (operand_only and same_image_retry_sources.get(uid) != source)
                        ):
                            continue
                        repaired.add(source)
                        pending.append(source)

    def chain(root, before=None, *, repaired=frozenset()):
        stages = {name: {} for name in PIPELINES}
        attempts = {}
        chain_issues = set()
        scan_completion = None
        previous_scan = None
        scan_attempts = []
        scan_has_operators = None
        reused_bundles = {}
        fbc_parents = defaultdict(set)
        pending = [root]
        visited = set()
        while pending:
            original = pending.pop()
            related = [item for item in family(original) if before is None or (item["created"] or "") < before]
            if not related:
                continue
            effective = related[0]
            downstream_parent = effective
            if effective["pipeline"] == PIPELINES[0] and effective["status"] == "Succeeded" and not effective["dryRun"]:
                # Scan-only retries leave downstream work attached to the scan that triggered it.
                downstream_parent = next(
                    (scan for scan in related if children[scan["uid"]] or issues[scan["uid"]]), effective
                )
            elif (
                effective["pipeline"] == PIPELINES[2]
                and effective["status"] == "Succeeded"
                and effective.get("forceRelease")
                and not effective["dryRun"]
                and effective.get("operatorNvrs")
                and not children[effective["uid"]]
                and not issues[effective["uid"]]
            ):
                # Stage-release-only retries reuse existing bundle records. Later
                # scans therefore attach FBC work to the original bundle attempt.
                ancestors = {}
                sources = list(retry_sources[effective["uid"]])
                while sources:
                    uid = sources.pop()
                    if uid not in ancestors:
                        ancestors[uid] = by_uid[uid]
                        sources.extend(retry_sources[uid])
                downstream_parent = next(
                    (
                        bundle
                        for bundle in sorted(ancestors.values(), key=order, reverse=True)
                        if not bundle["dryRun"]
                        and bundle.get("operatorNvrs") == effective["operatorNvrs"]
                        and bundle["completed"]
                        and effective["created"]
                        and bundle["completed"] <= effective["created"]
                        and (children[bundle["uid"]] or issues[bundle["uid"]])
                    ),
                    effective,
                )
                if downstream_parent["uid"] != effective["uid"]:
                    reused_bundles[downstream_parent["uid"]] = downstream_parent
                    attempts.update(ancestors)
            effective = dict(effective)
            if before and (not effective["completed"] or effective["completed"] >= before):
                effective.update(status="Running", completed=None)
            if effective["uid"] in visited:
                continue
            visited.add(effective["uid"])
            attempts.update((item["uid"], item) for item in related)
            chain_issues.update(issues[effective["uid"]], issues[downstream_parent["uid"]])
            if downstream_parent["dryRun"]:
                chain_issues.add("Dry-run execution does not establish E2E health")
            stages[effective["pipeline"]][effective["uid"]] = effective
            if effective["pipeline"] == PIPELINES[-1]:
                fbc_parents[effective["uid"]].update(fbc_parents[original["uid"]])
            if effective["pipeline"] == PIPELINES[0]:
                scan_has_operators = downstream_parent.get("hasOlmOperators")
                scan_completion = effective["completed"]
                if downstream_parent["uid"] != effective["uid"]:
                    previous_scan = downstream_parent
                    scan_attempts = related
            if effective["pipeline"] == PIPELINES[-1]:
                continue
            for child in children[downstream_parent["uid"]].values():
                if before and (child["created"] or "") >= before:
                    continue
                if effective["pipeline"] == PIPELINES[0] and child["pipeline"] in PIPELINES[1:]:
                    pending.append(child)
                elif PIPELINES.index(child["pipeline"]) == PIPELINES.index(effective["pipeline"]) + 1:
                    if child["pipeline"] == PIPELINES[-1]:
                        fbc_parents[child["uid"]].add(downstream_parent["uid"])
                    pending.append(child)
                else:
                    chain_issues.add("Unexpected pipeline order in the build chain")
        # A scoped replay deliberately has no full-batch retry lineage. Retire
        # a failed batch only when later successful siblings verify every input
        # for the very same bundle parent and OCP target. Requested inputs on a
        # failed run are never evidence that any individual operator succeeded.
        covered_fbc = set()
        fbc_runs = list(stages[PIPELINES[-1]].values())
        for failed_run in fbc_runs:
            parents = fbc_parents[failed_run["uid"]]
            if (
                failed_run["status"] not in ("Failed", "Cancelled")
                or failed_run["dryRun"]
                or not failed_run["target"]
                or not failed_run.get("operatorNvrs")
                or not failed_run["created"]
                or not failed_run["completed"]
                or len(parents) != 1
            ):
                continue
            covered = set()
            for success in fbc_runs:
                if (
                    success["status"] == "Succeeded"
                    and not success["dryRun"]
                    and success["completed"]
                    and success["created"]
                    and success["created"] > failed_run["created"]
                    and success["created"] >= failed_run["completed"]
                    and success["target"] == failed_run["target"]
                    and fbc_parents[success["uid"]] == parents
                    and not issues[success["uid"]]
                ):
                    covered.update(success.get("operatorNvrs") or [])
            if set(failed_run["operatorNvrs"]) <= covered:
                covered_fbc.add(failed_run["uid"])
                del stages[PIPELINES[-1]][failed_run["uid"]]

        effective_runs = [run for stage in stages.values() for run in stage.values()]
        for bundle in reused_bundles.values():
            target_inputs = defaultdict(set)
            validated_fbc = set()
            recovery_runs = {}
            for child in children[bundle["uid"]].values():
                if child["pipeline"] != PIPELINES[-1]:
                    continue
                versions = [item for item in family(child) if before is None or (item["created"] or "") < before]
                if not versions or (
                    versions[0]["uid"] not in stages[PIPELINES[-1]] and versions[0]["uid"] not in covered_fbc
                ):
                    continue
                run = versions[0]
                validated_fbc.add(run["uid"])
                target_inputs[run["target"]].update(run.get("operatorNvrs") or [])
                recovery_runs.update((item["uid"], item) for item in versions if item.get("recoveryScan"))
            # Retrying one target must preserve the earlier scan's full recovery
            # membership, including targets that never acquired a verified parent.
            for run in recovery_runs.values():
                scans = by_name[(run["namespace"], run["recoveryScan"])]
                scan = scans[0] if len(scans) == 1 else None
                if (
                    not scan
                    or scan["pipeline"] != PIPELINES[0]
                    or identity(scan) != identity(run)
                    or scan["status"] != "Succeeded"
                    or scan["dryRun"]
                    or not scan["completed"]
                    or (before and scan["completed"] >= before)
                    or run["name"] not in scan.get("recoveredRuns", [])
                ):
                    chain_issues.add("FBC recovery scan history is incomplete or ambiguous")
                    continue
                for name in scan.get("recoveredRuns", []):
                    targets = by_name[(scan["namespace"], name)]
                    if len(targets) != 1:
                        chain_issues.add("FBC recovery scan history is incomplete or ambiguous")
                        continue
                    target = targets[0]
                    if (
                        target["pipeline"] != PIPELINES[-1]
                        or identity(target) != identity(bundle)
                        or (
                            target.get("operatorNvrs")
                            and set(target["operatorNvrs"]).isdisjoint(bundle["operatorNvrs"])
                        )
                    ):
                        continue
                    versions = [item for item in family(target) if before is None or (item["created"] or "") < before]
                    if not versions or versions[0]["uid"] not in validated_fbc:
                        chain_issues.add("A recorded FBC recovery target has unresolved build-chain lineage")
            if not target_inputs or any(not set(bundle["operatorNvrs"]) <= nvrs for nvrs in target_inputs.values()):
                chain_issues.add("FBC recovery does not cover every reused operator for each target")
        unresolved = [run for run in effective_runs if run["uid"] not in repaired] if repaired else effective_runs
        failed = [run for run in unresolved if run["status"] == "Failed"]
        cancelled = [run for run in unresolved if run["status"] == "Cancelled"]
        active = [run for run in effective_runs if run["status"] == "Running"]
        warnings = [run for run in unresolved if run["status"] == "Warning"]
        images = stages[PIPELINES[1]].values()
        operator_stages = "unknown"
        if any(stages[name] for name in PIPELINES[2:]) or any(run.get("hasOlmOperators") is True for run in images):
            operator_stages = "required"
        elif scan_has_operators is False:
            operator_stages = "not-applicable"
        elif scan_has_operators is True:
            operator_stages = (
                "not-required" if images and all(run.get("hasOlmOperators") is False for run in images) else "required"
            )
        required = PIPELINES[:2] if operator_stages in ("not-applicable", "not-required") else PIPELINES
        complete = all(stages[name] for name in required) and all(
            run["status"] == "Succeeded" for run in effective_runs
        )
        if failed:
            status = "Failed"
        elif cancelled:
            status = "Cancelled"
        elif active:
            status = "Running"
        elif warnings:
            status = "Warning"
        elif complete and not chain_issues:
            status = "Succeeded"
        elif any(stages[name] for name in PIPELINES[1:]):
            status = "Incomplete"
        else:
            status = "Scan only"
        # A scan-only retry contributes a new completion when it repairs the
        # previous scan and all required stages now pass.
        if previous_scan is not None and (previous_scan["status"] == "Succeeded" or status != "Succeeded"):
            scan_completion = previous_scan["completed"]
            if before and scan_completion and scan_completion >= before:
                scan_completion = None
        elif previous_scan is not None:
            # Keep the first repair in the current streak of successful retries
            # reusing the same downstream work.
            for scan in scan_attempts:
                if scan["uid"] == previous_scan["uid"]:
                    break
                completed_at = scan["completed"]
                if not completed_at or scan["dryRun"] or (before and completed_at >= before):
                    continue
                if scan["status"] in ("Failed", "Cancelled") and scan_completion and completed_at <= scan_completion:
                    break
                if scan["status"] == "Succeeded" and (not scan_completion or completed_at < scan_completion):
                    scan_completion = completed_at
        downstream = [run for run in effective_runs if run["pipeline"] != PIPELINES[0]]
        last_finished = max(
            [run["completed"] for run in downstream if run["completed"]]
            + ([scan_completion] if scan_completion else []),
            default=None,
        )
        outcome_runs = {"Failed": failed, "Cancelled": cancelled, "Warning": warnings}.get(status)
        # A sibling's success can advance activity while the failure time stays fixed.
        completed = (
            max((run["completed"] for run in outcome_runs if run["completed"]), default=None)
            if outcome_runs is not None
            else last_finished
        )
        history_pending = list(attempts.values())
        history_seen = set()
        while history_pending:
            item = history_pending.pop()
            if item["uid"] in history_seen or (before and (item["created"] or "") >= before):
                continue
            history_seen.add(item["uid"])
            attempts[item["uid"]] = item
            history_pending.extend(children[item["uid"]].values())
            history_pending.extend(retries[item["uid"]])
        return {
            "root": root,
            "status": status,
            "operatorStages": operator_stages,
            "completed": completed,
            "lastActivity": max(
                [last_finished or "", root["created"] or ""] + [run["created"] or "" for run in downstream]
            ),
            "stages": [
                {"pipeline": name, "runs": sorted(stages[name].values(), key=lambda run: (run["target"], order(run)))}
                for name in PIPELINES
            ],
            "failures": sorted(failed + cancelled, key=order),
            "active": sorted(active, key=order),
            "attempts": sorted(attempts.values(), key=order),
            "retrySources": {
                uid: sorted(source for source in retry_sources[uid] if source in attempts)
                for uid in attempts
                if uid in retry_sources
            },
            "recovered": bool(covered_fbc) or any(run["rebuiltFrom"] for run in attempts.values()),
            "issues": sorted(chain_issues),
        }, covered_fbc

    grouped_runs = defaultdict(list)
    for run in runs:
        grouped_runs[identity(run)].append(run)
    result = []
    for (namespace, group, assembly), values in grouped_runs.items():
        scans = sorted((run for run in values if run["pipeline"] == PIPELINES[0]), key=order, reverse=True)
        if not scans:
            continue
        roots = [run for run in scans if not run["rebuiltFrom"] or run["rebuiltFrom"] not in by_uid]
        meaningful = []
        current = None
        last_completed = None
        last_successful = None
        for root in roots:
            item, covered_fbc = chain(root)
            if any(stage["runs"] for stage in item["stages"][1:]) or item["status"] in ("Failed", "Cancelled"):
                if current is None or activity_order(item) > activity_order(current):
                    current = item
                if before is None or order(root) < before:
                    meaningful.append(item)
            retry_times = sorted(
                {
                    run["created"]
                    for run in item["attempts"]
                    if run["created"]
                    and (run["rebuiltFrom"] or (run["pipeline"] == PIPELINES[-1] and run.get("operatorNvrs")))
                },
                reverse=True,
            )
            repaired = set()
            for timestamp in (None, *retry_times):
                if (
                    timestamp
                    and last_completed
                    and last_successful
                    and timestamp <= min(completed_order(last_completed)[0], completed_order(last_successful)[0])
                ):
                    # A historical version can only contain completions strictly before its cutoff.
                    break
                # Historical snapshots can retain an outcome while its retry is active.
                # A completed successful retry retires only its own source attempts.
                version, version_covered = (
                    chain(root, before=timestamp, repaired=repaired) if timestamp else (item, covered_fbc)
                )
                note_successful_retries(version, repaired)
                repaired.update(version_covered)
                # An operand-only success still does not establish full E2E health.
                if version["status"] == "Succeeded" and version["operatorStages"] == "not-required":
                    continue
                if version["status"] in ("Succeeded", "Failed", "Cancelled", "Warning") and (
                    last_completed is None or completed_order(version) > completed_order(last_completed)
                ):
                    last_completed = version
                if version["status"] == "Succeeded" and (
                    last_successful is None or completed_order(version) > completed_order(last_successful)
                ):
                    last_successful = version
        health = last_completed["status"] if last_completed else "Unknown"
        if namespace in incomplete_namespaces and health == "Succeeded":
            health = "Unknown"
        result.append(
            {
                "namespace": namespace,
                "group": group,
                "assembly": assembly,
                "health": health,
                "latestScan": scans[0],
                "currentChain": current,
                "lastCompletedChain": last_completed,
                "lastSuccessfulChain": last_successful,
                "history": meaningful[:history_limit],
                "hasMore": len(meaningful) > history_limit,
                "nextCursor": base64.urlsafe_b64encode(
                    json.dumps(order(meaningful[history_limit - 1]["root"])).encode()
                ).decode()
                if len(meaningful) > history_limit
                else None,
                "incompleteHistory": namespace in incomplete_namespaces,
                "active": any(run["status"] == "Running" for run in values),
            }
        )
    return sorted(result, key=health_order)
