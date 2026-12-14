"""Tenant-authorized snapshots of build PipelineRuns on Konflux."""

import asyncio
import base64
import os
import re
import ssl
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import httpx
import yaml

from . import konflux_capacity, konflux_workers
from .cluster import UpstreamError

API_URL = "https://api.kflux-ocp-p01.7ayg.p1.openshiftapps.com:6443"
CONSOLE_URL = "https://console-openshift-console.apps.kflux-ocp-p01.7ayg.p1.openshiftapps.com"
SNAPSHOT_TIMEOUT = 100
SNAPSHOT_CLEANUP_RESERVE = 5
BUILD_SELECTOR = "pipelines.appstudio.openshift.io/type=build"
# ART orchestration namespaces and Konflux build namespaces are distinct.
TENANTS = {
    "art-openshift-tenant": ("ocp-art-tenant", "OpenShift"),
    "art-acm-tenant": ("art-acm-tenant", "ACM / MCE"),
    "art-coo-tenant": ("art-coo-tenant", "Cluster Observability"),
    "art-kueue-tenant": ("art-kueue-tenant", "Kueue"),
    "art-installer-agent-tenant": ("art-installer-agent-tenant", "Agent Installer"),
    "art-logging-tenant": ("art-logging-tenant", "Logging"),
    "art-mta-tenant": ("art-mta-tenant", "Migration Toolkit for Applications"),
    "art-mtc-tenant": ("art-mtc-tenant", "Migration Toolkit for Containers"),
    "art-oadp-tenant": ("art-oadp-tenant", "OADP"),
    "art-oap-tenant": ("art-oap-tenant", "cert-manager / ESO / Zero Trust"),
    "art-oc-mirror-tenant": ("art-oc-mirror-tenant", "oc-mirror / Mirror GUI"),
    "art-osus-tenant": ("art-osus-tenant", "OpenShift Update Service"),
    "art-quay-tenant": ("art-quay-tenant", "Quay / Mirror Registry"),
    "art-rhosdt-tenant": ("art-rhosdt-tenant", "Distributed Tracing"),
}


def timestamp(value):
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)
    except (AttributeError, TypeError, ValueError):
        return None


def target_architectures(run):
    platforms = next(
        (
            param.get("value")
            for param in run.get("spec", {}).get("params", [])
            if param.get("name") == "build-platforms"
        ),
        [],
    )
    if not isinstance(platforms, list):
        return []
    targets = set()
    for platform in platforms:
        if isinstance(platform, str) and platform.strip():
            normalized = konflux_workers.normalize_platform(platform)
            arch = konflux_workers.architecture(normalized)
            if arch != "unreported":
                targets.add(arch)
    order = {name: index for index, name in enumerate(("x86_64", "arm64", "ppc64le", "s390x"))}
    return sorted(targets, key=lambda name: (order.get(name, len(order)), name))


def active_build(run, now):
    metadata, status = run.get("metadata", {}), run.get("status") or {}
    condition = next((item for item in status.get("conditions") or [] if item.get("type") == "Succeeded"), {})
    if status.get("completionTime") or condition.get("status") in ("True", "False"):
        return None
    spec_status = run.get("spec", {}).get("status", "")
    state = "Running" if status.get("startTime") else "Pending"
    if spec_status == "PipelineRunPending" or condition.get("reason") == "Pending":
        state = "Pending"
    if metadata.get("deletionTimestamp") or spec_status in ("Cancelled", "CancelledRunFinally", "StoppedRunFinally"):
        state = "Cancelling"
    created = metadata.get("creationTimestamp")
    since = created if state == "Pending" else status.get("startTime") or created
    started = timestamp(since)
    priority_class = metadata.get("labels", {}).get("kueue.x-k8s.io/priority-class", "")
    priority = re.fullmatch(r"build-priority-([1-9]|10)", priority_class)
    return {
        "name": metadata.get("name", ""),
        "uid": metadata.get("uid") or metadata.get("name"),
        "status": state,
        "component": metadata.get("labels", {}).get("appstudio.openshift.io/component", ""),
        "application": metadata.get("labels", {}).get("appstudio.openshift.io/application", ""),
        "created": created,
        "started": status.get("startTime"),
        "ageSeconds": max(0, int((now - started).total_seconds())) if started else None,
        "reason": condition.get("reason", ""),
        "priorityClass": priority_class,
        "priority": int(priority[1]) if priority else None,
        "architectures": target_architectures(run),
    }


@asynccontextmanager
async def konflux_client(namespace: str):
    # Select a trusted filename rather than using request data as a path component.
    filenames = {tenant: tenant for tenant, _name in TENANTS.values()}
    filename = filenames.get(namespace)
    if filename is None:
        raise UpstreamError(503, "No Konflux tenant mapping is configured")
    # Keep filenames to a single DNS label, even if a tenant mapping is misconfigured.
    if not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", filename):
        raise UpstreamError(503, "Invalid Konflux credential filename")
    directory = os.getenv("KONFLUX_ACTIVITY_KUBECONFIG_DIR", "")
    path = Path(directory) / filename if directory else None
    if path is None or not path.is_file():
        configured = os.getenv("KONFLUX_ACTIVITY_KUBECONFIG", "")
        path = Path(configured) if configured else None
    if path is None:
        raise UpstreamError(503, "Konflux connection is not configured")
    try:
        config = yaml.safe_load(path.read_text())
        context = next(item["context"] for item in config["contexts"] if item["name"] == config["current-context"])
        cluster = next(item["cluster"] for item in config["clusters"] if item["name"] == context["cluster"])
        user = next(item["user"] for item in config["users"] if item["name"] == context["user"])
        if (
            not isinstance(cluster["server"], str)
            or cluster["server"].rstrip("/") != API_URL
            or cluster.get("insecure-skip-tls-verify")
        ):
            raise ValueError("Unexpected or unverified Konflux endpoint")
        if not isinstance(user, dict):
            raise ValueError("Invalid Konflux user entry")
        token = user.get("token")
        if user.get("tokenFile"):
            if not isinstance(user["tokenFile"], str):
                raise ValueError("Invalid service account token file")
            try:
                token = (path.parent / user["tokenFile"]).read_text().strip() or token
            except (OSError, UnicodeError):
                if not token:
                    raise
        if not isinstance(token, str) or not token:
            raise ValueError("A service account token is required")
        ca_file = os.getenv("KONFLUX_ACTIVITY_CA_FILE", "")
        ca = cluster.get("certificate-authority-data")
        tenant_ca_file = cluster.get("certificate-authority")
        verify = (
            ssl.create_default_context(cadata=base64.b64decode(ca).decode())
            if ca
            else ssl.create_default_context(cafile=str(path.parent / tenant_ca_file))
            if tenant_ca_file
            else ssl.create_default_context(cafile=ca_file)
            if ca_file
            else ssl.create_default_context()
        )
        if ca_file or ca or cluster.get("certificate-authority"):
            # Match Kubernetes clients: an explicit kubeconfig CA is a trust anchor.
            verify.verify_flags |= ssl.VERIFY_X509_PARTIAL_CHAIN
    except (OSError, ValueError, KeyError, TypeError, StopIteration, yaml.YAMLError):
        raise UpstreamError(503, "Konflux service credentials could not be loaded") from None
    async with httpx.AsyncClient(
        base_url=API_URL,
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        verify=verify,
        timeout=30,
    ) as client:
        yield client


async def read_tenant(namespace, now):
    builds = {}
    counts = {"Running": 0, "Pending": 0, "Cancelling": 0}
    oldest = None
    async with konflux_client(namespace) as client:
        continuation = ""
        seen = set()
        while True:
            params = {"limit": 200, "labelSelector": BUILD_SELECTOR}
            if continuation:
                params["continue"] = continuation
            response = await client.get(
                f"/apis/tekton.dev/v1/namespaces/{quote(namespace)}/pipelineruns", params=params
            )
            if response.status_code in (401, 403):
                raise UpstreamError(503, "Konflux service credentials do not allow reading this tenant")
            if response.is_error:
                raise UpstreamError(502, f"Konflux returned HTTP {response.status_code}; retry this snapshot")
            data = response.json()
            if (
                not isinstance(data, dict)
                or not isinstance(data.get("items"), list)
                or not isinstance(data.get("metadata", {}), dict)
            ):
                raise ValueError("Invalid PipelineRun page")
            for run in data["items"]:
                build = active_build(run, now)
                if build:
                    if not isinstance(build["uid"], str) or not build["uid"].strip():
                        raise ValueError("PipelineRun identity is missing or invalid")
                    builds[build["uid"]] = build
            continuation = data.get("metadata", {}).get("continue", "")
            if not isinstance(continuation, str):
                raise ValueError("Invalid PipelineRun continuation token")
            if not continuation:
                break
            if continuation in seen:
                raise UpstreamError(502, "Konflux returned a repeated continuation token")
            seen.add(continuation)
    oldest_created = None
    for build in builds.values():
        counts[build["status"]] += 1
        if build["status"] == "Pending" and build["ageSeconds"] is not None:
            oldest = max(oldest or 0, build["ageSeconds"])
            created = timestamp(build["created"])
            oldest_created = min(oldest_created, created) if oldest_created else created
    ordered = sorted(
        builds.values(), key=lambda build: (build["status"] != "Pending", -(build["ageSeconds"] or 0), build["name"])
    )
    return {
        "counts": counts,
        "active": sum(counts.values()),
        "oldestPendingSeconds": oldest,
        "oldestPendingCreated": oldest_created.isoformat() if oldest_created else None,
        "builds": ordered,
        "detailsTruncated": False,
    }


def tenant_row(art_namespace):
    namespace, name = TENANTS.get(art_namespace, (art_namespace, art_namespace))
    return {
        "namespace": namespace,
        "artNamespace": art_namespace,
        "name": name,
        "consoleUrl": f"{CONSOLE_URL}/k8s/ns/{quote(namespace)}/tekton.dev~v1~PipelineRun"
        if art_namespace in TENANTS
        else None,
    }


async def gather_owned(*coroutines):
    tasks = [asyncio.create_task(coroutine) for coroutine in coroutines]
    try:
        return await asyncio.gather(*tasks)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise


async def snapshot(
    gateway, namespaces, *, include_worker_usage=False, worker_namespace=None, deadline=None, cache=None
):
    return await _snapshot(
        gateway,
        namespaces,
        include_worker_usage=include_worker_usage,
        worker_namespace=worker_namespace,
        deadline=deadline,
        cache=cache,
    )


async def shared_load(gateway, access_namespace, namespaces, *, deadline=None, cache=None):
    """Share aggregate ART load after verifying access to one configured ART tenant."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + SNAPSHOT_TIMEOUT if deadline is None else deadline
    timeout_message = "Shared cluster authorization exceeded the snapshot deadline"
    if loop.time() >= deadline:
        raise UpstreamError(503, timeout_message)
    try:
        async with asyncio.timeout_at(deadline):
            access = await gateway.kube_json(
                "GET", f"/apis/tekton.dev/v1/namespaces/{quote(access_namespace)}/pipelineruns", params={"limit": 1}
            )
    except TimeoutError:
        raise UpstreamError(503, timeout_message) from None
    except UpstreamError as error:
        if error.status in (401, 403):
            raise
        raise UpstreamError(503, "Shared cluster access could not be verified") from None
    except (httpx.RequestError, ValueError):
        raise UpstreamError(503, "Shared cluster access could not be verified") from None
    if loop.time() >= deadline:
        raise UpstreamError(503, timeout_message)
    if not isinstance(access, dict) or not isinstance(access.get("items"), list):
        raise UpstreamError(502, "Shared cluster access could not be verified")
    data = await _snapshot(
        None, namespaces, include_worker_usage=True, deadline=deadline, shared_summary=True, cache=cache
    )
    # This is an aggregate disclosure policy: never return tenant rows or run data.
    usage = data["workerUsage"]
    capacity = data["capacity"]
    missing = usage["coverage"]["configured"] - usage["coverage"]["available"]
    by_build_type = {
        kind: dict.fromkeys(("Running", "Pending", "Cancelling"), 0 if data["coverage"]["available"] else None)
        for kind in ("multiArch", "singleArch", "unreported")
    }
    for tenant in data["tenants"]:
        if not tenant["available"]:
            continue
        for build in tenant["builds"]:
            targets = len(build.get("architectures", []))
            kind = "multiArch" if targets > 1 else "singleArch" if targets == 1 else "unreported"
            by_build_type[kind][build["status"]] += 1
    ibm_limits = {
        row["architecture"]: row["slots"]
        for row in capacity.get("byArchitecture", [])
        if row["architecture"] in ("ppc64le", "s390x")
    }
    return {
        "scope": "tracked-art-tenants",
        "cluster": data["cluster"],
        "fetchedAt": data["fetchedAt"],
        "startedAt": data["startedAt"],
        "coverage": {key: data["coverage"][key] for key in ("configured", "available", "complete")},
        "summary": {
            "active": data["summary"]["active"],
            "byBuildType": by_build_type,
            "counts": {key: data["summary"]["counts"][key] for key in ("Running", "Pending", "Cancelling")},
            "oldestPendingSeconds": data["summary"]["oldestPendingSeconds"],
        },
        "workerUsage": {
            **{key: usage[key] for key in ("available", "assigned", "localAssigned", "waiting")},
            "coverage": {key: usage["coverage"][key] for key in ("configured", "available", "complete")},
            "namespace": "",
            "byPlatform": [
                {
                    key: row.get(key)
                    for key in ("platform", "architecture", "limit", "kind", "local", "assigned", "waiting")
                }
                for row in usage["byPlatform"]
            ],
            "errors": [{"name": "Coverage", "error": f"{missing} tracked tenant worker reads unavailable"}]
            if missing
            else [],
        },
        "capacity": {
            "available": bool(capacity.get("available")),
            **(
                {
                    "minimum": capacity["minimum"],
                    "ibmMinimum": min(ibm_limits.values()) if len(ibm_limits) == 2 else None,
                }
                if capacity.get("available")
                else {}
            ),
            **{key: capacity[key] for key in ("sourceUrl", "templateUrl") if key in capacity},
        },
    }


async def _snapshot(
    gateway,
    namespaces,
    *,
    include_worker_usage=False,
    worker_namespace=None,
    deadline=None,
    shared_summary=False,
    cache=None,
):
    now = datetime.now(timezone.utc)
    semaphore = asyncio.Semaphore(4)
    loop = asyncio.get_running_loop()
    deadline = loop.time() + SNAPSHOT_TIMEOUT if deadline is None else deadline
    authorized = set()
    timeout_error = "Snapshot deadline reached before this read completed"

    async def collect(art_namespace):
        row = partial_rows[art_namespace]
        namespace = row["namespace"]
        async with semaphore:
            if loop.time() >= deadline:
                return {**row, "available": False, "error": timeout_error}
            if not shared_summary:
                try:
                    access = await gateway.kube_json(
                        "GET", f"/apis/tekton.dev/v1/namespaces/{art_namespace}/pipelineruns", params={"limit": 1}
                    )
                    if not isinstance(access, dict) or not isinstance(access.get("items"), list):
                        raise ValueError("Invalid ART access response")
                except UpstreamError as error:
                    if error.status == 401:
                        raise
                    return {
                        **row,
                        "available": False,
                        "error": "You do not have access to this ART tenant"
                        if error.status == 403
                        else "ART tenant access could not be verified",
                    }
                except (httpx.RequestError, ValueError):
                    return {**row, "available": False, "error": "ART tenant access could not be verified"}

            if art_namespace not in TENANTS:
                return {**row, "available": False, "error": "No Konflux tenant mapping is configured"}

            if loop.time() >= deadline:
                return {**row, "available": False, "error": timeout_error}
            authorized.add(art_namespace)

            async def builds():
                if loop.time() >= deadline:
                    return {**row, "available": False, "error": timeout_error}
                try:
                    async with asyncio.timeout(90):
                        if cache is None:
                            result = await read_tenant(namespace, now)
                        else:

                            async def load():
                                observed = datetime.now(timezone.utc)
                                return {**await read_tenant(namespace, observed), "observedAt": observed.isoformat()}

                            result = await cache.get(
                                "konflux-pipelineruns",
                                {"cluster": API_URL, "namespace": namespace, "selector": BUILD_SELECTOR},
                                load,
                            )
                    if loop.time() >= deadline:
                        return {**row, "available": False, "error": timeout_error}
                    return {**row, **result, "available": True}
                except UpstreamError as error:
                    message = error.message
                except (httpx.RequestError, TimeoutError):
                    message = "Konflux could not be reached; retry this snapshot"
                except (ValueError, KeyError, TypeError, AttributeError):
                    message = "Konflux returned an invalid response"
                return {**row, "available": False, "error": message}

            async def workers():
                if loop.time() >= deadline:
                    return {"available": False, "error": timeout_error}
                try:

                    async def load():
                        observed = datetime.now(timezone.utc)
                        async with asyncio.timeout(60), konflux_client(namespace) as client:
                            return {
                                **await konflux_workers.read_tenant(client, namespace),
                                "observedAt": observed.isoformat(),
                            }

                    result = (
                        await cache.get("konflux-workers", {"cluster": API_URL, "namespace": namespace}, load)
                        if cache is not None
                        else await load()
                    )
                    if loop.time() >= deadline:
                        return {"available": False, "error": timeout_error}
                    return result
                except UpstreamError as error:
                    message = error.message
                except (httpx.RequestError, TimeoutError):
                    message = "Konflux worker allocations could not be reached"
                except (ValueError, KeyError, TypeError, AttributeError):
                    message = "Konflux returned invalid worker allocation data"
                return {"available": False, "error": message}

            if not include_worker_usage or (worker_namespace and art_namespace != worker_namespace):
                return await builds()

            async def save_builds():
                row.update(await builds())

            async def save_workers():
                row["workerUsage"] = await workers()

            await gather_owned(save_builds(), save_workers())
            return row

    selected = list(dict.fromkeys(namespaces))
    partial_rows = {namespace: tenant_row(namespace) for namespace in selected}
    capacity = None

    async def capacity_read():
        if loop.time() >= deadline:
            return {"available": False, "error": "Capacity read exceeded the snapshot deadline"}
        try:
            result = (
                await cache.get(
                    "konflux-capacity",
                    {
                        "cluster": API_URL,
                        "source": konflux_capacity.SOURCE_URL,
                        "template": konflux_capacity.TEMPLATE_URL,
                    },
                    konflux_capacity.read_capacity,
                )
                if cache is not None
                else await konflux_capacity.read_capacity()
            )
        except UpstreamError as error:
            return {"available": False, "error": error.message}
        if loop.time() >= deadline:
            return {"available": False, "error": "Capacity read exceeded the snapshot deadline"}
        return result

    tasks = [asyncio.create_task(collect(namespace)) for namespace in selected]
    if include_worker_usage:
        tasks.append(asyncio.create_task(capacity_read()))
    try:
        done, pending = (
            await asyncio.wait(tasks, timeout=max(0, deadline - loop.time()), return_when=asyncio.FIRST_EXCEPTION)
            if tasks
            else (set(), set())
        )
        for task in done:
            if not task.cancelled():
                task.result()
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
    except BaseException:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        raise
    rows = []
    for namespace, task in zip(selected, tasks):
        if not task.cancelled():
            rows.append(task.result())
            continue
        row = partial_rows[namespace]
        if "available" not in row:
            row.update(available=False, error=timeout_error)
        if (
            namespace in authorized
            and include_worker_usage
            and (not worker_namespace or worker_namespace == namespace)
            and "workerUsage" not in row
        ):
            row["workerUsage"] = {"available": False, "error": timeout_error}
        rows.append(row)
    if include_worker_usage:
        capacity = (
            tasks[-1].result()
            if not tasks[-1].cancelled()
            else {"available": False, "error": "Capacity read exceeded the snapshot deadline"}
        )
    completed_at = datetime.now(timezone.utc)
    observed_times = [
        observed
        for row in rows
        for value in (row.get("observedAt"), row.get("workerUsage", {}).get("observedAt"))
        if (observed := timestamp(value)) is not None
    ]
    if include_worker_usage and (observed := timestamp(capacity.get("fetchedAt"))) is not None:
        observed_times.append(observed)
    for row in rows:
        for build in row.get("builds", []):
            since = timestamp(
                build.get("created") if build["status"] == "Pending" else build.get("started") or build.get("created")
            )
            build["ageSeconds"] = max(0, int((completed_at - since).total_seconds())) if since else None
        if row.get("builds"):
            row["builds"].sort(
                key=lambda build: (build["status"] != "Pending", -(build["ageSeconds"] or 0), build["name"])
            )
        created = timestamp(row.pop("oldestPendingCreated", None))
        if created is not None:
            row["oldestPendingSeconds"] = max(0, int((completed_at - created).total_seconds()))
    rows.sort(key=lambda row: (not row["available"], -(row.get("active") or 0), row["name"]))
    available = [row for row in rows if row["available"]]
    counts = {state: sum(row["counts"][state] for row in available) for state in ("Running", "Pending", "Cancelling")}
    worker_rows = [row for row in rows if not worker_namespace or row["artNamespace"] == worker_namespace]
    return {
        "cluster": "kflux-ocp-p01",
        **(
            {
                "capacity": capacity,
                "workerUsage": {
                    **konflux_workers.summarize(worker_rows, capacity),
                    "namespace": worker_namespace or "",
                },
            }
            if include_worker_usage
            else {}
        ),
        "fetchedAt": (min(observed_times) if cache is not None and observed_times else completed_at).isoformat(),
        "startedAt": now.isoformat(),
        "tenants": rows,
        "coverage": {"configured": len(rows), "available": len(available), "complete": len(available) == len(rows)},
        "summary": {
            "counts": counts if available else dict.fromkeys(counts),
            "active": sum(counts.values()) if available else None,
            "oldestPendingSeconds": max(
                (row["oldestPendingSeconds"] for row in available if row["oldestPendingSeconds"] is not None),
                default=None,
            ),
        },
    }
