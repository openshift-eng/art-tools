"""Format status messages for the pipeline UI."""

import re

from .rebuild import pipeline_name

TASK_COUNTS = re.compile(r"\bTasks Completed:\s*\d+\s*\(Failed:\s*\d+,\s*Cancelled:?\s*\d+\),\s*Skipped:\s*\d+\b")


def status_message(value):
    """Omit Tekton task counts while retaining other status details."""
    return TASK_COUNTS.sub("", str(value or "")).strip()


def pipeline_warning(run):
    """Expose reported LP and OKD errors after a successful Tekton execution."""
    annotation_key = {
        "build-layered-products": "art.openshift.io/rebase-warning",
        "okd": "art.openshift.io/okd-warning",
        "okd-scan": "art.openshift.io/okd-warning",
    }.get(pipeline_name(run))
    if annotation_key is None:
        return ""
    conditions = (run.get("status") or {}).get("conditions") or []
    succeeded = any(
        condition.get("type") == "Succeeded" and condition.get("status") == "True" for condition in conditions
    )
    annotations = run.get("metadata", {}).get("annotations") or {}
    warning = annotations.get(annotation_key)
    return warning.strip() if succeeded and isinstance(warning, str) else ""
