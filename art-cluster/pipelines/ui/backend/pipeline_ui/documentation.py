"""Read optional, versioned user guidance from a Tekton Pipeline annotation."""

import json

DOCUMENTATION_ANNOTATION = "art.openshift.io/pipeline-documentation"


def _valid_text(value: object) -> bool:
    """Accept plain text or ordered text, named-link, and emphasis segments."""
    return isinstance(value, str) or (
        isinstance(value, list)
        and all(
            isinstance(part, str)
            or (isinstance(part, dict) and isinstance(part.get("label"), str) and isinstance(part.get("url"), str))
            or (isinstance(part, dict) and isinstance(part.get("strong"), str))
            for part in value
        )
    )


def pipeline_documentation(pipeline: dict) -> dict | None:
    """Return supported documentation, or None so older pipelines keep their UI.

    Guidance is plain text, never executable markup. Invalid or unsupported annotations
    must not prevent users from inspecting a pipeline or opening its parameter form.
    """
    raw = (pipeline.get("metadata", {}).get("annotations") or {}).get(DOCUMENTATION_ANNOTATION)
    try:
        doc = json.loads(raw)
    except (TypeError, ValueError, RecursionError):
        return None
    if not isinstance(doc, dict) or doc.get("version") != 1:
        return None
    if not _valid_text(doc.get("summary", "")):
        return None
    if not _valid_text(doc.get("beforeStart")):
        return None
    if not _valid_text(doc.get("afterStart", "")):
        return None
    for key in ("sections", "scope", "parameterGroups"):
        if not isinstance(doc.get(key, []), list):
            return None
    for section in doc.get("sections", []):
        if not isinstance(section, dict) or not isinstance(section.get("title"), str):
            return None
        if not _valid_text(section.get("body", "")):
            return None
        if not isinstance(section.get("items", []), list) or any(
            not _valid_text(item) for item in section.get("items", [])
        ):
            return None
    for row in doc.get("scope", []):
        if not isinstance(row, dict) or any(not isinstance(row.get(key), str) for key in ("label", "value")):
            return None
    for group in doc.get("parameterGroups", []):
        if not isinstance(group, dict) or not isinstance(group.get("title"), str):
            return None
        if not isinstance(group.get("parameters"), list) or any(
            not isinstance(name, str) for name in group["parameters"]
        ):
            return None
        if not isinstance(group.get("collapsed", False), bool):
            return None
    return doc
