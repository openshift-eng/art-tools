import asyncio
import contextlib
import json
import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from urllib.parse import unquote, urlparse

import aiohttp
import click
import requests
import yaml
from artcommonlib.gitlab import GitLabClient
from artcommonlib.util import get_release_name
from gitlab.exceptions import GitlabError
from tenacity import before_sleep_log, retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from elliottlib.cli.common import cli, click_coroutine
from elliottlib.verify_common import get_assembly_shipment_url

LOGGER = logging.getLogger(__name__)

PYXIS_API_URL = "https://catalog.stage.redhat.com/api/containers/v1/images"
PYXIS_PROXY = "http://squid.corp.redhat.com:3128"
DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")
ADVISORY_ALLOWED_NETLOCS = {
    urlparse(o).netloc
    for o in (
        "https://errata.devel.redhat.com",
        "https://errata.stage.engineering.redhat.com",
        "https://gitlab.cee.redhat.com",
    )
}


@dataclass
class ImageGradeResult:
    name: str
    pullspec: str
    digest: str
    grade: str = "Unknown"
    available: bool = True

    @property
    def healthy(self) -> bool:
        return self.grade in ("A", "B")


@dataclass
class VerifyImageGradesResult:
    shipment_mr_url: str
    shipment_version: str = ""
    results: list[ImageGradeResult] = field(default_factory=list)

    @property
    def total_scanned(self) -> int:
        return len(self.results)

    @property
    def passed(self) -> bool:
        return bool(self.results) and all(r.healthy for r in self.results)

    @property
    def unhealthy_images(self) -> list[ImageGradeResult]:
        return [r for r in self.results if not r.healthy]

    @property
    def unknown_count(self) -> int:
        return sum(1 for r in self.results if r.grade == "Unknown")

    @property
    def unavailable_images(self) -> list[ImageGradeResult]:
        return [r for r in self.results if not r.available]


def extract_digest(pullspec: str) -> str:
    if "@sha256:" in pullspec:
        return pullspec.split("@sha256:", 1)[1]
    return ""


def _parse_timestamp(value: str) -> datetime:
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def get_current_grade(grades: list[dict]) -> str:
    if not grades:
        return "Unknown"

    now = datetime.now(timezone.utc)
    valid = []
    for g in grades:
        start = g.get("start_date")
        if not start:
            LOGGER.warning("Skipping grade entry with no start_date: %s", g)
            continue
        try:
            if _parse_timestamp(start) <= now:
                valid.append(g)
        except (ValueError, TypeError):
            LOGGER.warning("Skipping grade entry with unparseable start_date: %s", start)
            continue

    if not valid:
        return "Unknown"

    valid.sort(key=lambda g: _parse_timestamp(g["start_date"]), reverse=True)
    return valid[0].get("grade", "Unknown")


def _fetch_advisory_images(advisory_url: str, gl: GitLabClient, mr_url: str) -> list[dict]:
    """Read advisory images, using authenticated file access for GitLab raw URLs."""
    parsed = urlparse(advisory_url)
    if parsed.scheme != "https" or parsed.netloc not in ADVISORY_ALLOWED_NETLOCS:
        raise RuntimeError(f"Advisory URL not allowed: {advisory_url}")

    if parsed.netloc == "gitlab.cee.redhat.com":
        if parsed.netloc != urlparse(mr_url).netloc:
            raise RuntimeError("Advisory and shipment must use the same GitLab server")
        project_path, separator, raw_path = parsed.path.strip("/").partition("/-/raw/")
        ref, _, file_path = raw_path.partition("/")
        if not separator or not project_path or not ref or not file_path:
            raise RuntimeError(f"Invalid GitLab advisory raw URL: {advisory_url}")
        try:
            project = gl.get_project(unquote(project_path))
            advisory_file = project.files.get(file_path=unquote(file_path), ref=unquote(ref))
            text = advisory_file.decode().decode("utf-8")
        except GitlabError as exc:
            raise RuntimeError(
                f"Cannot read advisory {advisory_url} via GitLab API (HTTP {exc.response_code}); "
                f"verify GITLAB_TOKEN has repository read access to {project_path}"
            ) from exc
    else:
        response = requests.get(advisory_url, timeout=30, allow_redirects=False)
        response.raise_for_status()
        if response.status_code != 200:
            raise RuntimeError(f"Unexpected HTTP {response.status_code} reading advisory {advisory_url}")
        text = response.text

    data = yaml.safe_load(text)
    if not isinstance(data, dict) or not isinstance(data.get("spec"), dict):
        raise RuntimeError(f"Advisory {advisory_url} must be a YAML mapping with spec")
    content = data["spec"].get("content")
    if not isinstance(content, dict):
        raise RuntimeError(f"Advisory {advisory_url} must contain a content mapping")
    images = content.get("images", [])
    if not isinstance(images, list) or any(
        not isinstance(image, dict) or not isinstance(image.get("containerImage"), str) or not image["containerImage"]
        for image in images
    ):
        raise RuntimeError(f"Advisory {advisory_url} must contain an images list with containerImage values")
    return images


def fetch_shipment_components(mr_url: str) -> list[tuple[str, str]]:
    gl = GitLabClient.from_url(mr_url)
    mr = gl.get_mr_from_url(mr_url)
    if mr.state == "merged" and mr.merge_commit_sha:
        project = gl.get_project(mr.target_project_id)
        file_ref = mr.merge_commit_sha
    else:
        project = gl.get_project(mr.source_project_id)
        file_ref = mr.source_branch

    diff_versions = mr.diffs.list(all=True)
    if not diff_versions:
        raise RuntimeError(f"No diff versions found for MR {mr_url}")
    diff_info = diff_versions[0]
    diff = mr.diffs.get(diff_info.id)

    components: list[tuple[str, str]] = []
    failures: list[str] = []
    for file_diff in diff.diffs:
        file_path = file_diff.get("new_path") or file_diff.get("old_path")
        if not file_path or not file_path.endswith((".yaml", ".yml")):
            continue
        if ".fbc." in file_path.lower():
            continue

        try:
            file_content = project.files.get(file_path, file_ref)
            content = file_content.decode().decode("utf-8")
            data = yaml.safe_load(content)
            if not isinstance(data, dict):
                LOGGER.warning("Shipment file %s is not a YAML mapping; skipping", file_path)
                continue

            shipment = data.get("shipment") or {}
            environments = shipment.get("environments") or {}
            stage = environments.get("stage") or {}
            advisory = stage.get("advisory") or {}
            advisory_url = advisory.get("internal_url")
            if not advisory_url:
                LOGGER.debug("No advisory internal_url in %s, skipping", file_path)
                continue

            for image in _fetch_advisory_images(advisory_url, gl, mr_url):
                components.append((image.get("component", ""), image["containerImage"]))
        except Exception as exc:
            LOGGER.warning("Failed to process shipment file %s in MR %s", file_path, mr_url, exc_info=True)
            failures.append(f"{file_path}: {exc}")
            continue

    if failures:
        raise RuntimeError(f"Failed to read shipment advisories from MR {mr_url}: {'; '.join(failures)}")

    return components


class PyxisServerError(Exception):
    """Raised when Pyxis API returns a 5xx status code (retryable)."""

    def __init__(self, status: int, digest: str):
        self.status = status
        self.digest = digest
        super().__init__(f"Pyxis API returned status {status} for digest {digest}")


async def query_freshness_grades(
    session: aiohttp.ClientSession,
    digest: str,
    semaphore: asyncio.Semaphore | None = None,
) -> tuple[list[dict], bool]:
    """Returns (grades, available). available=False means the lookup itself failed."""
    if not DIGEST_RE.match(digest):
        LOGGER.warning("Rejecting malformed image digest: %s", digest)
        return [], False
    params = {
        "filter": f"image_id==sha256:{digest}",
        "page_size": "1",
        "page": "0",
        "include": "data.freshness_grades",
    }

    @retry(
        reraise=True,
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2, min=2, max=30),
        retry=retry_if_exception_type(PyxisServerError),
        before_sleep=before_sleep_log(LOGGER, logging.WARNING),
    )
    async def _fetch() -> tuple[list[dict], bool]:
        async with semaphore if semaphore else contextlib.nullcontext():
            async with session.get(PYXIS_API_URL, params=params, proxy=PYXIS_PROXY) as resp:
                if 500 <= resp.status < 600:
                    raise PyxisServerError(resp.status, digest)
                if resp.status != 200:
                    LOGGER.warning("Pyxis API returned status %s for digest %s", resp.status, digest)
                    return [], False
                data = await resp.json()
                if not data.get("data"):
                    return [], True
                return data["data"][0].get("freshness_grades", []), True

    try:
        return await _fetch()
    except PyxisServerError:
        LOGGER.warning("Pyxis API returned server errors for digest %s after retries", digest)
        return [], False
    except Exception:
        LOGGER.warning("Failed to query Pyxis API for digest %s", digest, exc_info=True)
        return [], False


async def verify_image_grades(shipment_mr_url: str, shipment_version: str = "") -> VerifyImageGradesResult:
    components = await asyncio.to_thread(fetch_shipment_components, shipment_mr_url)

    result = VerifyImageGradesResult(
        shipment_mr_url=shipment_mr_url,
        shipment_version=shipment_version,
    )

    LOGGER.info("Checking freshness grades for %d shipment components", len(components))

    semaphore = asyncio.Semaphore(20)
    timeout = aiohttp.ClientTimeout(total=30)

    async with aiohttp.ClientSession(timeout=timeout) as session:

        async def _check_grade(name: str, pullspec: str) -> ImageGradeResult:
            digest = extract_digest(pullspec)
            if not digest:
                LOGGER.warning("No digest found in pullspec %s", pullspec)
                return ImageGradeResult(name=name, pullspec=pullspec, digest="", available=False)

            grades, available = await query_freshness_grades(session, digest, semaphore)

            grade = get_current_grade(grades)
            LOGGER.debug("Grade for %s: %s (available=%s)", name, grade, available)
            return ImageGradeResult(name=name, pullspec=pullspec, digest=digest, grade=grade, available=available)

        results = await asyncio.gather(*(_check_grade(n, ps) for n, ps in components))

    result.results = list(results)
    return result


def render_result(result: VerifyImageGradesResult, output: str) -> str:
    if output == "json":
        return json.dumps(
            {
                "shipment_mr_url": result.shipment_mr_url,
                "shipment_version": result.shipment_version,
                "total_scanned": result.total_scanned,
                "passed": result.passed,
                "unhealthy_count": len(result.unhealthy_images),
                "unknown_count": result.unknown_count,
                "unavailable_count": len(result.unavailable_images),
                "unhealthy_images": [
                    {"name": r.name, "pullspec": r.pullspec, "grade": r.grade} for r in result.unhealthy_images
                ],
                "unavailable_images": [{"name": r.name, "pullspec": r.pullspec} for r in result.unavailable_images],
                "results": [
                    {
                        "name": r.name,
                        "pullspec": r.pullspec,
                        "digest": r.digest,
                        "grade": r.grade,
                        "healthy": r.healthy,
                        "available": r.available,
                    }
                    for r in result.results
                ],
            },
            indent=2,
        )

    lines = [
        f"Image freshness grade check for shipment {result.shipment_version or result.shipment_mr_url}",
        f"Shipment MR: {result.shipment_mr_url}",
        f"Images scanned: {result.total_scanned}",
    ]

    if result.unavailable_images:
        lines.append("")
        lines.append("UNAVAILABLE (grade lookup failed):")
        for r in result.unavailable_images:
            lines.append(f"  - {r.name}: {r.pullspec}")

    graded_unhealthy = [r for r in result.unhealthy_images if r.available]
    if graded_unhealthy:
        lines.append("")
        lines.append("UNHEALTHY IMAGES:")
        for r in graded_unhealthy:
            lines.append(f"  - {r.name} (grade {r.grade}): {r.pullspec}")

    lines.append("")
    overall = "PASS" if result.passed else "FAIL"
    healthy_count = result.total_scanned - len(result.unhealthy_images)
    lines.append(f"Overall: {overall} ({healthy_count}/{result.total_scanned} healthy)")
    return "\n".join(lines)


@cli.command("verify-image-grades", short_help="Check Pyxis freshness grades for shipment images")
@click.option(
    "-o",
    "--output",
    type=click.Choice(["text", "json"]),
    default="text",
    show_default=True,
    help="Output format.",
)
@click.pass_obj
@click_coroutine
async def verify_image_grades_cli(runtime, output):
    """Check Pyxis freshness grades for container images in a shipment MR.

    Requires --group and --assembly global options. Resolves the shipment
    MR URL from the assembly config in releases.yml.

    GITLAB_TOKEN must have repository read access to both the shipment
    project and the advisory project referenced by its stage internal_url.

    Queries the Red Hat Catalog (Pyxis) API for each image's freshness
    grade. Images with grade worse than B or Unknown are flagged as
    unhealthy. Exits with code 1 if any unhealthy images are found.

    Example:
        elliott --group openshift-4.18 --assembly 4.18.51 verify-image-grades
    """
    runtime.initialize()
    shipment_mr_url = get_assembly_shipment_url(runtime, required=True)
    LOGGER.info("Resolved shipment MR URL: %s", shipment_mr_url)
    try:
        release_name = get_release_name(runtime.assembly_type, runtime.group, runtime.assembly)
    except ValueError as exc:
        LOGGER.warning("Cannot determine release name for the report: %s", exc)
        release_name = ""
    result = await verify_image_grades(shipment_mr_url=shipment_mr_url, shipment_version=release_name)
    click.echo(render_result(result, output))
    if not result.passed:
        raise SystemExit(1)
