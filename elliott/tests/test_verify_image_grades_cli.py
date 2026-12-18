import asyncio
import json
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import yaml
from aiohttp import ClientSession
from artcommonlib.assembly import AssemblyTypes
from click.testing import CliRunner
from elliottlib.cli.verify_image_grades_cli import (
    ImageGradeResult,
    PyxisServerError,
    VerifyImageGradesResult,
    _fetch_advisory_images,
    _parse_timestamp,
    extract_digest,
    fetch_shipment_components,
    get_current_grade,
    query_freshness_grades,
    render_result,
    verify_image_grades,
    verify_image_grades_cli,
)
from elliottlib.verify_common import get_assembly_shipment_url
from gitlab.exceptions import GitlabGetError
from tenacity import stop_after_attempt, wait_none


class TestExtractDigest(unittest.TestCase):
    def test_sha256_digest(self):
        ps = "registry.redhat.io/openshift4/ose-cli@sha256:abc123def456"
        self.assertEqual(extract_digest(ps), "abc123def456")

    def test_no_digest(self):
        self.assertEqual(extract_digest("registry.redhat.io/openshift4/ose-cli:v4.18"), "")

    def test_empty(self):
        self.assertEqual(extract_digest(""), "")


class TestGetCurrentGrade(unittest.TestCase):
    def test_empty_grades(self):
        self.assertEqual(get_current_grade([]), "Unknown")

    def test_single_valid_grade(self):
        past = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        self.assertEqual(get_current_grade([{"start_date": past, "grade": "A"}]), "A")

    def test_future_grade_ignored(self):
        future = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
        self.assertEqual(get_current_grade([{"start_date": future, "grade": "A"}]), "Unknown")

    def test_most_recent_grade_wins(self):
        old = (datetime.now(timezone.utc) - timedelta(days=60)).isoformat()
        recent = (datetime.now(timezone.utc) - timedelta(days=5)).isoformat()
        grades = [
            {"start_date": old, "grade": "A"},
            {"start_date": recent, "grade": "C"},
        ]
        self.assertEqual(get_current_grade(grades), "C")

    def test_missing_start_date_skipped(self):
        valid = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        grades = [
            {"grade": "F"},
            {"start_date": valid, "grade": "B"},
        ]
        self.assertEqual(get_current_grade(grades), "B")

    def test_missing_grade_field(self):
        past = (datetime.now(timezone.utc) - timedelta(days=1)).isoformat()
        self.assertEqual(get_current_grade([{"start_date": past}]), "Unknown")

    def test_z_suffix_timestamp(self):
        self.assertEqual(get_current_grade([{"start_date": "2024-01-01T00:00:00Z", "grade": "A"}]), "A")

    def test_naive_timestamp(self):
        self.assertEqual(get_current_grade([{"start_date": "2024-01-01T00:00:00", "grade": "B"}]), "B")


class TestParseTimestamp(unittest.TestCase):
    def test_z_suffix(self):
        dt = _parse_timestamp("2024-01-01T00:00:00Z")
        self.assertEqual(dt.tzinfo, timezone.utc)

    def test_naive_gets_utc(self):
        dt = _parse_timestamp("2024-06-15T12:30:00")
        self.assertEqual(dt.tzinfo, timezone.utc)

    def test_offset_preserved(self):
        dt = _parse_timestamp("2024-01-01T00:00:00+05:00")
        self.assertEqual(dt.utcoffset().total_seconds(), 5 * 3600)


class TestImageGradeResult(unittest.TestCase):
    def test_healthy_grades(self):
        for grade in ("A", "B"):
            r = ImageGradeResult(name="test", pullspec="ps", digest="d", grade=grade)
            self.assertTrue(r.healthy, f"Grade {grade} should be healthy")

    def test_unhealthy_grades(self):
        for grade in ("C", "D", "E", "F", "Unknown"):
            r = ImageGradeResult(name="test", pullspec="ps", digest="d", grade=grade)
            self.assertFalse(r.healthy, f"Grade {grade} should be unhealthy")


class TestAdvisoryAccess(unittest.TestCase):
    url = "https://gitlab.cee.redhat.com/rhtap-release/advisories/-/raw/main/data/advisories/123/advisory.yaml"
    mr_url = "https://gitlab.cee.redhat.com/group/shipments/-/merge_requests/1"
    images = [{"component": "ose-cli", "containerImage": "quay.io/example@sha256:abc"}]

    def setUp(self):
        self.gl = MagicMock()
        self.http = self.enterContext(patch("elliottlib.cli.verify_image_grades_cli.requests.get"))
        self.file = self.gl.get_project.return_value.files.get.return_value
        self.file.decode.return_value = yaml.safe_dump({"spec": {"content": {"images": self.images}}}).encode()

    def test_authenticated_gitlab_file_read(self):
        self.assertEqual(_fetch_advisory_images(self.url, self.gl, self.mr_url), self.images)
        self.gl.get_project.assert_called_once_with("rhtap-release/advisories")
        self.gl.get_project.return_value.files.get.assert_called_once_with(
            file_path="data/advisories/123/advisory.yaml", ref="main"
        )
        self.http.assert_not_called()

    def test_permission_error_is_actionable_without_anonymous_fallback(self):
        self.gl.get_project.side_effect = GitlabGetError("Forbidden", response_code=403)
        with self.assertRaisesRegex(RuntimeError, "HTTP 403.*GITLAB_TOKEN.*rhtap-release/advisories"):
            _fetch_advisory_images(self.url, self.gl, self.mr_url)
        self.http.assert_not_called()

    def test_rejects_unexpected_advisory_shapes(self):
        for data in (
            "<html>sign in</html>",
            [],
            None,
            {},
            {"spec": "text"},
            {"spec": {"content": "text"}},
            {"spec": {"content": {"images": "text"}}},
            {"spec": {"content": {"images": [None]}}},
        ):
            with self.subTest(data=data):
                self.file.decode.return_value = yaml.safe_dump(data).encode()
                with self.assertRaisesRegex(RuntimeError, "Advisory .* must"):
                    _fetch_advisory_images(self.url, self.gl, self.mr_url)

    def test_rejects_redirect_before_parsing(self):
        self.http.return_value = MagicMock(status_code=302, text="<html>sign in</html>")
        with self.assertRaisesRegex(RuntimeError, "Unexpected HTTP 302"):
            _fetch_advisory_images("https://errata.devel.redhat.com/advisory/123", self.gl, self.mr_url)
        self.http.assert_called_once_with(
            "https://errata.devel.redhat.com/advisory/123", timeout=30, allow_redirects=False
        )
        self.gl.get_project.assert_not_called()

    def test_rejects_unsafe_or_malformed_urls(self):
        for url in (
            self.url.replace("https:", "http:"),
            self.url.replace("gitlab.cee.redhat.com", "evil.example"),
            self.url.replace("/-/raw/", "/-/blob/"),
            self.url.rsplit("/", 1)[0].replace("main/data/advisories/123", "main"),
        ):
            with self.subTest(url=url):
                with self.assertRaises(RuntimeError):
                    _fetch_advisory_images(url, self.gl, self.mr_url)
        self.http.assert_not_called()
        self.gl.get_project.assert_not_called()

    def test_rejects_different_gitlab_server(self):
        with self.assertRaisesRegex(RuntimeError, "same GitLab server"):
            _fetch_advisory_images(self.url, self.gl, "https://another.example/mr/1")
        self.gl.get_project.assert_not_called()

    @patch("elliottlib.cli.verify_image_grades_cli.GitLabClient")
    def test_partial_advisory_failure_rejects_incomplete_scan(self, client_cls):
        client_cls.from_url.return_value = self.gl
        mr = self.gl.get_mr_from_url.return_value
        mr.state = "opened"
        mr.diffs.list.return_value = [MagicMock(id=1)]
        mr.diffs.get.return_value.diffs = [{"new_path": "image.yaml"}, {"new_path": "extras.yaml"}]
        shipment = MagicMock()
        shipment.decode.return_value = yaml.safe_dump(
            {"shipment": {"environments": {"stage": {"advisory": {"internal_url": self.url}}}}}
        ).encode()
        self.gl.get_project.return_value.files.get.side_effect = [
            shipment,
            self.file,
            shipment,
            GitlabGetError("Forbidden", response_code=403),
        ]
        with self.assertRaisesRegex(RuntimeError, "extras.yaml:.*HTTP 403"):
            fetch_shipment_components(self.mr_url)
        self.http.assert_not_called()


class TestVerifyImageGradesResult(unittest.TestCase):
    def _make_result(self, grades):
        return VerifyImageGradesResult(
            shipment_mr_url="https://gitlab.example.com/mr/1",
            shipment_version="4.18.51",
            results=[
                ImageGradeResult(name=f"img-{i}", pullspec=f"ps-{i}", digest=f"d-{i}", grade=g)
                for i, g in enumerate(grades)
            ],
        )

    def test_all_healthy(self):
        r = self._make_result(["A", "B", "A"])
        self.assertTrue(r.passed)
        self.assertEqual(len(r.unhealthy_images), 0)
        self.assertEqual(r.total_scanned, 3)

    def test_some_unhealthy(self):
        r = self._make_result(["A", "C", "Unknown"])
        self.assertFalse(r.passed)
        self.assertEqual(len(r.unhealthy_images), 2)
        self.assertEqual(r.unknown_count, 1)

    def test_empty(self):
        r = self._make_result([])
        self.assertFalse(r.passed)
        self.assertEqual(r.total_scanned, 0)


class TestResolveShipmentMrUrl(unittest.TestCase):
    def test_resolves_url(self):
        mock_runtime = MagicMock()
        mock_runtime.assembly = "4.18.51"
        mock_runtime.get_releases_config.return_value = MagicMock()

        with patch("elliottlib.verify_common.assembly_config_struct") as mock_acs:
            mock_acs.return_value = {"shipment": {"url": "https://gitlab.example.com/mr/1"}}
            url = get_assembly_shipment_url(mock_runtime, required=True)

        self.assertEqual(url, "https://gitlab.example.com/mr/1")
        mock_acs.assert_called_once_with(
            mock_runtime.get_releases_config.return_value,
            "4.18.51",
            "group",
            {},
        )

    def test_raises_when_no_url(self):
        mock_runtime = MagicMock()
        mock_runtime.assembly = "4.18.51"
        mock_runtime.get_releases_config.return_value = MagicMock()

        with patch("elliottlib.verify_common.assembly_config_struct") as mock_acs:
            mock_acs.return_value = {}
            with self.assertRaises(RuntimeError) as ctx:
                get_assembly_shipment_url(mock_runtime, required=True)
            self.assertIn("4.18.51", str(ctx.exception))

    def test_returns_none_when_not_required(self):
        mock_runtime = MagicMock()
        mock_runtime.assembly = "4.18.51"
        mock_runtime.get_releases_config.return_value = MagicMock()

        with patch("elliottlib.verify_common.assembly_config_struct") as mock_acs:
            mock_acs.return_value = {"shipment": {}}
            url = get_assembly_shipment_url(mock_runtime)
        self.assertIsNone(url)


class TestQueryFreshnessGrades(unittest.IsolatedAsyncioTestCase):
    async def test_successful_query(self):
        grades = [{"start_date": "2026-01-01T00:00:00+00:00", "grade": "A"}]
        mock_resp = AsyncMock()
        mock_resp.status = 200
        mock_resp.json = AsyncMock(return_value={"data": [{"freshness_grades": grades}]})
        mock_resp.__aenter__ = AsyncMock(return_value=mock_resp)
        mock_resp.__aexit__ = AsyncMock(return_value=False)

        mock_session = AsyncMock(spec=ClientSession)
        mock_session.get = MagicMock(return_value=mock_resp)

        result, available = await query_freshness_grades(mock_session, "a" * 64)
        self.assertEqual(result, grades)
        self.assertTrue(available)

    async def test_empty_data(self):
        mock_resp = AsyncMock()
        mock_resp.status = 200
        mock_resp.json = AsyncMock(return_value={"data": []})
        mock_resp.__aenter__ = AsyncMock(return_value=mock_resp)
        mock_resp.__aexit__ = AsyncMock(return_value=False)

        mock_session = AsyncMock(spec=ClientSession)
        mock_session.get = MagicMock(return_value=mock_resp)

        result, available = await query_freshness_grades(mock_session, "a" * 64)
        self.assertEqual(result, [])
        self.assertTrue(available)

    async def test_api_error(self):
        mock_resp = AsyncMock()
        mock_resp.status = 500
        mock_resp.__aenter__ = AsyncMock(return_value=mock_resp)
        mock_resp.__aexit__ = AsyncMock(return_value=False)

        mock_session = AsyncMock(spec=ClientSession)
        mock_session.get = MagicMock(return_value=mock_resp)

        with patch("elliottlib.cli.verify_image_grades_cli.wait_exponential", return_value=wait_none()):
            result, available = await query_freshness_grades(mock_session, "a" * 64)
        self.assertEqual(result, [])
        self.assertFalse(available)
        self.assertEqual(mock_session.get.call_count, 5)

    async def test_api_error_retries_on_503(self):
        resp_503 = AsyncMock()
        resp_503.status = 503
        resp_503.__aenter__ = AsyncMock(return_value=resp_503)
        resp_503.__aexit__ = AsyncMock(return_value=False)

        grades = [{"start_date": "2026-01-01T00:00:00+00:00", "grade": "A"}]
        resp_200 = AsyncMock()
        resp_200.status = 200
        resp_200.json = AsyncMock(return_value={"data": [{"freshness_grades": grades}]})
        resp_200.__aenter__ = AsyncMock(return_value=resp_200)
        resp_200.__aexit__ = AsyncMock(return_value=False)

        mock_session = AsyncMock(spec=ClientSession)
        mock_session.get = MagicMock(side_effect=[resp_503, resp_503, resp_200])

        with patch("elliottlib.cli.verify_image_grades_cli.wait_exponential", return_value=wait_none()):
            result, available = await query_freshness_grades(mock_session, "a" * 64)

        self.assertEqual(result, grades)
        self.assertTrue(available)
        self.assertEqual(mock_session.get.call_count, 3)

    async def test_semaphore_released_during_retry_backoff(self):
        semaphore = asyncio.Semaphore(1)
        call_order = []

        resp_503 = AsyncMock()
        resp_503.status = 503
        resp_503.__aenter__ = AsyncMock(return_value=resp_503)
        resp_503.__aexit__ = AsyncMock(return_value=False)

        grades_a = [{"start_date": "2026-01-01T00:00:00+00:00", "grade": "A"}]
        grades_b = [{"start_date": "2026-01-01T00:00:00+00:00", "grade": "B"}]

        def make_ok_resp(grades):
            resp = AsyncMock()
            resp.status = 200
            resp.json = AsyncMock(return_value={"data": [{"freshness_grades": grades}]})
            resp.__aenter__ = AsyncMock(return_value=resp)
            resp.__aexit__ = AsyncMock(return_value=False)
            return resp

        digest_a = "a" * 64
        digest_b = "b" * 64

        def side_effect(*args, **kwargs):
            filter_param = kwargs.get("params", {}).get("filter", "")
            if digest_a in filter_param:
                call_order.append("a")
                if len([c for c in call_order if c == "a"]) == 1:
                    return resp_503
                return make_ok_resp(grades_a)
            else:
                call_order.append("b")
                return make_ok_resp(grades_b)

        mock_session = AsyncMock(spec=ClientSession)
        mock_session.get = MagicMock(side_effect=side_effect)

        with patch("elliottlib.cli.verify_image_grades_cli.wait_exponential", return_value=wait_none()):
            result_a, result_b = await asyncio.gather(
                query_freshness_grades(mock_session, digest_a, semaphore),
                query_freshness_grades(mock_session, digest_b, semaphore),
            )

        self.assertEqual(result_a, (grades_a, True))
        self.assertEqual(result_b, (grades_b, True))
        b_index = call_order.index("b")
        a_retry_indices = [i for i, c in enumerate(call_order) if c == "a"]
        self.assertTrue(
            b_index < a_retry_indices[-1],
            f"Query B should run between A's attempts, but call_order was {call_order}",
        )

    async def test_malformed_digest_rejected(self):
        mock_session = AsyncMock(spec=ClientSession)
        result, available = await query_freshness_grades(mock_session, "not-a-valid-digest!")
        self.assertEqual(result, [])
        self.assertFalse(available)
        mock_session.get.assert_not_called()


class TestFetchShipmentComponents(unittest.TestCase):
    @patch("elliottlib.cli.verify_image_grades_cli.requests")
    @patch("elliottlib.cli.verify_image_grades_cli.GitLabClient")
    def test_parses_components_from_advisory(self, mock_gl_cls, mock_requests):
        shipment_yaml = """
shipment:
  environments:
    stage:
      advisory:
        internal_url: "https://errata.devel.redhat.com/advisory/12345"
"""
        mock_file = MagicMock()
        mock_file.decode.return_value = shipment_yaml.encode("utf-8")

        mock_project = MagicMock()
        mock_project.files.get.return_value = mock_file

        mock_diff = MagicMock()
        mock_diff.diffs = [{"new_path": "shipments/4.18/4.18.51.yaml"}]

        mock_mr = MagicMock(spec=["state", "source_branch", "source_project_id", "diffs"])
        mock_mr.state = "opened"
        mock_mr.source_branch = "shipment-4.18.51"
        mock_mr.source_project_id = 123
        mock_mr.diffs.list.return_value = [MagicMock(id=1)]
        mock_mr.diffs.get.return_value = mock_diff

        mock_gl = MagicMock()
        mock_gl.get_mr_from_url.return_value = mock_mr
        mock_gl.get_project.return_value = mock_project
        mock_gl_cls.from_url.return_value = mock_gl

        advisory_content = {
            "spec": {
                "content": {
                    "images": [
                        {
                            "component": "ose-cli",
                            "containerImage": "registry.redhat.io/openshift4/ose-cli@sha256:abc",
                            "architecture": "amd64",
                        },
                        {
                            "component": "ose-installer",
                            "containerImage": "registry.redhat.io/openshift4/ose-installer@sha256:def",
                            "architecture": "amd64",
                        },
                    ]
                }
            }
        }
        mock_resp = MagicMock(status_code=200)
        mock_resp.text = yaml.dump(advisory_content)
        mock_resp.raise_for_status = MagicMock()
        mock_requests.get.return_value = mock_resp

        components = fetch_shipment_components("https://gitlab.example.com/mr/1")

        self.assertEqual(len(components), 2)
        self.assertEqual(components[0][0], "ose-cli")
        self.assertIn("sha256:abc", components[0][1])
        mock_gl.get_project.assert_called_once_with(123)
        mock_project.files.get.assert_called_once_with("shipments/4.18/4.18.51.yaml", "shipment-4.18.51")
        mock_requests.get.assert_called_once_with(
            "https://errata.devel.redhat.com/advisory/12345", timeout=30, allow_redirects=False
        )

    @patch("elliottlib.cli.verify_image_grades_cli.requests")
    @patch("elliottlib.cli.verify_image_grades_cli.GitLabClient")
    def test_reads_merged_mr_from_merge_commit(self, mock_gl_cls, mock_requests):
        shipment_yaml = """
shipment:
  environments:
    stage:
      advisory:
        internal_url: "https://errata.devel.redhat.com/advisory/12345"
"""
        mock_file = MagicMock()
        mock_file.decode.return_value = shipment_yaml.encode("utf-8")
        mock_project = MagicMock()
        mock_project.files.get.return_value = mock_file

        mock_diff = MagicMock()
        mock_diff.diffs = [{"new_path": "shipments/4.18/4.18.51.yaml"}]

        mock_mr = MagicMock()
        mock_mr.state = "merged"
        mock_mr.merge_commit_sha = "merge-sha"
        mock_mr.target_project_id = 456
        mock_mr.source_project_id = 123
        mock_mr.source_branch = "deleted-branch"
        mock_mr.diffs.list.return_value = [MagicMock(id=1)]
        mock_mr.diffs.get.return_value = mock_diff

        mock_gl = MagicMock()
        mock_gl.get_mr_from_url.return_value = mock_mr
        mock_gl.get_project.return_value = mock_project
        mock_gl_cls.from_url.return_value = mock_gl

        mock_resp = MagicMock(status_code=200)
        mock_resp.text = yaml.dump({"spec": {"content": {"images": []}}})
        mock_requests.get.return_value = mock_resp

        fetch_shipment_components("https://gitlab.example.com/mr/1")

        mock_gl.get_project.assert_called_once_with(456)
        mock_project.files.get.assert_called_once_with("shipments/4.18/4.18.51.yaml", "merge-sha")

    @patch("elliottlib.cli.verify_image_grades_cli.requests")
    @patch("elliottlib.cli.verify_image_grades_cli.GitLabClient")
    def test_skips_fbc_files(self, mock_gl_cls, mock_requests):
        mock_diff = MagicMock()
        mock_diff.diffs = [{"new_path": "shipments/4.18/4.18.51.fbc.yaml"}]

        mock_mr = MagicMock()
        mock_mr.source_branch = "shipment-4.18.51"
        mock_mr.source_project_id = 123
        mock_mr.diffs.list.return_value = [MagicMock(id=1)]
        mock_mr.diffs.get.return_value = mock_diff

        mock_gl = MagicMock()
        mock_gl.get_mr_from_url.return_value = mock_mr
        mock_gl.get_project.return_value = MagicMock()
        mock_gl_cls.from_url.return_value = mock_gl

        components = fetch_shipment_components("https://gitlab.example.com/mr/1")

        self.assertEqual(len(components), 0)
        mock_requests.get.assert_not_called()

    @patch("elliottlib.cli.verify_image_grades_cli.requests")
    @patch("elliottlib.cli.verify_image_grades_cli.GitLabClient")
    def test_skips_files_without_advisory_url(self, mock_gl_cls, mock_requests):
        shipment_yaml = """
shipment:
  snapshot:
    spec:
      components:
        - name: something
          containerImage: "quay.io/something@sha256:abc"
"""
        mock_file = MagicMock()
        mock_file.decode.return_value = shipment_yaml.encode("utf-8")

        mock_project = MagicMock()
        mock_project.files.get.return_value = mock_file

        mock_diff = MagicMock()
        mock_diff.diffs = [{"new_path": "shipments/4.18/4.18.51.yaml"}]

        mock_mr = MagicMock()
        mock_mr.source_branch = "shipment-4.18.51"
        mock_mr.source_project_id = 123
        mock_mr.diffs.list.return_value = [MagicMock(id=1)]
        mock_mr.diffs.get.return_value = mock_diff

        mock_gl = MagicMock()
        mock_gl.get_mr_from_url.return_value = mock_mr
        mock_gl.get_project.return_value = mock_project
        mock_gl_cls.from_url.return_value = mock_gl

        components = fetch_shipment_components("https://gitlab.example.com/mr/1")

        self.assertEqual(len(components), 0)
        mock_requests.get.assert_not_called()

    @patch("elliottlib.cli.verify_image_grades_cli.requests")
    @patch("elliottlib.cli.verify_image_grades_cli.GitLabClient")
    def test_raises_when_all_files_fail(self, mock_gl_cls, mock_requests):
        mock_file = MagicMock()
        mock_file.decode.side_effect = RuntimeError("decode error")

        mock_project = MagicMock()
        mock_project.files.get.return_value = mock_file

        mock_diff = MagicMock()
        mock_diff.diffs = [{"new_path": "shipments/4.18/4.18.51.yaml"}]

        mock_mr = MagicMock()
        mock_mr.source_branch = "shipment-4.18.51"
        mock_mr.source_project_id = 123
        mock_mr.diffs.list.return_value = [MagicMock(id=1)]
        mock_mr.diffs.get.return_value = mock_diff

        mock_gl = MagicMock()
        mock_gl.get_mr_from_url.return_value = mock_mr
        mock_gl.get_project.return_value = mock_project
        mock_gl_cls.from_url.return_value = mock_gl

        with self.assertRaises(RuntimeError) as ctx:
            fetch_shipment_components("https://gitlab.example.com/mr/1")
        self.assertIn("Failed to read shipment advisories", str(ctx.exception))

    @patch("elliottlib.cli.verify_image_grades_cli.requests")
    @patch("elliottlib.cli.verify_image_grades_cli.GitLabClient")
    def test_accepts_gitlab_advisory_url(self, mock_gl_cls, mock_requests):
        shipment_yaml = """
shipment:
  environments:
    stage:
      advisory:
        internal_url: "https://gitlab.cee.redhat.com/rhtap-release/advisories/-/raw/main/data/advisories/ocp/2026/12345/advisory.yaml"
"""
        mock_file = MagicMock()
        mock_file.decode.return_value = shipment_yaml.encode("utf-8")

        mock_project = MagicMock()
        mock_project.files.get.return_value = mock_file

        mock_diff = MagicMock()
        mock_diff.diffs = [{"new_path": "shipments/4.18/4.18.51.yaml"}]

        mock_mr = MagicMock()
        mock_mr.source_branch = "shipment-4.18.51"
        mock_mr.source_project_id = 123
        mock_mr.diffs.list.return_value = [MagicMock(id=1)]
        mock_mr.diffs.get.return_value = mock_diff

        mock_gl = MagicMock()
        mock_gl.get_mr_from_url.return_value = mock_mr
        mock_gl.get_project.return_value = mock_project
        mock_gl_cls.from_url.return_value = mock_gl

        advisory_content = {
            "spec": {
                "content": {
                    "images": [
                        {"component": "ose-cli", "containerImage": "registry.redhat.io/openshift4/ose-cli@sha256:abc"},
                    ]
                }
            }
        }
        mock_resp = MagicMock(status_code=200)
        mock_resp.text = yaml.dump(advisory_content)
        mock_resp.raise_for_status = MagicMock()
        mock_requests.get.return_value = mock_resp

        advisory_file = MagicMock()
        advisory_file.decode.return_value = yaml.dump(advisory_content).encode("utf-8")
        mock_project.files.get.side_effect = [mock_file, advisory_file]
        components = fetch_shipment_components("https://gitlab.cee.redhat.com/group/project/-/merge_requests/1")
        self.assertEqual(len(components), 1)
        self.assertEqual(components[0][0], "ose-cli")
        mock_gl.get_project.assert_any_call("rhtap-release/advisories")
        mock_project.files.get.assert_any_call(file_path="data/advisories/ocp/2026/12345/advisory.yaml", ref="main")
        mock_requests.get.assert_not_called()

    @patch("elliottlib.cli.verify_image_grades_cli.requests")
    @patch("elliottlib.cli.verify_image_grades_cli.GitLabClient")
    def test_rejects_disallowed_advisory_host(self, mock_gl_cls, mock_requests):
        shipment_yaml = """
shipment:
  environments:
    stage:
      advisory:
        internal_url: "https://evil.example.com/advisory/12345"
"""
        mock_file = MagicMock()
        mock_file.decode.return_value = shipment_yaml.encode("utf-8")

        mock_project = MagicMock()
        mock_project.files.get.return_value = mock_file

        mock_diff = MagicMock()
        mock_diff.diffs = [{"new_path": "shipments/4.18/4.18.51.yaml"}]

        mock_mr = MagicMock()
        mock_mr.source_branch = "shipment-4.18.51"
        mock_mr.source_project_id = 123
        mock_mr.diffs.list.return_value = [MagicMock(id=1)]
        mock_mr.diffs.get.return_value = mock_diff

        mock_gl = MagicMock()
        mock_gl.get_mr_from_url.return_value = mock_mr
        mock_gl.get_project.return_value = mock_project
        mock_gl_cls.from_url.return_value = mock_gl

        with self.assertRaises(RuntimeError) as ctx:
            fetch_shipment_components("https://gitlab.example.com/mr/1")
        self.assertIn("Failed to read shipment advisories", str(ctx.exception))
        mock_requests.get.assert_not_called()


class TestVerifyImageGradesCLI(unittest.TestCase):
    @patch(
        "elliottlib.cli.verify_image_grades_cli.get_assembly_shipment_url",
        return_value="https://gitlab.example.com/mr/1",
    )
    @patch("elliottlib.cli.verify_image_grades_cli.fetch_shipment_components")
    @patch("elliottlib.cli.verify_image_grades_cli.query_freshness_grades")
    def test_report_uses_assembly_metadata(self, mock_query, mock_fetch, mock_url):
        mock_fetch.return_value = [("ose-cli", "registry.redhat.io/openshift4/ose-cli@sha256:aaa")]
        mock_query.return_value = ([{"start_date": "2020-01-01T00:00:00+00:00", "grade": "A"}], True)
        loop = asyncio.new_event_loop()
        self.addCleanup(loop.close)
        self.enterContext(patch("asyncio.get_event_loop", return_value=loop))

        for assembly_type, assembly, expected in (
            (AssemblyTypes.STANDARD, "5.0.7", "5.0.7"),
            (AssemblyTypes.CANDIDATE, "rc.1", "5.0.0-rc.1"),
            (AssemblyTypes.PREVIEW, "ec.2", "5.0.0-ec.2"),
            (AssemblyTypes.STREAM, "stream", ""),
        ):
            with self.subTest(assembly=assembly):
                runtime = MagicMock(group="openshift-5.0", assembly=assembly, assembly_type=assembly_type)
                result = CliRunner().invoke(verify_image_grades_cli, ["-o", "json"], obj=runtime)
                self.assertEqual(result.exit_code, 0, result.exception)
                report = json.loads(result.stdout)
                self.assertEqual(report["shipment_version"], expected)
                self.assertEqual(report["shipment_mr_url"], mock_url.return_value)
                self.assertTrue(report["passed"])


class TestVerifyImageGrades(unittest.IsolatedAsyncioTestCase):
    @patch("elliottlib.cli.verify_image_grades_cli.fetch_shipment_components")
    @patch("elliottlib.cli.verify_image_grades_cli.query_freshness_grades")
    async def test_all_healthy(self, mock_query, mock_fetch):
        mock_fetch.return_value = [
            ("ose-cli", "registry.redhat.io/openshift4/ose-cli@sha256:aaa"),
            ("ose-installer", "registry.redhat.io/openshift4/ose-installer@sha256:bbb"),
        ]
        past = "2026-01-01T00:00:00+00:00"
        mock_query.return_value = ([{"start_date": past, "grade": "A"}], True)

        result = await verify_image_grades("https://gitlab.example.com/mr/1")

        self.assertTrue(result.passed)
        self.assertEqual(result.total_scanned, 2)
        self.assertEqual(len(result.unhealthy_images), 0)
        self.assertEqual(len(result.unavailable_images), 0)

    @patch("elliottlib.cli.verify_image_grades_cli.fetch_shipment_components")
    @patch("elliottlib.cli.verify_image_grades_cli.query_freshness_grades")
    async def test_unhealthy_detected(self, mock_query, mock_fetch):
        mock_fetch.return_value = [("ose-cli", "registry.redhat.io/openshift4/ose-cli@sha256:aaa")]
        past = "2026-01-01T00:00:00+00:00"
        mock_query.return_value = ([{"start_date": past, "grade": "D"}], True)

        result = await verify_image_grades("https://gitlab.example.com/mr/1")

        self.assertFalse(result.passed)
        self.assertEqual(len(result.unhealthy_images), 1)
        self.assertEqual(result.unhealthy_images[0].grade, "D")
        self.assertTrue(result.unhealthy_images[0].available)

    @patch("elliottlib.cli.verify_image_grades_cli.fetch_shipment_components")
    @patch("elliottlib.cli.verify_image_grades_cli.query_freshness_grades")
    async def test_unavailable_tracked(self, mock_query, mock_fetch):
        mock_fetch.return_value = [("ose-cli", "registry.redhat.io/openshift4/ose-cli@sha256:aaa")]
        mock_query.return_value = ([], False)

        result = await verify_image_grades("https://gitlab.example.com/mr/1")

        self.assertFalse(result.passed)
        self.assertEqual(len(result.unavailable_images), 1)
        self.assertFalse(result.results[0].available)

    @patch("elliottlib.cli.verify_image_grades_cli.fetch_shipment_components")
    @patch("elliottlib.cli.verify_image_grades_cli.query_freshness_grades")
    async def test_no_digest_in_pullspec(self, mock_query, mock_fetch):
        mock_fetch.return_value = [("ose-cli", "registry.redhat.io/openshift4/ose-cli:v4.18")]

        result = await verify_image_grades("https://gitlab.example.com/mr/1")

        self.assertEqual(result.results[0].grade, "Unknown")
        self.assertFalse(result.results[0].healthy)
        self.assertFalse(result.results[0].available)
        mock_query.assert_not_called()


class TestRenderResult(unittest.TestCase):
    def _make_result(self, passed=True):
        grades = ["A", "B"] if passed else ["A", "D", "Unknown"]
        return VerifyImageGradesResult(
            shipment_mr_url="https://gitlab.example.com/mr/1",
            shipment_version="4.18.51",
            results=[
                ImageGradeResult(name=f"img-{i}", pullspec=f"ps-{i}", digest=f"d-{i}", grade=g)
                for i, g in enumerate(grades)
            ],
        )

    def test_text_pass(self):
        text = render_result(self._make_result(passed=True), "text")
        self.assertIn("PASS", text)
        self.assertIn("4.18.51", text)
        self.assertNotIn("UNHEALTHY", text)

    def test_text_fail(self):
        text = render_result(self._make_result(passed=False), "text")
        self.assertIn("FAIL", text)
        self.assertIn("UNHEALTHY IMAGES", text)
        self.assertIn("grade D", text)

    def test_json_output(self):
        out = render_result(self._make_result(passed=True), "json")
        data = json.loads(out)
        self.assertTrue(data["passed"])
        self.assertEqual(data["total_scanned"], 2)
        self.assertEqual(len(data["unhealthy_images"]), 0)
        self.assertEqual(len(data["results"]), 2)

    def test_json_unhealthy(self):
        out = render_result(self._make_result(passed=False), "json")
        data = json.loads(out)
        self.assertFalse(data["passed"])
        self.assertEqual(data["unhealthy_count"], 2)
        self.assertEqual(data["unknown_count"], 1)

    def test_text_unavailable_separate_from_unhealthy(self):
        result = VerifyImageGradesResult(
            shipment_mr_url="https://gitlab.example.com/mr/1",
            shipment_version="4.18.51",
            results=[
                ImageGradeResult(name="ok", pullspec="ps-ok", digest="d-ok", grade="A"),
                ImageGradeResult(name="bad", pullspec="ps-bad", digest="d-bad", grade="D"),
                ImageGradeResult(name="down", pullspec="ps-down", digest="d-down", grade="Unknown", available=False),
            ],
        )
        text = render_result(result, "text")
        self.assertIn("UNAVAILABLE (grade lookup failed):", text)
        self.assertIn("down", text)
        self.assertIn("UNHEALTHY IMAGES:", text)
        self.assertIn("bad", text)

    def test_json_unavailable(self):
        result = VerifyImageGradesResult(
            shipment_mr_url="https://gitlab.example.com/mr/1",
            shipment_version="4.18.51",
            results=[
                ImageGradeResult(name="down", pullspec="ps-down", digest="", grade="Unknown", available=False),
            ],
        )
        out = render_result(result, "json")
        data = json.loads(out)
        self.assertEqual(data["unavailable_count"], 1)
        self.assertEqual(len(data["unavailable_images"]), 1)
        self.assertFalse(data["results"][0]["available"])


if __name__ == "__main__":
    unittest.main()
