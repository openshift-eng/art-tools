"""Check optional pipeline guidance and its detail/form API boundary."""

import json
import unittest
from copy import deepcopy
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
from pipeline_ui import app as api
from pipeline_ui.documentation import DOCUMENTATION_ANNOTATION, pipeline_documentation
from pipeline_ui.rebuild import parameter_form

DOC = {
    "version": 1,
    "beforeStart": "This can launch downstream work.",
    "sections": [{"title": "When to use", "body": "Check a stream."}],
    "parameterGroups": [{"title": "Advanced options", "collapsed": True, "parameters": ["override"]}],
}
PIPELINE = {
    "metadata": {
        "name": "scan",
        "namespace": "art-test-tenant",
        "resourceVersion": "42",
        "annotations": {DOCUMENTATION_ANNOTATION: json.dumps(DOC)},
    },
    "spec": {
        "description": "Scan a stream",
        "params": [
            {"name": "override", "type": "string", "default": "", "description": "Normally leave empty."},
        ],
    },
}


class DocumentationTests(unittest.TestCase):
    def test_form_preserves_guidance_and_rebuild_values(self):
        pipeline = deepcopy(PIPELINE)
        source = {
            "metadata": {"name": "old", "uid": "123"},
            "spec": {
                "params": [
                    {"name": "override", "value": "owner@branch"},
                ]
            },
        }
        form = parameter_form(pipeline, source)
        self.assertEqual(form["documentation"], DOC)
        self.assertEqual(form["parameters"][0]["value"], "owner@branch")
        self.assertEqual(form["parameters"][0]["source"], "run")
        self.assertEqual(pipeline, PIPELINE)

    def test_structured_body_validates_shape_without_interpreting_links(self):
        body = ["Read ", {"label": "repository", "url": "https://example.com/repo"}, " first."]
        pipeline = deepcopy(PIPELINE)
        doc = {**DOC, "sections": [{"title": "When to use", "body": body}]}
        pipeline["metadata"]["annotations"][DOCUMENTATION_ANNOTATION] = json.dumps(doc)
        self.assertEqual(parameter_form(pipeline)["documentation"], doc)
        for body in ([42], [{"label": "missing URL"}], [{"label": [], "url": "https://example.com"}], [["nested"]]):
            doc["sections"][0]["body"] = body
            pipeline["metadata"]["annotations"][DOCUMENTATION_ANNOTATION] = json.dumps(doc)
            self.assertIsNone(pipeline_documentation(pipeline))

    def test_structured_emphasis_is_validated_in_form_guidance(self):
        pipeline = deepcopy(PIPELINE)
        doc = {
            **DOC,
            "beforeStart": ["Confirm ", {"strong": "stage-release-success"}],
            "afterStart": [{"strong": "prod-release-success"}],
        }
        pipeline["metadata"]["annotations"][DOCUMENTATION_ANNOTATION] = json.dumps(doc)
        self.assertEqual(parameter_form(pipeline)["documentation"], doc)
        doc["beforeStart"] = [{"strong": 42}]
        pipeline["metadata"]["annotations"][DOCUMENTATION_ANNOTATION] = json.dumps(doc)
        self.assertIsNone(pipeline_documentation(pipeline))

    def test_list_items_accept_structured_emphasis_but_reject_invalid_segments(self):
        pipeline = deepcopy(PIPELINE)
        doc = {
            **DOC,
            "sections": [
                {
                    "title": "Preview or test?",
                    "items": [[{"strong": "dry-run=true", "label": "dry-run=true"}, ": Preview without publishing."]],
                }
            ],
        }
        pipeline["metadata"]["annotations"][DOCUMENTATION_ANNOTATION] = json.dumps(doc)
        self.assertEqual(pipeline_documentation(pipeline), doc)
        doc["sections"][0]["items"] = [[{"strong": 42}]]
        pipeline["metadata"]["annotations"][DOCUMENTATION_ANNOTATION] = json.dumps(doc)
        self.assertIsNone(pipeline_documentation(pipeline))

    def test_missing_malformed_and_future_guidance_falls_back(self):
        for raw in (
            None,
            "invalid",
            "[" * 100_000 + "0" + "]" * 100_000,
            "[]",
            "null",
            '{"version":2}',
            json.dumps({**DOC, "sections": ["bad"]}),
            json.dumps({**DOC, "scope": [{"label": "Groups", "value": []}]}),
            json.dumps({**DOC, "parameterGroups": [{"title": "Bad", "parameters": "override"}]}),
        ):
            with self.subTest(raw=raw):
                pipeline = deepcopy(PIPELINE)
                pipeline["metadata"]["annotations"][DOCUMENTATION_ANNOTATION] = raw
                self.assertIsNone(pipeline_documentation(pipeline))
                self.assertIsNone(parameter_form(pipeline)["documentation"])
                self.assertEqual(parameter_form(pipeline)["parameters"][0]["value"], "")
        self.assertIsNone(pipeline_documentation({"metadata": {}, "spec": {}}))
        self.assertIsNone(pipeline_documentation({"metadata": {"annotations": None}}))


class DocumentationApiTests(unittest.IsolatedAsyncioTestCase):
    async def test_details_and_start_form_receive_same_current_documentation(self):
        gateway = MagicMock()
        gateway.__aenter__.return_value = gateway
        gateway.pipeline = AsyncMock(return_value=deepcopy(PIPELINE))
        with patch.object(api, "Gateway", return_value=gateway), patch.object(api, "NAMESPACES", ("art-test-tenant",)):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=api.app),
                base_url="https://ui.example",
                headers={"x-forwarded-access-token": "token"},
            ) as client:
                for suffix in ("", "/form"):
                    response = await client.get("/api/pipelines/art-test-tenant/scan" + suffix)
                    self.assertEqual(response.status_code, 200)
                    self.assertEqual(response.json()["documentation"], DOC)
        self.assertEqual(gateway.pipeline.await_count, 2)
