import asyncio
import unittest
from unittest.mock import patch

import httpx
import yaml
from pipeline_ui import konflux_capacity as capacity

TEMPLATE = '''
  dynamic.linux-amd64.max-instances: {{ (index $config "max-instances") | default "250" | quote }}
  dynamic.linux-arm64.max-instances: {{ (index $config "max-instances") | default "250" | quote }}
  dynamic.linux-m2xlarge-arm64.max-instances: {{ (index $config "max-instances") | default "250" | quote }}
'''


def values():
    return {
        "dynamicConfigs": {"linux-amd64": {}, "linux-arm64": {}, "linux-m2xlarge-arm64": {}},
        "staticHosts": {
            **{f"ppc-{i}": {"platform": "linux/ppc64le", "concurrency": "8"} for i in range(13)},
            **{f"s390-{i}": {"platform": "linux/s390x", "concurrency": "4"} for i in range(26)},
        },
    }


class CapacityTests(unittest.TestCase):
    def test_architecture_limits_sum_static_concurrency_but_do_not_add_cloud_pool_limits(self):
        result = capacity.parse_capacity(values(), TEMPLATE)
        self.assertEqual(result["minimum"], 104)
        self.assertEqual(result["bottlenecks"], ["ppc64le", "s390x"])
        rows = {row["architecture"]: row for row in result["byArchitecture"]}
        self.assertEqual(
            rows["ppc64le"],
            {"architecture": "ppc64le", "slots": 104, "staticHosts": 13, "dynamicPools": 0, "scope": "static-slots"},
        )
        self.assertEqual(rows["arm64"]["slots"], 250)
        self.assertEqual(rows["arm64"]["dynamicPools"], 2)
        self.assertEqual(rows["arm64"]["scope"], "per-pool")
        self.assertEqual(rows["x86_64"]["slots"], 250)
        platforms = {row["platform"]: row for row in result["byPlatform"]}
        self.assertEqual(platforms["linux/ppc64le"]["limit"], 104)
        self.assertEqual(platforms["linux-m2xlarge/arm64"]["limit"], 250)
        self.assertEqual(platforms["linux/arm64"]["limit"], 250)

    def test_lowest_platform_limit_is_used_when_an_architecture_has_different_pool_sizes(self):
        config = values()
        config["dynamicConfigs"]["linux-m2xlarge-arm64"]["max-instances"] = "40"
        result = capacity.parse_capacity(config, TEMPLATE)
        self.assertEqual(result["byArchitecture"][1]["slots"], 40)
        self.assertEqual((result["minimum"], result["bottlenecks"]), (40, ["arm64"]))

    def test_minimum_moves_when_a_cloud_architecture_becomes_the_bottleneck(self):
        config = values()
        config["dynamicConfigs"]["linux-amd64"]["max-instances"] = "20"
        result = capacity.parse_capacity(config, TEMPLATE)
        self.assertEqual((result["minimum"], result["bottlenecks"]), (20, ["x86_64"]))

    def test_unrendered_and_non_linux_pools_do_not_inflate_architecture_capacity(self):
        config = values()
        config["dynamicConfigs"].update({"linux-missing-amd64": {"max-instances": "1000"}, "windows-amd64": {}})
        result = capacity.parse_capacity(config, TEMPLATE)
        self.assertEqual(result["byArchitecture"][0]["slots"], 250)

    def test_incomplete_or_invalid_values_never_produce_a_guessed_minimum(self):
        for invalid in (None, "bad", "-1", True):
            config = values()
            config["staticHosts"]["ppc-0"]["concurrency"] = invalid
            with self.assertRaises(ValueError):
                capacity.parse_capacity(config, TEMPLATE)
        config = values()
        config["dynamicConfigs"] = {}
        with self.assertRaises(ValueError):
            capacity.parse_capacity(config, TEMPLATE)


class CapacityReadTests(unittest.IsolatedAsyncioTestCase):
    async def read(self, handler):
        client_type = httpx.AsyncClient
        with patch.object(
            capacity.httpx,
            "AsyncClient",
            side_effect=lambda **kwargs: client_type(transport=httpx.MockTransport(handler), **kwargs),
        ):
            return await capacity.read_capacity()

    async def test_fresh_reads_publish_both_sources_and_the_calculated_minimum(self):
        requests = []

        def handler(request):
            requests.append(request)
            body = yaml.safe_dump(values()) if request.url.path.endswith("host-values.yaml") else TEMPLATE
            return httpx.Response(200, text=body)

        result = await self.read(handler)
        self.assertTrue(result["available"])
        self.assertEqual(result["minimum"], 104)
        self.assertEqual(len(requests), 2)
        self.assertTrue(all(request.headers["cache-control"] == "no-cache" for request in requests))
        self.assertEqual(result["sourceUrl"], capacity.SOURCE_URL)
        self.assertEqual(result["templateUrl"], capacity.TEMPLATE_URL)

    async def test_source_failure_keeps_capacity_unknown_without_a_hardcoded_fallback(self):
        result = await self.read(lambda request: httpx.Response(503))
        self.assertFalse(result["available"])
        self.assertNotIn("minimum", result)

    async def test_changed_or_malformed_source_formats_do_not_publish_a_partial_total(self):
        result = await self.read(lambda request: httpx.Response(200, text="not: [valid yaml"))
        self.assertFalse(result["available"])

    async def test_failed_get_cancels_and_joins_sibling_before_client_closes(self):
        for failed_path in (capacity.VALUES_PATH, capacity.TEMPLATE_PATH):
            started, cleaned = asyncio.Event(), asyncio.Event()

            async def handler(request):
                if request.url.path.endswith(failed_path):
                    await started.wait()
                    raise httpx.ConnectError("Unavailable", request=request)
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cleaned.set()

            with self.subTest(failed=failed_path):
                async with asyncio.timeout(5):
                    result = await self.read(handler)
                self.assertFalse(result["available"])
                self.assertTrue(cleaned.is_set())
