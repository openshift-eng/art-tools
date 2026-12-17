import asyncio
import base64
import json
import re
import unittest
from unittest.mock import MagicMock

from pipeline_ui.cluster import UpstreamError
from pipeline_ui.health import PIPELINES, build_health
from pipeline_ui.health_history import HEALTH_FIELDS, load_group_health, load_namespace_health
from tests import test_health
from tests.test_health import complete_chain, items, run


class HealthHistoryTests(unittest.IsolatedAsyncioTestCase):
    def chains(self, count):
        return [complete_chain(f"{index}-", created=f"2026-10-{index + 1:02d}T10:00:00Z") for index in range(count)]

    async def load(self, chains, pages, *, before=None, live=None, named_records=(), late_completions=()):
        gateway = MagicMock()
        queued = iter(pages)

        def records(_namespace, *, filter_text, fields):
            if 'data.metadata.name in ' in filter_text and 'data.metadata.uid in ' not in filter_text:
                return items((None, value) for value in named_records)
            if "has(data.status.completionTime)" in filter_text:
                raise UpstreamError(500, "argument of AND must be type boolean, not type text")
            if "data.status.completionTime >= timestamp(" in filter_text:
                return items((None, value) for value in late_completions)
            return items((None, value) for value in next(queued))

        gateway.list_records.side_effect = records
        scans = {chain[0]["uid"]: chain[0] for chain in chains}
        errors = []
        result = await load_group_health(
            gateway,
            "art-acm-tenant",
            "acm-2.15",
            scans,
            live or {},
            errors,
            lambda raw, _source: raw,
            before=before,
        )
        self.assertEqual(errors, [])
        for call in gateway.list_records.call_args_list:
            self.assertEqual(call.kwargs["fields"], HEALTH_FIELDS)
            self.assertNotIn("in []", call.kwargs["filter_text"])
        return result, gateway

    async def test_only_recent_window_is_fetched_and_history_has_two_chains(self):
        chains = self.chains(10)
        result, gateway = await self.load(chains, [sum(chains[-2:], []), sum(chains[-4:-2], [])])
        self.assertEqual([entry["root"]["name"] for entry in result["history"]], ["9-scan", "8-scan"])
        self.assertTrue(result["hasMore"])
        windows = [
            call
            for call in gateway.list_records.call_args_list
            if 'timestamp(' in call.kwargs['filter_text']
            and "data.status.completionTime >= timestamp(" not in call.kwargs['filter_text']
        ]
        self.assertEqual(len(windows), 2)
        self.assertIn('timestamp("2026-10-09T10:00:00Z")', gateway.list_records.call_args_list[0].kwargs["filter_text"])
        cursor = tuple(json.loads(base64.urlsafe_b64decode(result["nextCursor"])))
        page, _ = await self.load(chains, [sum(chains[6:], []), sum(chains[2:6], [])], before=cursor)
        self.assertEqual([entry["root"]["name"] for entry in page["history"]], ["7-scan", "6-scan"])
        self.assertEqual(page["health"], result["health"])

    async def test_automated_stage_release_recovery_loads_recorded_fbc_runs(self):
        runs = test_health.HealthTests().automated_stage_release_recovery()
        missing = runs[-1]
        gateway = MagicMock()

        def records(_namespace, *, filter_text, fields):
            match = re.search(r"data.metadata.name in (\[[^]]*\])", filter_text)
            if match:
                names = json.loads(match[1])
                return items((None, value) for value in runs if value["name"] in names)
            return items((None, value) for value in runs if value["uid"] != missing["uid"])

        gateway.list_records.side_effect = records
        errors = []
        result = await load_group_health(
            gateway,
            "art-acm-tenant",
            "acm-2.15",
            {value["uid"]: value for value in runs if value["pipeline"] == PIPELINES[0]},
            {},
            errors,
            lambda raw, _source: raw,
        )
        self.assertEqual(errors, [])
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result, build_health(runs, history_limit=2)[0])
        self.assertTrue(
            any(
                missing["name"] in call.kwargs["filter_text"] and "data.metadata.name in" in call.kwargs["filter_text"]
                for call in gateway.list_records.call_args_list
            )
        )

    async def test_scan_and_live_reads_overlap_and_live_wins_when_archive_finishes_last(self):
        live_started = asyncio.Event()
        archived = run("scan", PIPELINES[0], status="Running", completed=None)
        current = {**archived, "status": "Succeeded", "source": "live"}
        gateway = MagicMock()

        async def records(_namespace, **kwargs):
            if kwargs.get("page_size") == 5000:
                await live_started.wait()
                yield None, archived

        async def live_runs(*_args):
            live_started.set()
            yield current

        gateway.list_records.side_effect = records
        gateway.list_kube.side_effect = live_runs
        result = await asyncio.wait_for(
            load_namespace_health(
                gateway,
                "art-acm-tenant",
                [],
                lambda raw, _source: raw,
            ),
            timeout=1,
        )
        self.assertEqual(result[0]["latestScan"], current)

    async def test_independent_dependency_batches_are_requested_concurrently(self):
        chain = self.chains(1)[0]
        chain[0]["triggered"] = [f"missing-target-{index}" for index in range(110)]
        both_started = asyncio.Event()
        started = 0
        gateway = MagicMock()

        async def records(_namespace, *, filter_text, fields):
            nonlocal started
            if 'timestamp(' in filter_text:
                for value in chain:
                    yield None, value
            else:
                started += 1
                if started == 2:
                    both_started.set()
                await both_started.wait()

        gateway.list_records.side_effect = records
        result = await asyncio.wait_for(
            load_group_health(
                gateway,
                "art-acm-tenant",
                "acm-2.15",
                {chain[0]["uid"]: chain[0]},
                {},
                [],
                lambda raw, _source: raw,
            ),
            timeout=1,
        )
        self.assertEqual(started, 2)
        self.assertNotEqual(result["health"], "Succeeded")

    async def test_completed_health_older_than_two_active_chains_is_retained(self):
        chains = self.chains(6)
        for chain in chains[1:]:
            chain[-1].update(status="Running", completed=None)
        result, _ = await self.load(chains, [sum(chains[4:], []), sum(chains[2:4], []), sum(chains[:2], [])])
        self.assertEqual(len(result["history"]), 2)
        self.assertEqual(result["currentChain"]["status"], "Running")
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["lastCompletedChain"]["root"]["name"], "0-scan")

    async def test_scan_only_runs_do_not_replace_completed_health(self):
        chains = self.chains(5)
        chains[1:] = [[chain[0]] for chain in chains[1:]]
        result, _ = await self.load(chains, [sum(chains[3:], []), sum(chains[1:3], []), chains[0]])
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["latestScan"]["name"], "4-scan")
        self.assertEqual(result["lastCompletedChain"]["root"]["name"], "0-scan")
        self.assertFalse(result["hasMore"])

    async def test_retry_outside_window_pulls_its_old_chain_and_preserves_failure(self):
        chains = self.chains(5)
        chains[0][-1]["status"] = "Failed"
        retry = run(
            "retry",
            PIPELINES[-1],
            status="Running",
            completed=None,
            created="2026-10-06T10:00:00Z",
            rebuiltFrom=chains[0][-1]["uid"],
            target="4.20",
        )
        result, _ = await self.load(chains, [sum(chains[3:], []) + [retry], [chains[0][-1]], sum(chains[:3], [])])
        expected = build_health(sum(chains, []) + [retry], history_limit=2)[0]
        self.assertEqual(result, expected)

    async def test_late_completion_outside_creation_window_wins_summary_from_either_source(self):
        for source in ("archive", "live"):
            with self.subTest(source=source):
                chains = self.chains(6)
                late = chains[0][-1]
                late.update(source=source, status="Failed", completed="2026-10-07T10:00:00Z")
                result, gateway = await self.load(
                    chains,
                    [sum(chains[4:], []), sum(chains[2:4], []), sum(chains[:2], [])],
                    live={late["uid"]: late} if source == "live" else {},
                    late_completions=[late] if source == "archive" else [],
                )
                self.assertEqual(result, build_health(sum(chains, []), history_limit=2)[0])
                self.assertEqual(result["health"], "Failed")
                self.assertEqual(result["currentChain"]["root"]["name"], "0-scan")
                self.assertEqual([chain["root"]["name"] for chain in result["history"]], ["5-scan", "4-scan"])
                self.assertTrue(
                    any(
                        "data.status.completionTime >= timestamp(" in call.kwargs["filter_text"]
                        for call in gateway.list_records.call_args_list
                    )
                )

    async def test_live_state_overrides_archive_snapshot(self):
        chains = self.chains(1)
        updated = {**chains[0][-1], "status": "Failed", "source": "live"}
        result, _ = await self.load(chains, [chains[0]], live={updated["uid"]: updated})
        self.assertEqual(result["health"], "Failed")
        self.assertFalse(result["hasMore"])

    async def test_reused_name_outside_recent_window_prevents_false_green(self):
        chains = self.chains(6)
        duplicate = {**chains[0][1], "name": "5-images", "uid": "older-reused-image"}
        result, _ = await self.load(
            chains,
            [sum(chains[4:], []), sum(chains[:4], [])],
            named_records=[duplicate],
        )
        expected = build_health(sum(chains, []) + [duplicate], history_limit=2)[0]
        self.assertEqual(result, expected)
        self.assertEqual(result["currentChain"]["status"], "Incomplete")

    def test_cursor_tie_breaks_identical_timestamps_without_duplicates(self):
        chains = [complete_chain(f"{index}-") for index in range(5)]
        runs = sum(chains, [])
        first = build_health(runs, history_limit=2)[0]
        cursor = tuple(json.loads(base64.urlsafe_b64decode(first["nextCursor"])))
        second = build_health(runs, history_limit=2, before=cursor)[0]
        self.assertEqual([entry["root"]["name"] for entry in first["history"]], ["4-scan", "3-scan"])
        self.assertEqual([entry["root"]["name"] for entry in second["history"]], ["2-scan", "1-scan"])
        self.assertEqual(first["lastCompletedChain"], second["lastCompletedChain"])

    def test_historical_snapshot_skips_children_created_after_the_retry(self):
        runs = complete_chain()
        retry = run(
            "retry",
            PIPELINES[1],
            status="Running",
            completed=None,
            created="2026-10-09T10:00:00Z",
            rebuiltFrom=runs[1]["uid"],
        )
        runs[1]["status"] = "Failed"
        runs[2]["parent"] = retry["name"]
        runs[2]["created"] = "2026-10-10T10:00:00Z"
        result = build_health(runs + [retry], history_limit=2)[0]
        self.assertEqual(result["health"], "Failed")
