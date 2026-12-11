import json
import unittest
from copy import deepcopy
from unittest.mock import MagicMock, patch

import httpx
from pipeline_ui import app as api
from pipeline_ui.cluster import UpstreamError
from pipeline_ui.health import PIPELINES, build_health, health_run


def run(name, pipeline, *, parent=None, status="Succeeded", created="2026-10-08T10:00:00Z", **values):
    return {
        "namespace": "art-acm-tenant",
        "name": name,
        "uid": f"uid-{name}",
        "pipeline": pipeline,
        "status": status,
        "message": "",
        "created": created,
        "started": created,
        "completed": None if status == "Running" else created,
        "source": "live",
        "group": "acm-2.15",
        "assembly": "stream",
        "target": "",
        "parent": parent,
        "rebuiltFrom": None,
        "triggered": [],
        "dryRun": False,
        **values,
    }


def complete_chain(prefix="", **values):
    names = [f"{prefix}{name}" for name in ("scan", "images", "bundle", "fbc-419", "fbc-420")]
    return [
        run(names[0], PIPELINES[0], **values),
        run(names[1], PIPELINES[1], parent=names[0], **values),
        run(names[2], PIPELINES[2], parent=names[1], **values),
        run(names[3], PIPELINES[3], parent=names[2], target="4.19", **values),
        run(names[4], PIPELINES[3], parent=names[2], target="4.20", **values),
    ]


class HealthTests(unittest.TestCase):
    def test_scan_operator_applicability_survives_live_and_archive_normalization(self):
        raw = {
            "metadata": {
                "annotations": {"art.openshift.io/has-olm-operators": "false"},
                "labels": {"art.openshift.io/group": "installer-ove-ui-4.22"},
            },
            "status": {"conditions": [{"type": "Succeeded", "status": "True"}]},
        }
        values = {"group": "installer-ove-ui-4.22"}
        for source in ("live", "archive"):
            with self.subTest(source=source):
                scan = health_run(raw, run("scan", PIPELINES[0], source=source, **values))
                images = run("images", PIPELINES[1], parent="scan", source=source, **values)
                result = build_health([scan, images])[0]
                self.assertEqual(result["health"], "Succeeded")
                self.assertEqual(result["lastCompletedChain"]["operatorStages"], "not-applicable")
                self.assertEqual(build_health([scan])[0]["health"], "Unknown")

    def test_confirmed_operand_only_chain_keeps_last_full_e2e_result(self):
        previous = complete_chain("prior-")
        recent = [
            run("scan", PIPELINES[0], created="2026-10-09T10:00:00Z", hasOlmOperators=True),
            run("images", PIPELINES[1], parent="scan", created="2026-10-09T10:01:00Z", hasOlmOperators=False),
        ]
        result = build_health(previous + recent)[0]
        self.assertEqual(result["currentChain"]["status"], "Succeeded")
        self.assertEqual(result["currentChain"]["operatorStages"], "not-required")
        self.assertEqual(result["lastCompletedChain"]["root"]["name"], "prior-scan")
        self.assertEqual(build_health(recent)[0]["health"], "Unknown")

    def test_health_run_normalizes_only_explicit_image_selections(self):
        params = [{"name": "image-list", "value": "operand-b, operand-a,operand-b"}]
        raw = {"spec": {"params": params}}
        self.assertEqual(health_run(raw, {})["imageList"], ["operand-a", "operand-b"])
        params.append({"name": "image-build-strategy", "value": "all"})
        self.assertEqual(health_run(raw, {})["imageList"], [])

    def test_operand_only_image_retry_retires_failure_after_it_succeeds(self):
        previous = complete_chain("prior-")
        scan = run("scan", PIPELINES[0], created="2026-10-09T10:00:00Z", hasOlmOperators=True)
        failed = run(
            "images",
            PIPELINES[1],
            parent=scan["name"],
            created="2026-10-09T10:01:00Z",
            status="Failed",
            imageList=["operand"],
        )
        retry = run(
            "retry-images",
            PIPELINES[1],
            status="Running",
            created="2026-10-09T11:00:00Z",
            rebuiltFrom=failed["uid"],
            imageList=["operand"],
        )
        runs = previous + [scan, failed, retry]

        running = build_health(runs)[0]
        self.assertEqual(running["health"], "Failed")
        self.assertEqual(running["lastCompletedChain"]["failures"], [failed])
        self.assertEqual(running["currentChain"]["active"], [retry])

        retry.update(status="Succeeded", completed="2026-10-09T11:01:00Z", hasOlmOperators=False)
        recovered = build_health(runs)[0]
        self.assertEqual(recovered["health"], "Succeeded")
        self.assertEqual(recovered["lastCompletedChain"]["root"], previous[0])
        self.assertEqual(recovered["currentChain"]["status"], "Succeeded")
        self.assertEqual(recovered["currentChain"]["operatorStages"], "not-required")
        self.assertIn(failed, recovered["currentChain"]["attempts"])

        unrelated = complete_chain("unrelated-", created="2026-10-08T11:00:00Z")
        unrelated[-1]["status"] = "Failed"
        self.assertEqual(build_health(runs + unrelated)[0]["lastCompletedChain"]["failures"], [unrelated[-1]])

        retry["imageList"] = ["different-operand"]
        self.assertEqual(build_health(runs)[0]["lastCompletedChain"]["failures"], [failed])

    def test_required_or_unknown_operator_stages_cannot_be_waived_without_evidence(self):
        for scan_flag, image_flag, expected in (
            (None, None, "unknown"),
            (True, None, "required"),
            (False, True, "required"),
        ):
            with self.subTest(scan_flag=scan_flag, image_flag=image_flag):
                runs = [
                    run("scan", PIPELINES[0], hasOlmOperators=scan_flag),
                    run("images", PIPELINES[1], parent="scan", hasOlmOperators=image_flag),
                ]
                result = build_health(runs)[0]
                self.assertEqual(result["currentChain"]["operatorStages"], expected)
                self.assertEqual(result["currentChain"]["status"], "Incomplete")
                self.assertEqual(result["health"], "Unknown")

    def test_operator_stage_evidence_preserves_missing_and_failed_downstream_runs(self):
        runs = [
            run("scan", PIPELINES[0], hasOlmOperators=True),
            run("images", PIPELINES[1], parent="scan", hasOlmOperators=False, triggered=["bundle"]),
        ]
        self.assertEqual(build_health(runs)[0]["currentChain"]["status"], "Incomplete")
        runs.append(run("bundle", PIPELINES[2], parent="images", status="Failed"))
        result = build_health(runs)[0]
        self.assertEqual(result["currentChain"]["operatorStages"], "required")
        self.assertEqual(result["health"], "Failed")

    def test_partial_lp_failure_makes_completed_chain_warning(self):
        runs = complete_chain()
        runs[1]['status'] = 'Warning'
        result = build_health(runs)[0]
        self.assertEqual(result['health'], 'Warning')
        self.assertEqual(result['lastCompletedChain']['status'], 'Warning')
        self.assertIsNone(result['lastSuccessfulChain'])
        runs[-1]['status'] = 'Failed'
        self.assertEqual(build_health(runs)[0]['health'], 'Failed')

    def test_successful_retry_recovers_warning_and_running_retry_preserves_it(self):
        runs = complete_chain()
        runs[1]['status'] = 'Warning'
        retry = run(
            'retry-images', PIPELINES[1], status='Running', rebuiltFrom=runs[1]['uid'], created='2026-10-08T12:00:00Z'
        )
        runs[2]['parent'] = retry['name']
        result = build_health(runs + [retry])[0]
        self.assertEqual(result['health'], 'Warning')
        self.assertEqual(result['currentChain']['status'], 'Running')
        retry.update(status='Succeeded', completed=retry['created'])
        self.assertEqual(build_health(runs + [retry])[0]['health'], 'Succeeded')

    def test_lp_warning_survives_native_health_normalization(self):
        raw = {
            'metadata': {'annotations': {'art.openshift.io/rebase-warning': 'Partial LP build failure'}},
            'spec': {'pipelineRef': {'name': 'build-layered-products'}},
            'status': {'conditions': [{'type': 'Succeeded', 'status': 'True', 'reason': 'Succeeded'}]},
        }
        self.assertEqual(health_run(raw, {'status': 'Warning'})['status'], 'Warning')
        raw['status']['conditions'][0].update(status='False', reason='Failed')
        self.assertEqual(health_run(raw, {'status': 'Failed'})['status'], 'Failed')

    def test_okd_warning_survives_health_normalization(self):
        for pipeline in ('okd', 'okd-scan'):
            raw = {
                'metadata': {'annotations': {'art.openshift.io/okd-warning': 'Build failures: cli'}},
                'spec': {'pipelineRef': {'name': pipeline}},
                'status': {'conditions': [{'type': 'Succeeded', 'status': 'True', 'reason': 'Succeeded'}]},
            }
            self.assertEqual(health_run(raw, {'status': 'Warning'})['status'], 'Warning')
            raw['status']['conditions'][0].update(status='False', reason='Failed')
            self.assertEqual(health_run(raw, {'status': 'Failed'})['status'], 'Failed')

    def test_every_stage_and_fbc_target_must_succeed(self):
        runs = complete_chain()
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(len(result["currentChain"]["stages"][3]["runs"]), 2)
        self.assertEqual(result["lastSuccessfulChain"]["root"]["uid"], "uid-scan")
        for status, health in (("Running", "Unknown"), ("Failed", "Failed"), ("Cancelled", "Cancelled")):
            with self.subTest(status=status):
                runs[-1]["status"] = status
                self.assertEqual(build_health(runs)[0]["health"], health)

    def test_scan_without_builds_never_establishes_green(self):
        for status in ("Succeeded", "Running"):
            result = build_health([run("scan", PIPELINES[0], status=status)])[0]
            self.assertEqual(result["health"], "Unknown")
            self.assertIsNone(result["currentChain"])

    def test_direct_scan_branches_contribute_to_health(self):
        for pipeline in PIPELINES[2:]:
            for status in ("Failed", "Cancelled", "Running", "Succeeded"):
                with self.subTest(pipeline=pipeline, status=status):
                    runs = complete_chain()
                    runs.append(run("direct", pipeline, parent="scan", status=status, target="4.20"))
                    result = build_health(runs)[0]
                    chain = result["currentChain"]
                    self.assertEqual(chain["issues"], [])
                    self.assertIn(
                        "uid-direct", [item["uid"] for item in chain["stages"][PIPELINES.index(pipeline)]["runs"]]
                    )
                    self.assertEqual(chain["status"], status)
                    self.assertEqual(result["health"], "Unknown" if status == "Running" else status)

    def test_direct_scan_only_work_is_visible_without_establishing_e2e_green(self):
        for pipeline in PIPELINES[2:]:
            with self.subTest(pipeline=pipeline):
                runs = [run("scan", PIPELINES[0], triggered=["direct"]), run("direct", pipeline)]
                result = build_health(runs)[0]
                self.assertEqual(result["health"], "Unknown")
                self.assertEqual(result["currentChain"]["status"], "Incomplete")
                self.assertEqual(result["currentChain"]["issues"], [])

    def test_scan_retry_recovers_direct_bundle_or_fbc_and_keeps_failure_history(self):
        for pipeline in PIPELINES[2:]:
            with self.subTest(pipeline=pipeline):
                runs = complete_chain()
                original = run("direct", pipeline, parent="scan", status="Failed", target="4.20", source="archive")
                runs.append(original)
                runs.append(run("later-scan", PIPELINES[0], created="2026-10-08T12:00:00Z"))
                retry = run(
                    "scan-retry",
                    pipeline,
                    parent="scan",
                    status="Running",
                    rebuiltFrom=original["uid"],
                    target="4.20",
                    created="2026-10-08T12:01:00Z",
                )
                runs.append(retry)
                result = build_health(runs)[0]
                self.assertEqual(result["health"], "Failed")
                self.assertEqual(result["currentChain"]["status"], "Running")
                self.assertEqual(result["currentChain"]["active"][0]["uid"], retry["uid"])
                retry.update(status="Succeeded", completed="2026-10-08T12:05:00Z")
                result = build_health(runs)[0]
                chain = result["currentChain"]
                self.assertEqual(result["health"], "Succeeded")
                self.assertEqual(chain["issues"], [])
                self.assertTrue(chain["recovered"])
                self.assertIn(
                    original["uid"], [item["uid"] for item in chain["attempts"] if item["status"] == "Failed"]
                )
                self.assertNotIn(original["uid"], [item["uid"] for stage in chain["stages"] for item in stage["runs"]])
                self.assertEqual(result["latestScan"]["name"], "later-scan")

    def test_invalid_pipeline_order_still_reports_an_issue(self):
        for parent in ("images", "bundle"):
            with self.subTest(parent=parent):
                runs = complete_chain()
                pipeline = PIPELINES[3] if parent == "images" else PIPELINES[1]
                runs.append(run("invalid", pipeline, parent=parent))
                chain = build_health(runs)[0]["currentChain"]
                self.assertEqual(chain["issues"], ["Unexpected pipeline order in the build chain"])
                self.assertEqual(chain["status"], "Incomplete")

    def test_later_scan_only_does_not_hide_a_failed_build(self):
        runs = complete_chain()[:2]
        runs[1]["status"] = "Failed"
        runs.append(run("later-scan", PIPELINES[0], created="2026-10-08T12:00:00Z"))
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Failed")
        self.assertEqual(result["latestScan"]["name"], "later-scan")
        self.assertEqual(result["currentChain"]["failures"][0]["uid"], "uid-images")

    def test_new_active_build_preserves_previous_green(self):
        runs = complete_chain() + complete_chain("new-", created="2026-10-08T12:00:00Z")[:2]
        runs[-1]["status"] = "Running"
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["currentChain"]["status"], "Running")
        self.assertEqual(result["lastCompletedChain"]["root"]["name"], "scan")

    def test_new_early_failure_replaces_previous_green(self):
        runs = complete_chain() + [run("new-scan", PIPELINES[0], status="Failed", created="2026-10-08T12:00:00Z")]
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Failed")
        self.assertEqual(result["lastSuccessfulChain"]["root"]["name"], "scan")

    def test_normal_chains_are_ranked_by_outcome_time_not_scan_start(self):
        old = complete_chain()
        newer = complete_chain("new-", created="2026-10-08T11:00:00Z")
        old[-1].update(status="Failed", completed="2026-10-08T13:00:00Z")
        result = build_health(old + newer)[0]
        self.assertEqual(result["health"], "Failed")
        self.assertEqual(result["currentChain"]["root"]["name"], "scan")
        self.assertEqual(result["lastCompletedChain"]["failures"], [old[-1]])
        self.assertEqual(result["lastSuccessfulChain"]["root"]["name"], "new-scan")
        self.assertEqual([chain["root"]["name"] for chain in result["history"]], ["new-scan", "scan"])

    def test_running_fbc_retry_preserves_failure_until_cancellation_is_the_remaining_outcome(self):
        runs = complete_chain()
        cancelled, failed = runs[-2:]
        cancelled.update(status="Cancelled", completed="2026-10-08T10:15:00Z")
        failed.update(status="Failed", completed="2026-10-08T10:20:00Z")
        retry = run(
            "retry-fbc",
            PIPELINES[3],
            status="Running",
            target=failed["target"],
            created="2026-10-08T10:24:00Z",
            rebuiltFrom=failed["uid"],
        )
        running = build_health(runs + [retry])[0]
        self.assertEqual(running["health"], "Failed")
        self.assertEqual(running["lastCompletedChain"]["completed"], failed["completed"])
        self.assertEqual(running["currentChain"]["active"], [retry])

        retry.update(status="Succeeded", completed="2026-10-08T10:26:00Z")
        recovered = build_health(runs + [retry])[0]
        self.assertEqual(recovered["health"], "Cancelled")
        self.assertEqual(recovered["lastCompletedChain"]["completed"], cancelled["completed"])
        self.assertEqual(recovered["lastCompletedChain"]["failures"], [cancelled])
        self.assertIn(failed, recovered["currentChain"]["attempts"])

    def test_successful_recovery_updates_activity_without_advancing_the_failure_time(self):
        runs = complete_chain()
        runs[1].update(status="Failed", completed="2026-10-08T10:20:00Z")
        latest = run("latest-scan", PIPELINES[0], created="2026-10-08T12:00:00Z")
        images = run(
            "latest-images", PIPELINES[1], parent=latest["name"], status="Running", created="2026-10-08T12:08:00Z"
        )
        runs[2]["recoveryScan"] = "bundle-recovery-scan"
        recovered = run(
            "fbc-recovered",
            PIPELINES[3],
            target=runs[3]["target"],
            created="2026-10-08T12:09:00Z",
            completed="2026-10-08T12:42:00Z",
            rebuiltFrom=runs[3]["uid"],
            recoveryScan=latest["name"],
        )
        failed = run(
            "fbc-failed",
            PIPELINES[3],
            target=runs[4]["target"],
            status="Failed",
            created="2026-10-08T12:09:00Z",
            completed="2026-10-08T12:16:00Z",
            rebuiltFrom=runs[4]["uid"],
            recoveryScan=latest["name"],
        )
        active = run(
            "fbc-running",
            PIPELINES[3],
            parent=runs[2]["name"],
            target="4.21",
            status="Running",
            created="2026-10-08T12:09:00Z",
        )
        runs.extend([latest, images, recovered, failed, active])
        result = build_health(runs)[0]
        self.assertEqual(result["latestScan"], latest)
        self.assertEqual(result["currentChain"]["root"], runs[0])
        self.assertEqual(result["currentChain"]["lastActivity"], recovered["completed"])
        self.assertEqual(result["lastCompletedChain"]["completed"], failed["completed"])
        self.assertEqual(result["health"], "Failed")

        newer_green = complete_chain("newer-", created="2026-10-08T12:30:00Z")
        result = build_health(runs + newer_green)[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["lastCompletedChain"]["root"], newer_green[0])
        self.assertEqual(result["currentChain"]["root"], runs[0])

    def test_manual_bundle_rebuild_keeps_completed_result_until_new_targets_finish(self):
        runs = complete_chain()[:3]
        runs[-1]["status"] = "Failed"
        cancelled = run("cancelled", PIPELINES[0], status="Cancelled", created="2026-10-08T11:00:00Z")
        retry = run("manual", PIPELINES[2], status="Running", created="2026-10-08T12:00:00Z", rebuiltFrom="uid-bundle")
        runs.extend([cancelled, retry])

        running = build_health(runs)[0]
        self.assertEqual(running["health"], "Cancelled")
        self.assertEqual(running["currentChain"]["active"], [retry])
        retry.update(status="Succeeded", completed="2026-10-08T12:10:00Z")
        target_a = run("new-fbc-a", PIPELINES[3], parent="manual", target="4.19", created="2026-10-08T12:15:00Z")
        target_b = run(
            "new-fbc-b", PIPELINES[3], parent="manual", target="4.20", status="Running", created="2026-10-08T12:15:00Z"
        )
        runs.extend([target_a, target_b])
        self.assertEqual(build_health(runs)[0]["health"], "Cancelled")
        target_b.update(status="Succeeded", completed="2026-10-08T12:30:00Z")

        finished = build_health(runs)[0]
        self.assertEqual(finished["health"], "Succeeded")
        self.assertEqual(finished["lastCompletedChain"]["completed"], target_b["completed"])
        self.assertEqual(finished["currentChain"]["stages"][3]["runs"], [target_a, target_b])
        self.assertIn("uid-bundle", {item["uid"] for item in finished["currentChain"]["attempts"]})

    def test_new_scan_bundle_and_fbc_recovery_failures_surface_above_older_cancellation(self):
        for index, namespace, group in [(2, "art-osus-tenant", "osus-5.0"), (4, "art-acm-tenant", "acm-2.15")]:
            with self.subTest(group=group):
                identity = {"namespace": namespace, "group": group}
                runs = complete_chain(**identity)[: index + 1]
                original = runs[-1]
                original["status"] = "Failed"
                cancelled = run(
                    "cancelled", PIPELINES[0], status="Cancelled", created="2026-10-08T11:00:00Z", **identity
                )
                scan = run("requesting-scan", PIPELINES[0], created="2026-10-08T12:00:00Z", **identity)
                retry = run(
                    "recovery",
                    original["pipeline"],
                    parent=original["parent"],
                    status="Failed",
                    created="2026-10-08T12:05:00Z",
                    completed="2026-10-08T12:08:00Z",
                    rebuiltFrom=original["uid"],
                    recoveryScan=scan["name"],
                    target=original["target"],
                    **identity,
                )
                result = build_health(runs + [cancelled, scan, retry])[0]
                self.assertEqual(result["latestScan"], scan)
                self.assertEqual(result["health"], "Failed")
                self.assertEqual(result["currentChain"], result["lastCompletedChain"])
                self.assertEqual(result["currentChain"]["root"]["name"], "scan")
                self.assertEqual(result["currentChain"]["failures"], [retry])
                self.assertEqual(result["lastCompletedChain"]["completed"], retry["completed"])
                self.assertEqual(result["currentChain"]["stages"][3]["runs"], [runs[-2], retry] if index == 4 else [])

    def test_successful_scan_only_rebuild_does_not_make_an_old_completed_chain_new(self):
        runs = complete_chain()
        cancelled = run("cancelled", PIPELINES[0], status="Cancelled", created="2026-10-08T11:00:00Z")
        scan = run("scan-retry", PIPELINES[0], rebuiltFrom="uid-scan", created="2026-10-08T12:00:00Z")
        result = build_health(runs + [cancelled, scan])[0]
        self.assertEqual(result["latestScan"], scan)
        self.assertEqual(result["lastCompletedChain"]["root"], cancelled)
        self.assertEqual(result["lastSuccessfulChain"]["completed"], runs[-1]["completed"])

    def test_scan_only_retry_leaves_later_green_current_when_older_fbc_still_failed(self):
        older = complete_chain("older-")
        older[0]["status"] = "Failed"
        failed_target = older[-1]
        failed_target.update(status="Failed", completed="2026-10-08T10:30:00Z")
        newer = complete_chain("newer-", created="2026-10-08T11:00:00Z")
        retry = run(
            "scan-only-retry",
            PIPELINES[0],
            rebuiltFrom=older[0]["uid"],
            created="2026-10-08T12:00:00Z",
            completed="2026-10-08T12:05:00Z",
        )

        result = build_health(older + newer + [retry])[0]
        self.assertEqual(result["latestScan"], retry)
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["lastCompletedChain"]["root"], newer[0])
        self.assertEqual(result["currentChain"], result["lastCompletedChain"])
        older_chain = next(chain for chain in result["history"] if chain["root"] == older[0])
        self.assertEqual(older_chain["status"], "Failed")
        self.assertEqual(older_chain["completed"], failed_target["completed"])
        self.assertEqual(older_chain["failures"], [failed_target])

    def test_image_retry_recovers_chain_and_retains_failure(self):
        runs = complete_chain()
        runs[1]["status"] = "Failed"
        retry = run("retry-images", PIPELINES[1], rebuiltFrom=runs[1]["uid"], created="2026-10-08T12:00:00Z")
        runs[2]["parent"] = retry["name"]
        result = build_health(runs + [retry])[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["currentChain"]["stages"][1]["runs"][0]["uid"], retry["uid"])
        self.assertTrue(result["currentChain"]["recovered"])
        self.assertIn("Failed", [item["status"] for item in result["currentChain"]["attempts"]])

    def test_fbc_retry_replaces_only_its_target(self):
        runs = complete_chain()
        runs[-1]["status"] = "Failed"
        retry = run(
            "retry-fbc", PIPELINES[3], rebuiltFrom=runs[-1]["uid"], target="4.20", created="2026-10-08T12:00:00Z"
        )
        result = build_health(runs + [retry])[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(
            {item["uid"] for item in result["currentChain"]["stages"][3]["runs"]}, {"uid-fbc-419", retry["uid"]}
        )
        self.assertEqual(result["currentChain"]["retrySources"], {retry["uid"]: [runs[-1]["uid"]]})

    def test_scan_triggered_fbc_recovery_preserves_original_chain(self):
        runs = complete_chain()
        runs[-1]["status"] = "Failed"
        runs[2]["triggered"] = [runs[3]["name"], runs[4]["name"]]
        retry = run(
            "retry-fbc",
            PIPELINES[3],
            parent=runs[2]["name"],
            rebuiltFrom=runs[-1]["uid"],
            target="4.20",
            created="2026-10-08T12:00:00Z",
        )
        later_scan = health_run(
            {
                "metadata": {"annotations": {"art.openshift.io/recovered-abc": retry["name"]}},
                "spec": {"params": [{"name": "group", "value": "acm-2.15"}]},
                "status": {"conditions": [{"type": "Succeeded", "status": "True"}]},
            },
            run("later-scan", PIPELINES[0], created="2026-10-08T12:00:00Z"),
        )
        result = build_health(runs + [later_scan, retry])[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["latestScan"]["name"], "later-scan")
        self.assertEqual(result["currentChain"]["root"]["name"], "scan")
        self.assertEqual(result["currentChain"]["issues"], [])
        self.assertIn(runs[-1]["uid"], {item["uid"] for item in result["currentChain"]["attempts"]})

    def test_rebuilt_scan_that_only_recovers_fbc_keeps_the_original_build_chain(self):
        runs = complete_chain()
        runs[-1]["status"] = "Failed"
        scan_retry = run("scan-retry", PIPELINES[0], rebuiltFrom="uid-scan", created="2026-10-08T11:00:00Z")
        fbc_retry = run(
            "fbc-retry",
            PIPELINES[3],
            parent="bundle",
            status="Running",
            rebuiltFrom="uid-fbc-420",
            recoveryScan="scan-retry",
            target="4.20",
            created="2026-10-08T12:00:00Z",
        )
        runs.extend([scan_retry, fbc_retry])
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Failed")
        self.assertEqual(result["currentChain"]["status"], "Running")

        fbc_retry.update(status="Succeeded", completed="2026-10-08T12:05:00Z")
        result = build_health(runs)[0]
        chain = result["currentChain"]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["latestScan"]["name"], "scan-retry")
        self.assertEqual(chain["root"]["name"], "scan")
        self.assertEqual(
            [[item["name"] for item in stage["runs"]] for stage in chain["stages"]],
            [["scan-retry"], ["images"], ["bundle"], ["fbc-419", "fbc-retry"]],
        )
        self.assertIn("uid-scan-retry", {item["uid"] for item in chain["attempts"]})
        self.assertIn("uid-fbc-420", {item["uid"] for item in chain["attempts"] if item["status"] == "Failed"})

    def test_successful_scan_retry_replaces_failed_scan_result_and_keeps_its_build(self):
        runs = complete_chain()
        original_scan = runs[0]
        original_scan.update(status="Failed", triggered=["images"])
        newer = complete_chain("newer-", created="2026-10-08T11:00:00Z")
        scan_retry = run("scan-retry", PIPELINES[0], rebuiltFrom=original_scan["uid"], created="2026-10-08T12:00:00Z")

        result = build_health(runs + newer + [scan_retry])[0]
        chain = result["currentChain"]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(chain["root"], original_scan)
        self.assertEqual(result["lastCompletedChain"], chain)
        self.assertEqual(result["lastSuccessfulChain"], chain)
        self.assertEqual(chain["stages"][0]["runs"], [scan_retry])
        self.assertEqual(chain["stages"][1]["runs"], [runs[1]])
        self.assertEqual(chain["completed"], scan_retry["completed"])
        self.assertEqual(chain["failures"], [])
        self.assertIn(original_scan, chain["attempts"])

    def test_later_scan_only_success_preserves_first_green_repair_time(self):
        runs = complete_chain()
        runs[0]["status"] = "Failed"
        repair = run(
            "first-repair",
            PIPELINES[0],
            rebuiltFrom=runs[0]["uid"],
            created="2026-10-08T12:00:00Z",
            completed="2026-10-08T12:05:00Z",
        )
        first = build_health(runs + [repair])[0]
        self.assertEqual(first["health"], "Succeeded")
        self.assertEqual(first["lastCompletedChain"]["completed"], repair["completed"])

        newer_failure = run("newer-failure", PIPELINES[0], status="Failed", created="2026-10-08T13:00:00Z")
        for source in (runs[0], repair):
            with self.subTest(rebuilt_from=source["name"]):
                repeat = run(
                    "second-scan-only-success", PIPELINES[0], rebuiltFrom=source["uid"], created="2026-10-08T14:00:00Z"
                )
                result = build_health(runs + [repair, newer_failure, repeat])[0]
                self.assertEqual(result["latestScan"], repeat)
                self.assertEqual(result["health"], "Failed")
                self.assertEqual(result["lastCompletedChain"]["root"], newer_failure)
                self.assertEqual(result["currentChain"], result["lastCompletedChain"])
                self.assertEqual(result["lastSuccessfulChain"]["completed"], repair["completed"])

    def test_scan_only_retry_after_another_failed_attempt_counts_as_a_new_repair(self):
        runs = complete_chain()
        runs[0]["status"] = "Failed"
        first = run("first-repair", PIPELINES[0], rebuiltFrom=runs[0]["uid"], created="2026-10-08T12:00:00Z")
        failed = run(
            "failed-retry", PIPELINES[0], rebuiltFrom=first["uid"], status="Failed", created="2026-10-08T13:00:00Z"
        )
        repaired = run("second-repair", PIPELINES[0], rebuiltFrom=failed["uid"], created="2026-10-08T14:00:00Z")
        self.assertEqual(build_health(runs + [first, failed])[0]["health"], "Failed")
        result = build_health(runs + [first, failed, repaired])[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["lastCompletedChain"]["completed"], repaired["completed"])

    def test_rebuilt_scan_with_a_new_build_follows_the_new_build(self):
        runs = complete_chain()
        scan_retry = run("scan-retry", PIPELINES[0], rebuiltFrom="uid-scan", created="2026-10-08T11:00:00Z")
        new_images = run(
            "new-images", PIPELINES[1], parent="scan-retry", status="Failed", created="2026-10-08T12:00:00Z"
        )
        result = build_health(runs + [scan_retry, new_images])[0]
        self.assertEqual(result["health"], "Failed")
        self.assertEqual(result["currentChain"]["stages"][0]["runs"][0]["name"], "scan-retry")
        self.assertEqual(result["currentChain"]["failures"][0]["name"], "new-images")

    def test_bundle_recovery_uses_its_new_fbc_children_for_all_targets(self):
        runs = complete_chain()
        runs[2]["status"] = "Failed"
        retry = run(
            "retry-bundle",
            PIPELINES[2],
            parent="images",
            rebuiltFrom=runs[2]["uid"],
            created="2026-10-08T12:00:00Z",
        )
        children = [
            run(
                f"retry-fbc-{target}", PIPELINES[3], parent=retry["name"], target=target, created="2026-10-08T13:00:00Z"
            )
            for target in ("4.19", "4.20")
        ]
        retry["triggered"] = [child["name"] for child in children]
        self.assertNotEqual(build_health(runs + [retry] + children[:1])[0]["health"], "Succeeded")
        result = build_health(runs + [retry] + children)[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(
            {item["uid"] for item in result["currentChain"]["stages"][3]["runs"]}, {child["uid"] for child in children}
        )

    def automated_stage_release_recovery(self):
        runs = complete_chain()[:3]
        nvrs = ["operator-a-1-1", "operator-b-1-1"]
        runs[2].update(status="Failed", operatorNvrs=nvrs, source="archive")
        runs.append(run("stage-release-scan", PIPELINES[0], created="2026-10-08T11:00:00Z"))
        retry_raw = {
            "metadata": {
                "annotations": {
                    "art.openshift.io/rebuilt-from": runs[2]["uid"],
                    "art.openshift.io/recovery-scan": "stage-release-scan",
                },
                "labels": {"art.openshift.io/parent-pipelinerun": "images"},
            },
            "spec": {
                "params": [
                    {"name": "group", "value": "acm-2.15"},
                    {"name": "operator-nvrs", "value": ",".join(nvrs)},
                    {"name": "force-release", "value": "true"},
                ]
            },
            "status": {"conditions": [{"type": "Succeeded", "status": "True"}]},
        }
        runs.append(
            health_run(
                retry_raw,
                run("stage-release-retry", PIPELINES[2], created="2026-10-08T11:01:00Z", source="archive"),
            )
        )
        targets = [
            run(
                f"recovered-fbc-{target}",
                PIPELINES[3],
                parent="bundle",
                target=target,
                operatorNvrs=nvrs,
                recoveryScan="fbc-recovery-scan",
                created=f"2026-10-08T12:0{index + 1}:00Z",
            )
            for index, target in enumerate(("4.19", "4.20"))
        ]
        scan_raw = {
            "metadata": {
                "annotations": {
                    f"art.openshift.io/recovered-{index}": child["name"] for index, child in enumerate(targets)
                }
            },
            "spec": {"params": [{"name": "group", "value": "acm-2.15"}]},
            "status": {"conditions": [{"type": "Succeeded", "status": "True"}]},
        }
        runs.append(health_run(scan_raw, run("fbc-recovery-scan", PIPELINES[0], created="2026-10-08T12:00:00Z")))
        return runs + targets

    def test_automated_stage_release_and_fbc_recovery_restore_e2e_green(self):
        runs = self.automated_stage_release_recovery()
        original = deepcopy(runs)
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["lastCompletedChain"]["completed"], runs[-1]["completed"])
        chain = result["currentChain"]
        self.assertEqual(chain["root"]["name"], "scan")
        self.assertEqual([item["name"] for item in chain["stages"][2]["runs"]], ["stage-release-retry"])
        self.assertEqual(chain["stages"][3]["runs"], runs[-2:])
        self.assertIn(runs[2], chain["attempts"])
        self.assertEqual(chain["retrySources"]["uid-stage-release-retry"], ["uid-bundle"])
        self.assertEqual(chain["failures"], [])
        self.assertEqual(chain["issues"], [])
        self.assertEqual(runs, original)

    def test_stage_release_recovery_requires_complete_matching_fbc_evidence(self):
        for case in (
            "running-target",
            "failed-target",
            "missing-target",
            "partial-inputs",
            "active-scan",
            "missing-scan",
        ):
            with self.subTest(case=case):
                runs = self.automated_stage_release_recovery()
                if case == "running-target":
                    runs[-1].update(status="Running", completed=None)
                elif case == "failed-target":
                    runs[-1]["status"] = "Failed"
                elif case == "missing-target":
                    runs.pop()
                elif case == "partial-inputs":
                    runs[-1]["operatorNvrs"] = ["operator-a-1-1"]
                elif case == "active-scan":
                    runs[-3].update(status="Running", completed=None)
                else:
                    runs.pop(-3)
                self.assertNotEqual(build_health(runs)[0]["health"], "Succeeded")

    def test_stage_release_recovery_does_not_reuse_unverified_bundle_work(self):
        for changes in (
            {"forceRelease": False},
            {"operatorNvrs": []},
            {"operatorNvrs": ["different-operator-1-1"]},
            {"dryRun": True},
            {"triggered": ["missing-new-fbc"]},
        ):
            with self.subTest(changes=changes):
                runs = self.automated_stage_release_recovery()
                runs[4].update(changes)
                self.assertNotEqual(build_health(runs)[0]["health"], "Succeeded")

    def test_stage_release_recovery_rejects_unresolved_recorded_targets(self):
        for status in ("Running", "Failed", "Succeeded"):
            with self.subTest(status=status):
                runs = self.automated_stage_release_recovery()
                runs[-1].update(
                    parent=None, status=status, completed=None if status == "Running" else runs[-1]["created"]
                )
                self.assertNotEqual(build_health(runs)[0]["health"], "Succeeded")

    def test_stage_release_fbc_retry_preserves_original_missing_target_validation(self):
        for recovery_scan in (None, "second-fbc-scan"):
            with self.subTest(recovery_scan=recovery_scan):
                runs = self.automated_stage_release_recovery()
                missing = runs.pop()
                original = runs[-1]
                original["status"] = "Failed"
                retry = run(
                    "second-fbc-419",
                    PIPELINES[-1],
                    parent="bundle",
                    target="4.19",
                    operatorNvrs=original["operatorNvrs"],
                    rebuiltFrom=original["uid"],
                    recoveryScan=recovery_scan,
                    created="2026-10-08T13:01:00Z",
                )
                if recovery_scan:
                    runs.append(
                        run(
                            recovery_scan,
                            PIPELINES[0],
                            recoveredRuns=[retry["name"]],
                            created="2026-10-08T13:00:00Z",
                        )
                    )
                runs.append(retry)
                self.assertNotEqual(build_health(runs)[0]["health"], "Succeeded")
                runs.append(missing)
                recovered = build_health(runs)[0]
                self.assertEqual(recovered["health"], "Succeeded")
                self.assertEqual(recovered["lastCompletedChain"]["completed"], retry["completed"])
                self.assertIn(original, recovered["currentChain"]["attempts"])

    def test_stage_release_recovery_does_not_wait_for_unrelated_batches(self):
        for status in ("Running", "Failed"):
            with self.subTest(status=status):
                runs = self.automated_stage_release_recovery()
                unrelated = run(
                    "unrelated-fbc",
                    PIPELINES[-1],
                    parent="unrelated-bundle",
                    target="4.20",
                    operatorNvrs=["other-operator-1-1"],
                    recoveryScan="fbc-recovery-scan",
                    status=status,
                )
                runs[-3]["recoveredRuns"].append(unrelated["name"])
                self.assertEqual(build_health(runs + [unrelated])[0]["health"], "Succeeded")

    def test_late_recovery_scan_completion_does_not_hide_a_newer_build_failure(self):
        runs = self.automated_stage_release_recovery()
        runs[-3]["completed"] = "2026-10-08T12:10:00Z"
        newer = complete_chain("newer-", created="2026-10-08T12:05:00Z")
        newer[-1]["status"] = "Failed"
        result = build_health(runs + newer)[0]
        self.assertEqual(result["health"], "Failed")
        self.assertEqual(result["lastCompletedChain"]["root"]["name"], "newer-scan")
        self.assertEqual(result["lastSuccessfulChain"]["completed"], runs[-1]["completed"])

    def partial_fbc_recovery(self):
        runs = complete_chain()
        runs[-1].update(status="Failed", operatorNvrs=["operator-a-1-1", "operator-b-1-1"])
        for name, operator, timestamp in (
            ("b-success", "operator-b-1-1", "2026-10-08T11:00:00Z"),
            ("a-retry", "operator-a-1-1", "2026-10-08T12:00:00Z"),
        ):
            runs.append(
                run(name, PIPELINES[-1], parent="bundle", target="4.20", operatorNvrs=[operator], created=timestamp)
            )
        return runs

    def test_partial_fbc_recovery_combines_verified_operator_success(self):
        runs = self.partial_fbc_recovery()
        original = deepcopy(runs)
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertEqual(result["currentChain"]["failures"], [])
        self.assertEqual(result["lastCompletedChain"]["completed"], runs[-1]["completed"])
        self.assertIn(runs[-3], result["currentChain"]["attempts"])
        self.assertNotIn(runs[-3], result["currentChain"]["stages"][-1]["runs"])
        self.assertTrue(result["currentChain"]["recovered"])
        self.assertFalse(result["currentChain"]["retrySources"])
        self.assertEqual(runs, original)

    def test_partial_fbc_recovery_keeps_failure_without_verified_coverage(self):
        for changes in (
            {"status": "Failed"},
            {"status": "Running", "completed": None},
            {"status": "Cancelled"},
            {"completed": None},
            {"dryRun": True},
            {"operatorNvrs": []},
            {"operatorNvrs": ["different-operator-1-1"]},
            {"target": "4.19"},
            {"target": ""},
            {"parent": "other-bundle"},
            {"group": "different"},
            {"namespace": "different"},
            {"created": "2026-10-08T09:00:00Z", "completed": "2026-10-08T09:01:00Z"},
        ):
            for index in (-1, -2):
                with self.subTest(changes=changes, operator=index):
                    runs = self.partial_fbc_recovery()
                    runs[index].update(changes)
                    result = next(item for item in build_health(runs) if item["group"] == "acm-2.15")
                    self.assertEqual(result["health"], "Failed")
                    self.assertIn(runs[-3], result["currentChain"]["failures"])

    def test_partial_fbc_recovery_requires_success_on_every_target(self):
        runs = self.partial_fbc_recovery()
        runs[-4].update(status="Failed", operatorNvrs=["operator-a-1-1", "operator-b-1-1"])
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Failed")
        self.assertEqual(result["currentChain"]["failures"], [runs[-4]])

    def test_partial_fbc_recovery_does_not_cross_bundle_parents(self):
        runs = self.partial_fbc_recovery()
        runs.append(run("other-bundle", PIPELINES[2], parent="images"))
        runs[-2]["parent"] = "other-bundle"
        self.assertEqual(build_health(runs)[0]["health"], "Failed")

    def test_partial_fbc_recovery_preserves_stage_release_validation(self):
        runs = self.automated_stage_release_recovery()
        original = runs[-1]
        original["status"] = "Failed"
        for index, operator in enumerate(original["operatorNvrs"]):
            runs.append(
                run(
                    f"partial-{index}",
                    PIPELINES[-1],
                    parent="bundle",
                    target="4.20",
                    operatorNvrs=[operator],
                    created=f"2026-10-08T13:0{index}:00Z",
                )
            )
        self.assertEqual(build_health(runs)[0]["health"], "Succeeded")

    def test_partial_fbc_recovery_does_not_hide_overlapping_failure(self):
        runs = self.partial_fbc_recovery()
        runs[-3]["completed"] = "2026-10-08T14:00:00Z"
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Failed")
        self.assertEqual(result["currentChain"]["failures"], [runs[-3]])
        self.assertEqual(result["lastCompletedChain"]["completed"], "2026-10-08T14:00:00Z")

    def test_partial_fbc_recovery_does_not_hide_later_failure(self):
        runs = self.partial_fbc_recovery()
        runs.append(
            run(
                "later-failure",
                PIPELINES[-1],
                parent="bundle",
                target="4.20",
                status="Failed",
                operatorNvrs=["operator-a-1-1"],
                created="2026-10-08T13:00:00Z",
            )
        )
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Failed")
        self.assertEqual(result["currentChain"]["failures"], [runs[-1]])
        self.assertEqual(result["lastSuccessfulChain"]["completed"], runs[-2]["completed"])

    def fbc_scan_recovery(self, status="Succeeded"):
        runs = complete_chain()
        runs[-1].update(status="Failed", operatorNvrs=["operator-1-1"])
        scan = run("recovery-scan", PIPELINES[0], created="2026-10-08T12:00:00Z")
        recovery = run(
            "recovered-fbc",
            PIPELINES[3],
            status=status,
            recoveryScan=scan["name"],
            operatorNvrs=["operator-1-1"],
            target="4.20",
            created="2026-10-08T12:01:00Z",
            source="archive",
        )
        return runs + [scan, recovery]

    def batched_bundle_recovery(self):
        runs = complete_chain()
        runs[2].update(status="Failed", operatorNvrs=["operator-a-1-1"])
        other = run("other-bundle", PIPELINES[2], parent="images", status="Failed", operatorNvrs=["operator-b-1-1"])
        retry = run(
            "recovered-bundles",
            PIPELINES[2],
            rebuiltFrom=runs[2]["uid"],
            rebuiltFromUids=[runs[2]["uid"], other["uid"]],
            operatorNvrs=["operator-a-1-1", "operator-b-1-1", "operator-c-1-1"],
            created="2026-10-08T12:00:00Z",
        )
        children = [
            run("recovered-fbc", PIPELINES[3], parent=retry["name"], target="4.20", created="2026-10-08T13:00:00Z")
        ]
        return runs + [other, retry] + children

    def test_explicit_batched_bundle_recovery_keeps_all_original_attempts(self):
        runs = self.batched_bundle_recovery()
        original = deepcopy(runs)
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Succeeded")
        chain = result["currentChain"]
        self.assertEqual([item["name"] for item in chain["stages"][2]["runs"]], ["recovered-bundles"])
        self.assertTrue({"uid-bundle", "uid-other-bundle"}.issubset(item["uid"] for item in chain["attempts"]))
        self.assertEqual(chain["retrySources"], {"uid-recovered-bundles": ["uid-bundle", "uid-other-bundle"]})
        self.assertEqual(runs, original)

    def test_batched_bundle_recovery_does_not_clear_uncovered_failures(self):
        runs = self.batched_bundle_recovery()
        runs[-3]["operatorNvrs"] = ["operator-b-1-1", "not-rebuilt-1-1"]
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Failed")
        self.assertIn("uid-other-bundle", [item["uid"] for item in result["currentChain"]["failures"]])
        self.assertEqual(result["currentChain"]["retrySources"], {"uid-recovered-bundles": ["uid-bundle"]})

    def test_batched_bundle_recovery_rejects_foreign_or_active_sources(self):
        for changes in (
            {"group": "other-group"},
            {"namespace": "other-namespace"},
            {"target": "4.19"},
            {"dryRun": True},
            {"completed": None, "status": "Running"},
            {"created": "2026-10-08T14:00:00Z", "completed": "2026-10-08T14:01:00Z"},
        ):
            with self.subTest(changes=changes):
                runs = self.batched_bundle_recovery()
                runs[-3].update(changes)
                result = next(item for item in build_health(runs) if item["group"] == "acm-2.15")
                self.assertNotEqual(result["health"], "Succeeded")

    def test_health_run_reads_multiple_retry_sources_and_rejects_malformed_lists(self):
        for value, expected in (
            (json.dumps(["uid-a", "uid-b", "uid-a"]), ["uid-a", "uid-b"]),
            ('[', []),
            ('"uid-a"', []),
            ('[null]', []),
            ('[""]', []),
        ):
            raw = {"metadata": {"annotations": {"art.openshift.io/rebuilt-from-uids": value}}}
            self.assertEqual(health_run(raw, {})["rebuiltFromUids"], expected)

    def test_unresolved_fbc_scan_recovery_matches_exact_inputs_and_keeps_history(self):
        for status in ("Succeeded", "Running", "Failed", "Cancelled"):
            with self.subTest(status=status):
                runs = self.fbc_scan_recovery(status)
                original = deepcopy(runs)
                result = build_health(runs)[0]
                chain = result["currentChain"]
                self.assertEqual(result["health"], "Failed" if status == "Running" else status)
                self.assertEqual(chain["status"], status)
                self.assertEqual(chain["root"]["name"], "scan")
                self.assertEqual(result["latestScan"]["name"], "recovery-scan")
                self.assertEqual(
                    {item["uid"] for item in chain["stages"][3]["runs"]}, {"uid-fbc-419", "uid-recovered-fbc"}
                )
                self.assertTrue(chain["recovered"])
                self.assertEqual(chain["stages"][3]["runs"][-1]["rebuiltFrom"], "uid-fbc-420")
                self.assertIn("uid-fbc-420", [item["uid"] for item in chain["attempts"]])
                self.assertEqual(runs, original)

    def test_fbc_scan_recovery_requires_matching_identity_inputs_and_scan(self):
        mismatches = (
            {"namespace": "another-tenant"},
            {"group": "acm-2.17"},
            {"assembly": "test"},
            {"target": "4.21"},
            {"target": ""},
            {"operatorNvrs": ["operator-2-1"]},
            {"operatorNvrs": ["operator-1-1", "extra-operator-1-1"]},
            {"operatorNvrs": []},
            {"dryRun": True},
            {"recoveryScan": "missing-scan"},
            {"recoveryScan": "bundle"},
            {"recoveryScan": None},
            {"rebuiltFrom": "missing-uid"},
            {"parent": "unrelated-bundle"},
            {"created": "2026-10-08T11:00:00Z"},
        )
        for mismatch in mismatches:
            with self.subTest(mismatch=mismatch):
                runs = self.fbc_scan_recovery()
                runs[-1].update(mismatch)
                result = next(item for item in build_health(runs) if item["group"] == "acm-2.15")
                self.assertEqual(result["health"], "Failed")
                self.assertFalse(result["currentChain"]["recovered"])

    def test_fbc_scan_recovery_rejects_ambiguous_sources_or_scan_names(self):
        for index in (-3, -2):
            with self.subTest(index=index):
                runs = self.fbc_scan_recovery()
                duplicate = {**runs[index], "uid": "duplicate-uid"}
                runs.append(duplicate)
                result = build_health(runs)[0]
                self.assertNotEqual(result["health"], "Succeeded")
                self.assertFalse(result["currentChain"]["recovered"])

    def test_fbc_scan_recovery_cannot_use_dry_run_or_unspecified_original_inputs(self):
        for changes in ({"dryRun": True}, {"operatorNvrs": []}):
            with self.subTest(changes=changes):
                runs = self.fbc_scan_recovery()
                runs[-3].update(changes)
                result = build_health(runs)[0]
                self.assertEqual(result["health"], "Failed")
                self.assertFalse(result["currentChain"]["recovered"])

    def test_latest_matching_fbc_recovery_supplies_effective_result(self):
        runs = self.fbc_scan_recovery()
        runs.append(
            {
                **runs[-1],
                "uid": "latest-recovery-uid",
                "name": "latest-recovery",
                "created": "2026-10-08T13:01:00Z",
                "completed": "2026-10-08T13:05:00Z",
                "status": "Failed",
            }
        )
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Failed")
        self.assertEqual(result["currentChain"]["failures"][0]["uid"], "latest-recovery-uid")
        self.assertEqual(result["lastSuccessfulChain"]["status"], "Succeeded")

    def test_health_run_reads_recovery_scan_and_normalizes_operator_nvr_set(self):
        raw = {
            "metadata": {"annotations": {"art.openshift.io/recovery-scan": "scan"}},
            "spec": {"params": [{"name": "operator-nvrs", "value": "operator-b-1-1, operator-a-1-1,operator-b-1-1"}]},
        }
        summary = health_run(raw, {})
        self.assertEqual(summary["recoveryScan"], "scan")
        self.assertEqual(summary["operatorNvrs"], ["operator-a-1-1", "operator-b-1-1"])

    def test_running_retry_preserves_the_last_completed_result(self):
        for original_status in ("Succeeded", "Failed"):
            with self.subTest(original_status=original_status):
                runs = complete_chain()
                runs[-1]["status"] = original_status
                retry = run(
                    "retry-fbc",
                    PIPELINES[3],
                    status="Running",
                    rebuiltFrom=runs[-1]["uid"],
                    target="4.20",
                    created="2026-10-08T12:00:00Z",
                )
                result = build_health(runs + [retry])[0]
                self.assertEqual(result["health"], original_status)
                self.assertEqual(result["currentChain"]["status"], "Running")

    def test_prior_retry_descendant_failures_remain_in_history(self):
        runs = complete_chain()
        runs[2]["status"] = "Failed"
        retry = run("retry-images", PIPELINES[1], rebuiltFrom=runs[1]["uid"], created="2026-10-08T12:00:00Z")
        bundle = run("retry-bundle", PIPELINES[2], parent=retry["name"], created="2026-10-08T12:30:00Z")
        runs[-2]["parent"] = bundle["name"]
        runs[-1]["parent"] = bundle["name"]
        result = build_health(runs + [retry, bundle])[0]
        self.assertEqual(result["health"], "Succeeded")
        self.assertIn(
            "uid-bundle", [item["uid"] for item in result["currentChain"]["attempts"] if item["status"] == "Failed"]
        )

    def test_retry_chain_with_archived_originals(self):
        runs = complete_chain()
        runs[1].update(status="Failed", source="archive")
        first = run(
            "retry-one", PIPELINES[1], status="Failed", rebuiltFrom=runs[1]["uid"], created="2026-10-08T11:00:00Z"
        )
        second = run("retry-two", PIPELINES[1], rebuiltFrom=first["uid"], created="2026-10-08T12:00:00Z")
        runs[2]["parent"] = second["name"]
        self.assertEqual(build_health(runs + [first, second])[0]["health"], "Succeeded")

    def test_missing_triggered_target_does_not_establish_green(self):
        runs = complete_chain()
        runs[2]["triggered"] = ["fbc-419", "fbc-420", "missing-fbc-421"]
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Unknown")
        self.assertEqual(result["currentChain"]["status"], "Incomplete")
        self.assertTrue(result["currentChain"]["issues"])

    def test_trigger_annotation_can_link_child_without_parent_label(self):
        runs = complete_chain()
        runs[0]["triggered"] = ["images"]
        runs[1]["parent"] = None
        self.assertEqual(build_health(runs)[0]["health"], "Succeeded")

    def test_reused_parent_name_is_ambiguous(self):
        runs = complete_chain()
        reused = {**runs[2], "uid": "reused-bundle-uid", "created": "2026-10-08T12:00:00Z"}
        result = build_health(runs + [reused])[0]
        self.assertEqual(result["health"], "Unknown")
        self.assertTrue(result["currentChain"]["issues"])

    def test_dry_run_cannot_establish_green(self):
        self.assertEqual(build_health(complete_chain(dryRun=True))[0]["health"], "Unknown")

    def test_missing_stage_is_incomplete_and_orphans_are_not_merged(self):
        runs = complete_chain()
        runs[2]["parent"] = "unrelated-image-build"
        result = build_health(runs)[0]
        self.assertEqual(result["health"], "Unknown")
        self.assertEqual(result["currentChain"]["status"], "Incomplete")

    def test_namespaces_groups_and_only_stream_assemblies_are_included(self):
        runs = (
            complete_chain()
            + complete_chain(namespace="other-tenant")
            + complete_chain("other-", group="acm-2.17")
            + complete_chain("assembly-", assembly="test")
        )
        self.assertEqual(len(build_health(runs)), 3)
        runs[-1]["status"] = "Failed"
        results = build_health(runs)
        self.assertEqual({item["assembly"] for item in results}, {"stream"})
        self.assertTrue(all(item["health"] == "Succeeded" for item in results))

    def test_incomplete_history_prevents_confirming_green_but_preserves_known_failures(self):
        runs = complete_chain()
        result = build_health(runs, {"art-acm-tenant"})[0]
        self.assertEqual(result["health"], "Unknown")
        self.assertTrue(result["incompleteHistory"])
        runs[-1]["status"] = "Failed"
        self.assertEqual(build_health(runs, {"art-acm-tenant"})[0]["health"], "Failed")

    def test_unknown_conditions_and_nonstandard_success_reason(self):
        raw = {
            "metadata": {},
            "spec": {"params": [{"name": "group", "value": "acm-2.15"}]},
            "status": {"conditions": [{"type": "Succeeded", "status": "True", "reason": "Completed"}]},
        }
        summary = {"status": "Completed"}
        self.assertEqual(health_run(raw, summary)["status"], "Succeeded")
        raw["status"]["conditions"][0].update(status="False", reason="PipelineRunTimeout")
        self.assertEqual(health_run(raw, summary)["status"], "Failed")
        raw["status"]["conditions"] = []
        self.assertEqual(health_run(raw, summary)["status"], "Unknown")


async def items(values=(), error=None):
    if error:
        raise error
    for value in values:
        yield value


class HealthApiTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.gateway = MagicMock()
        self.gateway.__aenter__.return_value = self.gateway
        self.gateway.list_records.side_effect = lambda *_args, **_kwargs: items()
        self.gateway.list_kube.side_effect = lambda *_args, **_kwargs: items()
        self.enterContext(patch.object(api, "Gateway", return_value=self.gateway))
        self.enterContext(patch.object(api, "NAMESPACES", ("art-acm-tenant",)))
        self.client = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=api.app),
            base_url="https://ui.example",
            headers={"x-forwarded-access-token": "test-token"},
        )

    async def asyncTearDown(self):
        await self.client.aclose()

    async def test_endpoint_requires_login_and_configured_namespace(self):
        response = await self.client.get("/api/pipeline-health", params={"namespace": "other-tenant"})
        self.assertEqual(response.status_code, 404)
        del self.client.headers["x-forwarded-access-token"]
        response = await self.client.get("/api/pipeline-health")
        self.assertEqual(response.status_code, 401)

    async def test_history_requires_a_group_namespace_and_valid_cursor(self):
        for params in (
            {"group": "acm-2.15"},
            {"namespace": "art-acm-tenant", "before": "invalid"},
            {"namespace": "art-acm-tenant", "group": "acm-2.15", "before": "invalid"},
        ):
            response = await self.client.get("/api/pipeline-health", params=params)
            self.assertEqual(response.status_code, 400)

    async def test_authentication_failures_propagate_from_either_source(self):
        for source in ("list_records", "list_kube"):
            with self.subTest(source=source):
                self.gateway.list_records.side_effect = lambda *_args, **_kwargs: items()
                self.gateway.list_kube.side_effect = lambda *_args, **_kwargs: items()
                getattr(self.gateway, source).side_effect = lambda *_args, **_kwargs: items(
                    error=UpstreamError(401, "Unauthorized")
                )
                response = await self.client.get("/api/pipeline-health")
                self.assertEqual(response.status_code, 401)

    async def test_partial_history_is_reported(self):
        self.gateway.list_records.side_effect = lambda *_args, **_kwargs: items(error=UpstreamError(503, "Unavailable"))
        response = await self.client.get("/api/pipeline-health", params={"namespace": "art-acm-tenant"})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["errors"][0]["source"], "archive")
        self.assertEqual(response.headers["cache-control"], "no-store")

    async def test_archived_runs_with_null_status_or_conditions_do_not_break_health(self):
        scan = {
            "metadata": {
                "namespace": "art-acm-tenant",
                "name": "scan",
                "uid": "uid-scan",
                "creationTimestamp": "2026-10-08T10:00:00Z",
            },
            "spec": {"pipelineRef": {"name": PIPELINES[0]}, "params": [{"name": "group", "value": "acm-2.15"}]},
        }
        images = deepcopy(scan)
        images["metadata"].update(
            name="images", uid="uid-images", labels={"art.openshift.io/parent-pipelinerun": "scan"}
        )
        images["spec"]["pipelineRef"]["name"] = PIPELINES[1]

        for status in (None, {"conditions": None}):
            with self.subTest(status=status):
                scan["status"] = images["status"] = status
                self.gateway.list_records.side_effect = lambda *_args, **_kwargs: items(((None, scan), (None, images)))
                response = await self.client.get("/api/pipeline-health")
                self.assertEqual(response.status_code, 200)
                data = response.json()
                self.assertEqual(data["errors"], [])
                item = data["items"][0]
                self.assertEqual(item["health"], "Unknown")
                self.assertEqual(item["latestScan"]["status"], "Unknown")
                self.assertEqual(item["currentChain"]["stages"][1]["runs"][0]["status"], "Unknown")

    async def test_all_tenants_view_reports_one_source_permission_failure(self):
        raw = {
            "metadata": {"namespace": "art-acm-tenant", "name": "scan", "uid": "uid-scan"},
            "spec": {"pipelineRef": {"name": PIPELINES[0]}, "params": [{"name": "group", "value": "acm-2.15"}]},
            "status": {"conditions": [{"type": "Succeeded", "status": "True", "reason": "Succeeded"}]},
        }
        self.gateway.list_records.side_effect = lambda *_args, **_kwargs: items(error=UpstreamError(403, "Forbidden"))
        self.gateway.list_kube.side_effect = lambda *_args, **_kwargs: items((raw,))
        response = await self.client.get("/api/pipeline-health")
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json()["errors"][0]["status"], 403)
        self.assertTrue(response.json()["items"][0]["incompleteHistory"])

    async def test_all_tenants_view_omits_fully_inaccessible_namespaces(self):
        self.gateway.list_records.side_effect = lambda *_args, **_kwargs: items(error=UpstreamError(403, "Forbidden"))
        self.gateway.list_kube.side_effect = lambda *_args, **_kwargs: items(error=UpstreamError(403, "Forbidden"))
        response = await self.client.get("/api/pipeline-health")
        self.assertEqual(response.json(), {"items": [], "errors": []})

    async def test_live_data_replaces_archived_snapshot_by_uid(self):
        raw = {
            "metadata": {"namespace": "art-acm-tenant", "name": "scan", "uid": "uid-scan"},
            "spec": {"pipelineRef": {"name": PIPELINES[0]}, "params": [{"name": "group", "value": "acm-2.15"}]},
            "status": {"conditions": [{"type": "Succeeded", "status": "Unknown", "reason": "Running"}]},
        }
        archived = deepcopy(raw)
        raw["status"]["conditions"][0].update(status="True", reason="Succeeded")
        self.gateway.list_records.side_effect = lambda *_args, **_kwargs: items(((None, archived),))
        self.gateway.list_kube.side_effect = lambda *_args, **_kwargs: items((raw,))
        response = await self.client.get("/api/pipeline-health")
        self.assertEqual(response.status_code, 200)
        scan = response.json()["items"][0]["latestScan"]
        self.assertEqual(scan["source"], "live")
        self.assertEqual(scan["status"], "Succeeded")


if __name__ == "__main__":
    unittest.main()
