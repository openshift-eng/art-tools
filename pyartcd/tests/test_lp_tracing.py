import asyncio
import os
import unittest
from threading import Event
from time import time_ns
from unittest.mock import AsyncMock, MagicMock, patch

from click.testing import CliRunner
from opentelemetry import trace
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from pyartcd.locks import LockManager
from pyartcd.lp_tracing import trace_pipeline, trace_stage
from pyartcd.pipelines import build_layered_products as build
from pyartcd.pipelines import layered_products_scan_konflux as scan
from pyartcd.runtime import Runtime

ENV = {
    "OTEL_EXPORTER_OTLP_ENDPOINT": "http://collector:4317",
    "TASKRUN_NAMESPACE": "art-quay-tenant",
    "TEKTON_PIPELINE_NAME": "layered-products-scan",
    "TEKTON_PIPELINERUN_UID": "uid-123",
    "TEKTON_PIPELINERUN_NAME": "run-123",
    "TASKRUN_NAME": "run-123-scan",
    "TEKTON_POD_NAME": "run-123-scan-pod",
    "GITHUB_TOKEN": "must-not-export",
}


class TestLPTracing(unittest.TestCase):
    def setUp(self):
        self.sink = InMemorySpanExporter()
        self.exporter = self.enterContext(patch('pyartcd.lp_tracing.OTLPSpanExporter', return_value=self.sink))
        self.annotate = self.enterContext(patch('pyartcd.lp_tracing.tekton.annotate_current_pipelinerun'))
        self.enterContext(patch.dict(os.environ, ENV, clear=True))

    def _run_with_locks(self, command, *, locked=False, extra_args=()):
        pipeline_class = (
            (build, "BuildLayeredProductsPipeline")
            if command is build.build_layered_products
            else (scan, "LayeredProductsScanPipeline")
        )
        os.environ["TEKTON_PIPELINE_NAME"] = command.name
        runtime = MagicMock(spec=Runtime, dry_run=False)
        manager = MagicMock(spec=LockManager, logger=MagicMock())
        manager.is_locked.return_value = locked
        manager.get_lock_id.return_value = "private-lock-owner"
        acquired = []

        async def acquire(**kwargs):
            acquired.append(time_ns())
            return MagicMock()

        async def work():
            with trace_stage("protected-work"):
                pass

        manager.lock.side_effect = acquire
        with (
            asyncio.Runner(),
            patch.object(LockManager, "from_lock", return_value=manager),
            patch.object(*pipeline_class) as pipeline,
            patch("pyartcd.jenkins.get_build_path_or_random", return_value="private-lock-id"),
        ):
            pipeline.return_value.run = AsyncMock(side_effect=work)
            result = CliRunner().invoke(
                command, ["--group", "quay-5.1", "--assembly", "stream", *extra_args], obj=runtime
            )
            self.assertEqual(result.exit_code, 0, repr(result.exception))
        return self.sink.get_finished_spans(), acquired

    def test_build_lock_span_ends_before_protected_work(self):
        spans, acquired = self._run_with_locks(build.build_layered_products)
        wait, work, root = spans
        self.assertEqual(wait.name, "wait-for-build-lock")
        self.assertLessEqual(wait.start_time, acquired[0])
        self.assertLessEqual(acquired[0], wait.end_time)
        self.assertLessEqual(wait.end_time, work.start_time)
        self.assertEqual(wait.parent.span_id, root.context.span_id)
        self.assertNotIn("private-lock-id", wait.to_json())
        self.assertNotIn("quay-5.1", wait.to_json())

    def test_scan_times_both_acquisitions_separately(self):
        spans, _ = self._run_with_locks(scan.layered_products_scan)
        self.assertEqual(
            [span.name for span in spans],
            ["wait-for-scan-lock", "wait-for-build-lock", "protected-work", "artcd.layered-products-scan"],
        )
        self.assertLessEqual(spans[0].end_time, spans[1].start_time)
        self.assertLessEqual(spans[1].end_time, spans[2].start_time)

    def test_locked_scan_skips_without_a_wait_span(self):
        spans, acquired = self._run_with_locks(scan.layered_products_scan, locked=True)
        self.assertEqual(acquired, [])
        self.assertEqual([span.name for span in spans], ["artcd.layered-products-scan"])

    def test_ignored_build_lock_has_no_wait_span(self):
        spans, acquired = self._run_with_locks(build.build_layered_products, extra_args=["--ignore-locks"])
        self.assertEqual(acquired, [])
        self.assertEqual([span.name for span in spans], ["protected-work", "artcd.build-layered-products"])

    def test_completed_stage_is_exported_while_next_stage_is_running(self):
        published = Event()
        self.annotate.side_effect = lambda *args, **kwargs: published.set()
        with trace_pipeline("layered-products-scan"):
            with trace_stage("scan-sources"):
                pass
            with trace_stage("check-bundles-and-fbcs"):
                self.assertTrue(published.wait(timeout=5), "no trace link while pipeline was running")
                (stage,) = self.sink.get_finished_spans()
                self.assertEqual(stage.name, "scan-sources")
                self.assertEqual(
                    self.annotate.call_args.args[0],
                    {"art.openshift.io/trace-id": format(stage.context.trace_id, '032x')},
                )

        spans = self.sink.get_finished_spans()
        self.assertEqual(
            [s.name for s in spans], ["scan-sources", "check-bundles-and-fbcs", "artcd.layered-products-scan"]
        )
        root = spans[-1]
        for stage in spans[:-1]:
            self.assertEqual(stage.context.trace_id, root.context.trace_id)
            self.assertEqual(stage.parent.span_id, root.context.span_id)
        self.annotate.assert_called_once()

    def test_trace_is_scoped_and_correlates_with_tekton(self):
        with trace_pipeline("layered-products-scan"):
            with trace_stage("scan-sources"):
                with trace.get_tracer("exec").start_as_current_span("exec.git") as span:
                    span.set_attribute("param.cmd", "must-not-export")
        self.exporter.assert_called_once_with(endpoint="http://collector:4317", timeout=2)
        stage, root = self.sink.get_finished_spans()
        self.assertEqual(stage.name, "scan-sources")
        self.assertEqual(stage.parent.span_id, root.context.span_id)
        self.assertEqual(root.name, "artcd.layered-products-scan")
        self.assertEqual(root.resource.attributes["tekton.pipelinerun.uid"], "uid-123")
        self.assertEqual(root.resource.attributes["tekton.pipelinerun.name"], "run-123")
        self.assertEqual(root.resource.attributes["tekton.taskrun.name"], "run-123-scan")
        self.assertEqual(root.resource.attributes["k8s.namespace.name"], "art-quay-tenant")
        self.assertEqual(root.resource.attributes["k8s.pod.name"], "run-123-scan-pod")
        self.assertNotIn("must-not-export", root.to_json() + stage.to_json())
        self.annotate.assert_called_once_with(
            {"art.openshift.io/trace-id": format(root.context.trace_id, '032x')}, strict=True
        )

    def test_failure_propagates_without_exception_text(self):
        os.environ["TEKTON_PIPELINE_NAME"] = "build-layered-products"
        with self.assertRaisesRegex(ValueError, "private"):
            with trace_pipeline("build-layered-products"), trace_stage("rebase"):
                raise ValueError("private")
        for span in self.sink.get_finished_spans():
            self.assertEqual(span.status.status_code, trace.StatusCode.ERROR)
            self.assertNotIn("private", span.to_json())
        self.assertEqual(len(self.sink.get_finished_spans()), 2)

    def test_unconfigured_or_mismatched_runs_do_not_export(self):
        for key, value in [
            ("TASKRUN_NAMESPACE", "art-acm-tenant"),
            ("TEKTON_PIPELINE_NAME", "olm-bundle-konflux"),
            ("TEKTON_PIPELINERUN_UID", ""),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", ""),
        ]:
            with self.subTest(key=key), patch.dict(os.environ, {key: value}):
                with trace_pipeline("layered-products-scan"), trace_stage("scan-sources"):
                    pass
        self.exporter.assert_not_called()
        self.annotate.assert_not_called()

    def test_unavailable_exporter_does_not_break_pipeline(self):
        self.exporter.side_effect = RuntimeError("unavailable")
        with trace_pipeline("layered-products-scan"), trace_stage("scan-sources"):
            pass
        self.annotate.assert_not_called()

    def test_rejected_batch_does_not_publish_a_link(self):
        self.sink.shutdown()
        with trace_pipeline("layered-products-scan"), trace_stage("scan-sources"):
            pass
        self.annotate.assert_not_called()

    def test_shutdown_error_preserves_original_pipeline_failure(self):
        with patch.object(self.sink, 'shutdown', side_effect=RuntimeError('shutdown failed')):
            with self.assertRaisesRegex(ValueError, 'pipeline failed'), trace_pipeline("layered-products-scan"):
                raise ValueError('pipeline failed')

    def test_annotation_failure_is_retried_without_reexporting_stages(self):
        attempted = Event()

        def publish(*args, **kwargs):
            if not attempted.is_set():
                attempted.set()
                raise RuntimeError("temporary annotation failure")

        self.annotate.side_effect = publish
        with trace_pipeline("layered-products-scan"):
            with trace_stage("scan-sources"):
                pass
            self.assertTrue(attempted.wait(timeout=5))
        self.assertEqual(self.annotate.call_count, 2)
        self.assertEqual(self.annotate.call_args_list[0], self.annotate.call_args_list[1])
        self.assertEqual(
            [s.name for s in self.sink.get_finished_spans()], ["scan-sources", "artcd.layered-products-scan"]
        )
