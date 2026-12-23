"""Opt-in Tekton stage traces. Never export CLI arguments or exception details."""

import logging
import os
from contextlib import contextmanager
from contextvars import ContextVar

from opentelemetry import trace
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExporter, SpanExportResult

from pyartcd import tekton

logger = logging.getLogger(__name__)
_active = ContextVar("lp_trace", default=None)


class _PipelineRunExporter(SpanExporter):
    """Publish the trace ID once, on the first successful background export."""

    def __init__(self, exporter: SpanExporter):
        self.exporter = exporter
        self.annotated = False

    def export(self, spans):
        result = self.exporter.export(spans)
        if spans and result == SpanExportResult.SUCCESS and not self.annotated:
            trace_id = trace.format_trace_id(spans[0].context.trace_id)
            try:
                tekton.annotate_current_pipelinerun({"art.openshift.io/trace-id": trace_id}, strict=True)
                self.annotated = True
            except Exception:
                logger.warning("Could not annotate PipelineRun with LP trace ID")
        return result

    def shutdown(self):
        self.exporter.shutdown()


@contextmanager
def _span(tracer, name, parent):
    with tracer.start_span(name, context=parent, record_exception=False, set_status_on_exception=False) as span:
        try:
            yield span
        except BaseException:
            span.set_status(trace.StatusCode.ERROR)
            raise


@contextmanager
def trace_stage(name):
    active = _active.get()
    if active is None:
        yield
        return
    tracer, parent = active
    with _span(tracer, name, parent):
        yield


@contextmanager
def trace_pipeline(pipeline):
    endpoint = os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT")
    identifiers = {
        "k8s.namespace.name": os.getenv("TASKRUN_NAMESPACE"),
        "k8s.pod.name": os.getenv("TEKTON_POD_NAME"),
        "tekton.pipeline.name": os.getenv("TEKTON_PIPELINE_NAME"),
        "tekton.pipelinerun.uid": os.getenv("TEKTON_PIPELINERUN_UID"),
        "tekton.pipelinerun.name": os.getenv("TEKTON_PIPELINERUN_NAME"),
        "tekton.taskrun.name": os.getenv("TASKRUN_NAME"),
    }
    if (
        not endpoint
        or not all(identifiers.values())
        or identifiers["k8s.namespace.name"] != "art-quay-tenant"
        or identifiers["tekton.pipeline.name"] != pipeline
    ):
        yield
        return

    # A private provider keeps exec.* spans and ambient resource attributes out of
    # the pilot. Only explicitly named stages and the root use this provider.
    try:
        provider = TracerProvider(resource=Resource({"service.name": "pyartcd", **identifiers}), shutdown_on_exit=False)
        exporter = _PipelineRunExporter(OTLPSpanExporter(endpoint=endpoint, timeout=2))
        provider.add_span_processor(BatchSpanProcessor(exporter, schedule_delay_millis=1000))
        tracer = provider.get_tracer(__name__)
    except Exception:
        logger.warning("Could not initialize LP tracing")
        yield
        return

    try:
        with _span(tracer, f"artcd.{pipeline}", Context()) as root:
            token = _active.set((tracer, trace.set_span_in_context(root, Context())))
            try:
                yield
            finally:
                _active.reset(token)
    finally:
        try:
            # Shutdown drains the final batch, including the root, and closes the exporter.
            provider.shutdown()
        except Exception:
            logger.warning("Could not shut down LP tracing")
