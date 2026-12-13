"""Shared PipelineRun list summaries, separate from calculated build health."""

from math import ceil

from .health_shared import SharedHealthCache

RUN_FIELDS = (
    "metadata.name",
    "metadata.uid",
    "metadata.namespace",
    "metadata.creationTimestamp",
    "metadata.labels",
    "metadata.annotations",
    "spec.pipelineRef",
    "status.conditions",
    "status.startTime",
    "status.completionTime",
)
TENANT_CONCURRENCY = 4
TENANT_TIMEOUT = 90


class SharedRunCache(SharedHealthCache):
    table = "pipeline_run_snapshots"
    lock = 4182076303
    decode = staticmethod(lambda payload: {"items": payload})

    @property
    def collection_timeout(self):
        return ceil(len(self.namespaces) / TENANT_CONCURRENCY) * TENANT_TIMEOUT + 10
