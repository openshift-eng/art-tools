#!/usr/bin/env python3

"""
Run the scheduled Tekton RPM tagger once per OCP version in Jenkins order.

Example:
    artcd schedule-tag-rpms --namespace art-openshift-tenant --job-name tag-rpms-123 --version 4.22
"""

import asyncio
import json
import logging
import re

import click
from artcommonlib import exectools

from pyartcd import tekton
from pyartcd.cli import cli, click_coroutine, pass_runtime
from pyartcd.runtime import Runtime

logger = logging.getLogger(__name__)

STATUS_POLL_RETRIES = 5
STATUS_POLL_BACKOFF_SECONDS = 2
STATUS_POLL_MAX_BACKOFF_SECONDS = 30
VERSION_PATTERN = re.compile(r'[45]\.(?:0|[1-9]\d?)', flags=re.ASCII)


async def _wait_for_terminal_run(namespace: str, run_name: str) -> bool:
    """
    Wait for Tekton to report a terminal condition and return whether it succeeded.

    Transient status-read failures are retried with bounded exponential backoff. If the
    child result is still unknown, raise so the scheduler does not submit another version.
    """
    failures = 0
    while True:
        try:
            _, output, _ = await exectools.cmd_gather_async(
                ['oc', '-n', namespace, '--request-timeout=20s', 'get', 'pipelinerun', run_name, '-o', 'json']
            )
            conditions = json.loads(output).get('status', {}).get('conditions', [])
        except (ChildProcessError, json.JSONDecodeError) as err:
            failures += 1
            if failures > STATUS_POLL_RETRIES:
                raise click.ClickException(
                    f'Unable to determine status of PipelineRun {namespace}/{run_name} '
                    f'after {STATUS_POLL_RETRIES + 1} attempts: {err}'
                ) from err
            delay = min(STATUS_POLL_BACKOFF_SECONDS * 2 ** (failures - 1), STATUS_POLL_MAX_BACKOFF_SECONDS)
            logger.warning(
                'Failed to poll PipelineRun %s/%s (attempt %d/%d): %s; retrying in %ss',
                namespace,
                run_name,
                failures,
                STATUS_POLL_RETRIES + 1,
                err,
                delay,
            )
            await asyncio.sleep(delay)
            continue

        failures = 0
        for condition in conditions:
            if condition['type'] == 'Succeeded' and condition['status'] in ('True', 'False'):
                return condition['status'] == 'True'
        await asyncio.sleep(5)


def _version_key(version: str) -> tuple[int, ...]:
    return tuple(int(part) for part in version.split('.'))


def _normalize_versions(versions: tuple[str, ...]) -> tuple[str, ...]:
    invalid = [version for version in versions if not VERSION_PATTERN.fullmatch(version)]
    if invalid:
        raise click.UsageError(
            f'Invalid OCP version(s): {", ".join(invalid)}. Use major.minor values such as 4.22 or 5.0.'
        )
    return tuple(sorted(set(versions), key=_version_key))


async def _schedule_tag_rpms(runtime: Runtime, versions: tuple[str, ...], namespace: str, job_name: str) -> None:
    """
    Submit one PipelineRun at a time and fail the scheduler after any failed child.
    """
    failed_versions = []
    for version in _normalize_versions(versions):
        if runtime.dry_run:
            runtime.logger.info('[%s] Would submit tag-rpms in %s', version, namespace)
            continue

        run_name = f'{job_name}-{version.replace(".", "-")}'
        await exectools.to_thread(
            tekton.start_pipeline_run,
            'tag-rpms',
            {'version': version, 'dry-run': 'false', 'scheduled': 'true'},
            namespace=namespace,
            run_name=run_name,
            scheduler_job=f'{namespace}/{job_name}',
            pipeline_timeout='20m',
            service_account='pipeline',
        )
        success = await _wait_for_terminal_run(namespace, run_name)
        runtime.logger.info('[%s] %s %s', version, run_name, 'succeeded' if success else 'failed')
        if not success:
            failed_versions.append(version)

    if failed_versions:
        raise click.ClickException(f'tag-rpms failed for {", ".join(failed_versions)}')


@cli.command('schedule-tag-rpms')
@click.option('--version', multiple=True, required=True, help='OCP major.minor version to process')
@click.option(
    '--namespace', envvar='POD_NAMESPACE', required=True, help='Namespace for the scheduler Job and PipelineRuns'
)
@click.option('--job-name', envvar='K8S_JOB_NAME', required=True, help='Scheduler Kubernetes Job name')
@pass_runtime
@click_coroutine
async def schedule_tag_rpms(runtime: Runtime, version: tuple[str, ...], namespace: str, job_name: str) -> None:
    """
    Run the scheduled Tekton tag-rpms pass.
    """
    versions = _normalize_versions(version)
    if len(job_name) > 58:
        raise click.UsageError('Scheduler Job name must be at most 58 characters')
    await _schedule_tag_rpms(runtime, versions, namespace, job_name)
