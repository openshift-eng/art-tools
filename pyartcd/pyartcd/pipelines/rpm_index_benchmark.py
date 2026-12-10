"""Temporary paired dry-run harness for the Jenkins ART_TOOLS_COMMIT override."""

import json
import os
import shutil
import time
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml
from artcommonlib import exectools


def _report(path):
    report = yaml.safe_load(path.read_text(encoding='utf-8'))
    for group in report.get('assembly_issues', {}).values():
        group.sort(key=lambda issue: json.dumps(issue, sort_keys=True))
    return report


async def benchmark_rpm_index(command, artifacts_dir, logger):
    artifacts = Path(artifacts_dir).absolute()
    artifacts.mkdir(exist_ok=True)
    metrics = {}
    inputs = {}
    revisions = {}
    konflux_cutoff = datetime.now(timezone.utc).isoformat()
    with TemporaryDirectory(prefix='rpm-index-', dir=Path.cwd()) as temporary:
        root = Path(temporary)
        for variant, mode in (('baseline', 'prime'), ('indexed', 'reuse')):
            output = root / variant
            receipt = artifacts / f'{variant}-rpm-revisions.jsonl'
            receipt.write_text('', encoding='utf-8')
            env = dict(
                os.environ,
                DOOZER_RPM_INDEX_DIR=str(root / 'index'),
                DOOZER_RPM_INDEX_MODE=mode,
                DOOZER_RPM_INDEX_RECEIPT=str(receipt),
                DOOZER_RPM_INDEX_KONFLUX_CUTOFF=konflux_cutoff,
                # Legacy RPM lookups choose the first candidate when EVRs tie.
                # Give both child processes the same hash order for their sets.
                PYTHONHASHSEED='0',
            )
            cmd = [
                f'--working-dir={root / (variant + "-working")}'
                if arg.startswith('--working-dir=')
                else f'--output-dir={output}'
                if arg.startswith('--output-dir=')
                else arg
                for arg in command
            ]
            logger.info('RPM index benchmark: starting %s', variant)
            start = time.monotonic()
            status = await exectools.cmd_assert_async(cmd, check=False, env=env)
            elapsed = round(time.monotonic() - start, 2)
            logger.info('RPM index benchmark: %s took %.2fs, Doozer status %s', variant, elapsed, status)
            for basename in ('assembly-report.yaml', 'rpm-index-inputs.json'):
                if (output / basename).exists():
                    shutil.copyfile(output / basename, artifacts / f'{variant}-{basename}')
            metadata = [json.loads(line) for line in receipt.read_text(encoding='utf-8').splitlines()]
            hits = sum(entry.pop('cache_hit') for entry in metadata)
            revisions[variant] = sorted(json.dumps(entry, sort_keys=True) for entry in metadata)
            input_file = artifacts / f'{variant}-rpm-index-inputs.json'
            inputs[variant] = json.loads(input_file.read_text(encoding='utf-8')) if input_file.exists() else {}
            metrics[variant] = {
                'doozer_seconds': elapsed,
                'validation_seconds': inputs[variant].pop('validation_seconds', None),
                'returncode': status,
                'repo_loads': len(metadata),
                'cache_hits': hits,
            }

    baseline = artifacts / 'baseline-assembly-report.yaml'
    indexed = artifacts / 'indexed-assembly-report.yaml'
    metrics.update(
        konflux_cutoff=konflux_cutoff,
        reports_match=baseline.exists() and indexed.exists() and _report(baseline) == _report(indexed),
        identical_report_bytes=baseline.exists() and indexed.exists() and baseline.read_bytes() == indexed.read_bytes(),
        build_inputs_match=bool(inputs['baseline']) and inputs['baseline'] == inputs['indexed'],
        repo_revisions_match=bool(revisions['baseline']) and revisions['baseline'] == revisions['indexed'],
    )
    result = json.dumps(metrics, sort_keys=True)
    (artifacts / 'rpm-index-benchmark.json').write_text(result + '\n', encoding='utf-8')
    logger.info('RPM index benchmark result: %s', result)
    if (
        not all(metrics[key] for key in ('reports_match', 'build_inputs_match', 'repo_revisions_match'))
        or metrics['baseline']['returncode'] != metrics['indexed']['returncode']
        or metrics['baseline']['validation_seconds'] is None
        or metrics['indexed']['validation_seconds'] is None
        or not metrics['indexed']['cache_hits']
    ):
        raise RuntimeError('RPM index benchmark failed to verify parity and cache reuse; see archived artifacts')
