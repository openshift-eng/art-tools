import json
import os
import subprocess
from pathlib import Path

import pytest

PACKAGES = ('artcommon', 'doozer', 'elliott', 'pyartcd', 'ocp-build-data-validator')


@pytest.mark.subprocess_calls_legit(
    reason='Exercise the parallel shell runner with a local pytest stand-in; no network'
)
@pytest.mark.parametrize('collect_artifacts', [False, True])
@pytest.mark.parametrize('failed_package', ['', 'doozer'])
def test_parallel_runner(tmp_path, collect_artifacts, failed_package):
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    uv = bin_dir / 'uv'
    uv.write_text(
        '''#!/usr/bin/env python3
import json
import os
import sys
from pathlib import Path

args = sys.argv[1:]
package = next(arg.split('/')[0] for arg in args if arg.endswith('/tests/'))
Path(os.environ['INVOCATIONS'], package).write_text(json.dumps(args))
for arg in args:
    if arg.startswith('--junitxml='):
        Path(arg.split('=', 1)[1]).write_text('<testsuites/>')
if package == os.environ['FAILED_PACKAGE']:
    print('FAILED: stand-in failure for ' + package)
    sys.exit(1)
print('1 passed in 0.01s')
'''
    )
    uv.chmod(0o755)
    invocations = tmp_path / 'invocations'
    invocations.mkdir()
    artifacts = tmp_path / 'artifacts with spaces'
    env = dict(os.environ, PATH=f'{bin_dir}{os.pathsep}{os.environ["PATH"]}')
    env.update(INVOCATIONS=str(invocations), FAILED_PACKAGE=failed_package)
    env.pop('ARTIFACT_DIR', None)
    if collect_artifacts:
        env['ARTIFACT_DIR'] = str(artifacts)

    result = subprocess.run(
        ['bash', str(Path(__file__).resolve().parents[2] / 'run-tests-parallel.sh')],
        cwd=tmp_path,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )

    assert result.returncode == (1 if failed_package else 0), result.stdout + result.stderr
    assert {path.name for path in invocations.iterdir()} == set(PACKAGES)
    for package in PACKAGES:
        args = json.loads((invocations / package).read_text())
        expected_args = ['run', 'pytest', '--verbose', '--color=no']
        if collect_artifacts:
            expected_args.append(f'--junitxml={artifacts}/junit-{package}.xml')
            assert (artifacts / f'junit-{package}.xml').is_file()
        expected_args.append(f'{package}/tests/')
        assert args == expected_args
    if failed_package:
        assert f'FAILED: stand-in failure for {failed_package}' in result.stdout
