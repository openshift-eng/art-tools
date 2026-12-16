## Doozer

[![PyPI version](https://badge.fury.io/py/rh-doozer.svg)](https://badge.fury.io/py/rh-doozer)
[![codecov](https://codecov.io/gh/openshift/doozer/branch/master/graph/badge.svg)](https://codecov.io/gh/openshift/doozer)

Doozer is a build management utility that currently has the capability to build RPMs and Container Images via OSBS/Brew

## Deployment

_**Note**: This is for running the full, local python `doozer` client, not the containerized version. This requires other dependencies discussed in the [Installation doc](Installation.md)._

For local development pull the code and run:

`pip3 install --user -e .`

For new releases, Jenkins is already setup and deployment to PyPi is easy:

- Bump the version in `./doozerlib/VERSION`
- Push the change to `master`
- Create a new GitHub release: https://github.com/openshift-eng/doozer/releases/new

That's it. Jenkins will do the rest automatically.


## Installation

If you just want to use `doozer` checkout the [container usage doc](Container.md).

If you need to develop for doozer checkout the full [installation doc](Installation.md).

## License

Most of doozer is released under [Apache License 2.0][], except [doozerlib/dotconfig.py][] and
[doozerlib/gitdata.py][], which are embedded copies of [dotconfig][] and [gitdata][] projects
respectively, therefore those two files are released under [LGPL v3][].

## Usage

Checkout the [Usage doc](Usage.md)

### Konflux scan-sources build invalidation

`beta:config:konflux:scan-sources` marks images and ART-managed RPMs for rebuild
when their latest successful build started before `2026-11-16T00:00:00Z`.
This is a fixed cutoff, so a successful build started at or after that time
satisfies the requirement. Builds with no recorded start time are also rebuilt
because their freshness cannot be verified. Existing component filters, image
descendant propagation, RPM target selection, and failed-build retry delays apply.
Images with an `is:` pin are excluded from automatic cutoff rebuilds. A stale
pin is reported in scan issues and logs so it can be updated or removed manually.

Use `--rebuild-before YYYY-MM-DD` to override the cutoff (midnight UTC), or pass
an ISO timestamp with a timezone, such as `2026-11-16T09:00:00-05:00`.
The OCP `artcd beta:konflux:ocp4-scan` and `artcd layered-products-scan` pipelines
use Doozer's default cutoff automatically and accept the same optional override.
No build-data configuration is required. RHCOS detection and legacy Brew
scan-sources are unchanged.

### Build-time Konflux verification eligibility

An image's ocp-build-data YAML can override whether build-time Enterprise
Contract (EC) verification and configured custom IntegrationTestScenarios run.
For example, this enables them without making the image eligible for a release:

```yaml
for_release: false
konflux:
  its:
    enabled: true
```

When `konflux.its.enabled` is absent, `for_release` determines eligibility.
Setting it to `true` enables both checks even with `for_release: false`; setting
it to `false` disables both checks even with `for_release: true`. This is an
image-level setting and is not inherited from group configuration. Both checks
still require a successful build and a definitive digest pullspec. EC still
requires a policy for the current lifecycle
and a non-OKD variant, and uses the existing policy and effective time. Custom ITS
still require configured scenarios. `--skip-ec-verify` and `--skip-custom-its`
take precedence independently. EC or blocking custom ITS failures still fail the
build with `ITS_ERROR`; optional custom scenarios retain their existing behavior.

This option does not affect Elliott
release/advisory discovery, payload selection, assembly selection, base-only
invariants, delivery configuration requirements, or task-bundle rebuild scans.

### MintMaker

`konflux.mintmaker` opts a group or an image into Konflux MintMaker dependency
updates. Set it in `group.yml` or in an image configuration file. The image
value wins, including `false`. When the key is absent, MintMaker stays disabled.

```yaml
# group.yml
konflux:
  mintmaker: true

# images/example-image.yml
konflux:
  mintmaker: false
```

`doozer mintmaker:sync` keeps one Konflux Application, `mintmaker-<application>`,
and one Component per public repository and branch. The Component name uses the
`mintmaker-` prefix and points at that image's `public_upstream_url` and
`public_upstream_branch`. Images that share a repository and branch share that
Component. The command reads every image in the group, so removing an image
deletes its Component only when no other image still uses the same repository
and branch. `--images` does not limit the reconciliation. The build Component
stays unchanged.

Layered product builds run `mintmaker:sync` once at the end of the job, after
rebase and image builds, including when those steps fail.

### Post-build ITS log storage

Doozer captures all available container logs for post-build Conforma runs on
images, bundles, and FBCs, and for configured custom IntegrationTestScenarios.
Successful runs are included because warnings do not fail an ITS. This includes
successful report steps such as `step-report-json` and `step-summary`; their
output is preserved verbatim for later processing.

ITS tasks use the existing BigQuery `taskruns` table and Firestore `taskruns`
collection, with logs in `containers[].log_output`. Each row retains the ITS
PipelineRun and TaskRun identifiers and links to the owning build's `build_id`
and final `record_id`. BigQuery remains authoritative and Firestore copies are
best effort. No schema migration or warning/violation extraction is included.
The ART job log reports separately whether each ITS run's logs were saved to
BigQuery and Firestore, including partial saves and disabled Firestore copying.

Collection reads the available pod logs when verification finishes or stops
waiting. Missing logs or storage errors are reported without changing the
verification outcome; unfinished runs may have only partial logs. Dry runs do
not collect or persist ITS logs. Image build log collection remains limited to
failed containers.

[Apache License 2.0]: https://github.com/openshift-eng/doozer/blob/master/LICENSE
[doozerlib/dotconfig.py]: https://github.com/openshift-eng/doozer/blob/master/doozerlib/dotconfig.py
[doozerlib/gitdata.py]: https://github.com/openshift-eng/doozer/blob/master/doozerlib/gitdata.py
[dotconfig]: https://github.com/adammhaile/dotconfig
[gitdata]: https://github.com/adammhaile/gitdata
[LGPL v3]: https://www.gnu.org/licenses/lgpl-3.0.en.html
