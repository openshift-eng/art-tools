# Build a unified layered-product FBC

For bundle channel membership, package defaults, rewire/repair controls, and
their current merger limitations, see
[OLM catalog and channel policies](../../docs/olm-catalog-policies.md).

Prepare each named Quay assembly with `prepare-release-lp --unified-fbc` first.
That mode records successful per-operator FBCs in
`releases.<assembly>.assembly.group.fbc_builds`, keyed by OCP target, and creates
only the operand/bundle image shipment. FBC records include immutable pullspecs
and the effective operand pins used during preparation.

The unified job accepts full assembly versions and discovers their OCP targets:

```sh
artcd --working-dir=/tmp/artcd lp-unified-fbc --product=quay \
  --assembly=3.18.5 --assembly=3.17.9
```

ARTCD derives `quay-3.18` and `quay-3.17`, snapshots each branch once, and
reads the named assembly and its effective `OCP_TARGET_VERSIONS` at that exact
revision. It builds one unified catalog for every target in the union, using
only the assemblies that support that target. All expected target records and
successful source-build records are checked before starting a build. Missing
assemblies, missing target records, stale pins, and duplicate group selections
fail rather than falling back to latest builds.

Use optional `--ocp-target-version=4.22` to build only that target. It can exclude
assemblies that do not support 4.22, but fails if none support it. Explicit
`--fbc-build` inputs still require an OCP target. A custom `--fbc-branch` can infer
its single target from committed provenance when the option is omitted.

Targets run with separate working directories, output files, source selections,
and locks. Up to eight targets build concurrently by default. Use
`--max-concurrent-targets=N` to adjust the limit, or set it to `1` for serial
execution to bound catalog-rendering memory. Production catalogs are streamed as
JSON from a temporary file and only complete blobs for the selected packages are
retained. The Tekton job uses this code default without exposing a
concurrency parameter; the CLI override remains available for local use.
Assembly names and snapshot
revisions are committed in each output's provenance; group configuration reads
use those same source snapshots. If one build fails, other targets finish and
successful outputs are retained. The job writes an aggregate JSON report keyed
by target and then fails overall when any target failed. A filtered assembly run
uses this same aggregate result format. Custom-branch and legacy explicit-build
CLI invocations retain their existing single-target JSON format.

Assembly mode cannot be combined with explicit `--fbc-build`, `--fbc-branch`, or
`--skip-rebase`. The GitLab pipeline takes comma-separated `assemblies`; its
optional `ocp-target-version` defaults to empty. It publishes a bounded
`build-results` status/NVR map and prints full per-target pullspecs, build URLs,
provenance URLs, selected assemblies, and failures in the task log, even if the
job exits unsuccessfully. Oversized Tekton summaries omit NVRs or report totals;
the full report remains in the log and local output file.

For fork runs, preparation's `--build-data-repo-url` and the unified job's
`--data-path` must point at the repository receiving the recorded FBCs. See the
[complete fork configuration example](../../pyartcd/README.md#preparing-inputs-for-unified-layered-product-catalogs).

The explicit-build CLI below remains available for existing callers. Custom
`--fbc-branch` builds still accept no source inputs and use committed provenance.

`artcd lp-unified-fbc` combines explicit FBC builds for one or more operators and
one OCP target. Source groups are inferred from the explicit build records; no group
parameter or new ocp-build-data groups are required.

```sh
artcd --working-dir=/tmp/artcd lp-unified-fbc \
  --ocp-target-version=5.0 \
  --fbc-build=quay-operator-fbc-3.18.2-<release>.ocp5.0 \
  --fbc-build=quay-operator-fbc-3.19.1-<release>.ocp5.0 \
  --fbc-build=container-security-operator-fbc-3.18.2-<release>.ocp5.0 \
  --fbc-build=quay-bridge-operator-fbc-3.19.1-<release>.ocp5.0 \
  --output-file=/tmp/artcd/unified-fbc.json
```

Repeat `--fbc-build` for every operator and source version to include. Each value can
be an FBC NVR or image pullspec. Pullspecs must match the successful build record.
All source groups must belong to the same product and support the target in their
existing `OCP_TARGET_VERSIONS`. ARTCD selects the first source group in sorted
order for internal Doozer configuration. Optional `--product` restricts inputs to
a specific product (the Quay task supplies `--product=quay`). Build data is read
from `--data-path`, which defaults to the production repository; every inspected
source revision is saved.

All input FBCs must match the specified OCP target. Run the command separately for
each target with that target's source builds. Explicit inputs define the included
operators and versions; operators are not discovered automatically and do not need
to appear in every source group. Every invocation replaces the combined catalog
for that product and target, so include all operators intended for that output.

Build architectures come from `konflux.arches` on the target's `openshift-MAJOR.MINOR`
branch in the same build-data repository. OpenShift 4.12 and 4.13 build only for
`x86_64`. The list is resolved once during preparation and used for build submission
and all database outcomes. Missing or invalid target configuration fails preparation,
including dry runs.

The job reads bundle metadata to identify each input's package and updated
channels. It preserves the current production history for each selected package,
applies each selected channel, and emits shared objects once. Other channels
carried by the input's historical snapshot are ignored. Two inputs owning the
same package/channel, conflicting published objects, removed production entries, and
ambiguous default channels cause the build to fail. The production index must
exist. This command does not create a complete replacement operator index;
its fragment contains only the selected operator packages. Different operators can
use the same channel name; default channels are resolved independently per package.

The generated source stores each package at `catalog/<package>/catalog.yaml`.
The image preserves this layout at `/configs/<package>/catalog.yaml`, as required
by the release pipeline's `validate-fbc` task.

Each input must contain exactly its source bundle's operator package. The selected CSV name is read
from the actual bundle image, rather than the database's `bundle_csv_name`, which
can come from an outdated package YAML. That CSV must exist as an `olm.bundle`
for that package and appear in every declared channel. Its name is saved in provenance.

The output application uses the product's configured `build_data_group_prefix`,
falling back to the product name when no override exists: `coo-fbc-unified` for
`cluster-observability-operator`, and unchanged `quay-fbc-unified` and
`mta-fbc-unified` names for Quay and MTA. The same prefix names the unified NVR,
components, and default source branches. Canonical product identity in validation,
provenance, tenant resolution, and locks remains unchanged. Per-stream FBC naming
is unaffected. Existing sources using a former long unified name do not
automatically migrate; skip-rebase metadata must match the current output name.
All OCP targets share this application, with a separate component per target,
such as `quay-fbc-unified-4-15`. This naming also applies to single-operator inputs.
The OCP 4.22 source branch is `art-quay-fbc-unified-4-22`. Successful builds receive a
unique `quay-fbc-unified-4.22-<timestamp>.ocp4.22` NVR.
Database records and ART name labels use `quay-fbc-unified`;
records retain the existing execution group, `stream` assembly, and all source bundle NVRs.
The output image defaults to `quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc`,
matching existing FBC builds. The Konflux execution namespace remains product-specific.
Existing operator-specific applications, components, and branches are left untouched;
new builds use the product-wide resources. When a new build is required, catalog
files are regenerated, including removal of packages omitted from the new selection.
Before staging or production release, update release configuration that references
an operator-specific application to use the product-wide application instead.

The JSON result includes `nvr`, digest-pinned `pullspec`, `build_url`,
`provenance_url`, `dry_run`, and the complete `provenance`. The source repository
stores `unified-provenance.json`, including a sorted `operators` list of package names
(replacing the singular `operator` field), input digests, source groups and their
build-data revisions, channel ownership, and production baseline digest.

Before rendering the production catalog, each target searches up to 100 recent
successful unified build records and reads their committed provenance. A build
is reused only when its complete FBC NVR/pullspec set, production-index digest,
target architectures, source configuration, and assembly provenance match.
Shipment image pins must also match when requested. Input ordering does not
matter, but an added, missing, or changed FBC input rebuilds that target. Output
images are inspected directly in the registry without metadata caches for every
target architecture and must have the recorded digest and ART identity labels.
Missing or unreadable provenance and unavailable
outputs fall back to a new build. No DB schema changes are needed.

Each native Konflux build attempt records its generation mode, template, and
effective skipped checks/tasks in the `art.openshift.io/unified-fbc-build`
annotation. Reuse requires a successful PipelineRun with this evidence showing
normal catalog generation and no skipped checks (including FIPS) or tasks.
Existing-source builds remain ineligible even if they retain a generated
catalog's provenance. Older or pruned PipelineRuns whose execution settings
cannot be verified are rebuilt. The first build after this change records the
evidence needed for later reuse.

The task log reports an OCP target plan of `Reuse <NVR>` or `Build (<reason>)`.
Results include `reused`; fresh results also include `reuse_reason`. Reused
outputs keep their original NVR, source commit, pullspec, and build URL and are
passed through the existing shipment validation alongside new builds. Reuse is
checked under ARTCD's existing product/target lock. Custom source-branch builds
and explicit check/task/template overrides continue to build afresh.

Set the job's `force-rebuild=true` or pass `--force-rebuild` to ARTCD or Doozer
to rebuild every selected target without checking for reusable unified outputs.
The default is false. This option preserves normal input validation, catalog
generation, build checks, and shipment validation. With `--dry-run`, it previews
fresh builds without launching them.

For local inspection, use the global `artcd --dry-run` flag. It renders and
validates the catalog and generates local source files without pushing sources,
creating Konflux resources, or writing build records. Registry, build-data, and
GitHub read access plus `opm` are still required. Dry runs use the same reuse
decision and return existing artifact metadata when a match is found; planned
new builds have null `pullspec`, `build_url`, and `provenance_url` fields.

The Doozer entry point is `beta:fbc:merge-layered`, with `--major-minor` for the
OCP target and the same repeatable `--fbc-build` inputs. Direct Doozer use still
requires an existing source `--group` for runtime configuration; ARTCD infers it
automatically. Use ARTCD for normal invocations: its product/OCP lock serializes
source pushes and builds across
execution groups. Direct Doozer invocations require equivalent serialization.

Use the existing product kubeconfig and registry credentials (`QUAY_AUTH_FILE`),
GitHub App credentials, and build-database credentials. Overrides include
`--fbc-repo`, `--image-repo`, `--plr-template`, `--skip-checks`, and repeatable
`--skip-task`. ARTCD exposes `--kubeconfig`; Doozer exposes
`--konflux-kubeconfig`, `--konflux-context`, and `--konflux-namespace`.

### Build an existing source branch

Pass `--skip-rebase` to ARTCD or Doozer to build the current remote unified FBC
branch, for example `art-quay-fbc-unified-4-21` for Quay targeting OCP 4.21.
This supports rebuilding after manual catalog fixes committed to that branch.
Without the flag, sources are regenerated as before.

Pass `--fbc-branch=codex/art-quay-fbc-unified-prod-4-22` to select a custom
existing branch in `--fbc-repo`. This automatically implies `--skip-rebase` in
both ARTCD and Doozer. Omitting it preserves the standard branch name. A custom
branch is never created or rebased: it must already exist remotely, and the
freshly fetched commit is used for the build and recorded in provenance URLs.

The flag skips input catalog rendering, production baseline merging, source
generation, commits and pushes. It uses a fresh checkout and builds that exact
commit, preserving the Dockerfile, catalogs, mirror sets and provenance. The NVR,
release and source bundle NVRs come from the committed Dockerfile and provenance;
rebuilding reuses the existing NVR and image tag. The branch must already contain
consistent unified FBC metadata for the requested product, target and execution
group, and its committed catalog must pass `opm validate`. Missing branches,
mismatched metadata, and malformed catalogs fail before a build starts.

Production snapshots can have an empty provenance `inputs` list and empty
`__doozer_bundle_nvrs` when `source_type` is `production-index-only` or
`production-index-with-manual-fixes` and `production_index` is recorded. Such
builds record no selected source bundle NVRs. Product, target, execution group,
NVR, and Dockerfile/provenance consistency checks still apply.

With `--fbc-branch`, `--fbc-build` inputs can be omitted. ARTCD reads
`execution_group`, `product`, and `ocp_target_version` from that branch's committed
`unified-provenance.json`, validates them, and loads the execution group's existing
build configuration. No source-build database lookup is needed. Missing or
inconsistent provenance fails before a build starts.

When build inputs are supplied, ARTCD continues inferring the group from their
records; use inputs from the same execution group as the committed branch.
`--skip-rebase` without a custom branch still requires build inputs. The committed
branch determines catalog content; supplied images are not re-rendered in this
mode. The existing product/target lock, architecture lookup, build retries and
result recording still apply.
Combining `--skip-rebase` with `--dry-run` checks the branch and metadata without
starting Konflux builds or writing database records. It also runs `opm validate`
against the committed catalog.

This command builds the unified fragment. Shipment generation and production
release orchestration are separate work. A fragment reflects its recorded
production baseline; independently releasing older fragments later can still
replace newer package content.

## Validation

Run the new merge/backend tests and existing FBC tests, then the ARTCD tests
in a separate pytest invocation (the projects share the `tests` package name):

```sh
pytest -q doozer/tests/backend/test_konflux_fbc_merge.py \
  doozer/tests/backend/test_konflux_fbc.py doozer/tests/cli/test_fbc.py \
  doozer/tests/cli/test_fbc_merge.py doozer/tests/test_opm.py
pytest -q pyartcd/tests/pipelines/test_merge_layered_fbc.py \
  pyartcd/tests/pipelines/test_merge_layered_fbc_assemblies.py
pytest -q artcommon/tests/test_git_input_validation.py
```

For group inference, cover NVR and pullspec inputs from multiple groups, input
order independence, mixed products, unsupported targets, and missing build records.
Before production use, run a dry run with real Quay inputs, then a staging build.
Run the release pipeline's `validate-fbc` task against the staging image to check
the package directory layout. Supply three operators across multiple source groups
and inspect the rendered catalogs to confirm that all selected packages, minor-version
updates, and existing production channels survive. No release is
triggered by this job.
