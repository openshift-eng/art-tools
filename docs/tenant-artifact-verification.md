# Common Layered Product BYOT verification

`konflux.verification_pipeline` is an opt-in group setting selecting the common
pinned Tekton Pipeline in art-config. `KonfluxFbcBuilder.build` calls
`KonfluxClient.verify_artifact` after a fragment FBC publishes its digest and
before writing final SUCCESS. Configured groups use this composition instead of
standalone FBC Conforma. Existing image, bundle and unconfigured FBC behavior is
unchanged.

The common design and ART connection are in
[art-config's connection map](https://gitlab.cee.redhat.com/hybrid-platforms/art/art-config/-/blob/art-26666-tenant-verification/integration-tests/CONNECTIONS.md).
All LPs use the same Conforma → fetch/run upstream tests → aggregate Pipeline.
Product configuration selects existing source, image and named command plan.
No upstream test changes, per-product Tekton Tasks or child PipelineRuns are
required. RHOSDT is an example configuration, not a framework dependency.

```yaml
konflux:
  verification_pipeline:
    url: https://gitlab.cee.redhat.com/hybrid-platforms/art/art-config.git
    revision: FULL_REVIEWED_ART_CONFIG_COMMIT_SHA
    path: integration-tests/pipelines/verify-artifact.yaml
    params:
      TESTS_REPOSITORY: https://github.com/PRODUCT/EXISTING_TESTS.git
      TESTS_REVISION: FULL_REVIEWED_TEST_SOURCE_COMMIT_SHA
      RUNNER_IMAGE: quay.io/PRODUCT/TEST_RUNNER@sha256:REVIEWED_DIGEST
      TEST_CREDENTIALS_SECRET: EXISTING_TEST_ENVIRONMENT_SECRET
      REQUIRE_KUBECONFIG: 'true'
      TEST_PLAN: >-
        [{"name":"e2e","command":["make","integration-test"],"timeout_seconds":7200,"junit_glob":"*.xml"}]
```

The launcher owns `SNAPSHOT`, `POLICY_CONFIGURATION`, `ART_CONFIG_REVISION`,
`EFFECTIVE_TIME` and `SINGLE_COMPONENT`; parameters cannot override them. Names
ending `_REVISION` require full Git SHAs and `_IMAGE` require digest references.
The Snapshot contains the built FBC image@sha256 and rebase source URL/commit.
The common Task verifies the fetched source commit before executing tests and
normalizes command/report results, so existing tests need no Tekton result code.
Runner images provide Git, Python ≥3.9 and product test tools.

All configured checks block. A failed setup skips later checks and fails the
suite. Nonzero exit, timeout, missing/malformed/failing configured JUnit output
or no executed reported tests all fail. Exit-code-only checks are supported when
the existing entrypoint reliably propagates failures. Reports must be written to
the runner's per-check TEST_RESULTS_DIR. Artifact/result environment variables
cannot be replaced by product TEST_ENV values.

Runs use `konflux-integration-runner`, amd64 and ART watcher correlation labels.
The Tekton limit is nine hours, watcher threshold 550 minutes, and local monitoring
limit 560 minutes. ART accepts success only with `Succeeded=True`, one
`verification-status=SUCCESS`, and one valid aggregate `TEST_OUTPUT` with
`result=SUCCESS` and integer `failures=0`. Reporter failures cannot change that.

Failure writes `ITS_ERROR`, retains the FBC digest and aggregate run link in
`ec_pipeline_url`, and stops image rebuild retries. A successful record includes
`verification_pipeline_id`, a SHA256 of Pipeline URL/SHA/path/parameters and policy.
The FBC CLI refuses success reuse without matching proof/link. Historical EC-only
success is not silently accepted as a BYOT pass. No per-test DB columns are added.

## Deployment and environment boundary

Deploy nullable STRING `verification_pipeline_id` in the FBC table before opting
in a group. `KonfluxDb.generate_build_schema()` includes it; old records load with
None and unconfigured writers omit the field to preserve existing insert shape.
These drafts do not run a database migration or enable group configuration.

The first shared runner consumes a prepared test environment using an existing
read-only credential Secret. It does not provision/delete clusters or reproduce
RHOSDT's whole operator-install/dependency workflow. LPs configure an existing
setup entrypoint when available. Shared provisioning and artifact installation
can be added behind this boundary without upstream test changes. Missing required
kubeconfig fails before checks. No RBAC, credential Secret or token mechanism is
created by the framework.

Before activation, validate resolver access, runner tools, matching source/image
pins, prepared environment and report paths; coordinate existing automatic push
ITS migration to avoid duplicate tests. The previous RHOSDT Task-extraction PR185
is closed and is not a dependency. Its existing product Pipelines stay unchanged.

## Rollout limits

This hook covers fragment FBCs. Merged/unified catalogs, images and bundles have
separate connection points and remain follow-ups for the same common framework.
A manual PipelineRun can retest a digest but does not update ART records. The
verification-only ART retry CLI and latest-result/historical-revocation semantics
remain follow-ups; current DB cache selection prefers SUCCESS. A manual pass does
not establish ART candidate eligibility. Existing Conforma-only batch verification
is not a BYOT retry mechanism.

Public test repositories are supported first. Private source authentication,
shared provisioning and durable report publication are extensions. Pinned source
does not freeze external dependencies used by the tests. Webhooks are excluded.
