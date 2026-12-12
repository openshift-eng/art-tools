# Artcommon

Common package used by Doozer, Elliott, pyartcd

## ART PipelineRun component reporting

`artcommonlib.pipeline_report` publishes version 1 JSON component build annotations only when `TASKRUN_NAME`, `TASKRUN_NAMESPACE`, and `TEKTON_PIPELINERUN_NAME` identify an ART Tekton invocation. It uses the ART cluster's `oc` credentials; Konflux clients retain their separate credentials. Reporting errors are nonfatal, with bounded command timeouts and a retry cooldown.

Each component uses `art.openshift.io/component-build-<sha256(type:name)[:20]>`. Its report contains `version`, `type` (`image`, `bundle`, `fbc`), `name` (distgit key), `displayName`, `status`, `reason`, `pipelineRuns`, and `updatedAt`. Each build attempt records its name, namespace, URL, attempt number, native build status, and reason. Attempt numbers increase across Doozer invocations for the same component, and updates to an existing PipelineRun retain their recorded number. The latest native build attempt determines the component's build result. The optional `checks` array records Conforma, custom ITS, and eligible base-image releases separately on each attempt and on the current component report. Preparation failures before a new build are Failed; any earlier build links remain visible but do not hide the new failure. Reused, skipped, and dry-run builds remain distinct from successful builds triggered by this ART run.

The optional `currentAttempt` is reset to null when an invocation starts or a direct no-build outcome is recorded, keeping earlier builds distinct from current work. `blockedBy` records failed parent-image names and is cleared with current-work metadata. `releaseRequired` is recorded separately on the component and each attempt: true for a required release, false when not required, and null or absent when unknown. Applicability is determined from the release label independently of other Dockerfile validation. Required release checks are declared before building and remain attached to each retry; embargoed images do not require release.

Parallel components patch separate annotation keys. `art.openshift.io/component-report` records schema version, partial reporting, and reasons for skips or capacity limits. Reports reserve annotation space and stop publishing oversized updates while retaining earlier links. The UI treats unfinished build results as Unknown after ART completion.

Testing plan: run the shared reporter and affected Doozer/pyartcd suites plus the UI suites in its separate PR. After deployment, inspect fresh successful and failed image, bundle, and FBC builds, all retry links across repeated invocations, preparation failures after earlier successful builds, marker preservation and safe reporting warnings, reused/skipped builds, dry runs, archived runs, rebuild isolation, and reporting/capacity failures. Confirm post-build EC, ITS, or release failures leave a successful native build result intact. Existing runs are not backfilled.


## Firestore event copies

ART writes build, bundle, FBC, and TaskRun records to BigQuery first, then attempts
an insert into the matching collection in `openshift-art/art-builds-firestore`
(Enterprise MongoDB API, `nam5`). BigQuery remains the authoritative ledger.
TaskRun rows rejected by BigQuery are not copied. Reads still use BigQuery.

The writer uses the existing Application Default Credentials, including
`GOOGLE_APPLICATION_CREDENTIALS`, through a refreshable MongoDB OIDC callback.
Firestore errors are warnings and do not fail the pipeline. Requests have a
five-second client budget; there is no application retry or durable delivery queue.
Failed copies may need backfilling from BigQuery. Set `ART_FIRESTORE_ENABLED=false`
to disable copies without changing BigQuery writes.

Timestamps are stored as BSON Dates. The existing 180-day TTL policies use
`ingestion_time` for builds/bundles/FBCs and `capture_time` for TaskRuns. Event
`record_id` values identify build documents; TaskRun IDs hash the snapshot so tasks
sharing a build ID do not overwrite one another. Duplicate deliveries are ignored.
No external team API is enabled by this change.

After deployment, verify new records from each collection using ART's Jenkins
service account, including pending/final events and nested TaskRun containers.
Confirm an unavailable Firestore endpoint produces warnings while BigQuery writes
and the pipeline still succeed. Unit tests mock both services and cover ordering,
partial BigQuery rejection, authentication refresh, BSON types, and failure isolation.

## Overlay assembly rollout controls

OpenShift groups reserve two independent controls in `group.yml`:

```yaml
overlay_assemblies:
  enabled: false
  public_source_enabled: false
```

Both controls default to false. `get_overlay_assembly_config(group, group_config)`
validates the controls for schedulers and directly invoked pipelines. Its
`require_enabled()` method guards overlay execution. Strings and other non-boolean
values are rejected, and assemblies cannot change their group's rollout controls.
Enabled controls are restricted to OpenShift groups.

| enabled | public_source_enabled | Rollout stage |
| --- | --- | --- |
| false | false | Existing embargo workflow |
| true | false | Overlay pilot alongside existing stream source behavior |
| true | true | Overlays and normal builds from public sources |
| false | true | Overlay execution stopped; normal builds still use public sources |

Doozer overlay scan, rebase/build, and payload entry points enforce the group gate,
per-overlay activation, and restricted Jira checks. The public-source control changes
source fetching and origin-based visibility together. Disabling overlay execution
does not delete resources or change normal source selection.

See [the overlay workflow](../docs/overlay-assemblies.md) for assembly configuration,
runner prerequisites, and the code path through private ImageStream sync. Named
release generation, release regression protection, source publication, and teardown
remain separate work; the rollout controls must stay disabled until the pilot's
prerequisites are configured and reviewed.

The initial test group is `openshift-4.12`. Land the controls disabled, enable the
overlay pilot after its implementation is ready, then cut normal builds over to
public source separately. Each job reads overlay definitions and pins from the
selected group and revision of `releases.yml`.
