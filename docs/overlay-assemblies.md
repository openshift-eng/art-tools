# Private OpenShift overlay assemblies

This implementation covers configuration, scan/build selection, and private multi
payload ImageStream sync. It does not release an overlay to customers. Named-release
generation, previous-release continuity checks, post-release source publication,
branch provisioning, and lifecycle cleanup are separate work. Do not use the pilot
for a production release before those safeguards are implemented.

## Rollout

Keep the controls in public `group.yml`, initially disabled:

```yaml
overlay_assemblies:
  enabled: false
  public_source_enabled: false
```

`enabled` admits active overlays. `public_source_enabled` independently switches
normal OpenShift source fetching to public repositories. With both disabled,
normal stream behavior is unchanged. Product engineering maintains overlay source
branches manually; ART does not merge public updates into them.

Overlay definitions and pins belong in `openshift-priv/ocp-build-data` on the
selected group branch or test revision. Keep them out of public `releases.yml`.
The overlay discovery command and manual scan job default to this private
repository. Discovery pins its commit and passes the same repository and revision
through scan, build, plashet, bundle/FBC, and build-sync handoffs. Normal stream
scans continue to use public build data.

Overlay payload sync runs through `build-sync-multi`, with `MULTI_MODEL` empty.
It selects directly from the overlay assembly and its basis, runs normal
consistency checks, and creates only the private multi payload and ImageStream.
Ordinary stream multi sync still models a nightly, defaulting to `amd64:0`.
Regular `build-sync-konflux` rejects overlay assemblies. Both successful overlay
image builds and unchanged overlay scans dispatch to `build-sync-multi`, retaining
the private build-data repository/revision and selected art-tools revision.
Its lock includes the overlay assembly, so stream and other overlays stay independent.
Overlay dry runs validate payload selection and consistency without publishing
images or updating ImageStreams; release-image creation requires a live run.

The 4.14 pilot enables overlays while keeping the public-source control disabled.
The implementation also supports the single-architecture 4.12 group shape.

| Pilot group | Configured CPU architectures | Normal multi-arch enabled |
| --- | --- | --- |
| `openshift-4.12` | `x86_64` | `false` |
| `openshift-4.14` | `x86_64`, `aarch64`, `s390x`, `ppc64le` | `true` |

Overlay output uses the private multi payload format for both groups: one CPU
architecture on 4.12 and four on 4.14. The overlay path does not enable additional
CPU architectures or change normal stream payload settings. Partial architecture
selections or missing CVO entries fail before mirroring. Stream-based overlays
inherit public RHCOS separately for each architecture; named bases retain their
required inherited RHCOS pins.

Each job reads overlay definitions and optional build pins from the selected
group and revision of `releases.yml`:

```yaml
releases:
  art27475:
    assembly:
      type: overlay
      active: true
      visibility: private
      basis:
        assembly: stream
```

Overlay definitions require explicit type and basis. Names map `art27475` to
`ART-27475`. Public overlays are rejected. Shipping metadata is not inherited from
a named basis and cannot be supplied directly. Overlay composition follows child
source branch, ancestor overlay branches, then the underlying stream/named basis.

## Runner configuration

Provide these values through private runner configuration:

| Setting | Purpose |
| --- | --- |
| `JIRA_TOKEN` and existing Jira identity configuration | Read the tracker Security Level on every applicable invocation. |

Jobs pass the assembly name and existing build-data repository/revision parameters.
Each job resolves that assembly from `releases.yml`; there is no separate overlay
configuration file or file credential. Scan/build handoffs preserve the selected
build-data commit so downstream jobs read the same assembly definition and pins.
The overlay Security Level allow-list lives in art-tools at
`artcommon/artcommonlib/jira_config.py` as `JIRA_OVERLAY_SECURITY_ALLOWLIST`.
Its current entries are `Embargoed Security Issue` and `Red Hat Employee`; no
allow-list environment variable or per-assembly override is required.
The Jira check runs in art-tools using the existing `JIRA_TOKEN` and Jira identity
configuration. Jenkins and Tekton supply the same environment through normal runner
configuration, together with the assembly/build-data identity. No overlay-specific
Groovy helper is required. This change does not deploy credentials or runner manifests.

The Jira tracker must have an allow-listed Security Level (`Embargoed Security
Issue` or `Red Hat Employee`). An
unrestricted tracker, other Security Level, lookup error, or inactive overlay
stops the run before overlay builds or mirroring.

## Manual overlay discovery

The unscheduled `ocp4-scan-overlays-konflux` Jenkins job runs
`artcd beta:konflux:ocp4-scan-overlays --version 4.14`. It reads the selected
build-data checkout, checks the group gate, and scans each active explicit overlay
with the existing per-assembly Konflux scan. Normal stream scheduling remains
stream-only. The new job defaults to dry run and has no `ASSEMBLY` parameter.
Overlay scans include RPM source checks by default. `SKIP_RPMS=true` explicitly
skips them. RPM overlay branches are discovered only for configured
`openshift-priv` source URLs; other URLs are skipped with the same INFO warning
used during builds, explaining that embargo support requires a private fork and
an updated source URL. Changed RPMs are passed to the existing image/RPM build job.
`SKIP_PLASHET_CHECKS=true` passes `--skip-plashet-checks` to skip image and RHCOS
RPM freshness checks that read plashet metadata. It defaults to `false`. Image
source/dependency checks and RHCOS container version checks still run; plashet
creation in downstream builds is controlled separately.

Discovery pins the checkout commit through each scan/build handoff. Existing
assembly-scoped locks, Jira checks, source selection, and dry-run behavior apply.
An overlay scan failure does not prevent attempts for the remaining overlays.
Until the command is merged, select this art-tools PR through `ART_TOOLS_COMMIT`.

## Source and build selection

An overlay branch is `<configured public target branch>--<overlay name>`, such as
`release-4.12--art27475`. Repository mappings and public branch overrides are honored.
Private engineering source branches remain separate from generated ART build branches.
Overlay branch discovery applies to both images and ART-built RPMs whose configured
source URL points to `openshift-priv`. Other source URLs are skipped with an INFO
warning that embargo support requires a private fork and an updated source URL.
Public source URLs are not mapped to guessed private repositories for discovery.
Explicit pins and dependent image rebuilds still apply.
Configured `url_pull` overrides, including source aliases, are rejected for overlay
sources. Doozer selects the overlay branch or basis pull URL itself. Public-source
builds also reject `url_pull` overrides pointing to `openshift-priv`.

Selection precedence is explicit overlay pin, successful participating overlay
build, then basis content. Overlay pins follow normal assembly inheritance and
merge operators, including `is!`, `is?`, and `is-`. A missing/deleted branch removes
that component from the overlay; stale overlay builds are ignored. Branch lookup errors fail the run.
A participating component without a successful build holds the payload update.
Named-basis cutoffs do not restrict overlay build queries.

Source siblings, member-parent consumers, and declared image dependents participate together. Public stream
fallback selects public artifacts and honors conditional TRT reverts. Component
selections are reused for the payload, reports, and markers. All newly generated
overlay builds retain private p-flags, including dependent builds from public source.
Actual source pull URLs are preserved separately from public-facing source labels.
Overlay images that qualify for base-image release run the existing silent
base-image release workflow even with a private `.p3` release. The build waits for
that release before reporting success and unblocking dependent images. Embargoed
builds outside overlay assemblies continue to skip base-image release.
Dependent overlay Dockerfiles use the released base-image pullspec, including for
private parents, while retaining the parent's embargo status. This applies both
to parents built in the same run and to parents selected from existing builds.
Overlay bundles retain private operand selections. Overlay FBC output requires
`konflux.private_fixes_git_repo` in the selected build-data configuration and uses the existing
private FBC repository path; a missing private source configuration is an error.

Stream-based overlays without RPM overrides reuse the public stream plashets for
all configured architectures. Doozer checks the entire overlay chain for RPM pins,
repository overrides, and successful overlay RPM builds before allowing reuse.
The build checks after its RPM build stage and skips the plashet job when reuse is
possible. Image rebases resolve their plashet URLs to the public stream siblings
while retaining the configured repository names. Only repositories referenced by
the loaded images (including non-shipping entries) or RHCOS need public siblings.
Missing required public siblings or failed RPM build lookups stop the run.
Named-basis overlays retain their own plashets.
Payload generation selects existing image builds without mapping their build-time
download repositories. A repository used only when rebuilding an inspected image
does not require a public sibling during sync. RPM pin, successful-build, and
selected-parent checks still apply to payload planning.

RPM pins use existing assembly member/group dependency syntax and private plashets,
without overlay Brew tags. Only images installing a different pinned package are
selected for pin-driven rebuilding. A missing enabled private delivery plashet is
an error. The effective pin set participates in existing build config digests;
an unchanged failed installation is reported rather than repeatedly rebuilt.
Conflicting image-specific package versions require separate delivery plashets
and are rejected by shared composition. Private RHCOS builds are unsupported.

## ImageStream output

For the pilot, sync writes only to private component/release repositories and:

```text
namespace: ocp-multi-priv
ImageStream: 4.12-art-assembly-art27475-multi-priv
RC stream: 4.12.0-0.nightly-art27475-multi-priv
tag: 4.12.0-0.nightly-art27475-multi-priv-<UTC timestamp>
```

Overlay payloads are multi-only, even if normal group multi payloads are disabled.
They do not create single-architecture RC streams or copy public publishing actions.
Sync creates the overlay ImageStream directly and generates its minimal private
release-controller configuration locally. It uses `as: Stable`, source reference
mode, the namespace's existing `source` pull secret, and overlay-specific names.
It does not read or copy settings, annotations, or verification jobs from another
nightly ImageStream. No private nightly template is required.

For 4.22 overlays, generated configuration enables these three blocking private
multi verification jobs with one retry:

- `e2e-aws-ovn-multi-a-a`
- `e2e-aws-ovn-multi-x-x`
- `hypershift-e2e-aks-multi-x-ax`

They reference the provisioned `-priv` Prow variants. HyperShift retains
`upgrade: true` and `upgradeFrom: Previous`, so it requires a previous overlay
payload and may be a no-op for the first payload. Other versions, including the
4.14 pilot, retain `verify: {}`. No publishing actions are generated. Assembly
test overrides and additional upgrade-from-basis selection remain deferred.

The deployed Stable-stream controller still performs its own private-nightly
lookup. An empty private nightly can block ReleasePayload creation and test
execution even with these explicit jobs. Confirm actual Prow runs; creating a
stream or seeing a payload Accepted does not demonstrate verification ran.

Payload emission has a six-hour minimum interval. History retains the latest five
tags plus at least two Accepted payloads. TRT locks are honored. Informational
component markers follow real consistency issues without hiding them and are
written atomically with the release tag. Permanent artifacts are not subject to
RC alternate-repository pruning.

## Verification and deployment boundary

Local tests mock GitHub, Jira, build records, registries, and ImageStreams. They
exercise missing builds, private selection, source/dependency membership, security
failures, and atomic private sync without running builds or pipelines.

The pilot still requires deployment verification of Jira authentication,
standalone private RC configuration, and runner environment wiring. The 4.12 draft
remains disabled; the 4.14 draft enables overlays for testing. Both retain the
disabled public-source control.
