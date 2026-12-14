# OLM catalog and channel policies

This reference describes bundle channel declarations, package defaults, and
per-catalog update graphs. Bundle generation applies to Brew and Konflux;
FBC publishing policies below apply to the Konflux layered-product rebaser
unless an OpenShift exception is stated. Each target OCP catalog is evaluated
independently. A newer product release in another catalog does not determine
this catalog's head or membership.

For pipeline inputs and shipment workflows, see
[unified layered-product FBCs](../doozer/docs/merge-layered-fbc.md) and
[ARTCD release preparation](../pyartcd/README.md#preparing-inputs-for-unified-layered-product-catalogs).

## Contents

- [Bundle channels and group overrides](#bundle-channels-and-group-overrides)
- [Package default selection](#package-default-selection)
- [Opt-in shared-channel membership](#opt-in-shared-channel-membership)
- [Upgrade edges and opt-in mid-stream rewiring](#upgrade-edges-and-opt-in-mid-stream-rewiring)
- [Optional suppression of generated skips](#optional-suppression-of-generated-skips)
- [Explicit repair of missing entries](#explicit-repair-of-missing-entries)
- [Policy precedence](#policy-precedence)
- [Unified-merger compatibility](#unified-merger-compatibility)
- [Implementation and regression tests](#implementation-and-regression-tests)

## Bundle channels and group overrides

The operator source's `*package.yaml` declares the channels to advertise.
Brew and Konflux bundle generation preserve all listed channels. By default,
the FBC rebaser adds the bundle to every advertised channel. The
[shared-channel membership opt-in](#opt-in-shared-channel-membership) is an
explicit exception at FBC rebase time; it does not rewrite the bundle's labels.

These optional settings are at the **top level** of `group.yml`, not in `vars`:

```yaml
operator_channel_stable: extra
operator_stable_channel_name: stable
```

- `operator_channel_stable: extra` adds the configured stable channel while
  retaining the source package's default selection.
- `operator_channel_stable: default` adds that channel and makes it the bundle
  default, overriding the source package's declared default.
- Without either mode, source channel declarations are used directly.
- `operator_stable_channel_name` defaults to `stable` when omitted.

Neither override removes the channels already declared by the operator.

## Package default selection

`defaultChannel` controls the channel offered for new installations. It does
not select which channels receive a bundle or change existing Subscriptions.
Bundle default precedence is:

1. The group's `operator_channel_stable: default` override.
2. An explicit source package `defaultChannel`, even if the channel is outside
   this particular bundle's advertised channels.
3. The first declared channel when no package default is specified.

The layered-product FBC rebaser then resolves the package default:

- Rolling `stable-v<major>` and `stable-<major>` defaults stay exact. For
  example, `stable-v1` remains the default even when `stable-v1.3` exists.
- Non-versioned defaults such as `stable` also remain exact.
- Other versioned defaults select the highest version in the same naming
  family. Publishing Logging 6.3.z with default `stable-6.3` must not move an
  existing `stable-6.4` default backward. Quay's `stable-3.18` and MTA's
  `stable-v8.2` follow the same rule. Other major-only families such as
  `release-5` also retain this highest-version behavior.

The selected default must exist and contain bundles in the resulting catalog.
A missing or empty default fails before writing the updated catalog; it does
not implicitly add the incoming bundle to the default channel. For example,
a bundle advertising only `stable-v1.1` can use an already populated
`stable-v1` as the package default without updating its membership.

OpenShift groups (`openshift-*`) use their incoming default directly rather
than applying the layered-product highest-version rule. The unified merger
also uses the default resolver, with the additional checks described
[below](#unified-merger-compatibility).

## Opt-in shared-channel membership

**Setting:** `vars.FBC_SHARED_CHANNEL_LATEST_MINOR_ONLY` in `group.yml`.
**Default:** disabled. Only the YAML boolean `true` enables it; absent, false,
string, numeric, and other values preserve existing behavior. No product is
opted in automatically. OpenShift groups are excluded.

```yaml
vars:
  FBC_SHARED_CHANNEL_LATEST_MINOR_ONLY: true
```

For this policy, a shared channel's name must match `stable-v<major>` or
`stable-<major>` exactly. Examples are `stable-v1` and `stable-1`.
Minor-specific names (`stable-v1.1`, `stable-6.5`), non-versioned names
(`stable`), and other families (`release-v1`) are outside its scope.
Classification uses the name, not the number of minors already present.

For each advertised shared channel in the target catalog:

- If its head belongs to a newer minor of the same major than the incoming
  bundle, leave that channel's entries unchanged and log the skip reason,
  incoming version, existing head, and channel.
- If it is empty, the incoming minor matches its head, or the incoming release
  introduces a newer minor, continue through the existing update path.
- Different major versions do not trigger this skip rule.
- An ambiguous head or unparseable incoming/head version fails instead of
  guessing whether to skip.

Advertised minor-specific channels still receive updates. Their normal graph
validation remains in force; an out-of-order patch is not silently discarded.
For ESO 1.1.2 advertising both `stable-v1` and `stable-v1.1`:

- OCP 4.18, with shared head 1.1.1: update both channels normally.
- An overlapping catalog with shared head 1.2.z or a later 1.x minor: leave
  `stable-v1` unchanged and update only `stable-v1.1`.

With the flag disabled, both channels receive the bundle. A channel using
`replaces` requires a valid mid-stream insertion when its head is newer;
skips-only channels can append an older bundle through their existing skips
path without requiring that insertion. With the flag enabled, advertising a
channel no longer guarantees adding the bundle there in every catalog.
Default-channel selection remains independent of this decision.

If skipping leaves the incoming bundle without an entry in any channel, the
rebase fails before writing an unreferenced `olm.bundle`. Advertise a
minor-specific channel to receive the patch. An existing reference in another
channel also keeps the bundle valid, even if that channel is not advertised
by this bundle build.
If shared-channel skipping leaves an assembly bundle without any channel
reference, its blob is not added. Assembly bundles referenced by updated or
existing channels retain their normal insertion behavior.

## Upgrade edges and opt-in mid-stream rewiring

**Setting:** `vars.FBC_ENABLE_MID_STREAM_REWIRE` in `group.yml`.
**Default:** disabled. Only the YAML boolean `true` enables it. OpenShift
channel updates do not use this layered-product rewiring logic.

```yaml
vars:
  FBC_ENABLE_MID_STREAM_REWIRE: true
```

For a layered-product channel using a `replaces` graph, a normal newer release
replaces the current head without needing this flag. Without the flag, adding
a parseable version older than that head fails instead of creating a downgrade
edge. The flag allows insertion in semantic-version order beneath the newer
head, changing only the new entry and its immediate successor's `replaces`.

For example, start with `1.2.0 replaces 1.1.1`. Inserting 1.1.2 produces
`1.2.0 replaces 1.1.2` and `1.1.2 replaces 1.1.1`; the head stays 1.2.0.
This can apply to shared channels or out-of-order patches in minor-specific
channels. It does not decide channel membership or the package default.

Insertion requires an unambiguous, version-ordered linear `replaces` chain.
Duplicate names/versions, unparseable versions, cycles, branching or
non-monotonic replaces edges, and a bundle already explicitly skipped by the
channel fail validation. Existing `skips` and `skipRange` fields are retained
during this insertion. Invalid graphs require separate repair.

Existing skips-only channels remain skips-only when
`FBC_DISABLE_CHANNEL_SKIPS` is false: enabling rewiring alone does not convert
them into `replaces` chains. With rewiring disabled, unparseable version names
retain the historical HEAD-append path; enabling it fails closed instead.

## Optional suppression of generated skips

**Setting:** `vars.FBC_DISABLE_CHANNEL_SKIPS` in `group.yml`.
**Default:** false. Use YAML booleans. This legacy setting uses Python
truthiness, unlike the two strict boolean opt-ins above: a nonempty string
such as `"false"` is truthy and enables skips suppression.

```yaml
vars:
  FBC_DISABLE_CHANNEL_SKIPS: true
```

For layered-product updates, this suppresses writing the incoming entry's
collected `skips` list, including skips collected from the previous graph or
latest named assembly. It also makes the channel eligible for the
`replaces`-based update/repair path even if it was previously skips-only.
It does not bypass catalog validation or guarantee that converting an existing
graph succeeds.

This is not a command to remove every existing skip edge. Existing
`replaces`-based histories are preserved; skips-only migration can remove old
`skips` fields while collecting them. The flag does not suppress the incoming
CSV's `olm.skipRange`, which is copied to the entry's `skipRange`.
OpenShift groups continue writing collected skips even with this setting true.

## Explicit repair of missing entries

**Option:** `--insert-missing-entry` on `doozer beta:fbc:rebase-and-build` and
`artcd build-fbc`. **Default:** off; enable explicitly for the invocation.
This is a repair option, not a group publishing policy.

When the incoming CSV is absent from a channel, the option inserts it, sorts
all channel entries by semantic version, and rebuilds the full `replaces`
chain for layered-product channels using that graph type. Unlike normal
mid-stream rewiring, it can change multiple existing edges and does not require
`FBC_ENABLE_MID_STREAM_REWIRE`. Skips-only channels retain their graph type
unless the skips-suppression setting makes them eligible for `replaces`.
An already present CSV follows the existing-entry update path instead.

Use this to fill a missing entry whose intended version order is known. The
option does not discover missing bundles, fix every malformed graph, or relax
validation. It affects the advertised channels processed by that invocation;
OpenShift groups do not receive the layered-product replaces-chain rebuild.

## Policy precedence

1. Bundle generation applies source declarations and group overrides to produce
   the advertised channels and incoming default label.
2. Before mutating each channel, the explicitly enabled latest-minor-only
   policy decides whether an older-minor shared-channel update is skipped.
   A skip happens before skip migration, assembly-entry insertion, repair, or
   rewiring, even when those options are also enabled.
3. For a channel that is updated, existing skip handling and assembly history
   are applied. The skips-suppression setting controls collected `skips` and
   whether a skips-only channel uses the replaces path.
4. If adding a missing CSV, `--insert-missing-entry` takes the explicit repair
   path. Otherwise, normal head advancement or enabled mid-stream rewiring
   applies when the channel uses replaces. Same-minor backfills are never
   skipped by the latest-minor-only policy.
5. The package default is resolved and checked independently. The resulting
   catalog must pass `opm validate` before the rebase is committed/pushed.

## Unified-merger compatibility

These rebase opt-ins do not relax unified-merger checks. In particular, the
current merger:

- Requires the selected bundle in every channel advertised by its image labels.
  It therefore rejects an input whose latest-minor-only policy omitted that
  bundle from an advertised shared channel.
- Rejects changed published entries, including a successor's `replaces` edge
  changed by a valid rebase-time mid-stream insertion.
- Rejects two inputs claiming the same package/channel, even if they could
  form a coherent combined graph.

Those are separate merger limitations; these flags do not enable those
shipment scenarios. See [the unified FBC workflow](../doozer/docs/merge-layered-fbc.md).

For defaults, the merger uses the same resolver. Unanimous incoming rolling
defaults can restore a production baseline pinned to a minor in the same major
(for example, `stable-v1.1` to `stable-v1`). Conflicting rolling/pinned incoming
declarations, unrelated baseline policies, and missing/empty selected defaults
still fail. Defaults are resolved independently for each package.

## Implementation and regression tests

- [Brew bundle labels](../doozer/doozerlib/olm/bundle.py): `OLMBundle.operator_framework_tags`.
- [Konflux bundle labels](../doozer/doozerlib/backend/konflux_olm_bundler.py): `KonfluxOlmBundleRebaser._get_operator_framework_tags`.
- [FBC rebase policies](../doozer/doozerlib/backend/konflux_fbc.py): `KonfluxFbcRebaser._rebase_dir`, `_resolve_default_channel`, `_should_skip_shared_channel_update`, and `_insert_mid_stream_entry`.
- [Unified merge checks](../doozer/doozerlib/backend/konflux_fbc_merge.py): `merge_layered_catalogs`.
- [Channel/default tests](../doozer/tests/test_olm_channel_defaults.py),
  [shared-membership tests](../doozer/tests/test_fbc_shared_channel_policy.py),
  and [graph/repair tests](../doozer/tests/backend/test_konflux_fbc.py).
