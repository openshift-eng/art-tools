# OLM bundle channels and package defaults

Brew and Konflux bundle generation advertise every channel listed in the
operator source's `*package.yaml`. `defaultChannel` selects the installation
default independently of bundle membership; it does not filter the channels
that receive a bundle or change existing Subscriptions.

Bundle default selection follows this precedence:

1. `operator_channel_stable: default` adds the group's
   `operator_stable_channel_name` (or `stable`) and overrides the package default.
2. Otherwise, an explicit package `defaultChannel` is used, including when it
   is outside this particular bundle's channels.
3. If no package default is declared, the first listed channel is used.

`operator_channel_stable: extra` adds the configured stable channel without
overriding the selected default. All listed channels remain advertised under
either group override.

The layered-product FBC rebaser then applies the catalog's default policy:

- Rolling `stable-v<major>` and `stable-<major>` defaults, such as ESO's
  `stable-v1`, stay exact even when `stable-v1.1`, `stable-v1.2`, or `stable-v1.3`
  exist. A later rebase can
  therefore restore the rolling default after an earlier incorrect selection.
  The `v` is optional; `stable-1` receives the same treatment as `stable-v1`.
  Full matching keeps minor-specific names such as Logging's `stable-6.3`
  outside this exception.
- Non-versioned defaults such as COO's `stable` are also preserved exactly.
- Other versioned defaults retain the highest-version rule for their existing
  channel family. For example, publishing Logging 6.3.z must not reset the
  default from `stable-6.4` to `stable-6.3`. Quay's `stable-3.18` and MTA's
  `stable-v8.2` retain the same protection. Other major-only families such as
  `release-5` retain their existing version-selection behavior.

The selected default must exist and contain bundles in the resulting catalog.
A missing or empty default raises an error before the updated catalog is
written; it does not create an empty channel or implicitly add the bundle to
the default channel. The unified FBC merger uses the same resolver.
Unanimous incoming rolling defaults may
restore a baseline pinned to a minor in the same major (for example,
`stable-v1.1` to `stable-v1`). Conflicting incoming defaults, unrelated baseline
policies, and missing or empty selected defaults still fail. OpenShift groups
retain their direct default selection rather than the layered-product
highest-version policy.

By default, ESO 1.1.2 advertising both `stable-v1` and `stable-v1.1` is added
to both. The minor-specific channel advances normally; the rolling channel
advances or uses the existing opt-in mid-stream rewire, preserving a newer
minor's head. The package default stays `stable-v1`. If the bundle advertises
only `stable-v1.1`, only that channel receives it; an existing `stable-v1` can
still be the package default.

This policy does not change upgrade edges or relax the unified merger's
overlapping-channel ownership and published-entry checks.

## Opt-in shared-channel publishing

Layered products can explicitly opt in to conditional channel membership in
their `group.yml`:

```yaml
vars:
  FBC_SHARED_CHANNEL_LATEST_MINOR_ONLY: true
```

Only boolean `true` enables this policy. An absent value, `false`, strings
such as `"true"`, and other values leave existing publishing behavior unchanged.
Products are not opted in automatically. OpenShift groups are unaffected.

For this policy, shared channels are names matching `stable-v<major>` or
`stable-<major>` exactly, such as `stable-v1` or `stable-1`. Minor-specific
names such as `stable-v1.1` and `stable-6.5`, non-versioned names such as
`stable`, and other families such as `release-v1` are outside its scope.
Classification uses the channel name, not the number of minors already in
the catalog.

With the flag enabled, each advertised shared channel is inspected separately
in the target OCP catalog. If its head belongs to a newer minor of the same
major than the incoming bundle, that channel is left unchanged. The log
records the skipped channel, incoming version, existing head, and policy.
Advertised minor-specific channels still receive their updates. For ESO 1.1.2:

- OCP 4.18, with `stable-v1` head 1.1.1: publish to both `stable-v1` and
  `stable-v1.1`.
- An overlapping catalog with `stable-v1` head 1.2.z or a later 1.x minor:
  leave `stable-v1` unchanged and publish to `stable-v1.1` only.

Empty shared channels, patches in the current minor, and releases introducing
a newer minor follow the existing update path. Same-minor out-of-order patches
are not silently skipped; existing rewire requirements and validation still
apply. An ambiguous shared-channel head or an unparseable version fails rather
than guessing whether to skip.

The skip decision happens before changes to channel entries, including skip
migration or assembly insertion. It takes precedence over
`FBC_ENABLE_MID_STREAM_REWIRE` and `--insert-missing-entry` for older-minor
shared-channel updates. Those mechanisms retain their behavior for other
updates. Package default selection remains independent of membership, and
unified-merger graph/ownership checks are unchanged. With this opt-in policy,
advertising a channel no longer guarantees adding the bundle to that channel
in every target catalog.
