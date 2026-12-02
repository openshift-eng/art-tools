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

For example, ESO 1.1.2 advertising both `stable-v1` and `stable-v1.1` is added
to both. The minor-specific channel advances normally; the rolling channel
advances or uses the existing opt-in mid-stream rewire, preserving a newer
minor's head. The package default stays `stable-v1`. If the bundle advertises
only `stable-v1.1`, only that channel receives it; an existing `stable-v1` can
still be the package default.

This policy does not change upgrade edges or relax the unified merger's
overlapping-channel ownership and published-entry checks.
