# Central image build priorities

`ocp-build-data/main/config/build-priority.yml` optionally overrides automatic
Konflux image build priorities across OCP, OKD, and layered products. It is always
read from the canonical repository's `main`, regardless of a job's build-data
branch, ref, or fork. Each image build invocation loads one snapshot and logs
its SHA256 digest. It does not change already submitted PipelineRuns.

```yaml
enabled: false
rules:
  - product: okd
    priority: 6
  - product: ocp
    versions: ["4.19", "4.20", "4.21", "4.22", "5.0"]
    priority: 3
  - product: ocp
    priority: 4
default_priority: 4
```

With this example enabled, OKD uses priority 6, the listed development-cutoff
OCP streams use priority 3, layered products use priority 4, and remaining OCP
streams use priority 4. The stream list is maintained explicitly; this does not
read a release calendar or automatically promote future streams. All other
products use `default_priority`. OKD's priority can be changed centrally
without changing the per-stream group configuration.

OKD builds use `product: okd` from the OKD section of `group.yml`, merged into
the group configuration when Doozer runs with `--variant=okd`. When the central
policy is disabled, the group's `okd.konflux.build_priority` is the fallback
unless an image-specific priority is set. An explicit numeric
`--build-priority` takes precedence over the central policy.
The OKD Jenkins job passes `--build-priority=auto` to `artcd okd`. Direct
`artcd okd` invocations must request `auto` to use the central policy; their
default requests priority 10, which is bounded to priority 6. Doozer image builds
default to `auto`.

Golang builders bypass policy loading and resolution, using a
priority 3 default regardless of `enabled`. Release bundles and FBCs request
priority 2 directly through release preparation, independently of this policy.

Rules are evaluated in order; the first match wins. Use canonical product IDs
(for example, `ocp` or `rhacm2`). `versions` is an optional list of major/minor
strings; `min_version: "4.18"` is also supported for a numeric lower bound.
Version selection uses the product version at the end of the group name.
A rule without version constraints matches every version of that product.
Policy priorities must be integers from 2 (highest allowed) to 10 (lowest).
Priority 1 is reserved and rejected in both rules and `default_priority`.
Resolved image priorities from the central policy, image/group configuration,
and numeric CLI options are bounded to 3-6, with a warning when adjusted.
For example, an existing policy value of 2 resolves to 3, and 8 resolves to 6.
An explicit image CLI `--build-priority=1` is the emergency exception; automatic
configuration cannot select priority 1.

When `enabled: false`, or when the file is absent, Doozer resolves automatic
priorities from image/group overrides and builder/lifecycle/dependency defaults;
`artcd build-layered-products` uses priority 3. An explicit numeric Doozer
`--build-priority` bypasses the policy. A missing `enabled` field defaults to
false. Invalid configuration and fetch failures stop submission.

Deploy the tooling before enabling the policy. Set `enabled: true` for an
incident and restore `false` afterward. Operators can reorder rules or place a
product-specific exception first when exploitability calls for a different
order. Changes take effect on subsequent invocations. Build dependencies are
still submitted in their existing order. Bundle/FBC priorities and Brew builds
are outside this image-build policy.

Kueue admission still depends on the deployed priority classes, queue/cohort
configuration, quotas, and available hardware. This policy does not impose a
barrier requiring an entire product to finish before another starts.

## Automatic OCP lifecycle priorities

With the central policy disabled or absent, OCP image builds without an explicit
image or group priority use `software_lifecycle.phase` from their build-data group:

| OCP lifecycle phase | Parent image | Leaf image |
| --- | --- | --- |
| `pre-release` or `signing` | 3 | 4 |
| `release` | 4 | 5 |
| `extended-support` | 6 | 6 |

Lower numbers have higher priority. Every extended-support image therefore has
lower queue priority than every release image. Extended-support parents and leaves
share priority 6 to stay within the image tier; children still wait for their
parents to build successfully. These defaults follow lifecycle configuration,
not hard-coded version ranges or a release calendar. The OCP release and extended-support
comparisons are case-insensitive and accept both `extended-support` and
`extended_support`, matching `SoftwareLifecyclePhase.from_name`.

Other lifecycle phases retain the default parent/leaf priorities of 5/6.
Other products retain their existing priorities, including OKD overrides.
`artcd build-layered-products` and Golang builders continue to default to 3.
An enabled central policy, image/group settings, and explicit numeric CLI
priorities retain their existing precedence over lifecycle defaults.

## Release and background builds

Lower numbers have higher priority. Normal workflows use these tiers:

| Priority | Workload |
| --- | --- |
| 1 | Explicit emergency override only |
| 2 | Release preparation bundles, FBCs, and binary aggregation builds |
| 3 | Layered product stream bundles and FBC segments |
| 3-6 | Images, including Golang and layered products |
| 7 | Other bundles and FBCs, including OCP stream/test and stage catalog merges |

Bundle and FBC segment commands default to priority 3 for layered product
`stream` assemblies, matching their default image priority. OCP and OKD stream
builds, non-stream assemblies, and catalog merges (including `beta:fbc:merge`)
default to priority 7. All accept a numeric `--build-priority` override.
Release preparation explicitly passes `--build-priority=2`, including layered
product FBC refreshes and every OCP target in a multi-target build, overriding
the stream default.
Reused completed builds are not rebuilt just to change priority. Already
submitted PipelineRuns keep their priority.

All release preparation paths request priority 2, including
`release-from-fbc --test --create-mr --refresh-fbcs`. Test mode changes shipment
handling, not the priority of artifacts built by a release preparation job.
Background OCP stream/test bundle and FBC jobs remain at priority 7.

`lp-unified-fbc` explicitly requests priority 2 for every OpenShift target,
including build-only runs without shipment MR creation.

`binary-release-konflux --aggregate` explicitly requests priority 2 for its
binary transport image, including `--build-only` invocations. Binary builds
can explicitly select the release tier; regular image builds still bound 2
to 3. Automatic binary builds continue to use the normal image priority rules.
