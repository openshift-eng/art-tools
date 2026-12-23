ocp-build-data-validator
========================

.. image:: https://badge.fury.io/py/rh-ocp-build-data-validator.svg
  :target: https://badge.fury.io/py/rh-ocp-build-data-validator
.. image:: https://codecov.io/gh/openshift/ocp-build-data-validator/branch/master/graph/badge.svg
  :target: https://codecov.io/gh/openshift/ocp-build-data-validator

Validation of `ocp-build-data <https://gitlab.cee.redhat.com/openshift-art/ocp-build-data>`__
Image & RPM declarations

Installation
------------

::

    $ pip install rh-ocp-build-data-validator

Usage
-----

Validating a single file:

::

    $ validate-ocp-build-data path/to/ocp-build-data/images/or/rpms.yml

Validating the whole `ocp-build-data <https://gitlab.cee.redhat.com/openshift-art/ocp-build-data>`__
repository:

::

    $ validate-ocp-build-data path/to/ocp-build/data/{images,rpms}/*

Validations
-----------

-  YAML Format
-  YAML Schema (supported schemas: **Image** and **RPM**)
-  Presence of corresponding `DistGit <http://pkgs.devel.redhat.com>`__ repository
   (needs to match YAML filename)

   -  Presence of corresponding **branch** on `DistGit <http://pkgs.devel.redhat.com>`__

-  Presence of `GitHub <https://github.com>`__ repository (if declared)

   -  Presence of **branch** on `GitHub <https://github.com>`__ (if declared)
   -  Presence of **dockerfile** on `GitHub <https://github.com>`__ (if declared)
   -  Presence of **manifests-dir** on `GitHub <https://github.com>`__ (if declared)

-  Stream is supported (if declared, value must match one of the entries in ``streams.yml``)
-  Member exists (if declared, member must be another existing declaration under ``images/``)
-  Duplicate component names fail validation when at least one conflicting image
   has ``for_payload: true``. Collisions involving only non-payload images produce
   warnings. This includes names inferred from filenames or ``distgit.name`` and
   names explicitly set by ``distgit.component``.
   Reports include the component name and all conflicting image metadata keys.
   The shared CI validator and the legacy CLI (when an images directory is available)
   check the entire images directory, including with ``--schema-only`` and when
   only one image is selected. Disabled and WIP images do not cause collisions.
-  Parent ``from.member`` references must not form cycles or self-references,
   matching Doozer's existing ancestry validation. Group variables are resolved
   before checking; WIP/disabled images do not introduce blocking cycles.
-  Go major/minor versions selected by ``from.builder`` and
   ``content.source.ci_alignment.streams_prs.ci_build_root`` match when both can
   be inferred from metadata. Resolves group variables, stream aliases, and
   member base-image chains; compares pinned builder images with CI upstream
   image tags. No registry queries are made, and unversioned toolchains are skipped.

Source checks in Prow
---------------------

For an ocp-build-data pull request, the shared validator checks GitHub sources
only for changed images and RPMs. Changes to group.yml, streams.yml, repository
definitions, or metadata deletions trigger checks for all components. Local
metadata, dependency, RPA and Pyxis validation still runs on the full checkout.
Runs without a metadata pull request, including release rehearsals, check all
sources. This reduces GitHub API usage without skipping shared configuration
changes; source changes outside build data still require a full audit.

Production FBC catalogs
-----------------------

The shared ``validator.ci`` entry point checks that the production operator index
``registry.redhat.io/redhat/redhat-operator-index:v<major>.<minor>`` exists for
every distinct ``OCP_TARGET_VERSIONS`` entry in ``group.yml``. This matches the
production index prerequisite in ``artcd build-fbc``. It inspects manifests with
``skopeo inspect --raw`` without downloading image layers or requiring a local
architecture match. Install ``skopeo`` and pass a Docker/Podman pull secret with
``--registry-auth-file /path/to/auth.json`` when running locally. Without this
option, Skopeo uses its normal credential lookup.

Missing manifests fail validation. Authentication failures, network failures and
timeouts also fail, with distinct diagnostics rather than an assertion that a
catalog is missing. Groups without target versions make no registry requests.
``--schema-only`` remains offline and skips this check. Catalog availability does
not establish that an operator's package or bundle is already in the catalog.

Version rollback protection
---------------------------

The shared ``validator.ci`` entry point rejects decreases in ``group.yml.version``
against the target branch of an ocp-build-data pull request. It reads that
branch's ``base_sha`` from Prow's ``JOB_SPEC``; release-repository rehearsals
without a metadata PR have no version change to compare. Missing target history
fails validation rather than skipping the check.

For a local comparison, fetch the target branch and pass its revision explicitly::

    uv run python -I -m validator.ci \
      --repo /path/to/build-data-release-branch \
      --base-ref origin/quay-3.18 --schema-only

Versions are compared semantically, so ``3.18.10`` is greater than ``3.18.9``.
Two-part versions such as ``4.22`` mean ``4.22.0``; ``auto`` resolves to
``MAJOR.MINOR.0`` using the group name. Unchanged versions and increases pass.
Removing an existing version or changing it to an incomparable value fails.
Initial versions are allowed when the target has no version yet. Local runs
without ``--base-ref`` or a Prow metadata PR do not perform this comparison.
This check runs with ``--schema-only`` too. It requires no additional credentials
and does not determine whether a version has shipped or choose the next version.

Artifact lockfile resources
---------------------------

Image metadata under ``konflux.cachi2.artifact_lockfile.resources`` accepts
generic URL resources and Maven resources. Maven resources use the Hermeto
generic-lockfile fields ``type: maven`` and ``attributes`` containing
``repository_url``, ``group_id``, ``artifact_id``, and ``version``. An optional
``filename`` preserves the path expected by the image Dockerfile.

Shared CI RPA validation
------------------------

From a trusted art-tools checkout, validate a build-data release branch::

    uv run python -I -m validator.ci \
      --repo /path/to/build-data-release-branch \
      --rpa-root /path/to/konflux-release-data/config \
      --application <application>

This checks delivery repositories against stage and production
ReleasePlanAdmissions for the selected application. In both environments, the
expected image component must contain every ``delivery.delivery_repo_names``
entry in its own repository mapping. If ``bundle_delivery_repo_name`` is set,
the expected bundle component must exist and contain that repository in its own
mapping. A repository listed under another component does not satisfy the check.
Registry hosts are removed before comparing repository paths. Image and bundle
component names honor Doozer's explicit overrides.

LP image release preparation supplies assembly-based tags for every image
shipment, so RPA validation automatically rejects conflicting
``{{ labels.version }}`` templates for LP applications. No shipment file or
additional CLI option is needed. Checks cover mapping defaults, selected image
and bundle components, and their repository tags, including NVR templates
containing ``com.redhat.component``. Errors identify the RPA file and mapping
location. Literal version aliases, digest tags and stage timestamps remain valid.
Separate stage-auto RPAs and unrelated FBC/base components retain their tag
policy. OCP applications (``openshift-*``) retain their existing image-version
policy because they use a separate release preparation path.

Components delivered to the CDN, such as OVE ISOs, can instead use a nonempty
``files`` mapping and ``contentGateway`` configuration. The expected component
must still be present in both stage and production; container and bundle
repository checks continue to apply to other components and mixed mappings.

Disabled and WIP images are excluded from RPA checks. Images with
``for_release: false`` must not define image or bundle delivery repositories,
and their components must not have repositories in the application's stage or
production RPAs. The shared entry point discovers LP RPAs by application and reports
malformed mappings. The original OCP shell step is unchanged; migrating its
callers is separate work.

Source validation checks both ``content.source.git.url`` (the midstream) and
``content.source.git.web`` (the public upstream). When ``web`` is absent, the
most specific ``group.yml`` ``public_upstreams`` mapping supplies the public
repository. A mapping never replaces the midstream check. Its ``public_branch``
override applies only to the public upstream; otherwise each repository must
have a usable target or fallback branch independently. Both sources must contain
the configured Dockerfile (``Dockerfile`` by default) and any manifests directory.
An explicit ``url_pull`` fork is also checked without exempting either declared
source. Identical repository/branch checks are deduplicated.

Public sources can be checked anonymously using GitHub web URLs. Private
midstreams require ``--github-token-file /path/to/token`` with read access to
those repositories; authenticated checks use the GitHub API. CI callers must
mount an appropriate credential and pass this option before adopting these
checks for private sources. Missing or inaccessible sources fail validation;
a public upstream cannot hide an inaccessible midstream. ``--schema-only``
continues to skip remote source checks.

Pyxis product content streams
----------------------------

The shared LP and OCP entry point accepts ``--pyxis-root`` pointing to a local
checkout of ``releng/pyxis-repo-configs``. It reads repository definitions under
``products/``; product-listing files are not repository configurations. The Prow
step supplies this checkout for both LP and OCP jobs.

For both product families, the expected tag is ``v<major>.<minor>`` from the
resolved ``group.yml.name``. For example, ``quay-3.18`` requires ``v3.18`` and
``openshift-4.22`` requires ``v4.22``. Group variables are expanded first.
``group.yml.version`` is deliberately not the source: some LPs use an upstream
operator version there rather than the product stream. A group name without a
resolvable product major/minor fails when there are delivery repositories to check.

Every ``delivery.delivery_repo_names`` entry and
``delivery.bundle_delivery_repo_name`` is matched exactly to a Pyxis
``repository.repository``. RHEL suffixes are significant: an RHEL 8 entry cannot
satisfy an RHEL 9 delivery repository. Each matching configuration must include
the expected tag in ``content_stream_tags``. Additional streams are allowed,
including streams on shared bundle repositories. ``includes_multiple_content_streams``
and ``use_latest`` do not waive this requirement.

There are **no floating-tag exceptions** for either LPs or OCP. ``latest`` alone
fails. Any future exception must explicitly identify the repository, product
stream and justification, and have regression coverage. Disabled/WIP images and
images with ``for_release: false`` are excluded, matching RPA validation.
Missing repositories, absent tags and malformed tag lists fail. Diagnostics name
the repository, expected stream and existing Pyxis file to update; for a repository
with no definition they identify the ``products/`` directory where it must be added.

This check also runs with ``--schema-only`` when ``--pyxis-root`` is supplied;
all Pyxis reads are local and require no Pyxis API credentials. For example::

    uv run python -I -m validator.ci \
      --repo /path/to/quay-3.18 \
      --schema-only --pyxis-root /path/to/pyxis-repo-configs \
      --report /tmp/validation.json

Regression cases cover the Quay RHEL 9 repositories and the OCP AWS node
termination handler corrected in `Pyxis MR !2027
<https://gitlab.cee.redhat.com/releng/pyxis-repo-configs/-/merge_requests/2027>`__.

LP Containerfile label audit
----------------------------

With a non-``openshift-*`` ``--application``, remote image source checks also
report Containerfile label warnings (ART-26639). These warnings do not fail the
job and appear in the JSON report's ``warnings`` list. The audit follows the
same changed-component and ``--schema-only`` policy as source validation, using
its resolved target, fallback and public branches after group-variable expansion.
It shares the GitHub client and downloaded file contents with source validation;
the label rules do not download the same repository/path/ref again.

The configured ``content.source.dockerfile`` takes precedence. Otherwise the
audit tries ``Dockerfile``, ``Containerfile``, ``konflux.Dockerfile`` and
``Containerfile.art`` in the source directory. Missing or unreadable files are
audit warnings; existing source-validation errors retain their behavior.

``com.redhat.component`` is compared with the Brew/NVR component used by the
image rebaser, including ``distgit.component`` and namespace defaults. This is
distinct from the Konflux resource name and its ``konflux.component.name_override``.
The ``name`` label must match ``delivery.delivery_repo_names`` for release images.
A literal ``com.redhat.delivery.operator.bundle=true`` selects bundle component
and delivery names instead. The bundler writes these labels independently; it
does not concatenate the marker with ``name``. Bundle delivery-name overrides
follow the bundler's single-repository rule.

Only explicit final-stage labels are inspected. Template expressions are left
unresolved and their comparisons are skipped. Inherited labels and labels added
later by rebasing or bundle generation cannot be confirmed from this source
audit. Inspect warnings across LP branches before making any of these checks
required. Advisory tag checks remain separate from these warning-only findings.
