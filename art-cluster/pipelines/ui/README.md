# ART Pipelines UI

This application lists ART tenant Pipelines and PipelineRuns from the live OpenShift cluster and Tekton Results. The Pipelines list shows each Pipeline's latest run, status, and time. The PipelineRuns list shows status, start time, and duration. Each Pipeline has a PipelineRuns tab with an exact Pipeline filter. Run detail opens on a Details tab with Pipeline navigation, status, timestamps, labels, and annotations, alongside Components, Logs, Events, Parameters, and Task runs tabs. It supports starting a Pipeline and rebuilding an earlier PipelineRun with edited parameters. The rebuild form uses the current Pipeline definition and fills missing run parameters from its current defaults. A rebuilt PipelineRun links to its source run from the header. Active logs follow cluster pod log streams and discover new task steps every two seconds; completed or pruned run logs load from cluster pods or Tekton Results. HTTP and HTTPS URLs in logs are clickable. The Events tab shows matching PipelineRun, TaskRun, and pod events from the cluster and polls every 10 seconds while the run is active. Cluster events may expire and are not archived by Tekton Results.

The interface uses a compact top navigation and supports light and dark themes. The theme button in the header saves the selection in browser storage; light is the default. The namespace selector keeps the current page and filters the list views. When a PipelineRun has the `art.openshift.io/parent-pipelinerun` label, its banner links to that parent run in the same namespace, including when the parent is archived in Tekton Results. A parent run's banner links to its triggered child runs. The child lookup uses a Kubernetes label selector for live runs and a Tekton Results label filter for archived runs, scoped to the parent's namespace and name. The label does not contain the parent's UID, so reusing a parent run name after pruning can make the relationship ambiguous.

The **CronJobs** page shows the schedule, time zone, suspension state, and recent Kubernetes Jobs for tenant CronJobs. Recent Jobs are matched to the current CronJob by owner UID and link to logs in the OpenShift console. The tab uses the signed-in user's namespace permissions and the UI OAuth scope for `batch/v1` CronJob and Job reads.

Scheduled scan PipelineRuns record their source Job and link to it from the run page.

## Tenant group impersonation

Only signed-in members of the OpenShift `art-members` group see the username dropdown with **Impersonate tenant group**. Select a group and choose **Start impersonating**. The persistent **Impersonating** banner offers **Stop impersonating**. LP users see their username without impersonation controls. This simulates the selected group's permissions, including admission checks, rather than a specific user's individual grants. The signed-in username remains visible.

Enable the feature with `IMPERSONATION_GROUPS`, a comma-separated allowlist of `art-*-team-members` groups, and `IMPERSONATION_TOKEN_FILE`, a backend-only projected service account token. Both settings are required; an unconfigured deployment hides the feature. Give that service account a ClusterRole and ClusterRoleBinding allowing only `impersonate` on core `users` with `resourceNames: [art-pipelines-ui-tenant-impersonation]`, and core `groups` with `resourceNames` containing the configured tenant groups plus `system:authenticated` and `system:authenticated:oauth`. It needs no additional tenant resource permissions. Keep the token out of the browser, source control, and the collector. Manage production deployment and RBAC in art-config.

Every impersonated request verifies the original OAuth token against OpenShift and requires current `art-members` membership. Kubernetes requests use a synthetic username and only the selected tenant group and standard authenticated groups; the caller's ART privileges are excluded. Tekton Results and Loki authenticate bearer tokens independently of Kubernetes impersonation headers, so the backend verifies the selected group's namespace/resource permissions before using the original viewer's token for those requests. Cached BuildStatus and ReleaseStatus data retain their effective-group authorization checks. The impersonation selection uses a secure HttpOnly, SameSite cookie; start and stop require CSRF protection. Access changes reload all open workspaces to clear previous data and streams. Start and stop log the original actor and selected group without credentials.

Testing plan: run the backend and frontend suites and frontend production build. In hackspace, sign in as an ART member, impersonate ACM and Quay in turn, and confirm only the selected group's accessible tenants appear. Check Pipelines, PipelineRuns, BuildStatus, BuildHistory, ReleaseStatus, CronJobs, archived/live logs, and a direct URL for another tenant. Confirm **Stop impersonating** restores ART access across open tabs. With an LP account, confirm no menu or banner is rendered and direct impersonation requests or forged cookies return 403. Do not start real pipeline work when validating access.

## Display time zone

The account menu's **Preferences → Time display** setting applies across PipelineRuns, run details and events, CronJobs, BuildStatus, Build Health, BuildHistory, releases, and incidents. Each timestamp shows its zone and a relative age, refreshed every minute while the page is visible. The choice persists across pages and reloads, synchronizes across browser tabs, and migrates the earlier BuildHistory preference. BuildHistory custom date inputs follow the selected display zone while preserving their UTC query instants. Run-history date searches interpret newly submitted dates in the selected zone. CronJob schedule zones and UTC chart bucket boundaries keep their original meaning.

## Konflux connection

Build Health's **Live builds** tab uses 60-second shared, on-demand snapshots
from `kflux-ocp-p01` when the shared cache database is configured.
The shared tenant workspace and worker usage behavior are described below.

Konflux credentials are separate from the viewer's ART OAuth token. Set
`KONFLUX_ACTIVITY_KUBECONFIG_DIR` to a mounted Secret directory with one kubeconfig
per Konflux namespace; alternatively, `KONFLUX_ACTIVITY_KUBECONFIG` specifies a
common fallback file. Each credential must allow listing PipelineRuns and, for
worker usage, TaskRuns in its tenant. The UI performs only read requests. It
verifies the viewer's corresponding ART tenant access before using a credential.
The OpenShift mapping is `art-openshift-tenant` → `ocp-art-tenant`.

Kubeconfigs must use bearer tokens, verified TLS, and the configured Konflux API
endpoint. Keep credentials in Secrets, outside Git and the image. Set
`KONFLUX_ACTIVITY_CA_FILE` to a mounted CA bundle if kubeconfigs omit CA data.
Explicit CAs are verified trust anchors, matching Kubernetes client behavior.
Manage production Secret references, CA ConfigMap, environment settings, and
read-only mounts in art-config before enabling the production image.


## Incidents

The Incidents navigation page and shared announcement strip read from the `art-pipelines-incidents` ConfigMap. The backend reads `/etc/incidents/incidents.json` for each `/api/incidents` request, and the frontend refreshes incident data every 30 seconds. A slim yellow strip sits above the app header on every page and is visible to all app viewers. It shows open incidents that have **Show in banner** enabled, one at a time, and advances every eight seconds when there are several. Closing an incident removes it from the strip. The Incidents page keeps active, resolved, and deleted entries visible, including incidents with banner display disabled. Each incident supports a severity (`info`, `warning`, or `danger`), title, short banner message, status, start/update/close/delete timestamps, description, up to ten HTTP(S) links, a banner visibility setting, and timestamped incident history.

Members of the OpenShift `art-members` group can create, edit, close, and delete incidents in the UI. Delete marks an incident as deleted, keeps it visible in history, and records its delete time. Everyone can view the Incidents page, banner, and incident history. Admins can disable **Show in banner** when recording an incident that should remain on the Incidents page without being announced. Editing requires a short update note; create, close, and delete add automatic history entries. The Incidents tab shows active incidents first, followed by a timeline of resolved and deleted incidents. Both lists use most recent activity first. Expand an incident to view its updates in chronological order and access the available management actions. Changes are written to the incidents ConfigMap using the signed-in user's token; the UI checks the user's permission before showing management controls. A namespace-limited OAuth role scope permits access to this ConfigMap, while the RoleBinding limits actual management permission to `art-members`. The cookie name changes when the added scope rolls out so existing sessions sign in again and obtain the updated scoped token. Event timestamps are recorded in UTC and displayed in the viewer's local time. Add Slack threads or tickets as incident links so users can find the investigation details.

The ConfigMap-backed history retains at most 20 incidents and caps the serialized JSON at 900 KiB, below Kubernetes' 1 MiB ConfigMap data limit. Each incident retains its latest 50 history entries; older entries are dropped. When the incident count is exceeded, deleted incidents are pruned first, followed by the oldest resolved incidents. If all 20 entries are active, creating another incident returns a conflict until one is resolved or marked deleted. Writes that exceed the byte budget are rejected without saving; shorten incident details or remove old resolved/deleted incidents through the normal retention process. Retained history stays with its incident until that incident is pruned.

Update the live incident list with `oc edit configmap art-pipelines-incidents -n art-pipelines-ui`. The Argo CD Application ignores this ConfigMap's `data.incidents.json` field so live edits are not reverted by self-heal; other ConfigMap fields remain managed by Git. Projected ConfigMap updates become visible without restarting the Deployment. Use an empty `incidents` array to clear the banner and show the empty state. Missing incident files return an empty list; malformed JSON reports an unavailable incident feed, and invalid individual entries are logged and skipped.

The backend uses the OpenShift OAuth token forwarded by its sidecar. Kubernetes and Tekton Results enforce each user's namespace permissions. User credentials remain request-scoped. The optional background health cache retains calculated snapshots in process memory and checks each viewer's current namespace permissions before returning them. The OAuth client requests `user:info` and `role:art-pipelines-ui-scope:*`. The scope limits the token to the API operations in `01-oauth-scope.yaml`. To add a tenant namespace, update `PIPELINE_NAMESPACES` in the GitOps ConfigMap and restart the `art-pipelines-ui` Deployment so its environment reloads. The background collector also needs its read-only RoleBinding in that tenant. For live Konflux activity, add the ART-to-Konflux namespace mapping in `backend/pipeline_ui/konflux_activity.py` and mount the tenant’s read-only Konflux kubeconfig through art-config. Unmapped or unfinished tenants remain explicit unavailable rows; snapshots return completed reads within a 100-second server deadline.

When the saved OAuth token expires, the UI validates the session against OpenShift and automatically starts a fresh sign-in, returning to the current page and run tab. A page refresh alone does not clear the proxy cookie. Authentication failures in run history and live logs use the same recovery flow. Permission errors and service outages remain visible as errors. If sign-in does not restore the session, requests stop and a **Sign in again** action allows an explicit retry. Unsent Start/Rebuild edits may be lost during sign-in; submissions are never replayed automatically.

The pod disables automatic service account token mounting. The OAuth proxy uses an explicitly projected service account token for in-cluster OAuth discovery. The backend receives the Kubernetes CA from `kube-root-ca.crt`. Enabling the health cache adds a separate projected token mount in the backend for its read-only collector. An ingress-only NetworkPolicy limits access to the proxy to the OpenShift router while allowing outbound cluster API and Results requests.

Start and Rebuild omit `spec.timeouts`, allowing Tekton to apply the current cluster timeout defaults. Rebuilds do not copy the previous run's timeout settings.

Start and Rebuild name new `promote-assembly` runs `promote-assembly-<assembly>-<random suffix>`. For example, assembly `4.22.18` produces `promote-assembly-4.22.18-ql58s`; the default assembly produces `promote-assembly-stream-*`. The name uses the assembly submitted in the form, including edits during Rebuild. The assembly fragment is normalized to lowercase Kubernetes name characters while preserving version dots, and truncated to keep the name stem within 48 characters. An empty or unusable fragment falls back to `promote-assembly-*`. The assembly parameter passed to the pipeline retains its original value.

## BuildStatus (Beta)

The `#/health` page shows a compact matrix of scan-rooted build chains, grouped by tenant, group, and assembly. A bookmarked tenant view uses `#/health?namespace=art-acm-tenant`. The read-only `/api/pipeline-health` endpoint combines live PipelineRuns and Tekton Results, deduplicating by UID with live data preferred.

The chain starts at `layered-products-scan` and follows `build-layered-products`, `olm-bundle-konflux`, and all triggered `build-fbc` targets. Parent labels and triggered-run annotations establish relationships; `art.openshift.io/rebuilt-from` connects retries by UID. The newest explicit retry supplies the effective stage result, while original attempts remain visible in recovery history. Green requires every applicable stage and target to succeed. The scan records whether its build-data configuration contains enabled OLM operators. A group with no operators can reach green after Scan and Images. In groups with operators, confirmed operand-only builds can finish after Images while the previous full E2E result stays visible. Older runs without applicability data still require the full chain to establish green health. Dry runs, missing triggered runs, reused parent names, and missing required stages cannot establish green health.

Scans can also trigger bundle or FBC work directly, including retries of failed builds and stage releases. These branches appear in their corresponding stages and contribute failures and current activity to health. Scan-created retries with `art.openshift.io/rebuilt-from` recover their original chain; a later successful scan alone does not clear a failure. Recovery history groups attempts by FBC target or upstream stage, with failures and active retries first. Expand a row to open an original attempt or retry. Successful direct work without all four stages remains incomplete for E2E health.

LP scan recovery keeps bundle runs under the original image-build run and FBC runs under the bundle run that supplied their inputs. Recovery runs link to the previous ART attempt with `rebuilt-from` and `rebuilt-from-name`; the requesting scan is recorded separately in `art.openshift.io/recovery-scan`. The scan records created recoveries in `art.openshift.io/recovered-<hash>` annotations, which do not create build-chain edges. Retries preserve the original attempt's full operator batch, and active parents or attempts defer recovery. Normal downstream triggers continue to use the current run as parent.

Parent lookup accepts both ART UI `/#/run/<namespace>/<name>` links and legacy OpenShift console links. ART links with a `uid` select that exact live or archived run; links without a UID retain the reused-name ambiguity guard. Namespace, group, assembly, pipeline, and build timestamp checks still apply.

A successful `force-release` Bundle retry can reuse existing bundle images without creating FBC children. BuildStatus follows the original Bundle attempt's FBC work when its operator inputs match the retry. Each target must cover the complete operator batch. Scan-created FBC recovery also requires a successful, unambiguous requesting scan and all of its recorded recovery runs to be available. Relevant recorded FBC targets must have verified lineage into the chain, including when an individual target is retried again. Unrelated operator batches do not have to finish. Missing or unfinished recovery evidence cannot establish green; successful recovery updates Last E2E while retaining the original failed Bundle in Recovery history. Requesting scans verify the recovery evidence; their completion times do not replace the actual build-stage outcome time or hide a newer independent build failure.

Historical recovery batches can cover several original bundle or FBC attempts. A metadata repair can record these source UIDs in the JSON array `art.openshift.io/rebuilt-from-uids`, retaining a primary `rebuilt-from` link for existing navigation. Health validates every source's namespace, group, assembly, pipeline, OCP target, completed timestamp, and full operator NVR coverage before using that edge. An uncovered source remains failed. This does not assign one parent to a batch spanning several parents. `pyartcd.lp_recovery_repair.plan_lineage_repairs` produces metadata-only repair proposals from deduplicated live and archived runs; missing scans, ambiguous names, and partial source batches remain unresolved. Apply proposals with UID/resource-version checks for live runs and the Results record etag for archives, and retain the original metadata for rollback.

The scan resolves build records' `art_job_url` against its own cluster and namespace, reading live PipelineRuns first and Tekton Results for pruned parents and child history. Archive lookup uses the scan's `oc` credentials and the namespace's `openshift-service-ca.crt` ConfigMap; `RESULTS_API_URL` and `RESULTS_CA_FILE` can override the endpoint and CA file. The scan identity needs PipelineRun get/list access, Results record get/list access, and ConfigMap get access when no CA file is supplied. Archive failures preserve available live relationships and emit a warning. If no parent can be verified, recovery still runs, with `art.openshift.io/recovery-lineage=unresolved` and no parent label or retry claim; it cannot clear failures in an unrelated chain.

Recovery acceptance: fail a bundle or one FBC target, let a later scan recover it, and check both parent/child navigation and the original health chain. Confirm an active retry preserves the last completed result, a successful retry restores green only after all required stages and targets succeed, and prior failed attempts remain in history. Repeat with an archived original, a multi-operator batch, and force-release recovery. Confirm an unavailable archive or missing parent produces the documented warning and unresolved lineage where applicable.

Older orphaned FBC recovery runs may record `art.openshift.io/recovery-scan` without `rebuilt-from`. Health links these to the original chain only when that scan is present and a single earlier linked FBC run matches the namespace, group, assembly, OCP target, and exact nonempty operator NVR set. Dry runs, missing scans or inputs, and ambiguous matches cannot establish recovery. The inferred retry appears in recovery history without modifying cluster annotations.

The last E2E result supplies the group's health. Results are ranked across scan roots by the time of the outcome. For failures, cancellations, and warnings, this is when the latest attempt with that outcome finished. A successful sibling can update build activity while the failure time stays fixed. The current build chain prioritizes active work and recent build activity. The expanded details link to the root scan and show its timestamp. When Images fails, Bundle and FBC stages that succeeded through recovery appear gray in the collapsed row. View recovery runs opens their successful attempts by stage and target. A failed chain that stops before FBC makes the group red. Successful scans without downstream builds do not overwrite a previous build result. Failed bundle and FBC recoveries link to the failed attempt and the scan that requested it.

Expand a row for FBC targets, recovery attempts, and two build chains ordered by root scan. Show more chains fetches two earlier chains for that group using a stable root timestamp/UID cursor. Incomplete source history is reported and prevents confirming a group's green result. The page refreshes every ten seconds with active work and every thirty seconds otherwise, pausing requests while the tab is hidden.

Health discovery reads projected scan metadata from Results in pages of 5,000 while reading live runs concurrently. Up to eight groups per namespace load concurrently, and independent recovery lookup batches overlap. Downstream queries request only health fields in recent per-group time windows. Before returning a summary, the loader checks for older runs that finished recently enough to change the selected outcome. It extends the window to follow dependencies, including retries and legacy recovery links. Previous green is shown when present in the fetched history. Older completed health can therefore remain accurate while only two chains are returned for browsing. Verify initial and subsequent pages against a full-history calculation, including multiple active or scan-only roots ahead of the last completed chain, timestamp ties, source failures, live-over-archive updates regardless of read completion order, and retries of older chains.

For acceptance in `art-acm-tenant`, confirm a failed image build is red despite a successful root scan and follow its failure link. Expand ACM 2.15 to inspect all FBC target statuses, and ACM 2.17 to inspect its linked image-build retries. Verify that a later scan without builds preserves E2E health, an active newer build preserves the last completed result, and a completed successful retry restores green while retaining earlier failures. Check light/dark themes, namespace switching, refresh, archived run navigation, and expired-session recovery. The automated health tests cover complete success, fan-out failure/running states, retries, missing/ambiguous relationships, dry runs, tenant isolation, and partial history.

Navigation links and detail tabs open in the current tab with an ordinary click. Use Ctrl-click on Windows/Linux, Command-click on macOS, middle-click, or the link context menu to open a new tab. Pipeline and PipelineRun rows also support modified clicks outside their links. The selected tenant is preserved in navigation URLs, including when opening another tab. Pipeline tabs use `tab=details|runs`; PipelineRun tabs use `tab=details|components|logs|events|parameters|tasks`, preserving archived run UIDs.

## Background health cache

Set `HEALTH_CACHE_TOKEN_FILE` to a projected service account token file to enable a shared in-memory snapshot per backend process. Startup warms all configured tenants. The app's `/api/ready` endpoint waits for a complete initial snapshot, and `/api/health` remains the process liveness check. The collector reloads the token file for every collection so kubelet token rotation takes effect.

The worker refreshes active tenants approximately every 60 seconds. Requests and manual Refresh actions share the same collector. Repeated refreshes coalesce, and forced attempts are at least five seconds apart. A tenant becomes idle five minutes after its last cached read, which pauses automatic collection for that tenant. Returning to an idle page serves its snapshot immediately and starts a background refresh. The page displays the snapshot's observation time and warns when it is stale. Failed or incomplete refreshes retain the previous successful snapshot and expose a refresh warning. History pagination uses the viewer's original Results and Kubernetes read path.

Every cached response checks the viewer's current read permissions through Kubernetes SelfSubjectAccessReviews. Expired credentials fail authentication, and revoked tenant access takes effect on the next request. Viewers with partial source access or permission to read runs without permission to create access reviews use the existing request-scoped loader. That compatibility path can still take the original load time.

### Shared persistent cache

Set `HEALTH_CACHE_REFRESH_ON_START=true` on the dedicated collector to queue every configured tenant for refresh during a rollout. The regular refresh interval still applies, and existing snapshots remain readable until their replacements are published.

Set `HEALTH_CACHE_DATABASE_URL` to use PostgreSQL snapshots across UI replicas. In this mode the UI never starts a collector or needs its service token. Run `python -m pipeline_ui.health_collector` as a separate deployment with the database URL and `HEALTH_CACHE_TOKEN_FILE`. It uses the same health loader and read-only tenant permissions. A session advisory lock prevents overlapping collectors from publishing or collecting concurrently. Collector restarts reset abandoned refresh flags while retaining successful snapshots.

The database keeps `build_health_snapshots` keeps one snapshot and one coalesced refresh flag per configured namespace. Removed namespaces are pruned on collector startup. There is no refresh history or growing job queue. Snapshot payloads are capped at 16 MiB per namespace in Python and a SQL CHECK constraint (224 MiB across the 14 configured tenants). An oversized, invalid, incomplete, or failed update retains the previous complete snapshot and marks it stale. Publishing the payload, observation time, and generation uses one atomic UPDATE. Generations in API metadata make cross-replica verification possible.

The collector refuses new snapshot publications when the database reaches 512 MiB. Frequent autovacuum reclaims replaced rows and TOAST values. PostgreSQL uses 128 MiB target WAL, no replication slots or WAL archiving, 16 MiB temporary files per backend, and stderr logs outside the PVC. WAL targets are soft limits, and the database budget excludes WAL and temporary files, so these controls do not guarantee that the filesystem can never fill. Monitor PVC usage and database size and investigate sustained growth before expanding the volume. The 5 GiB gp3 PVC provides headroom for maintenance and storage overhead. One database pod provides persistence across replacement, but database restart causes a brief read interruption.

The database, credentials generator, collector, read-only RBAC, and UI deployment configuration live in [GitOps art-config](https://gitlab.cee.redhat.com/hybrid-platforms/art/art-config/-/tree/main/argocd/project/art-pipelines-ui), alongside the existing UI autoscaler. The UI application directory contains no deployment manifests. External Secrets generates the database password once (`refreshInterval: 0s`) and retains the Secret independently of the ExternalSecret. Never commit generated credentials or periodically regenerate them for a running database. The collector uses its own `art-pipelines-cache` service account, scoped through RoleBindings to the configured tenants. The UI has no collector-token mount. PostgreSQL is internal, with a NetworkPolicy allowing only UI and collector pods.

Merge and build the application code before merging the GitOps deployment change. Sync the Argo CD Application definition first so image updates for both deployments are respected. GitOps orders credentials and RBAC before the database, the database before the collector, and the UI last. The collector and UI follow the same production ImageStream. UI readiness waits for complete tenant snapshots; liveness remains independent of cache warmup. The database PVC is retained across StatefulSet replacement or scale-down. Database credentials and the PVC must be kept together during rollback or recovery.

Shared demand tracking uses a 60-second active refresh and five-minute idle pause. Manual refresh requests coalesce across replicas, including requests while a job is running. All attempts, including manual requests and failed retries, share a 60-second minimum interval per tenant. Clicking Refresh inside that window reuses the current snapshot without queuing another job or displaying a false pending refresh. UI restarts and scale-out read persisted snapshots immediately. Viewer permissions are still checked on every cached request, and Show more continues using the viewer's original history loader. A database read failure returns 503 rather than silently starting expensive collection in every replica.

Testing: run the backend suite and run `tests.test_health_shared` with `HEALTH_TEST_DATABASE_URL` pointing to a disposable database, never the serving cache database. Integration tests cover independent readers, reconnects, bounded replacements, namespace pruning, coalesced requests, idle behavior, collector exclusion, and rejected writes preserving the prior snapshot. In hackspace, compare generations and health across replicas, restart UI/collector/database pods, verify PVC identity and retained generations, and inspect database size after repeated refreshes. Keep the previous Deployment manifest for rollback to viewer-authorized loading. Retain the database credentials and PVC during rollback.

## Results fetching and autoscaling

Results record requests use `RESULTS_PAGE_SIZE`, defaulting to 1,000 records per page. The value must be an integer between 1 and 10,000. Invalid values prevent backend startup. The backend follows every continuation token. Without shared caching, run lists read current archive and live data on each request. BuildStatus polls ten seconds after a response completes while work is active and thirty seconds otherwise, pausing requests while the tab is hidden. With background caching enabled, those requests return snapshots and poll once per second while a refresh is pending.

The Argo CD Deployment manifest sets `RESULTS_PAGE_SIZE=1000` in the app container's environment, so changing it rolls the pods. The app requests 500m CPU and 512Mi memory, with limits of one CPU and 1Gi memory. The OAuth proxy requests 50m CPU and 64Mi memory with a 256Mi memory limit. Four steady UI replicas reserve 2.2 CPUs and 2.25Gi memory including the proxies; a rolling update can temporarily add one extra pod.

The Argo CD HPA manifest manages one to four replicas using the `app` container's metrics. It targets 70% CPU utilization relative to the 500m request and 700Mi average memory usage. The largest replica recommendation from either metric wins. Scale-up has no stabilization delay and uses Kubernetes' default policies. Scale-down has a five-minute stabilization window and removes at most one pod per minute. Memory scaling uses an absolute value, independent of the memory request. The HPA responds to sustained average usage; individual request spikes and shared Results service latency still require monitoring.

The Argo CD Application ignores the Deployment's `/spec/replicas` field and uses `RespectIgnoreDifferences=true` so syncs preserve HPA decisions. Sync the Application configuration before enabling the HPA. Keep the page size, resources, and HPA settings in the GitOps manifests. After merging backend changes, build the application from Git using the existing BuildConfig and let the ImageStream trigger roll out the new image.

Testing plan: run the backend suite, including multi-page Results fetching, health, authentication, and live-over-archive deduplication. Validate the Deployment, HPA, and Application with server dry runs. After rollout, measure Quay and all-tenant loads, peak memory, and sustained traffic from multiple browser sessions. Confirm fresh run states arrive through periodic polling, HPA metrics are available, replicas scale within one to four, and scale-down occurs when both metrics fall below their targets. Verify OAuth sessions across replicas and confirm an Argo sync preserves the HPA's replica count. Monitor memory, restarts, and Results latency.

## Cached PipelineRun lists

When `HEALTH_CACHE_DATABASE_URL` is configured, the existing dedicated collector also publishes `pipeline_run_snapshots`. Both `/api/runs` (including each Pipeline's PipelineRuns tab) and `/api/pipelines/latest-runs` use these summaries. All pipeline types and the complete available history are collected; live records replace archived records with the same UID. Filtering, totals, and pagination operate on the summaries without fetching Kubernetes or Results history again. Detail, log, event, and Start/Rebuild requests retain their existing paths.

The dataset shares the existing PostgreSQL pool and refresh machinery, with its own collector lock. It refreshes about every 60 seconds while used and pauses after five idle minutes. Each request checks the viewer's current permissions, including tenant group impersonation. Viewers with only partial source permissions continue using their own authorized source reads instead of receiving the collector's broader snapshot. Without a database, lists keep using viewer-authorized reads.

The UI shows the observation time, pending refresh, and stale-data state. Visible cached lists refresh every minute and poll more frequently while collection is pending; hidden tabs pause polling. Manual Refresh requests coalesce under the existing one-minute minimum interval. Initial collection returns a warming response rather than an empty-history claim. Failed, incomplete, or oversized refreshes retain the last complete snapshot. Each namespace remains subject to the existing 16 MiB payload limit and the database-wide 512 MiB write budget; history is never silently truncated to fit.

Roll out the collector image before the UI image so it creates and warms the new table. No new credentials, RBAC, database service, or GitOps setting is needed. BuildStatus readiness remains independent of run-list warmup. For acceptance, open the `art-acm-tenant/lp-unified-fbc` PipelineRuns tab, exercise search/status/date filters and pagination, and compare counts and UID links with source history. Confirm fresh states appear after collection, manual refresh retains visible rows, hidden tabs pause polling, and revoked or impersonated tenant access cannot expose shared history. Monitor collection duration, payload size, database size, and list latency.

## ReleaseStatus (read only)

`#/release-status` observes shipment preparation and GitLab CI across accessible tenants. The tab is shown only when the selected tenant has a `release-from-fbc` pipeline; the all-tenants view is available when any accessible tenant supports it. Capability is checked on tenant selection and every minute while visible. New products require no product allowlist or UI change: their configured pipeline group values establish group ownership, and preparation history supplies attempt status.

The backend checks the viewer's access to each tenant's pipeline before using its shared GitLab service credential. Shipment paths and YAML metadata must agree. MRs containing inaccessible or unowned groups, or ambiguous ownership, are withheld; detail requests are scoped to the selected release tenant. Explicit creator URLs and rebuilt-from UIDs associate preparation attempts. Sharing a group and version only groups the selector history; it does not invent a preparation link.

Set `RELEASES_GITLAB_TOKEN_FILE` to a mounted service-token file (`read_api` is sufficient). `RELEASES_GITLAB_TOKEN` is available for local development. The client issues GET requests only and never returns the token to the browser. `RELEASES_GITLAB_URL` defaults to `https://gitlab.cee.redhat.com`, and `RELEASES_SHIPMENT_PROJECT` defaults to `hybrid-platforms/art/ocp-shipment-data`. Use `RELEASES_GITLAB_CA_FILE` for an additional trusted CA bundle. HTTPS verification remains enabled. `RELEASES_PIPELINE_UI_HOSTS` optionally supplies a comma-separated set of trusted creator-link hosts; the production Pipelines UI hostname is trusted by default.

The selector groups records by tenant, group, and assembly, newest first, with previous attempts nested beneath the latest record. The workspace shows observed preparation, shipment, validation, stage, approval, production, and merge states, with Overview, Shipments, Validations, Approvals, and Activity sections. Pipeline evidence must match the MR source SHA, including a verified source parent for synthetic merge commits. Missing evidence remains unknown. Earlier job attempts stay visible; the latest attempt determines each target's result.

The default history is the last 7 days plus all open MRs. The page polls every 30 seconds while visible and checks more frequently during a pending refresh. GitLab responses may be cached for 20 seconds and shipment metadata for five minutes. Discovery is bounded to 300 MRs per query, with truncation and source errors reported. One Refresh button remains busy through list and detail loading, briefly shows Updated on success, and offers Retry on partial failure while preserving the last snapshot.

Set `RELEASE_HEALTH_CACHE_ENABLED=true` on the UI and dedicated collector to enable shared Release Status snapshots. The collector uses the existing read-only GitLab token and CA and needs permission to get the `release-from-fbc` Pipeline in each tenant. `release_health_snapshots` stores one preparation snapshot per tenant and one GitLab shipment snapshot. Collection uses a separate database lock and can run concurrently with BuildStatus. Both datasets follow the one-minute refresh and five-minute idle window. A failed source keeps its previous snapshot and Release Status reports the failure. The UI checks current permissions before serving cached preparation and reapplies shipment ownership to every MR. Selected MR details continue to verify the current source revision on demand.

Deploy the application image before enabling the release cache in GitOps. On an empty database the collector creates both snapshot tables and queues the initial refresh. BuildStatus readiness waits for the configured build snapshots, while Release Status can finish warming afterward. Existing `health_snapshots` rows are disposable cache data. The collector starts a fresh `build_health_snapshots` table and leaves the previous table untouched.

Acceptance: compare ACM and other product tenants against existing shipment MRs, preparation runs, GitLab parent/child jobs, approvals, and per-target results. Check a future tenant with a release pipeline, a tenant without one, a viewer denied tenant access, mixed-tenant MRs, unlinked failures, retries, stale source revisions, and GitLab outages. No release operations are performed by this page.

## Development

The backend is in `backend/pipeline_ui`; install with `pip install --require-hashes -r backend/requirements.lock` and run `uvicorn pipeline_ui.app:app` from `backend`. The frontend is in `frontend`; run `npm ci` and `npm run build`. Browser requests need an OpenShift OAuth proxy in front of the backend.

Run backend tests from `backend` with `python -m unittest discover -s tests`. Run frontend request and authentication tests from `frontend` with `npm test`.

For timeout acceptance after deployment, rebuild a harmless test run with an older timeout and confirm the new run receives the current cluster default. Verify the source run's timeout remains unchanged.

## Pilot and promotion

The deployment manifests are managed in [GitLab art-config](https://gitlab.cee.redhat.com/hybrid-platforms/art/art-config/-/tree/main/argocd/project/art-pipelines-ui). For a new cluster, apply those manifests directly, leaving the Deployment until last. Once the Route exists, run `python3 art-cluster/pipelines/ui/bootstrap_oauth.py` from the art-tools repository root to create a dedicated OAuth client and namespace Secret. The client requests a role scope across tenant namespaces, which a service account OAuth client cannot request. The bootstrap script reuses existing credentials on subsequent runs and keeps them out of Git. Then apply the Deployment. Before enabling the Argo CD application on a new cluster, create the Route and run the same bootstrap script. Changing the proxy cookie name when narrowing scopes forces existing browser sessions to obtain the new scope.

Changing the requested scope does not erase earlier OAuth consent or revoke old access tokens. When migrating this client away from `user:full`, remove only `OAuthClientAuthorization` and `OAuthAccessToken` objects whose `clientName` is `art-pipelines-ui`, then have users reopen the UI and approve the narrower request. This is a one-time migration; do not delete authorizations or tokens for other clients.

The BuildConfig's Git `contextDir` is `art-cluster/pipelines/ui`. To build unmerged local code safely, stage only the `ui` directory under that same relative path in a temporary directory, excluding `node_modules` and `dist`, then run `oc start-build art-pipelines-ui -n art-pipelines-ui --from-dir=<staging-root> --follow`. After the application code is merged into `openshift-eng/art-tools:main` and any manifest changes are merged into GitLab art-config, build from Git with `oc start-build art-pipelines-ui -n art-pipelines-ui --follow`. On a new cluster, create the [Argo CD Application from art-config](https://gitlab.cee.redhat.com/hybrid-platforms/art/art-config/-/blob/main/argocd/apps/art-pipelines-ui.yaml) to adopt the same resources. The Deployment follows the `art-pipelines-ui:latest` ImageStreamTag; a successful new build updates its image automatically. Argo CD ignores that image field so a sync does not roll it back.

For acceptance, verify that the consent screen lists `user:info`, `role:art-pipelines-ui-scope:*`, and `role:art-pipelines-ui-scope-incidents-admin:art-pipelines-ui` rather than `user:full`, and that the scoped token cannot read a Secret. Confirm that a reader sees only authorized namespaces, the Pipelines list shows the latest live or archived run and opens it, PipelineRuns shows status and duration for active and completed runs, a user with PipelineRun create permission can start and rebuild a harmless test Pipeline, and an archived run's logs load after its pod is removed. Verify that an `art-members` user can create, edit, close, and soft-delete an incident, that deleted history remains visible and is eventually pruned under the configured limits, that the banner and incident list refresh, and that a user outside the group sees the incident but has no management controls or write access. For Events, open an active run and confirm that PipelineRun, TaskRun, and pod events appear and update within 10 seconds; confirm a completed run stops polling and Refresh fetches its remaining cluster events. The `art-rhosdt-tenant` Results API has returned logs for a completed run during development.

For the theme, switch between light and dark on the Pipelines list and verify that the header, PipelineRuns, run detail tabs, logs, and Rebuild form remain readable. Reload and confirm that the chosen theme persists. Switch namespaces on each list page and confirm that the current page remains selected.

For parent navigation, open a PipelineRun with an `art.openshift.io/parent-pipelinerun` label and confirm the banner shows a clickable parent name that opens the parent run. Repeat with a parent that has been pruned from the cluster but remains in Tekton Results. Confirm a run without the label has no parent link. Open a parent run and confirm its banner links to the live and archived children with that label, including newly triggered children after Refresh. For rebuild navigation, create a new rebuild and confirm its header's **Rebuilt from** link opens the source run, including when the source is archived.

For live logs, open an active run and confirm new log lines appear without waiting for the 10-second run status refresh. Confirm the log panel follows new lines, pauses when scrolled up, and resumes when scrolled back to the bottom. Confirm a newly started task step appears within a few seconds. After completion, confirm the final log snapshot remains available and the archived run still loads logs from Tekton Results.

For session recovery, use an expired UI session in a normal browser window and confirm a request starts sign-in without clearing cookies or opening incognito. After signing in, confirm the same PipelineRun and tab reopen and active logs resume. Repeat from PipelineRuns history and a Start/Rebuild form; confirm no run is submitted automatically after login. Verify a namespace permission error does not start sign-in and a failed sign-in attempt shows **Sign in again** without repeated redirects.

For a product team member with access to a single tenant, verify that **All accessible tenants** loads that tenant's latest runs, PipelineRuns, and BuildStatus without an access warning for unrelated tenants. Repeat with the tenant selected explicitly. Tekton Results returns HTTP 401 for namespace permission denials as well as invalid tokens; the backend checks the OpenShift session before treating a Results 401 as a permission denial. Confirm an expired token still returns 401 and triggers session recovery, while a valid user denied Results access receives a permission error and available live runs remain visible.

## Component results

When `build-layered-products` excludes images after a rebase failure, it records their names in `art.openshift.io/rebase-warning`. If the remaining build completes successfully, the ART UI shows an orange **Warning** in run lists, run details, status filters, and BuildStatus. The run message lists the excluded images. Active runs remain Running, and subsequent build failures or cancellations retain their native outcome. When no requested images remain after rebase, the pipeline still fails. Bundle, FBC, and OCP pipeline outcomes are unchanged. Tekton itself still reports successful execution because it has no native warning outcome; this is an ART UI status derived from the annotation.

Roll out both the UI image and the ART tools image used by LP tasks. Only new runs using the updated ART tools record this warning; existing runs are not backfilled. After rollout, test one failed rebase with a successful surviving image, a fully successful build, all images failing rebase, a later build failure, and a successful retry. Confirm the warning appears in list/detail/health views and successful operators still trigger bundle builds.

New `build-layered-products`, `olm-bundle-konflux`, and `build-fbc` runs publish version 1 JSON build reports in `art.openshift.io/component-build-<hash>` annotations, with a reporting marker in `art.openshift.io/component-report`. The run detail API reads these from both live resources and Tekton Results. This UI change can be deployed before the ART tools reporting change; older runs display “Component build results were not recorded”. Rebuilds start with fresh reports.

The Components tab shows one row per component with its overall result and the ordered Build → Conforma ITS → Base image release stages. Stage columns are selected from the complete run and its attempt history; filtering does not hide them. Custom ITS is not displayed, but existing execution and result gating remain unchanged. Stages link to recorded Konflux resources. “Not enabled”, “Not run”, “Not applicable”, and “Not recorded” remain distinct. Failed parents are listed as dependency blockers, with links that clear filters and focus the parent component.

The current build attempt supplies the overall result together with its blocking checks. A successful image build followed by a failed release or Conforma check keeps Build Succeeded and identifies the failed stage. Expand the attempt count to see complete stage sequences, reasons, and PipelineRun links, newest first. Successful retries retain earlier failures without inheriting their failed result. Summary counts and filters use the overall result; “Has failed attempts” includes earlier build and check failures. Preparation failures retain earlier builds without displaying them as current work. Reused, skipped, and dry-run builds remain distinct, with no fabricated links. Unfinished build or check results become Unknown after the ART run ends. Reporting or annotation capacity failures display an incomplete-report warning.

Check definitions and results use the optional `checks` array on each version 1 component report. Entries contain `kind` (`conforma`, `custom`, or `release`), `name`, `blocking`, `status`, `reason`, and `url`. Doozer resolves release applicability from the release label before other Dockerfile validation and declares confirmed required releases before building. Each attempt retains its own checks and optional `releaseRequired` flag; null or absent means unknown. Embargoed images do not require release, and a source failure before applicability is known does not invent a required release. The optional `currentAttempt` resets to null for new invocations and direct no-build outcomes; `blockedBy` records failed parents. The API also recognizes the existing parent-failure reason in older reports and marks whether current-attempt and per-attempt check data were recorded. Updates use existing ART PipelineRun annotations. Live and archived reports use the same API, without Konflux credentials, a new database, or additional queries.

Rollout: deploy the UI image using the existing BuildConfig, then publish the ART tools image containing the updated reporter and Konflux clients and ensure future ART tasks use it. The UI can be deployed first and remains compatible with older reports. Existing runs, including previously recorded successful builds followed by ITS failures, are not backfilled. No Argo, OAuth scope, or RBAC changes are needed.

Testing plan: run reporter, image builder, backend, and frontend suites, then `npm run build` and lint checks. Inspect light/dark and narrow-screen views with build, Conforma, and release failures; recovered and exhausted retries; dependency navigation while filtered; missing historical results; preparation failures after earlier successful builds; reused/skipped/dry-run builds; and cancellation or interrupted checks. Verify live and archived API results match, reporting failures remain nonfatal, and gating/retry behavior is preserved.

## Backend dependency updates

The UI image installs the exact versions and package hashes in `backend/requirements.lock`; it does not use the repository's `uv.lock`. After changing `backend/requirements.txt`, regenerate the lock from this directory with `uv pip compile backend/requirements.txt --python-version 3.12 --universal --generate-hashes --no-annotate --output-file backend/requirements.lock`. Use `--upgrade-package NAME` when intentionally updating an existing pin. Install with hash verification and rerun backend tests before publishing the image.

## BuildHistory

BuildHistory adapts the build explorer from `openshift-eng/art-dashboard-ui`'s `art-build-history` branch to this UI's light and dark themes. Select a tenant or **All accessible tenants**, then one enabled group before searching; there is no all-groups option. The backend reads the viewer-accessible build and release Pipelines in the selected tenant scope and takes the exact `group` defaults and enum values. `art-openshift-tenant` also includes only exact `openshift-x.y` version branches from the production `openshift-eng/ocp-build-data` repository, discovered only after the viewer passes that tenant’s Pipeline read check. Base-image branches and version branches with suffixes are excluded from discovery. The public branch list is cached for 15 minutes; a failed refresh retains the last successful list, and an initial failure returns a retryable error. All accessible tenants combines only groups from tenants the viewer can read; choosing a specific tenant restricts the list to that tenant. Every search requires an explicitly selected enabled group, and build details stay within the same authorized group scope. Missing, wildcard, and foreign search groups are rejected by the API. The browser cannot broaden this scope. Embargoed records are excluded.

Reads use the Firestore MongoDB-compatible mirror introduced by [art-tools #4102](https://github.com/openshift-eng/art-tools/pull/4102), without a BigQuery client or fallback. The collections are `builds`, `bundles`, and `fbcs` in `art-builds-firestore`. The latest event for each build supplies its current outcome, so completed builds do not remain Pending. The LP sidebar exposes Group, Name, NVR, Assembly, Outcome, Build type, and Build time, with 24-hour, 7-day, 30-day, and custom ranges. Verified `art-members` also see Hermetic, Image SHA, Source repository, Source commit, and ART job URL filters. Record ID and Engine controls are omitted for everyone; the engine stays Konflux. Impersonating an LP group uses the LP filter view. Relative ages such as “13 hours ago” appear below compact timestamps and refresh every minute without fetching builds again; the exact timestamps retain the Local/UTC switch. The results table has a bounded scroll area with horizontal scrolling and sticky headers, so all columns remain reachable at narrow widths or higher browser zoom. Konflux is the default engine, and images default to hermetic builds. Bundle and FBC schemas have no hermetic field and remain included. Queries default to seven days, accept ranges within the last 180 days, and return at most 1,000 builds with an explicit truncation warning. Only build details fetch package lists. The results table's Logs link opens the ART pipeline logs; there is no separate BuildHistory log view.

The backend uses refreshable Google Application Default Credentials with MongoDB OIDC over TLS, matching the writer's authentication. Provision a dedicated read-only Google service identity for the UI; [Datastore Viewer](https://docs.cloud.google.com/firestore/mongodb-compatibility/docs/security/iam) (`roles/datastore.viewer`) provides the Firestore read permissions. Mount its ADC configuration through the deployment's secret/workload-identity configuration and set `GOOGLE_APPLICATION_CREDENTIALS` to that file when needed. Credentials remain on the server. `BUILD_HISTORY_FIRESTORE_HOST` and `BUILD_HISTORY_FIRESTORE_DATABASE` optionally override the writer's current endpoint and database. Database operations and credential refresh are bounded to ten seconds. Missing credentials or a Firestore outage affect only BuildHistory requests, which return a retryable error.

Firestore contains only mirrored events within its retention window. A missing mirror record appears as unavailable; the page never queries BigQuery to fill gaps. Deployment configuration remains in GitLab art-config, whose `art-pipelines-ui` BuildConfig uses `openshift-eng/art-tools:main` and `art-cluster/pipelines/ui`.

Acceptance: select ACM and verify that only its configured ACM/MCE groups appear, then switch to Logging and confirm the filters and results reset. Fetch image, bundle, and FBC builds; filter by group, name, NVR, assembly, outcome, build type, and build time. Verify All accessible tenants combines only readable tenant groups, selected tenants stay isolated, and ART/LP impersonated sessions show the appropriate search fields. Verify requests default to Konflux and hermetic builds and removed filters from older URLs do not remain active. Compare build details with the recorded pipeline and verify that Logs opens the ART pipeline logs. Confirm terminal outcomes supersede Pending, package filtering and JSON downloads work, and URLs reopen the same search or build-detail view. Legacy links with `logs=true` open build details. Check sorting, column selection, pagination, empty/error/truncation states, and both themes. Repeat with a viewer denied tenant access, a foreign group/record ID, missing Google credentials, and unavailable Firestore.

## Default tenant preference

Open the username menu and select **Preferences** to choose a default tenant or
**All accessible tenants** when more than one tenant is accessible. Single-tenant
users see their tenant name and use it automatically. Save stores the choice for
that signed-in user and cluster in this browser and applies it immediately. The
header tenant selector remains temporary
and does not overwrite the saved default. Other browsers/devices need their own
setting. Storage failures are reported in the dialog instead of claiming success.

On the bare landing page (no hash route, `#`, or `#/`) and `#/pipelines` without a
`namespace` query parameter, startup resolves the user, accessible tenants, and
preference before fetching tenant-specific page data.
Saving updates the current filter and URL. Explicit tenant choices (including
`#/pipelines?namespace=` for all tenants), `#/runs`, and resource links retain their
filters, queries, tabs, and run UIDs, whether or not they select a tenant. Clicking navigation links
uses existing behavior. A saved tenant that is no longer accessible falls back
with a notice on the landing page. Backend authorization is unchanged.

Acceptance: save a default and verify the current filter updates immediately.
Open the bare landing URL and `#/pipelines` to verify the saved tenant. Open
`#/pipelines?namespace=` to verify an explicit all-tenant choice takes priority.
Select all tenants in the header and reload to verify it stays selected without
overwriting the saved default.
Open existing page/resource links and verify resource identity, tabs, and UIDs are
preserved. Open Preferences before tenant discovery finishes and verify that a
saved multi-tenant default appears and saves correctly, and the sole tenant shown
is also the one saved. Also test Cancel,
a different account, revoked access, blocked browser storage, keyboard navigation,
Escape, dialog focus, and narrow/dark layouts.

## Build Health

Build outcomes defaults to the last 24 hours in both the UI and API. Explicit
7-day and 30-day shared links retain their selected period.

When `HEALTH_CACHE_DATABASE_URL` is configured, Firestore outcomes and Konflux
PipelineRun reads reuse the existing PostgreSQL database for an on-demand cache
with a 60-second lifetime. The UI initializes its own `build_health_queries`
result table and a bounded `build_health_query_leases` table; no collector or
GitOps configuration changes are required.

Each request verifies current viewer access before using cached data. Firestore
keys include the exact authorized groups and every query filter, including
pagination and explicit time bounds. Konflux PipelineRun keys use the cluster,
tenant namespace, and build selector. Detailed and aggregate views reuse the
same per-tenant reads; authorization and aggregate-only redaction are applied
on every request. Worker allocations and public capacity are cached separately
for the same lifetime. Tokens and kubeconfig contents are never persisted.

Short database transactions claim per-query leases to coalesce misses across
replicas. Source requests run without holding a database connection or write
slot, preserving the existing Konflux collection concurrency. At most two
cache-write transactions per replica leave one pool connection available for
cached reads and readiness. Worker-source timeouts start when the API read
starts; the overall snapshot request deadline still applies. Ownership is checked
again before publication, and abandoned leases expire after 100 seconds.

The first request after expiry waits for fresh source data. There are no scheduled
source reads while idle, and Refresh reuses an unexpired result. Failed loads are
not cached, and database failures return a retryable error without fanning out
uncached source queries. The cache retains at most 128 results, 128 in-flight
leases, and 64 MiB of serialized payloads, with a 16 MiB per-result limit and the
existing 512 MiB database write budget. Expired entries are removed on the next
cache fill. Without the shared database, local development keeps the uncached
loader.

Cache acceptance: open both source tabs through two UI replicas and verify that
matching requests reuse source data until expiry, then refresh on demand. Check
that pending ages advance without changing the source timestamp, revoked tenant
access hides cached builds, shared load omits run identities, and failed reads
remain unavailable rather than appearing as zero builds.

The Build Health tab reads the tenant-authorized Firestore `builds`, `bundles`, and
`fbcs` collections through `/api/build-health`. It includes every matching build
attempt started in the selected 24-hour, 7-day, or 30-day window, with filters for
group, component name, type, assembly, and outcome. Select a tenant or **All accessible tenants** to combine only viewer-readable groups. Image, Bundle, and FBC types can be selected together; none selected includes all types. Build Health always queries Konflux builds. Pending and final events are collapsed to the
latest event per build ID before counting. Success rate excludes pending,
cancelled, and unknown outcomes. Median and P95 durations use successful and
failed builds with valid start/end timestamps; they include the whole build,
not individual TaskRun step durations. Raw logs and package lists are never read
for this view. Only viewer-readable groups are queried; embargoed records are
excluded using the same policy as BuildHistory.

The compact stacked area chart defaults to daily outcomes for multi-day windows.
Select a day to inspect hourly outcomes, then select an hour to list matching
builds. Daily/Hourly controls also change the whole selected period. Legend
buttons filter by the precise recorded outcome after event deduplication. Outcome dropdowns in the filter bar and matching-build list use the same selection; **Failed (all errors)** combines all error stages and timeouts. Changing the build-list outcome preserves the drilled time interval. The
build list returns 50 records per page while counts cover every matching build;
record links open the existing tenant-scoped BuildHistory detail view. Shared
URLs retain applied filters and the chart's zoom window.

Manual acceptance: select two tenants and verify group isolation, compare a
component with BuildHistory, drill from a day to an hour and open a build,
check pagination and legend filtering, reopen a shared zoomed URL, inspect
zero-result and Firestore-error states, and check both themes and narrow layouts.

Build Health opens on the **Overview** timeline. The **Components** view ranks
components by failed attempts within the same applied period, group, type, and
outcome filters. Selecting a component fetches its exact name, group, and build
type; it cannot accidentally include a similarly named component. The side pane
shows success/failure counts, P95 duration, and paginated links to build records.

Component acceptance: switch from a zoomed day to Components, search the list,
select similarly named image/bundle components, page through attempts, open an
exact build record, and return to the saved Components URL. Check failed-only,
zero-result, missing-timestamp, and denied-tenant cases.

The header groups **CronJobs**, **Pipelines**, and **PipelineRuns** under
**Pipelines**, and **BuildStatus**, **Build Health**, and **BuildHistory** under
**Builds**. Dropdown links retain the selected tenant
and native open-in-new-tab behavior; arrow keys, Escape, Tab, and outside clicks
operate the dropdowns.


### Shared tenant workspace and live builds

Build Health shares a tenant sidebar between **Build outcomes** (Firestore) and
**Live builds** (the Konflux cluster API). Tenant selection stays in sync with the
header and shared URLs. Historical Overview and Components drill-downs remain
available within Build outcomes. Sidebar counts appear on Live builds and count
active PipelineRuns; the historical sidebar identifies the Firestore tenant scope
without issuing additional per-tenant history queries.

Live builds poll every 60 seconds automatically, without refresh controls.
With the shared database configured, Konflux PipelineRun and worker reads are
reused across replicas for 60 seconds and refresh only on demand. Viewer access
is checked for each tenant before reading cached PipelineRuns. Overlapping requests
are skipped, hidden pages pause reads, and returning to the tab reads immediately.
Incomplete reads remain marked unavailable and
are excluded from totals. Priority uses the Kueue priority-class label (P1 highest).
Requested target architectures come from the `build-platforms` PipelineRun
parameter: worker platform suffixes `amd64` and `aarch64` normalize to `x86_64` and
`arm64`. Exact subsets are retained; absent metadata is **Not reported**. Each
PipelineRun counts once, including builds that target several architectures.
Architecture and status filters combine with priority or creation-time sorting.
The former `#/konflux-activity` URL opens the shared workspace on Live builds.

Running remains a count of PipelineRuns. Every authorized tenant group sees
**Shared cluster load**, including single-tenant and impersonated sessions. Its
running, pending, active and oldest-pending counts cover all configured tracked
ART tenants, including the viewer's own work. This lets a team compare its own
queue with shared demand without browsing other teams' builds. The shared load
dropdown starts collapsed and keeps only the running PipelineRun count visible.
Expanding it shows active, pending and oldest-pending totals, plus running and
pending counts for multi-arch builds (two or more distinct target architectures)
and single-arch builds. Missing target metadata is reported separately and stays
included in the shared totals. Each PipelineRun counts once; platform aliases and
flavors do not turn a single architecture into a multi-arch build.

IBM capacity appears separately as the lowest configured worker-slot limit across
ppc64le and s390x. It applies to worker tasks targeting those architectures,
including single-arch IBM builds. Running PipelineRuns are never divided by this
limit or labeled as a capacity percentage. A nested **IBM worker usage** dropdown
shows allocated slots, configured limits and waiting tasks per IBM platform;
partial worker coverage and unknown capacity remain explicit.

`/api/konflux-load?access_namespace=<ART tenant>` verifies the viewer's access to
that configured ART tenant before reading shared Konflux totals with the mounted
service credentials. The access namespace authorizes the request; it does not
filter the shared totals. This aggregate-only response deliberately omits tenant
rows, namespaces, build/run identifiers, components, console links, and per-tenant
errors. It includes only counts, coverage, aggregate platform pools, and public
capacity source links. Teams outside the tracked ART set are excluded.

Detailed `/api/konflux-activity` responses retain per-tenant viewer authorization.
Single-namespace sessions request only their namespace. Multi-namespace sessions
request the configured tenant list for sidebar counts; per-tenant authorization
determines which rows include build details, and the selected tenant is displayed
locally. No All tenants option is required to see shared load. Legacy selected `worker_usage` requests
remain tenant-scoped; unscoped detailed worker snapshots remain ART-only. The UI
uses the separate aggregate endpoint for shared context for every group.

Worker usage reads assigned-host and waiting-for-platform TaskRun labels from
all configured tracked ART tenants for the shared summary. It follows every continuation
page at one collection resource version across assigned/waiting selectors,
deduplicates TaskRun UIDs, and excludes completed tasks and cancelled
waiters. Allocated slots and waiting tasks are separate counts. A multi-arch
PipelineRun can use multiple slots. These are TaskRun allocations, not counts
of PipelineRuns or distinct VMs. Local Kubernetes tasks contribute to their
architecture total and have no VM pool limit in the platform table. Partial
worker coverage remains explicit and is independent
of PipelineRun coverage; failed reads are never represented as zero usage.

Each worker snapshot reads kflux-ocp-p01's `host-values.yaml` and inherited ring-2
host configuration chart from `redhat-appstudio/infra-deployments` on GitHub.
Static host concurrency is summed per platform. Rendered Linux cloud pools use
their individual `max-instances` overrides or chart defaults. Architecture limits
use the lowest individual cloud-pool limit within x86 and ARM rather than summing
variants. Shared load uses only the IBM limits for its separate capacity reference.
Unknown capacity stays unknown while build counts remain available. Other teams are
excluded from usage and may occupy unfilled capacity. These values describe ART
worker allocations against shared configured limits, not idle VMs, tenant quotas,
or measured CPU utilization. The page polls every 60 seconds and reuses the
60-second shared source cache. Snapshot timestamps retain their source
observation time, while pending ages are recalculated for each response.

Set **Time display** under the account menu's **Preferences** dialog. Saving
applies Local/UTC across pages and preserves relative ages; Cancel discards the
draft. Changing only Time display preserves the current tenant selection.

Acceptance: switch tenants and then source tabs, compare each source's totals,
check exact mixed architecture badges and filters, sort both directions, and open
PipelineRun console links. Test partial coverage, failed refresh with a previous
snapshot, a missing tenant mapping, and an idle tenant. Expand the shared load
dropdown, compare the multi-arch, single-arch and unreported counts with the shared totals, and expand IBM worker usage. Confirm
both dropdowns start collapsed and refreshing preserves their open state;
check unknown capacity and partial build coverage remain explicit;
confirm a single-tenant group sees its own build details alongside shared totals
from all tracked ART tenants. Verify the aggregate response contains no other
tenant names, run IDs or component details, and that direct cross-tenant detail
requests remain denied. Switch tenants rapidly and verify both scopes stay clear.
Save and cancel timezone changes, reload a shared live URL, and inspect dark and narrow layouts.

## Embedded pipeline guidance

The MTA pilot covers all ten core layered-product Pipelines. Bundle and FBC
builds are documented as downstream automation; ART members can also start them
manually for recovery, troubleshooting, or targeted rebuilds. Guidance comes from
the current Tekton Pipeline,
including when rebuilding an older run. Native `spec.description` and
`spec.params[].description` remain the summary and parameter help. Optional JSON
in `metadata.annotations["art.openshift.io/pipeline-documentation"]` supplies:

- `version`: `1`.
- `summary`: optional structured text for named links in the detail summary; native
  `spec.description` retains an equivalent plain-text summary for other clients.
- `sections`: ordered objects with a plain-text `title`, optional `body`, and
  optional `items`. Bodies and individual list items may be strings or ordered
  arrays of strings and `{ "label": "ocp-shipment-data", "url": "https://host/project" }` links.
  Bodies and Start/Rebuild guidance also accept `{ "strong": "important label" }`
  emphasis segments. Named links use the existing `safeUrl()` validation; unsafe
  targets display only their escaped label. The UI highlights the `What success means` section.
- `beforeStart`: text or structured guidance displayed inside both Start and Rebuild.
- `afterStart`: optional text or structured next-step guidance below the grouped fields.
- `scope`: optional `{ "label": "Assembly", "value": "stream" }` display rows.
- `parameterGroups`: ordered objects with `title`, `parameters` (existing names),
  and optional `collapsed` boolean. Ungrouped parameters remain first. Unknown or
  repeated names never remove or duplicate real fields. Rebuild values, required
  fields, and validation errors expand groups so inputs remain accessible.

Descriptions and annotation text must be product-neutral. Tenant-specific defaults,
allowed values, and schedules stay in tenant configuration. The pilot's hourly
schedule is documented in its scheduler annotation; update that text if its
CronJob schedule changes. Do not copy hourly timing to other tenants without
checking their CronJob. Plain HTTP(S) URLs reuse the existing incident linkifier
and BuildHistory URL validator, rendering links in a new tab with
`noopener noreferrer`. Targets containing credentials and non-HTTP(S) or malformed
URLs stay plain text. HTML and other Markdown remain escaped text. Missing,
malformed, or unsupported documentation falls back to the existing parameter-only
presentation.
Execution settings and submission payloads do not depend on documentation.

### Testing embedded guidance

Run the backend and frontend checks described under Development. Documentation
coverage includes the detail/form API, invalid-annotation fallback, escaped text,
parameter grouping, and preservation of previous run values. In art-config, run
`python3 -m unittest discover -s tests -p 'test_*.py'` and
`python3 -m yamllint --strict .`. Its contract checks the actual parameter
names and hourly CronJobs against the embedded scheduler guidance.

Before rollout, compare the changed manifests with their base revision after removing
only the new annotation and description fields. Defaults, enums, tasks, scripts,
service accounts, and scheduling must be identical. Build the UI image before
syncing the tenant documentation manifests. Either order is backward compatible,
but the new UI is needed to display the structured guidance.

For visual acceptance, open each documented Pipeline's Details and Start form, then cancel.
Verify the approved wording, parameter help, real defaults, release group dropdown,
optional groups, keyboard navigation, narrow layouts, and light/dark themes. Open
Rebuild on an existing run and cancel: previous values should remain prefilled and
advanced groups containing them should be open. Compare a Pipeline without
the annotation to confirm the existing layout remains. Opening or cancelling these
forms must not issue `POST /api/runs`.

Use a local browser with intercepted API responses to test submission: serve the
changed manifests through the real detail/form serializers, intercept `POST /api/runs`,
and compare the values with the form before any request can reach the cluster.
No live pipeline execution is needed for this documentation change. In particular,
the scheduler has no dry-run input and can launch real work; release test mode
creates a real MR. Any later live functional test is a separate operational action.
