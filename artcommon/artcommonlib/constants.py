# constants shared across multiple sub-projects

RHCOS_RELEASES_BASE_URL = (
    "https://releases-rhcos--prod-pipeline.apps.int.prod-stable-spoke1-dc-iad2.itup.redhat.com/storage/releases"
)
RHCOS_RELEASES_STREAM_URL = (
    "https://releases-rhcos--prod-pipeline.apps.int.prod-stable-spoke1-dc-iad2.itup.redhat.com/storage/prod/streams"
)
BREW_HUB = "https://brewhub.engineering.redhat.com/brewhub"
BREW_DOWNLOAD_URL = "https://download.devel.redhat.com/brewroot"
RELEASE_SCHEDULES = "https://pp.engineering.redhat.com/api/v7/releases"
DEFAULT_PLASHET_BASE_URL = "https://ocp-artifacts.engineering.redhat.com/pub/RHOCP/plashets"

# Environment variables to disable Git stdin prompts for username, password, etc
GIT_NO_PROMPTS = {
    "GIT_SSH_COMMAND": "ssh -oBatchMode=yes",
    "GIT_TERMINAL_PROMPT": "0",
}

CDN_PUSH_ADVISORY_TYPES = ("rpm", "rhcos")

ACTIVE_OCP_VERSIONS = [
    "4.12",
    "4.13",
    "4.14",
    "4.15",
    "4.16",
    "4.17",
    "4.18",
    "4.19",
    "4.20",
    "4.21",
    "4.22",
    "4.23",
    "5.0",
    "5.1",
    "5.2",
]

# Last standard (non-bridge) minor for each OCP major release, used when crossing
# major version boundaries (e.g. 5.0 -> 4.22, 4.22 -> 5.0).
# Bridge releases such as 4.23 are active compat siblings of a new major (5.0)
# and must NOT be included here or in lineage calculations. Keep bridge versions
# in ACTIVE_OCP_VERSIONS only.
# Use None for major versions where the maximum minor is not yet known.
LAST_OCP_MINOR_VERSION = {
    3: 11,  # OCP 3.11 was the last 3.x release
    4: 22,  # Last standard 4.x before OCP 5.0 (excludes bridge 4.23)
    5: None,  # OCP 5.x max minor not yet known - allows infinite growth
}

# OCP 5.x compat bridge on 4.x: 5.0 -> 4.23, 5.1 -> 4.24, ...
OCP5_BRIDGE_MINOR_BASE = 23

# Konflux DB related vars
GOOGLE_CLOUD_PROJECT = 'openshift-art'
DATASET_ID = 'events'
BUILDS_TABLE_ID = 'builds'
BUNDLES_TABLE_ID = 'bundles'
FBCS_TABLE_ID = 'fbcs'
TASKRUN_TABLE_ID = 'taskruns'
FIRESTORE_DATABASE_ID = 'art-builds-firestore'
FIRESTORE_HOST = '6383da49-f36d-4f96-8ad3-3f6ace53a25a.nam5.firestore.goog'

REDHAT_GITLAB_URL = "https://gitlab.cee.redhat.com"
SHIPMENT_DATA_URL_TEMPLATE = "https://gitlab.cee.redhat.com/hybrid-platforms/art/ocp-shipment-data"
SHIPMENT_CONFIG_KINDS = ("image", "extras", "metadata", "fbc", "microshift-bootc")

# Redis related vars
REDIS_HOST = 'master.redis.gwprhd.use1.cache.amazonaws.com'
REDIS_PORT = '6379'

# Telemetry
OTEL_EXPORTER_OTLP_ENDPOINT = (
    "http://internal-a344ed20604f143d7955b3c06c517eb8-1688607883.us-east-1.elb.amazonaws.com:4317"
)

# Registry paths for authentication and image operations
REGISTRY_QUAY_OCP_RELEASE_DEV = "quay.io/openshift-release-dev"
PRIVATE_RELEASE_IMAGE_REPO = f"{REGISTRY_QUAY_OCP_RELEASE_DEV}/ocp-release-priv"
REGISTRY_QUAY_OPENSHIFT = "quay.io/openshift"
REGISTRY_QUAY_CI = "quay.io/openshift/ci"
REGISTRY_QUAY_PROXY_CI = "quay-proxy.ci.openshift.org/openshift/ci"
REGISTRY_CI_OPENSHIFT = "registry.ci.openshift.org"
REGISTRY_REDHAT_IO = "registry.redhat.io"
REGISTRY_BREW = "brew.registry.redhat.io"
KONFLUX_DEFAULT_IMAGE_REPO = "quay.io/redhat-user-workloads/ocp-art-tenant/art-images"
KONFLUX_IMAGE_TEST_REPO = "quay.io/redhat-user-workloads/ocp-art-tenant/art-images-test"
SD_HANDOFF_REPO = "quay.io/redhat-user-workloads/ocp-art-tenant/sd-handoff"
RHCOS_IMAGE_REPO = "quay.io/redhat-user-workloads/ocp-art-tenant/art-rhcos-images"
KONFLUX_DEFAULT_FBC_REPO = "quay.io/redhat-user-workloads/ocp-art-tenant/art-fbc"
KONFLUX_PRIVATE_FBC_REPO = f"{KONFLUX_DEFAULT_FBC_REPO}-priv"

KONFLUX_DEFAULT_BUILD_PRIORITY = 6
KONFLUX_GOLANG_BUILD_PRIORITY = 3
KONFLUX_RELEASE_BUILD_PRIORITY = 2
KONFLUX_BACKGROUND_BUILD_PRIORITY = 7

# Golang builder image metadata key
GOLANG_BUILDER_IMAGE_NAME = 'openshift-golang-builder'
# Golang rpm package name
GOLANG_RPM_PACKAGE_NAME = 'golang'
# Label and env var for injecting exact golang NVR into builder images
GOLANG_NVR_LABEL = 'io.openshift.build.golang-nvr'
GOLANG_NVR_ENV = '__doozer_golang_nvr'

# Default namespace for Konflux operations
KONFLUX_DEFAULT_NAMESPACE = "ocp-art-tenant"

# Max concurrent scan-sources operations to prevent OOM on buildvm
SCAN_SOURCES_CONCURRENCY_LIMIT = 16

# Base URL for fetching ReleasePlanAdmission YAMLs from konflux-release-data (GitLab raw)
OCP_RPA_BASE_URL = (
    "https://gitlab.cee.redhat.com/releng/konflux-release-data/-/raw/main/"
    "config/kflux-ocp-p01.7ayg.p1/product/ReleasePlanAdmission/ocp-art"
)

COREOS_RHEL10_STREAMS = [
    "rhel-coreos-10",
    "rhel-coreos-10-extensions",
]

# Distgit keys of ART-built RHCOS node images and extensions for RHEL 9 and 10.
RHCOS_ART_IMAGE_KEYS = frozenset(
    {
        'rhcos-node-image',
        'rhcos-node-extensions',
        'rhcos-node-image-rhel10',
        'rhcos-node-extensions-rhel10',
    }
)

# Legacy constant removed - use get_art_prod_image_repo_for_version() from artcommonlib.util instead

# ---------------------------------------------------------------------------
# freeze_automation
# ---------------------------------------------------------------------------
# Single source of truth for the valid `freeze_automation` values. These are
# shared by doozer (group.yml enforcement in doozerlib.runtime), pyartcd (the
# pipeline freeze checks in pyartcd.util), and the global master switch stored
# in config/automation.yml on ocp-build-data main. The master switch takes
# precedence over group values.
FREEZE_AUTOMATION_YES = 'yes'  # freeze everything, including manually-triggered runs
FREEZE_AUTOMATION_SCHEDULED = 'scheduled'  # only manually-triggered runs are permitted
FREEZE_AUTOMATION_WEEKDAYS = 'weekdays'  # automated runs permitted only on weekends; manual always permitted
FREEZE_AUTOMATION_NO = 'no'  # not frozen; defer to each group's own policy

VALID_FREEZE_AUTOMATION_VALUES = (
    FREEZE_AUTOMATION_YES,
    FREEZE_AUTOMATION_SCHEDULED,
    FREEZE_AUTOMATION_WEEKDAYS,
    FREEZE_AUTOMATION_NO,
)


def normalize_freeze_automation(value) -> str:
    """Normalize a freeze_automation value to one of VALID_FREEZE_AUTOMATION_VALUES.

    Accepts a Python/YAML boolean (True -> 'yes', False -> 'no'), the
    yaml-booleanish strings 'yes'/'true'/'True' (-> 'yes') and
    'no'/'false'/'False' (-> 'no'), and the string constants 'scheduled' and
    'weekdays'. Raises ValueError for any other value.
    """
    if isinstance(value, bool):
        return FREEZE_AUTOMATION_YES if value else FREEZE_AUTOMATION_NO
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in ('yes', 'true'):
            return FREEZE_AUTOMATION_YES
        if lowered in ('no', 'false'):
            return FREEZE_AUTOMATION_NO
        if lowered == FREEZE_AUTOMATION_SCHEDULED:
            return FREEZE_AUTOMATION_SCHEDULED
        if lowered == FREEZE_AUTOMATION_WEEKDAYS:
            return FREEZE_AUTOMATION_WEEKDAYS
    raise ValueError(f'Invalid freeze_automation value: {value!r}')
