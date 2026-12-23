"""
Canonical product configuration data and lookup functions.

This module contains one explicit ProductConfig definition per product and the
small lookup API used by ART tooling.
"""

from artcommonlib.product_ids import ProductId
from artcommonlib.product_models import ConformaPolicies, ProductConfig, ReleaseTarget

PRODUCT_CATALOG: tuple[ProductConfig, ...] = (
    ProductConfig(
        product_id=ProductId.OCP,
        namespace="ocp-art-tenant",
        kubeconfig_env="KONFLUX_SA_KUBECONFIG",
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-ocp-art-stage",
            fbc_policy="rhtap-releng-tenant/fbc-ocp-art-stage",
            pre_release_image_policy="rhtap-releng-tenant/registry-ocp-art-ec-stage",
            test_image_policy="ocp-art-tenant/conforma-build-stage-test",
            test_pre_release_image_policy="ocp-art-tenant/conforma-build-ec-stage-test",
        ),
        base_image_release=ReleaseTarget(
            release_plan="ocp-art-images-base-silent",
            application="art-images-base",
        ),
        ec_base_image_release=ReleaseTarget(
            release_plan="ocp-art-images-base-silent-ec",
            application="art-images-base",
        ),
        fbc_stage_release_plans={
            (4, 12): "ocp-art-advisory-stage-auto-4-12",
            (4, 13): "ocp-art-advisory-stage-auto-4-13",
            (4, 14): "ocp-art-advisory-stage-auto-4-14",
            (4, 15): "ocp-art-advisory-stage-auto-4-15",
            (4, 16): "ocp-art-advisory-stage-auto-4-16",
            (4, 17): "ocp-art-advisory-stage-auto-4-17",
            (4, 18): "ocp-art-advisory-stage-auto-4-18",
            (4, 19): "ocp-art-advisory-stage-auto-4-19",
            (4, 20): "ocp-art-advisory-stage-auto-4-20",
            (4, 21): "ocp-art-advisory-stage-auto-4-21",
            (4, 22): "ocp-art-advisory-stage-auto-4-22",
            (4, 23): "ocp-art-advisory-stage-auto-4-23",
            (5, 0): "ocp-art-advisory-stage-auto-5-0",
            (5, 1): "ocp-art-advisory-stage-auto-5-1",
            (5, 2): "ocp-art-advisory-stage-auto-5-2",
        },
    ),
    ProductConfig(product_id=ProductId.MICROSHIFT),
    ProductConfig(product_id=ProductId.OKD),
    ProductConfig(
        product_id=ProductId.ACM,
        build_data_group_prefix="acm",
        namespace="art-acm-tenant",
        kubeconfig_env="ACM_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="acm-images-base-silent",
            application="acm-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-acm-stage",
            fbc_policy="rhtap-releng-tenant/fbc-art-acm-stage",
            unified_fbc_policy="rhtap-releng-tenant/fbc-art-acm-stage",
        ),
        fbc_stage_release_plans={
            (2, 11): "acm-advisory-stage-auto-2-11",
            (2, 13): "acm-advisory-stage-auto-2-13",
            (2, 14): "acm-advisory-stage-auto-2-14",
            (2, 15): "acm-advisory-stage-auto-2-15",
            (2, 16): "acm-advisory-stage-auto-2-16",
            (2, 17): "acm-advisory-stage-auto-2-17",
            (5, 0): "acm-advisory-stage-auto-5-0",
            (5, 1): "acm-advisory-stage-auto-5-1",
            (5, 2): "acm-advisory-stage-auto-5-2",
        },
        cpe_product_name="acm",
    ),
    ProductConfig(
        product_id=ProductId.CERT_MANAGER,
        namespace="art-oap-tenant",
        kubeconfig_env="OAP_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="oap-cm-images-base-silent",
            application="oap-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-oap-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
        ),
        fbc_stage_release_plans={
            (1, 19): "cm-advisory-stage-auto-1-19",
            (1, 20): "cm-advisory-stage-auto-1-20",
        },
        cpe_product_name="cert_manager",
    ),
    ProductConfig(
        product_id=ProductId.COO,
        build_data_group_prefix="coo",
        namespace="art-coo-tenant",
        kubeconfig_env="COO_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="coo-images-base-silent",
            application="coo-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-coo-stage",
            fbc_policy="rhtap-releng-tenant/fbc-art-coo-stage",
            unified_fbc_policy="rhtap-releng-tenant/fbc-art-coo-stage",
        ),
        fbc_stage_release_plans={(1, 5): "coo-advisory-stage-auto-1-5"},
        cpe_product_name="cluster_observability_operator",
    ),
    # NOTE: dvo-images-base-silent / dvo-images-base and the dvo-advisory-stage-auto-0-7
    # release plan reference konflux-release-data resources created in Phase 4 of
    # onboarding. Reviewers must confirm these exist (or will be created) before
    # relying on scan/release. cpe_product_name is taken from the operator's
    # Containerfile CPE label (deployment_validator_operator) and should be
    # confirmed against Pyxis/errata (note validator vs validation).
    ProductConfig(
        product_id=ProductId.DVO,
        aliases=("dvo",),
        namespace="art-dvo-tenant",
        kubeconfig_env="DVO_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="dvo-images-base-silent",
            application="dvo-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-dvo-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
        ),
        fbc_stage_release_plans={(0, 7): "dvo-advisory-stage-auto-0-7"},
        cpe_product_name="deployment_validator_operator",
    ),
    # NOTE: kueue-images-base-silent / kueue-images-base may not exist yet in
    # konflux-release-data. Reviewers must confirm these exist or create them.
    ProductConfig(
        product_id=ProductId.KUEUE,
        aliases=("kueue-operator",),
        namespace="art-kueue-tenant",
        kubeconfig_env="KUEUE_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="kueue-images-base-silent",
            application="kueue-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-kueue-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
        ),
        fbc_stage_release_plans={
            (1, 4): "kueue-advisory-stage-auto-1-4",
            (1, 5): "kueue-advisory-stage-auto-1-5",
        },
        cpe_product_name="kueue_operator",
    ),
    ProductConfig(
        product_id=ProductId.EXTERNAL_SECRETS,
        build_data_group_prefix="external-secrets",
        namespace="art-oap-tenant",
        kubeconfig_env="OAP_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="oap-eso-images-base-silent",
            application="oap-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-oap-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
        ),
        fbc_stage_release_plans={(1, 1): "eso-advisory-stage-auto-1-1"},
        cpe_product_name="external_secrets_operator",
    ),
    ProductConfig(
        product_id=ProductId.MCE,
        build_data_group_prefix="mce",
        namespace="art-acm-tenant",
        kubeconfig_env="ACM_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="acm-images-base-silent",
            application="acm-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-acm-stage",
            fbc_policy="rhtap-releng-tenant/fbc-art-acm-stage",
            unified_fbc_policy="rhtap-releng-tenant/fbc-art-acm-stage",
        ),
        fbc_stage_release_plans={
            (2, 6): "mce-advisory-stage-auto-2-6",
            (2, 8): "mce-advisory-stage-auto-2-8",
            (2, 9): "mce-advisory-stage-auto-2-9",
            (2, 10): "mce-advisory-stage-auto-2-10",
            (2, 11): "mce-advisory-stage-auto-2-11",
            (2, 17): "mce-advisory-stage-auto-2-17",
            (5, 0): "mce-advisory-stage-auto-5-0",
            (5, 1): "mce-advisory-stage-auto-5-1",
            (5, 2): "mce-advisory-stage-auto-5-2",
        },
        cpe_product_name="multicluster_engine",
    ),
    ProductConfig(
        aliases=("logging",),
        product_id=ProductId.LOGGING,
        build_data_group_prefix="logging",
        namespace="art-logging-tenant",
        kubeconfig_env="LOGGING_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="logging-images-base-silent",
            application="logging-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-logging-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
        ),
        fbc_stage_release_plans={
            (6, 0): "logging-advisory-stage-auto-6-0",
            (6, 2): "logging-advisory-stage-auto-6-2",
            (6, 3): "logging-advisory-stage-auto-6-3",
            (6, 4): "logging-advisory-stage-auto-6-4",
            (6, 5): "logging-advisory-stage-auto-6-5",
            (6, 6): "logging-advisory-stage-auto-6-6",
            (6, 7): "logging-advisory-stage-auto-6-7",
        },
        cpe_product_name="logging",
    ),
    ProductConfig(
        product_id=ProductId.MTA,
        namespace="art-mta-tenant",
        kubeconfig_env="MTA_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="mta-images-base-silent",
            application="mta-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-mta-stage",
            # MTA 8.3 ships goose (agent-base) whose bundled Rust crypto (aws-lc,
            # ring) fails fbc-fips-check-oci-ta; OCPEXCEPT-85 waives that task
            # via the dedicated fbc-art-mta-stage/prod policies (konflux-release-data !!25458).
            fbc_policy="rhtap-releng-tenant/fbc-art-mta-stage",
            unified_fbc_policy="rhtap-releng-tenant/fbc-art-mta-stage",
        ),
        fbc_stage_release_plans={
            (8, 0): "mta-advisory-stage-auto-8-0",
            (8, 1): "mta-advisory-stage-auto-8-1",
            (8, 2): "mta-advisory-stage-auto-8-2",
            (8, 3): "mta-advisory-stage-auto-8-3",
        },
        cpe_product_name="migration_toolkit_applications",
    ),
    ProductConfig(
        product_id=ProductId.QUAY,
        namespace="art-quay-tenant",
        kubeconfig_env="QUAY_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="quay-images-base-silent",
            application="quay-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-quay-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
            unified_fbc_policy="rhtap-releng-tenant/fbc-art-quay-stage",
        ),
        fbc_stage_release_plans={
            (3, 9): "quay-advisory-stage-auto-3-9",
            (3, 10): "quay-advisory-stage-auto-3-10",
            (3, 12): "quay-advisory-stage-auto-3-12",
            (3, 14): "quay-advisory-stage-auto-3-14",
            (3, 15): "quay-advisory-stage-auto-3-15",
            (3, 16): "quay-advisory-stage-auto-3-16",
            (3, 17): "quay-advisory-stage-auto-3-17",
            (3, 18): "quay-advisory-stage-auto-3-18",
            (5, 0): "quay-advisory-stage-auto-5-0",
            (5, 1): "quay-advisory-stage-auto-5-1",
        },
    ),
    ProductConfig(
        product_id=ProductId.MIRROR_REGISTRY,
        namespace="art-quay-tenant",
        kubeconfig_env="QUAY_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="quay-images-base-silent",
            application="quay-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-quay-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
        ),
        cpe_product_name="mirror_registry",
    ),
    ProductConfig(
        product_id=ProductId.OSUS,
        build_data_group_prefix="osus",
        namespace="art-osus-tenant",
        kubeconfig_env="OSUS_KONFLUX_SA_KUBECONFIG",
        fbc_stage_release_plans={(5, 0): "osus-advisory-stage-auto-5-0"},
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-osus-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
        ),
        cpe_product_name="openshift_update_service",
    ),
    ProductConfig(
        product_id=ProductId.MTC,
        build_data_group_prefix="mtc",
        namespace="art-mtc-tenant",
        kubeconfig_env="MTC_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="mtc-images-base-silent",
            application="mtc-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-mtc-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
        ),
        fbc_stage_release_plans={(1, 8): "mtc-advisory-stage-auto-1-8"},
        cpe_product_name="rhmt",
    ),
    ProductConfig(
        product_id=ProductId.OADP,
        namespace="art-oadp-tenant",
        kubeconfig_env="OADP_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="oadp-images-base-silent",
            application="oadp-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-oadp-stage",
            fbc_policy="rhtap-releng-tenant/fbc-art-oadp-stage",
        ),
        fbc_stage_release_plans={
            (1, 3): "oadp-advisory-stage-auto-1-3",
            (1, 4): "oadp-advisory-stage-auto-1-4",
            (1, 5): "oadp-advisory-stage-auto-1-5",
            (1, 6): "oadp-advisory-stage-auto-1-6",
        },
        cpe_product_name="openshift_api_data_protection",
    ),
    ProductConfig(
        product_id=ProductId.OC_MIRROR,
        namespace="art-oc-mirror-tenant",
        kubeconfig_env="OC_MIRROR_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="oc-mirror-images-base-silent",
            application="oc-mirror-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-standard",
        ),
        cpe_product_name="oc_mirror",
    ),
    ProductConfig(
        product_id=ProductId.MIRROR_GUI,
        build_data_group_prefix="mirror-gui",
        aliases=("mirror-gui",),
        namespace="art-oc-mirror-tenant",
        kubeconfig_env="OC_MIRROR_KONFLUX_SA_KUBECONFIG",
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-oc-mirror-mirror-gui-stage",
        ),
        fbc_stage_release_plans={(1, 0): "mirror-gui-stage"},
    ),
    ProductConfig(
        product_id=ProductId.RHOSDT,
        build_data_group_prefix="rhosdt",
        namespace="art-rhosdt-tenant",
        kubeconfig_env="RHOSDT_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="rhosdt-images-base-silent",
            application="rhosdt-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-rhosdt-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
        ),
        fbc_stage_release_plans={
            (0, 158): "rhosdt-advisory-stage-auto-0-158",
            (0, 163): "rhosdt-advisory-stage-auto-0-163",
        },
        cpe_product_name="openshift_distributed_tracing",
    ),
    ProductConfig(
        product_id=ProductId.ZERO_TRUST,
        build_data_group_prefix="zero-trust",
        namespace="art-oap-tenant",
        kubeconfig_env="OAP_KONFLUX_SA_KUBECONFIG",
        base_image_release=ReleaseTarget(
            release_plan="oap-zt-images-base-silent",
            application="oap-images-base",
        ),
        conforma_stage_policies=ConformaPolicies(
            image_policy="rhtap-releng-tenant/registry-art-oap-stage",
            fbc_policy="rhtap-releng-tenant/fbc-stage",
        ),
        fbc_stage_release_plans={
            (1, 0): "zt-advisory-stage-auto-1-0",
            (1, 1): "zt-advisory-stage-auto-1-1",
        },
        cpe_product_name="zero_trust_workload_identity_manager",
    ),
    ProductConfig(
        product_id=ProductId.AGENT_INSTALLER,
        namespace="art-installer-agent-tenant",
        kubeconfig_env="ASSISTED_INSTALLER_SA_KUBECONFIG",
    ),
    ProductConfig(
        product_id=ProductId.SUPPLEMENTAL_TOOLS,
        namespace="ocp-art-tenant",
        kubeconfig_env="KONFLUX_SA_KUBECONFIG",
    ),
)


def _normalize_product_name(product: str) -> str:
    """
    Normalize a product name for catalog lookup.

    Arg(s):
        product: Product name to normalize.
    Return Value(s):
        str: Lowercase product name without surrounding whitespace.
    """
    return product.strip().lower()


def _product_accepts_name(config: ProductConfig, product: str) -> bool:
    """
    Return whether a product configuration owns a canonical name or alias.

    Arg(s):
        config: Product configuration to inspect.
        product: Normalized product name.
    Return Value(s):
        bool: True when the product matches the configuration.
    """
    names = (config.product_name, *config.aliases)
    return any(_normalize_product_name(name) == product for name in names)


def find_product_config(product: str) -> ProductConfig | None:
    """
    Find configuration for a canonical product name or alias.

    Arg(s):
        product: Product name to normalize and resolve.
    Return Value(s):
        ProductConfig | None: Matching configuration, or None if unknown.
    """
    normalized_product = _normalize_product_name(product)
    return next(
        (config for config in PRODUCT_CATALOG if _product_accepts_name(config, normalized_product)),
        None,
    )


def get_product_config(product: str) -> ProductConfig:
    """
    Return configuration for a canonical product name or alias.

    Arg(s):
        product: Product name to normalize and resolve.
    Return Value(s):
        ProductConfig: Matching configuration.
    Raises:
        ValueError: If the product name is unknown.
    """
    config = find_product_config(product)
    if config is None:
        known_products = ", ".join(get_product_names())
        raise ValueError(f"Unknown product '{product}'. Known products: {known_products}")
    return config


def get_product_id_for_product(product: str) -> ProductId:
    """
    Return the product identifier for a canonical product name or alias.

    Arg(s):
        product: Product name to normalize and resolve.
    Return Value(s):
        ProductId: Matching product identifier.
    Raises:
        ValueError: If the product name is unknown.
    """
    return get_product_config(product).product_id


def get_product_names() -> tuple[str, ...]:
    """
    Return canonical product names in catalog declaration order.

    Return Value(s):
        tuple[str, ...]: Canonical product names.
    """
    return tuple(config.product_name for config in PRODUCT_CATALOG)


def get_kubeconfig_env_vars() -> tuple[str, ...]:
    """
    Return unique configured kubeconfig environment variables.

    Return Value(s):
        tuple[str, ...]: Environment variable names in catalog declaration order.
    """
    return tuple(
        dict.fromkeys(config.kubeconfig_env for config in PRODUCT_CATALOG if config.kubeconfig_env is not None)
    )
