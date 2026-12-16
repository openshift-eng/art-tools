"""Opt-in MintMaker Application and Component management for a Doozer group.

The build Component stays on its private repository and assembly revision.
When ``mintmaker`` resolves to true, Doozer also keeps a separate Application,
``mintmaker-<application>``, and one Component per public repository and branch.
"""

import asyncio
import logging
import threading
from typing import Optional

from artcommonlib.assembly import assembly_metadata_config
from artcommonlib.model import Missing, Model
from artcommonlib.util import deep_merge
from artcommonlib.variants import BuildVariant
from doozerlib import util
from doozerlib.backend.konflux_client import (
    K8S_NAME_MAX_LENGTH,
    MINTMAKER_NAME_PREFIX,
    KonfluxClient,
    MintMakerComponentSpec,
    normalize_git_https_url,
)
from doozerlib.source_resolver import SourceResolver

LOGGER = logging.getLogger(__name__)

_LOCKS_GUARD = threading.Lock()
_RECONCILE_LOCKS: dict[str, asyncio.Lock] = {}


def _reconcile_lock(key: str) -> asyncio.Lock:
    with _LOCKS_GUARD:
        lock = _RECONCILE_LOCKS.get(key)
        if lock is None:
            lock = asyncio.Lock()
            _RECONCILE_LOCKS[key] = lock
        return lock


def _as_model(value) -> Model:
    if isinstance(value, Model):
        return value
    if isinstance(value, dict):
        return Model(value)
    return Model({})


def _konflux_config(config) -> Optional[Model]:
    if not isinstance(config, (Model, dict)):
        return None
    konflux = dict.get(config, "konflux")
    if not isinstance(konflux, (Model, dict)):
        return None
    return konflux


def _optional_bool(config, key: str) -> Optional[bool]:
    """Return a configured boolean, or None when the key is absent."""
    if not isinstance(config, (Model, dict)) or key not in config:
        return None
    value = dict.get(config, key)
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    raise ValueError(f"konflux.{key} must be true or false, got {value!r}")


def mintmaker_enabled(image_config: Model, group_config: Model) -> bool:
    """Image ``konflux.mintmaker`` wins. An absent value means disabled."""
    image_flag = _optional_bool(_konflux_config(image_config), "mintmaker")
    if image_flag is not None:
        return image_flag
    return bool(_optional_bool(_konflux_config(group_config), "mintmaker"))


def _branch_name(branch) -> Optional[str]:
    if isinstance(branch, str):
        text = branch.strip()
        return text or None
    if not isinstance(branch, (Model, dict)):
        return None
    target = dict.get(branch, "target")
    if not isinstance(target, str):
        return None
    text = target.strip()
    return text or None


def _source_url_and_branch(distgit_key: str, image_config: Model, group_config: Model) -> Optional[tuple[str, str]]:
    """Return the configured source URL and product branch, or None when the image has no source."""
    content = dict.get(image_config, "content")
    if not isinstance(content, (Model, dict)):
        return None
    source = dict.get(content, "source")
    if not isinstance(source, (Model, dict)):
        return None

    git = dict.get(source, "git")
    alias = dict.get(source, "alias")
    if isinstance(git, (Model, dict)):
        url = dict.get(git, "url")
        branch = _branch_name(dict.get(git, "branch"))
        origin = f"image {distgit_key} content.source.git"
    elif alias:
        sources = dict.get(group_config, "sources")
        if not isinstance(sources, (Model, dict)) or alias not in sources:
            raise ValueError(f"Image {distgit_key} source alias {alias!r} is not defined in group sources")
        details = sources[alias]
        if not isinstance(details, (Model, dict)):
            raise ValueError(f"Image {distgit_key} source alias {alias!r} is not a mapping")
        url = dict.get(details, "url")
        branch = _branch_name(dict.get(details, "branch"))
        origin = f"image {distgit_key} source alias {alias!r}"
    else:
        return None

    if not isinstance(url, str) or not url.strip():
        raise ValueError(f"{origin} is missing a git url")
    if not branch:
        raise ValueError(f"{origin} is missing a branch target")
    return url.strip(), branch


def public_mintmaker_source(distgit_key: str, image_config: Model, group_config: Model) -> Optional[tuple[str, str]]:
    """Return ``(public_upstream_url, public_upstream_branch)`` for an image config.

    The URL is the public upstream from ``group.yml`` ``public_upstreams`` when a
    mapping matches, otherwise the image source normalized to https. The branch
    is ``public_branch`` from that mapping when set, otherwise the configured
    product branch. This does not use the private build repository or the ART
    assembly revision.
    """
    details = _source_url_and_branch(distgit_key, image_config, group_config)
    if details is None:
        return None
    url, branch = details
    upstreams = dict.get(group_config, "public_upstreams")
    if not isinstance(upstreams, list):
        upstreams = None
    public_url, public_branch, _has_public = SourceResolver.get_public_upstream(url, upstreams)
    revision = str(public_branch).strip() if public_branch else branch
    if not revision:
        raise ValueError(f"Image {distgit_key} has no public upstream branch")
    return normalize_git_https_url(public_url), revision


def _build_component_name(build_application: str, distgit_key: str, config: Model) -> str:
    override = config.konflux.component.name_override
    if override is not Missing and override:
        return str(override)
    return util.konflux_image_component_name(build_application, distgit_key)


def _prefixed_component_name(build_application: str, distgit_key: str, config: Model) -> Optional[str]:
    build_name = _build_component_name(build_application, distgit_key, config)
    prefixed = f"{MINTMAKER_NAME_PREFIX}{build_name}"
    if len(build_name) > K8S_NAME_MAX_LENGTH or len(prefixed) > K8S_NAME_MAX_LENGTH:
        return None
    return prefixed


def _name_too_long_detail(build_application: str, distgit_key: str, config: Model) -> str:
    build_name = _build_component_name(build_application, distgit_key, config)
    prefixed = f"{MINTMAKER_NAME_PREFIX}{build_name}"
    return f"{distgit_key} ('{prefixed}', {len(prefixed)} chars)"


def desired_mintmaker_components(
    build_application: str,
    image_configs: dict[str, Model],
    group_config: Model,
) -> list[MintMakerComponentSpec]:
    """One Component per public repository and branch among images with mintmaker enabled."""
    grouped: dict[tuple[str, str], list[tuple[str, Optional[str]]]] = {}
    skipped: list[str] = []
    for distgit_key in sorted(image_configs):
        raw = image_configs[distgit_key]
        if not isinstance(raw, (Model, dict)):
            raise ValueError(f"Image config for {distgit_key} must be a mapping")
        config = _as_model(raw)
        if not mintmaker_enabled(config, group_config):
            continue
        source = public_mintmaker_source(distgit_key, config, group_config)
        if source is None:
            skipped.append(distgit_key)
            continue
        url, revision = source
        grouped.setdefault((url, revision), []).append(
            (distgit_key, _prefixed_component_name(build_application, distgit_key, config))
        )

    if skipped:
        LOGGER.info(
            "mintmaker is enabled but %d image(s) have no public upstream and were skipped: %s",
            len(skipped),
            ", ".join(skipped),
        )

    specs: list[MintMakerComponentSpec] = []
    for (url, revision), images in grouped.items():
        valid = [(distgit_key, name) for distgit_key, name in images if name]
        if not valid:
            details = ", ".join(
                _name_too_long_detail(build_application, distgit_key, _as_model(image_configs[distgit_key]))
                for distgit_key, _name in images
            )
            LOGGER.warning(
                "MintMaker component name for %s@%s exceeds the 63-char limit (%s). "
                "An existing Component for this repository and branch will be kept; "
                "creating one requires 'konflux.component.name_override'.",
                url,
                revision,
                details,
            )
        specs.append(
            MintMakerComponentSpec(
                source_url=url,
                revision=revision,
                candidate_names=tuple(name for _distgit_key, name in valid),
            )
        )

    preferred_owners: dict[str, str] = {}
    for spec in specs:
        if not spec.candidate_names:
            continue
        preferred = spec.candidate_names[0]
        owner = f"{spec.source_url}@{spec.revision}"
        previous = preferred_owners.get(preferred)
        if previous and previous != owner:
            raise ValueError(
                f"MintMaker component name {preferred} would be used for both {previous} and {owner}. "
                "Set 'konflux.component.name_override' so each public repository and branch has its own name."
            )
        preferred_owners[preferred] = owner
    specs.sort(key=lambda spec: (spec.source_url, spec.revision))
    return specs


def _config_from_loaded(obj) -> Optional[Model]:
    if isinstance(obj, (Model, dict)):
        return _as_model(obj)
    data = getattr(obj, "data", None)
    if isinstance(data, (Model, dict)):
        return _as_model(data)
    return None


def _effective_image_config(runtime, distgit_key: str, config: Model) -> Model:
    """Apply the same assembly and variant config to every image.

    Selection for a build must not decide whether assembly overrides are visible.
    A partial overlay would delete a Component that another build still needs.
    """
    get_releases = getattr(runtime, "get_releases_config", None)
    if callable(get_releases):
        config = assembly_metadata_config(
            get_releases(),
            getattr(runtime, "assembly", None),
            "image",
            distgit_key,
            config,
        )
    if getattr(runtime, "variant", None) is BuildVariant.OKD:
        okd = dict.get(config, "okd")
        if isinstance(okd, (Model, dict)) and okd:
            okd_raw = okd.primitive() if isinstance(okd, Model) else dict(okd)
            config = Model(deep_merge(config.primitive(), okd_raw))
    return _apply_konflux_overlay(config)


def _apply_konflux_overlay(config: Model) -> Model:
    """Merge ``konflux`` over the image config, matching Konflux rebase.

    Rebase resolves ``konflux.content.source`` instead of the root source. The
    nested ``konflux`` mapping stays in place so ``konflux.mintmaker`` and
    ``konflux.component.name_override`` still apply.
    """
    konflux = dict.get(config, "konflux")
    if not isinstance(konflux, (Model, dict)) or not konflux:
        return config
    konflux_raw = konflux.primitive() if isinstance(konflux, Model) else dict(konflux)
    return Model(deep_merge(config.primitive(), konflux_raw))


def _load_image_configs(runtime) -> Optional[dict[str, Model]]:
    """Load every image config in the group, including images excluded from this build."""
    if runtime is None:
        return None
    gitdata = getattr(runtime, "gitdata", None)
    load_data = getattr(gitdata, "load_data", None)
    if not callable(load_data):
        return None

    replace_vars = None
    group_config = getattr(runtime, "group_config", None)
    get_replace_vars = getattr(runtime, "get_replace_vars", None)
    if callable(get_replace_vars) and isinstance(group_config, (Model, dict)):
        replace_vars = get_replace_vars(group_config)

    loaded = load_data(path="images", replace_vars=replace_vars)
    if not isinstance(loaded, dict):
        return None

    configs: dict[str, Model] = {}
    for key, obj in loaded.items():
        config = _config_from_loaded(obj)
        if config is None:
            raise ValueError(
                f"Image config {key} is not a mapping. MintMaker reconciliation refuses to continue "
                "because a malformed file must not be treated as a removed image."
            )
        configs[str(key)] = _effective_image_config(runtime, str(key), config)
    return configs


def _build_application_name(group_name: str, runtime) -> str:
    """Konflux Application name used for image builds in this group.

    OKD image builds use ``okd-<major>.<minor>`` rather than the ocp-build-data
    group name. MintMaker follows that same Application, including from bundle
    and per-image FBC builds.
    """
    if getattr(runtime, "variant", None) is BuildVariant.OKD:
        major, minor = runtime.get_major_minor_fields()
        group_name = f"okd-{major}.{minor}"
    return util.konflux_application_name(group_name)


def mintmaker_application_name(build_application: str) -> str:
    name = f"{MINTMAKER_NAME_PREFIX}{build_application}"
    if len(name) > K8S_NAME_MAX_LENGTH:
        raise ValueError(f"MintMaker application name '{name}' is {len(name)} chars, exceeding the 63-char limit.")
    return name


async def sync_group_mintmaker(client: KonfluxClient, metadata, group_name: str) -> None:
    """Create, reuse, or delete MintMaker resources for the whole group.

    Called by ``mintmaker:sync``. The command considers every image config in
    the group, including images that are not selected for the current build, so
    removing an image config can delete its Component. Rendered FBC catalogs are
    not a source: only image configs with a public upstream are.
    """
    runtime = getattr(metadata, "runtime", None)
    configs = _load_image_configs(runtime)
    if configs is None:
        return

    group_config = _as_model(getattr(runtime, "group_config", None))
    build_application = _build_application_name(group_name, runtime)
    application = mintmaker_application_name(build_application)
    specs = desired_mintmaker_components(build_application, configs, group_config)
    namespace = getattr(client, "default_namespace", "") or ""
    LOGGER.info(
        "Reconciling MintMaker application %s for %d public repository branch(es)",
        application,
        len(specs),
    )
    async with _reconcile_lock(f"{namespace}:{application}"):
        await client.reconcile_mintmaker_components(application, specs)
