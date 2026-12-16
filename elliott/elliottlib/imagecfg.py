from artcommonlib import logutil
from doozerlib.util import konflux_image_component_name

from .metadata import Metadata

logger = logutil.get_logger(__name__)


class ImageMetadata(Metadata):
    def __init__(self, runtime, data_obj):
        super(ImageMetadata, self).__init__('image', runtime, data_obj)

    @property
    def image_name(self):
        return self.config.name

    @property
    def image_name_short(self):
        return self.image_name.split('/')[-1]

    @property
    def base_only(self):
        """
        Some images are marked base-only.  Return the flag from the config file
        if present.
        """
        return self.config.base_only

    @property
    def is_release(self):
        return self.config.get('for_release', True)

    @property
    def is_payload(self):
        return self.config.get('for_payload', False)

    @property
    def is_olm_operator(self):
        return self.config.get('update-csv', False)

    def get_olm_bundle_brew_component_name(self) -> str:
        """Return the bundle's Brew component using the same naming rules as Doozer."""
        if not self.is_olm_operator:
            raise IOError(f"[{self.distgit_key}] No update-csv config found in the image's metadata")
        return str(
            self.config.distgit.bundle_component
            or self.get_component_name().replace('-container', '-metadata-container')
        )

    def get_konflux_bundle_component_name(self, app_name: str) -> str:
        """Return the bundle's Konflux component using the same naming rules as Doozer."""
        if not self.is_olm_operator:
            raise IOError(f"[{self.distgit_key}] No update-csv config found in the image's metadata")
        override = self.config.konflux.component.bundle_name_override
        if override:
            return str(override)
        bundle_name = self.config.bundle_name_override or f"{self.distgit_key}-bundle"
        name = konflux_image_component_name(app_name, str(bundle_name))
        if len(name) > 63:
            raise ValueError(
                f"[{self.distgit_key}] Konflux bundle component name '{name}' is {len(name)} chars, "
                f"exceeding the 63-char limit. Set 'konflux.component.bundle_name_override' in the image config."
            )
        return name
