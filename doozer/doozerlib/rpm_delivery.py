from typing import List, Optional

from pydantic import BaseModel, Field, RootModel


class RPMDelivery(BaseModel):
    """An RPMDelivery config"""

    packages: List[str] = Field(min_length=1)
    rhel_tag: Optional[str] = Field(None, min_length=1)
    integration_tag: str = Field(min_length=1)
    stop_ship_tag: str = Field(min_length=1)
    target_tag: Optional[str] = Field(None, min_length=1)


class RPMDeliveries(RootModel):
    """Represents rpm_deliveries field in group config"""

    root: List[RPMDelivery]

    def __bool__(self):
        return bool(self.root)

    def __iter__(self):
        return iter(self.root)

    def __getitem__(self, item):
        return self.root[item]


def delivery_brew_tags(group_config) -> dict[str, set[str]]:
    """Map a package to the configured Brew tags that deliver it."""
    group_vars = group_config.vars.primitive() if group_config.vars else {}
    tags: dict[str, set[str]] = {}
    if group_config.rpm_deliveries:
        for delivery in RPMDeliveries.model_validate(group_config.rpm_deliveries.primitive()):
            if delivery.target_tag:
                tag = delivery.target_tag.format(**group_vars)
                for package in delivery.packages:
                    tags.setdefault(package, set()).add(tag)
    return tags
