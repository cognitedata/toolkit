from typing import Literal, TypeAlias

from pydantic import Field, JsonValue, model_validator

from cognite_toolkit._cdf_tk.client._resource_base import BaseModelObject, RequestItem

ProcessingType: TypeAlias = Literal["RUN", "DRY_RUN"]
WriteAction: TypeAlias = Literal["ACCEPT", "REJECT", "OVERRIDE"]

# Keyed by space, then container or view identifier, then property identifier, same shape as DMS instance properties.
ProcessingItemProperties: TypeAlias = dict[str, dict[str, dict[str, JsonValue]]]


class ProcessingItem(BaseModelObject):
    """The processing state of a DMS item in a data-aware workflow version."""

    workflow_external_id: str
    workflow_version: str
    item_space: str
    item_external_id: str
    processing_type: ProcessingType | str
    properties: ProcessingItemProperties


class ProcessItemRequest(RequestItem):
    """A DMS item to process through a data-aware workflow version."""

    # These are path parameters, so we exclude them from serialization.
    workflow_external_id: str = Field(exclude=True)
    version: str = Field(exclude=True)
    space: str
    external_id: str

    def __str__(self) -> str:
        return f"{self.workflow_external_id}/{self.version}:{self.space}:{self.external_id}"


class ProcessItemsResponse(BaseModelObject):
    workflow_execution_id: str
    items: list[ProcessingItem]


class ProcessingItemCountResult(BaseModelObject):
    count: int


class ProcessingItemAvgResult(BaseModelObject):
    avg: float


class ProcessingItemMinResult(BaseModelObject):
    min: float


class ProcessingItemMaxResult(BaseModelObject):
    max: float


class ProcessingItemSumResult(BaseModelObject):
    sum: float


ProcessingItemAggregateResult: TypeAlias = (
    ProcessingItemCountResult
    | ProcessingItemAvgResult
    | ProcessingItemMinResult
    | ProcessingItemMaxResult
    | ProcessingItemSumResult
)


class ProcessingItemAggregateResponse(BaseModelObject):
    # Keyed by the aggregate IDs from the request.
    aggregates: dict[str, ProcessingItemAggregateResult]


class ProcessingItemWrite(RequestItem):
    """A manual action on a processing item in the PENDING_REVIEW write status."""

    # These are path parameters, so we exclude them from serialization.
    workflow_external_id: str = Field(exclude=True)
    version: str = Field(exclude=True)
    space: str
    external_id: str
    action: WriteAction
    comment: str | None = None
    properties: ProcessingItemProperties | None = None

    def __str__(self) -> str:
        return f"{self.workflow_external_id}/{self.version}:{self.space}:{self.external_id}"

    @model_validator(mode="after")
    def _properties_required_for_override(self) -> "ProcessingItemWrite":
        if self.action == "OVERRIDE" and self.properties is None:
            raise ValueError("properties is required when action is OVERRIDE")
        return self
