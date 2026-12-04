from typing import TYPE_CHECKING, Literal, get_args

from pydantic import Field

from cognite_toolkit._cdf_tk.client.identifiers import ExternalId

from .base import BaseModelResource, ToolkitResource

if TYPE_CHECKING:
    pass


StreamTemplate = Literal["ImmutableTestStream", "BasicArchive", "BasicLiveData"]
AVAILABLE_STREAM_TEMPLATES = get_args(StreamTemplate)


class StreamTemplateRef(BaseModelResource):
    name: StreamTemplate | str


class StreamSettings(BaseModelResource):
    """Stream settings resource class."""

    template: StreamTemplateRef = Field(
        description="Reference to a template which should be used to define initial settings for the stream."
    )


class StreamYAML(ToolkitResource):
    """Stream YAML resource class."""

    external_id: str = Field(
        description="The external ID of the stream.",
        min_length=1,
        max_length=100,
        pattern="^[a-z]([a-z0-9_-]{0,98}[a-z0-9])?$",
    )
    settings: StreamSettings = Field(
        description="Stream settings which should be applied to a stream.",
    )

    def as_id(self) -> ExternalId:
        return ExternalId(external_id=self.external_id)
