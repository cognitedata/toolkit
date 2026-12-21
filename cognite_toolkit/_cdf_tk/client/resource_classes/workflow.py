from cognite_toolkit._cdf_tk.client._resource_base import (
    BaseModelObject,
    RequestResource,
    ResponseResource,
)
from cognite_toolkit._cdf_tk.client.identifiers import ExternalId


class Workflow(BaseModelObject):
    external_id: str
    description: str | None = None
    data_set_id: int | None = None
    data_domain_external_id: str | None = None
    max_concurrent_executions: int | None = None
    is_data_aware: bool | None = None

    def as_id(self) -> ExternalId:
        return ExternalId(external_id=self.external_id)


class WorkflowRequest(Workflow, RequestResource): ...


class WorkflowResponse(Workflow, ResponseResource[WorkflowRequest]):
    created_time: int
    last_updated_time: int

    @classmethod
    def request_cls(cls) -> type[WorkflowRequest]:
        return WorkflowRequest


class WorkflowCreateResponse(WorkflowResponse):
    warnings: list[str] | None = None
