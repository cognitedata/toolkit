from typing import Annotated, Any, Literal, TypeAlias

from pydantic import BeforeValidator, ConfigDict, Field, JsonValue, field_serializer, field_validator
from pydantic_core.core_schema import ValidationInfo

from cognite_toolkit._cdf_tk.client._resource_base import (
    BaseModelObject,
    Identifier,
    RequestResource,
    ResponseResource,
)
from cognite_toolkit._cdf_tk.client.identifiers import WorkflowVersionId
from cognite_toolkit._cdf_tk.utils._auxiliary import get_concrete_subclasses

TaskType: TypeAlias = Literal[
    "function", "transformation", "cdf", "dynamic", "subworkflow", "simulation", "functionApp", "icebergSync"
]


class TaskId(Identifier):
    external_id: str

    def __str__(self) -> str:
        return f"externalId='{self.external_id}'"

    def _as_filename(self, include_type: bool = False) -> str:
        if include_type:
            return f"externalId-{self.external_id}"
        return self.external_id


class TaskParameterDefinition(BaseModelObject):
    type: str


class CogniteFunctionRef(BaseModelObject):
    external_id: str
    data: JsonValue | str | None = None


class FunctionTaskParameters(TaskParameterDefinition):
    type: Literal["function"] = Field("function", exclude=True)
    function: CogniteFunctionRef
    is_async_complete: bool | None = None


class TransformationRef(BaseModelObject):
    external_id: str
    concurrency_policy: Literal["fail", "waitForCurrent", "restartAfterCurrent"] | None = None
    use_transformation_credentials: bool | None = None


class TransformationTaskParameters(TaskParameterDefinition):
    type: Literal["transformation"] = Field("transformation", exclude=True)
    transformation: TransformationRef


class CDFRequest(BaseModelObject):
    resource_path: str
    method: str
    query_parameters: JsonValue | str | None = None
    body: JsonValue | str | None = None
    request_timeout_in_millis: float | str | None = None
    cdf_version_header: str | None = None


class CDFTaskParameters(TaskParameterDefinition):
    type: Literal["cdf"] = Field("cdf", exclude=True)
    cdf_request: CDFRequest


class DynamicRef(BaseModelObject):
    tasks: str


class DynamicTaskParameters(TaskParameterDefinition):
    type: Literal["dynamic"] = Field("dynamic", exclude=True)
    dynamic: DynamicRef


class SubworkflowRef(BaseModelObject):
    tasks: "list[Task]"


class SubworkflowTaskParameters(TaskParameterDefinition):
    type: Literal["subworkflow"] = Field("subworkflow", exclude=True)
    subworkflow: WorkflowVersionId | SubworkflowRef


class SimulatorInputUnit(BaseModelObject):
    name: str


class SimulatorInput(BaseModelObject):
    reference_id: str
    value: str | int | float | list[str] | list[int] | list[float]
    unit: SimulatorInputUnit | None = None


class SimulationRef(BaseModelObject):
    routine_external_id: str
    run_time: int | None = None
    inputs: list[SimulatorInput] | None = None


class SimulationTaskParameters(TaskParameterDefinition):
    type: Literal["simulation"] = Field("simulation", exclude=True)
    simulation: SimulationRef


class FunctionAppRef(BaseModelObject):
    external_id: str
    path: str
    method: Literal["GET", "POST", "PUT", "DELETE", "PATCH"] | str | None = None
    parameters: dict[str, str] | None = None
    body: JsonValue | None = None


class FunctionAppTaskParameters(TaskParameterDefinition):
    type: Literal["functionApp"] = Field("functionApp", exclude=True)
    function_app: FunctionAppRef


class IcebergSyncParameters(BaseModelObject):
    project: str | None = None
    data_product_external_id: str
    space: str
    view_external_id: str
    view_version: str
    partition_field: str | None = None


class IcebergSyncTaskParameters(TaskParameterDefinition):
    type: Literal["icebergSync"] = Field("icebergSync", exclude=True)
    iceberg_sync: IcebergSyncParameters


class UnknownTaskParameters(TaskParameterDefinition):
    model_config = ConfigDict(extra="allow")
    type: str = Field(exclude=True)


def _handle_unknown_parameter(value: Any) -> Any:
    if isinstance(value, dict):
        param_type = value.get("type")
        if param_type not in _PARAMETER_BY_TYPE:
            return UnknownTaskParameters.model_validate(value)
        return _PARAMETER_BY_TYPE[param_type].model_validate(value)
    return value


_PARAMETER_BY_TYPE = {
    cls_.model_fields["type"].default: cls_
    for cls_ in get_concrete_subclasses(TaskParameterDefinition)
    if cls_ is not UnknownTaskParameters
}


Parameter = Annotated[
    FunctionTaskParameters
    | TransformationTaskParameters
    | CDFTaskParameters
    | DynamicTaskParameters
    | SubworkflowTaskParameters
    | SimulationTaskParameters
    | FunctionAppTaskParameters
    | IcebergSyncTaskParameters
    | UnknownTaskParameters,
    BeforeValidator(_handle_unknown_parameter),
]


class LineageInfo(BaseModelObject):
    uri: str


class TaskLineage(BaseModelObject):
    sources: list[LineageInfo] | None = None
    targets: list[LineageInfo] | None = None


class Task(BaseModelObject):
    model_config = ConfigDict(extra="allow")
    external_id: str
    # The str is to handle unknown tasks.
    type: TaskType | str
    name: str | None = None
    description: str | None = None
    retries: int | None = None
    timeout: int | None = None
    on_failure: Literal["abortWorkflow", "skipTask"] | None = None
    depends_on: list[TaskId] | None = None
    lineage_annotation: TaskLineage | None = None
    parameters: Parameter

    @field_validator("parameters", mode="before")
    @classmethod
    def move_type_to_field(cls, value: Any, info: ValidationInfo) -> Any:
        data = info.data
        if not isinstance(value, dict) or not isinstance(data, dict) or "type" not in data:
            return value
        value = dict(value)
        value["type"] = data["type"]
        return value

    @field_serializer("type", mode="plain")
    def prefer_parameter_type(self, value: Any) -> Any:
        # In case the type is set by accident to not match parameters.type
        # we prefer parameters.type
        return self.parameters.type


class WorkflowDefinition(BaseModelObject):
    description: str | None = None
    tasks: list[Task]


class WorkflowVersion(BaseModelObject):
    workflow_external_id: str
    version: str
    workflow_definition: WorkflowDefinition

    def as_id(self) -> WorkflowVersionId:
        return WorkflowVersionId(workflow_external_id=self.workflow_external_id, version=self.version)


class WorkflowVersionRequest(WorkflowVersion, RequestResource): ...


class WorkflowVersionResponse(WorkflowVersion, ResponseResource[WorkflowVersionRequest]):
    created_time: int
    last_updated_time: int
    # Only returned by upsert. Non-blocking issues, such as referenced resources that are not ready.
    warnings: list[str] | None = None

    @classmethod
    def request_cls(cls) -> type[WorkflowVersionRequest]:
        return WorkflowVersionRequest
