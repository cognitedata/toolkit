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
    "function",
    "transformation",
    "cdf",
    "dynamic",
    "subworkflow",
    "simulation",
    "functionApp",
    "simpleMatching",
    "mlMatching",
    "matchCombiner",
    "dataAwareFunctionApp",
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


class DataAwareFunctionAppTaskParameters(TaskParameterDefinition):
    type: Literal["dataAwareFunctionApp"] = Field("dataAwareFunctionApp", exclude=True)
    function_app: FunctionAppRef


class ViewReference(BaseModelObject):
    type: Literal["view"] = "view"
    space: str
    external_id: str
    version: str


class MatchFields(BaseModelObject):
    source: list[str]
    target: list[str]


class SimpleMatchingRef(BaseModelObject):
    target_view: ViewReference | str
    target_filter: JsonValue
    min_substring_length: int | str | None = None
    num_matches: int | str | None = None
    match_fields: MatchFields | str


class SimpleMatchingTaskParameters(TaskParameterDefinition):
    type: Literal["simpleMatching"] = Field("simpleMatching", exclude=True)
    simple_matching: SimpleMatchingRef


class MlMatchingRef(BaseModelObject):
    num_matches: int | str | None = None
    model_id: int | str
    target_view: ViewReference | str
    target_filter: JsonValue | None = None


class MlMatchingTaskParameters(TaskParameterDefinition):
    type: Literal["mlMatching"] = Field("mlMatching", exclude=True)
    ml_matching: MlMatchingRef


class MatchCombinerRef(BaseModelObject):
    # Loosely typed, as the strategy is a discriminated union on 'type' that may get new members.
    combination_strategy: dict[str, JsonValue]
    source_property_to_set: list[str]


class MatchCombinerTaskParameters(TaskParameterDefinition):
    type: Literal["matchCombiner"] = Field("matchCombiner", exclude=True)
    match_combiner: MatchCombinerRef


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
    | DataAwareFunctionAppTaskParameters
    | SimpleMatchingTaskParameters
    | MlMatchingTaskParameters
    | MatchCombinerTaskParameters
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


class ContainerDataStore(BaseModelObject):
    type: Literal["container"] = "container"
    space: str
    external_id: str


DataStore: TypeAlias = Annotated[ContainerDataStore | ViewReference, Field(discriminator="type")]


class PropertyCollectionSpec(BaseModelObject):
    data_store: DataStore
    properties: list[str]


class DataSelector(BaseModelObject):
    filter: JsonValue
    sources: list[PropertyCollectionSpec]


class DataSpec(BaseModelObject):
    properties: list[PropertyCollectionSpec]


class SourceDataNode(BaseModelObject):
    external_id: str
    type: str
    data_selector: DataSelector


class TargetDataNode(BaseModelObject):
    external_id: str
    type: str
    depends_on: list[TaskId]
    data_spec: DataSpec


class DataDefinition(BaseModelObject):
    sources: list[SourceDataNode]
    targets: list[TargetDataNode]


class WorkflowDefinition(BaseModelObject):
    description: str | None = None
    tasks: list[Task]
    data: DataDefinition | None = None
    # The API spec and the server disagree on the format of validation, so we keep it loosely typed.
    validation: JsonValue | None = None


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
