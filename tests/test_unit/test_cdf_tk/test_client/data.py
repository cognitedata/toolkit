from collections.abc import Callable, Iterable
from dataclasses import dataclass
from functools import cached_property
from typing import Any

import pytest

from cognite_toolkit._cdf_tk.client._resource_base import BaseModelObject, Identifier, RequestResource, ResponseResource
from cognite_toolkit._cdf_tk.client.api.agents import AgentsAPI
from cognite_toolkit._cdf_tk.client.api.apps import AppsAPI
from cognite_toolkit._cdf_tk.client.api.assets import AssetsAPI
from cognite_toolkit._cdf_tk.client.api.containers import ContainersAPI
from cognite_toolkit._cdf_tk.client.api.data_models import DataModelsAPI
from cognite_toolkit._cdf_tk.client.api.data_products import DataProductsAPI
from cognite_toolkit._cdf_tk.client.api.datasets import DataSetsAPI
from cognite_toolkit._cdf_tk.client.api.events import EventsAPI
from cognite_toolkit._cdf_tk.client.api.extraction_pipelines import ExtractionPipelinesAPI
from cognite_toolkit._cdf_tk.client.api.functions import FunctionsAPI
from cognite_toolkit._cdf_tk.client.api.groups import GroupsAPI
from cognite_toolkit._cdf_tk.client.api.hosted_extractor_destinations import HostedExtractorDestinationsAPI
from cognite_toolkit._cdf_tk.client.api.hosted_extractor_jobs import HostedExtractorJobsAPI
from cognite_toolkit._cdf_tk.client.api.hosted_extractor_mappings import HostedExtractorMappingsAPI
from cognite_toolkit._cdf_tk.client.api.hosted_extractor_sources import HostedExtractorSourcesAPI
from cognite_toolkit._cdf_tk.client.api.labels import LabelsAPI
from cognite_toolkit._cdf_tk.client.api.raw import RawDatabasesAPI
from cognite_toolkit._cdf_tk.client.api.relationships import RelationshipsAPI
from cognite_toolkit._cdf_tk.client.api.sap_writeback import SAPEndpointsAPI, SAPInstancesAPI, SchemaMappingsAPI
from cognite_toolkit._cdf_tk.client.api.security_categories import SecurityCategoriesAPI
from cognite_toolkit._cdf_tk.client.api.sequences import SequencesAPI
from cognite_toolkit._cdf_tk.client.api.simulator_model_revisions import SimulatorModelRevisionsAPI
from cognite_toolkit._cdf_tk.client.api.simulator_models import SimulatorModelsAPI
from cognite_toolkit._cdf_tk.client.api.simulator_routine_revisions import SimulatorRoutineRevisionsAPI
from cognite_toolkit._cdf_tk.client.api.simulator_routines import SimulatorRoutinesAPI
from cognite_toolkit._cdf_tk.client.api.spaces import SpacesAPI
from cognite_toolkit._cdf_tk.client.api.timeseries import TimeSeriesAPI
from cognite_toolkit._cdf_tk.client.api.transformation_notifications import TransformationNotificationsAPI
from cognite_toolkit._cdf_tk.client.api.transformation_schedules import TransformationSchedulesAPI
from cognite_toolkit._cdf_tk.client.api.transformations import TransformationsAPI
from cognite_toolkit._cdf_tk.client.api.views import ViewsAPI
from cognite_toolkit._cdf_tk.client.cdf_client import CDFResourceAPI
from cognite_toolkit._cdf_tk.client.http_client import HTTPClient
from cognite_toolkit._cdf_tk.client.resource_classes.agent import AgentRequest, AgentResponse
from cognite_toolkit._cdf_tk.client.resource_classes.agent_project_config import (
    AgentProjectConfigRequest,
    AgentProjectConfigResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.alert_channel import AlertChannelResponse
from cognite_toolkit._cdf_tk.client.resource_classes.annotation import AnnotationRequest, AnnotationResponse
from cognite_toolkit._cdf_tk.client.resource_classes.apm_config_v1 import APMConfigRequest, APMConfigResponse
from cognite_toolkit._cdf_tk.client.resource_classes.app import AppRequest, AppResponse
from cognite_toolkit._cdf_tk.client.resource_classes.application import ApplicationRequest, ApplicationResponse
from cognite_toolkit._cdf_tk.client.resource_classes.asset import AssetRequest, AssetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.chart_folder import (
    ChartFolderResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.chart_monitoring_job import (
    ChartMonitoringJobResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.chart_scheduled_calculation import (
    ChartScheduledCalculationResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.cognite_file import CogniteFileRequest, CogniteFileResponse
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    ContainerRequest,
    ContainerResponse,
    DataModelRequest,
    DataModelResponse,
    EdgeRequest,
    EdgeResponse,
    NodeRequest,
    NodeResponse,
    SpaceRequest,
    SpaceResponse,
    ViewRequest,
    ViewResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.data_product import DataProductRequest, DataProductResponse
from cognite_toolkit._cdf_tk.client.resource_classes.datapoints import (
    DatapointsRequest,
    NumericDatapointsResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.dataset import DataSetRequest, DataSetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.event import EventRequest, EventResponse
from cognite_toolkit._cdf_tk.client.resource_classes.extraction_pipeline import (
    ExtractionPipelineRequest,
    ExtractionPipelineResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.filemetadata import FileMetadataRequest, FileMetadataResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function import FunctionRequest, FunctionResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function_app import FunctionAppRequest, FunctionAppResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function_schedule import (
    FunctionScheduleRequest,
    FunctionScheduleResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.graphql_data_model import (
    GraphQLDataModelRequest,
    GraphQLDataModelResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.group import GroupRequest, GroupResponse
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_destination import (
    HostedExtractorDestinationRequest,
    HostedExtractorDestinationResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_job import (
    HostedExtractorJobRequest,
    HostedExtractorJobResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_mapping import (
    HostedExtractorMappingRequest,
    HostedExtractorMappingResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_source import (
    KafkaSourceRequest,
    KafkaSourceResponse,
    MQTTBrokerSourceRequest,
    MQTTBrokerSourceResponse,
    MQTTSourceRequest,
    MQTTSourceResponse,
    RESTSourceRequest,
    RESTSourceResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.label import LabelRequest, LabelResponse
from cognite_toolkit._cdf_tk.client.resource_classes.location_filter import (
    LocationFilterRequest,
    LocationFilterResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.organization import (
    OrgProjectCreateResponse,
    OrgProjectRequest,
    OrgRequest,
    OrgResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.organization_user import OrganizationUser
from cognite_toolkit._cdf_tk.client.resource_classes.postgres_gateway_table import (
    RawRowsTableRequest,
    RawRowsTableResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.postgres_gateway_user import (
    PostgresGatewayUserRequest,
    PostgresGatewayUserResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.principal import (
    LoginSession,
    ServiceAccountPrincipal,
    UserPrincipal,
)
from cognite_toolkit._cdf_tk.client.resource_classes.raw import (
    RAWDatabaseRequest,
    RAWDatabaseResponse,
    RAWRowRequest,
    RAWRowResponse,
    RAWTableRequest,
    RAWTableResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.records import RecordRequest, RecordResponse
from cognite_toolkit._cdf_tk.client.resource_classes.relationship import RelationshipRequest, RelationshipResponse
from cognite_toolkit._cdf_tk.client.resource_classes.resource_view_mapping import (
    ResourceViewMappingRequest,
    ResourceViewMappingResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.sap_writeback import (
    SAPEndpointRequest,
    SAPEndpointResponse,
    SAPInstanceRequest,
    SAPInstanceResponse,
    SchemaMappingRequest,
    SchemaMappingResponse,
    WritebackRequestRequest,
    WritebackRequestResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.search_config import (
    SearchConfigRequest,
    SearchConfigResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.securitycategory import (
    SecurityCategoryRequest,
    SecurityCategoryResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.sequence import SequenceRequest, SequenceResponse
from cognite_toolkit._cdf_tk.client.resource_classes.sequence_rows import SequenceRowsRequest, SequenceRowsResponse
from cognite_toolkit._cdf_tk.client.resource_classes.simulator_model import (
    SimulatorModelRequest,
    SimulatorModelResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.simulator_model_revision import (
    SimulatorModelRevisionRequest,
    SimulatorModelRevisionResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.simulator_routine import (
    SimulatorRoutineRequest,
    SimulatorRoutineResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.simulator_routine_revision import (
    SimulatorRoutineRevisionRequest,
    SimulatorRoutineRevisionResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.streamlit_ import StreamlitRequest, StreamlitResponse
from cognite_toolkit._cdf_tk.client.resource_classes.streams import StreamRequest, StreamResponse
from cognite_toolkit._cdf_tk.client.resource_classes.three_d import (
    ThreeDModelClassicRequest,
    ThreeDModelClassicResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.timeseries import TimeSeriesRequest, TimeSeriesResponse
from cognite_toolkit._cdf_tk.client.resource_classes.transformation import TransformationRequest, TransformationResponse
from cognite_toolkit._cdf_tk.client.resource_classes.transformation_notification import (
    TransformationNotificationRequest,
    TransformationNotificationResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.transformation_schedule import (
    TransformationScheduleRequest,
    TransformationScheduleResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow import WorkflowRequest, WorkflowResponse
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_execution import (
    WorkflowExecutionDetailedResponse,
    WorkflowExecutionResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_trigger import (
    WorkflowTriggerRequest,
    WorkflowTriggerResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_version import (
    WorkflowVersionRequest,
    WorkflowVersionResponse,
)


@dataclass
class CDFResource:
    response_cls: type[ResponseResource]
    request_cls: type[RequestResource]
    example_data: dict[str, Any]
    api_class: Callable[[HTTPClient], CDFResourceAPI] | None = None
    is_dump_equal_to_example: bool = True
    is_as_request_possible: bool = True

    @cached_property
    def response_instance(self) -> ResponseResource:
        return self.response_cls.model_validate(self.example_data)

    @cached_property
    def request_instance(self) -> RequestResource:
        return self.response_instance.as_request_resource()

    @cached_property
    def resource_id(self) -> Identifier:
        return self.request_instance.as_id()


def get_example_minimum_responses(resource_cls: type[BaseModelObject]) -> dict[str, Any]:
    """Return an example with the only required and identifier fields for the given resource class."""
    responses: dict[type[BaseModelObject], dict[str, Any]] = {
        AssetResponse: {
            "id": 123,
            "externalId": "asset_001",
            "name": "Example Asset",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            "rootId": 1,
        },
        TimeSeriesResponse: {
            "id": 456,
            "externalId": "ts_001",
            "isString": False,
            "isStep": False,
            "type": "numeric",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        EventResponse: {
            "id": 789,
            "externalId": "event_001",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        FileMetadataResponse: {
            "id": 101,
            "externalId": "file_001",
            "name": "example.pdf",
            "uploaded": True,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        AgentResponse: {
            "externalId": "agent_001",
            "name": "Example Agent",
            "ownerId": "user@example.com",
            "runtimeVersion": "v1",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        AgentProjectConfigResponse: {
            "externalId": "my-project",
            "defaultAgent": "agent_001",
            "systemAgentExtensions": [
                {
                    "type": "draft",
                    "additionalInstructions": "Use local site terminology.",
                    "additionalSkills": ["skill_001"],
                    "additionalSubagents": ["agent_helper"],
                    "lastUpdatedOwner": "user@example.com",
                    "lastUpdatedTime": 1700000000000,
                }
            ],
            "lastUpdatedTime": 1700000000000,
        },
        AnnotationResponse: {
            "id": 4096,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            "annotatedResourceType": "file",
            "annotatedResourceId": 1337,
            "annotationType": "images.Classification",
            "creatingApp": "cognite-toolkit",
            "creatingAppVersion": "1.0.0",
            "creatingUser": "user@example.com",
            "data": {"label": "pump"},
            "status": "approved",
        },
        RAWDatabaseResponse: {
            "name": "example_db",
            "createdTime": 1622547800000,
        },
        RAWTableResponse: {
            "dbName": "example_db",
            "name": "example_table",
            "createdTime": 1622547800000,
        },
        RAWRowResponse: {
            "dbName": "example_db",
            "tableName": "example_table",
            "key": "row_001",
            "columns": {"col": "value"},
            "lastUpdatedTime": 1622547800000,
        },
        SimulatorModelResponse: {
            "id": 111,
            "externalId": "simulator_model_001",
            "simulatorExternalId": "simulator_001",
            "name": "Example Simulator Model",
            "dataSetId": 123456,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            # 'type' is not required in the response, but is required in the request. Likely a bug in the CDF API docs.
            "type": "default",
        },
        SimulatorModelRevisionResponse: {
            "id": 112,
            "externalId": "simulator_model_revision_001",
            "modelExternalId": "simulator_model_001",
            "fileId": 654321,
            "status": "unknown",
            "simulatorExternalId": "simulator_001",
            "createdByUserId": "doctrino",
            "versionNumber": 1,
            "logId": 987654,
            "dataSetId": 123456,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        SimulatorRoutineResponse: {
            "id": 113,
            "externalId": "simulator_routine_001",
            "simulatorIntegrationExternalId": "simulator_integration_001",
            "simulatorExternalId": "simulator_001",
            "name": "Example Simulator Routine",
            "modelExternalId": "simulator_model_001",
            "dataSetId": 123456,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        SimulatorRoutineRevisionResponse: {
            "id": 114,
            "externalId": "simulator_routine_revision_001",
            "configuration": {"schedule": {"enabled": False}, "dataSampling": {"enabled": False}},
            "routineExternalId": "simulator_routine_001",
            "modelExternalId": "simulator_model_001",
            "simulatorExternalId": "simulator_001",
            "simulatorIntegrationExternalId": "simulator_integration_001",
            "createdByUserId": "doctrino",
            "versionNumber": 1,
            "dataSetId": 123456,
            "createdTime": 1622547800000,
        },
        SpaceResponse: {
            "space": "my_space",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            "isGlobal": False,
        },
        ContainerResponse: {
            "space": "my_space",
            "externalId": "my_container",
            "properties": {
                "name": {
                    "type": {"type": "text", "list": False, "collation": "ucs_basic"},
                    "nullable": True,
                },
            },
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            "isGlobal": False,
        },
        DataModelResponse: {
            "space": "my_space",
            "externalId": "my_data_model",
            "version": "1",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            "isGlobal": False,
        },
        ViewResponse: {
            "space": "my_space",
            "externalId": "my_view",
            "version": "1",
            "filter": None,
            "properties": {},
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            "writable": True,
            "queryable": True,
            "usedFor": "node",
            "isGlobal": False,
            "mappedContainers": [],
        },
        NodeResponse: {
            "space": "my_space",
            "externalId": "my_node",
            "instanceType": "node",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            "version": 1,
            "properties": {
                "my_space": {
                    "MyView/v1": {
                        "propertyA": "valueA",
                    }
                }
            },
        },
        EdgeResponse: {
            "space": "my_space",
            "externalId": "my_edge",
            "instanceType": "edge",
            "type": {
                "space": "my_space",
                "externalId": "my_node_type",
            },
            "startNode": {
                "space": "my_space",
                "externalId": "start_node",
            },
            "endNode": {
                "space": "my_space",
                "externalId": "end_node",
            },
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            "version": 1,
            "properties": {
                "my_space": {
                    "MyView/v1": {
                        "propertyB": "valueB",
                    }
                }
            },
        },
        SecurityCategoryResponse: {
            "id": 201,
            "name": "security_category_001",
        },
        SequenceResponse: {
            "id": 202,
            "externalId": "sequence_001",
            "columns": [
                {
                    "externalId": "col_1",
                    "valueType": "STRING",
                    "createdTime": 1622547800000,
                    "lastUpdatedTime": 1622547800000,
                },
            ],
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        DataSetResponse: {
            "id": 203,
            "externalId": "dataset_001",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        LabelResponse: {
            "externalId": "label_001",
            "name": "Example Label",
            "createdTime": 1622547800000,
        },
        ExtractionPipelineResponse: {
            "id": 204,
            "externalId": "extraction_pipeline_001",
            "name": "Example Extraction Pipeline",
            "dataSetId": 123456,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        KafkaSourceResponse: {
            "type": "kafka",
            "externalId": "kafka_source_001",
            "bootstrapBrokers": [{"host": "localhost", "port": 9092}],
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        MQTTSourceResponse: {
            "type": "mqtt5",
            "externalId": "mqtt_source_001",
            "host": "localhost",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        MQTTBrokerSourceResponse: {
            "type": "mqtt_broker",
            "externalId": "mqtt_broker_001",
            "host": "broker.cognitedata.com",
            "port": 8883,
            "authentication": {"type": "basic", "username": "generated-user"},
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        RESTSourceResponse: {
            "type": "rest",
            "externalId": "rest_source_001",
            "host": "api.example.com",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        HostedExtractorMappingResponse: {
            "externalId": "mapping_001",
            "mapping": {"expression": "SELECT * FROM source"},
            "published": True,
            "input": {"type": "json"},
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        HostedExtractorJobResponse: {
            "externalId": "job_001",
            "destinationId": "destination_001",
            "sourceId": "source_001",
            "format": {"type": "cognite"},
            "config": {"topicFilter": "my/topic"},
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        HostedExtractorDestinationResponse: {
            "externalId": "destination_001",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        TransformationResponse: {
            "id": 205,
            "externalId": "transformation_001",
            "name": "Example Transformation",
            "ignoreNullFields": True,
            "query": "SELECT * FROM source",
            "isPublic": True,
            "conflictMode": "upsert",
            "destination": {"type": "assets"},
            "owner": "user@example.com",
            "ownerIsCurrentUser": True,
            "hasSourceOidcCredentials": False,
            "hasDestinationOidcCredentials": False,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        TransformationScheduleResponse: {
            "id": 301,
            "externalId": "transformation_schedule_001",
            "interval": "0 0 * * *",
            "isPaused": False,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        TransformationNotificationResponse: {
            "id": 302,
            "destination": "user@example.com",
            "transformationId": 205,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        WorkflowResponse: {
            "externalId": "workflow_001",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        WorkflowVersionResponse: {
            "workflowExternalId": "workflow_001",
            "version": "1",
            "workflowDefinition": {
                "tasks": [
                    {
                        "externalId": "task_001",
                        "type": "function",
                        "parameters": {
                            "function": {"externalId": "my_function"},
                        },
                    }
                ]
            },
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        WorkflowTriggerResponse: {
            "externalId": "trigger_001",
            "triggerRule": {
                "triggerType": "schedule",
                "cronExpression": "0 0 * * *",
            },
            "workflowExternalId": "workflow_001",
            "workflowVersion": "1",
            "isPaused": False,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        WorkflowExecutionResponse: {
            "id": "059edaa4-a17a-4102-910e-2c3591500cce",
            "workflowExternalId": "workflow_001",
            "version": "1",
            "status": "RUNNING",
            "createdTime": 1622547800000,
        },
        WorkflowExecutionDetailedResponse: {
            "id": "059edaa4-a17a-4102-910e-2c3591500cce",
            "workflowExternalId": "workflow_001",
            "version": "1",
            "status": "RUNNING",
            "createdTime": 1622547800000,
            "workflowDefinition": {
                "tasks": [
                    {
                        "externalId": "task_001",
                        "type": "function",
                        "parameters": {
                            "function": {"externalId": "my_function"},
                        },
                    }
                ]
            },
            "executedTasks": [],
        },
        GroupResponse: {
            "id": 202,
            "name": "Example Group",
            "isDeleted": False,
        },
        SequenceRowsResponse: {
            "id": 123,
            "externalId": "sequence_001",
            "columns": [{"externalId": "col1", "valueType": "LONG"}, {"externalId": "col2", "valueType": "DOUBLE"}],
            "rows": [
                {"rowNumber": 0, "values": ["value1", 123]},
                {"rowNumber": 1, "values": ["value2", 456]},
            ],
        },
        NumericDatapointsResponse: {
            "id": 456,
            "externalId": "ts_001",
            "isString": False,
            "type": "numeric",
            "isStep": False,
            "datapoints": [{"timestamp": 1622547800000, "value": 1.5}],
        },
        SearchConfigResponse: {
            "id": 789,
            "view": {
                "space": "my_space",
                "externalId": "my_view",
            },
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        GraphQLDataModelResponse: {
            "space": "my_space",
            "externalId": "my_graphql_model",
            "version": "1",
            "createdTime": "2021-06-01T11:43:20Z",
            "lastUpdatedTime": "2021-06-01T11:43:20Z",
        },
        FunctionResponse: {
            "id": 456,
            "externalId": "function_001",
            "name": "My Function",
            "fileId": 789,
            "createdTime": 1622547800000,
            "status": "Ready",
        },
        FunctionAppResponse: {
            "id": 457,
            "externalId": "function_app_001",
            "name": "My Function App",
            "fileId": 790,
            "createdTime": 1622547800000,
            "status": "ready",
            "functionType": "functionApp",
        },
        FunctionScheduleResponse: {
            "id": 321,
            "name": "My Schedule",
            "cronExpression": "0 0 * * *",
            "createdTime": 1622547800000,
            "when": "0 0 * * *",
            "functionId": 456,
            "functionExternalId": "function_001",
        },
        StreamlitResponse: {
            "id": 301,
            "externalId": "streamlit_001",
            "name": "My Streamlit App",
            "creator": "user@example.com",
            "uploaded": True,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        LocationFilterResponse: {
            "id": 654,
            "externalId": "location_001",
            "name": "My Location",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        RelationshipResponse: {
            "externalId": "relationship_001",
            "sourceExternalId": "asset_001",
            "sourceType": "asset",
            "targetExternalId": "timeseries_001",
            "targetType": "timeSeries",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        CogniteFileResponse: {
            "space": "my_space",
            "externalId": "cognite_file_001",
            "instanceType": "node",
            "version": 1,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            "properties": {"cdf_cdm": {"CogniteFile/v1": {"name": "Example File"}}},
        },
        ResourceViewMappingResponse: {
            "externalId": "mapping_001",
            "space": "cognite_migration",
            "instanceType": "node",
            "properties": {
                "cognite_migration": {
                    "ResourceViewMapping/v1": {
                        "resourceType": "asset",
                        "viewId": {
                            "space": "cdf_cdm",
                            "externalId": "CogniteAsset",
                            "type": "view",
                            "version": "v1",
                        },
                        "propertyMapping": {"name": "name"},
                    }
                }
            },
            "version": 1,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        APMConfigResponse: {
            "externalId": "apm_config_001",
            "space": "APM_Config",
            "instanceType": "node",
            "version": 1,
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
            "properties": {"APM_Config": {"APM_Config/1": {"name": "Example APM Config"}}},
        },
        StreamResponse: {
            "externalId": "stream_001",
            "createdTime": 1622547800000,
            "createdFromTemplate": "ImmutableTestStream",
            "type": "Immutable",
        },
        ThreeDModelClassicResponse: {
            "id": 123,
            "name": "Example 3D Model",
            "createdTime": 1622547800000,
        },
        DataProductResponse: {
            "externalId": "dp_001",
            "name": "Example Data Product",
            "isGoverned": True,
            "schemaSpace": "dp_001",
            "tags": ["sales"],
            "domains": [],
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        RecordResponse: {
            "space": "my_space",
            "externalId": "record_001",
            "properties": {
                "my_space": {
                    "my_container": {
                        "name": "Example Record",
                    }
                }
            },
        },
        ServiceAccountPrincipal: {
            "id": "principal-sa-001",
            "type": "SERVICE_ACCOUNT",
            "name": "My Service Account",
            "pictureUrl": "",
            "description": "A test service account",
            "externalId": "sa-ext-001",
            "createdBy": {"orgId": "org-001", "userId": "admin@example.com"},
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        UserPrincipal: {
            "id": "principal-user-001",
            "type": "USER",
            "name": "Jane Doe",
            "pictureUrl": "https://example.com/avatar.png",
            "email": "jane@example.com",
            "givenName": "Jane",
            "familyName": "Doe",
        },
        LoginSession: {
            "id": "session-001",
            "createdTime": 1622547800000,
            "status": "ACTIVE",
        },
        OrgResponse: {
            "id": "child-org",
            "parentId": "parent-org",
            "idp": {"idpVendor": "AZURE_AD", "issuer": "https://login.microsoftonline.com/tenant-id/v2.0"},
            "adminsCanCreateOrgsInSubtree": False,
            "adminsCanCreateProjectsInSubtree": False,
            "allowedClusters": ["westeurope-1"],
            "isDeleted": False,
            "profilesEnabled": True,
        },
        OrgProjectCreateResponse: {
            "name": "my-project",
            "clusterName": "westeurope-1",
            "projectAdminGroupId": "admin-group",
        },
        OrganizationUser: {
            "id": "abcdefghijklmnopqrstuv",
            "pictureUrl": "https://example.com/avatar.png",
        },
        ChartMonitoringJobResponse: {
            "id": 401,
            "externalId": "chart_monitoring_job_001",
            "name": "Example Chart Monitoring Job",
            "channelId": 123,
            "model": {
                "externalId": "double_threshold",
                "timeseriesExternalId": "ts_001",
                "lowerThreshold": 1.0,
            },
            "sourceId": "chart_001",
            "interval": 3600,
            "overlap": 0,
        },
        ChartScheduledCalculationResponse: {
            "externalId": "scheduled_calc_001",
            "name": "Example Scheduled Calculation",
            "period": 300000,
            "windowSize": 300000,
            "targetTimeseriesExternalId": "ts_out_001",
            "graph": {
                "granularity": "5m",
                "steps": [
                    {
                        "op": "PASSTHROUGH",
                        "version": 1.0,
                        "inputs": [{"type": "ts", "value": "ts_001", "param": "series"}],
                        "raw": False,
                        "step": 0,
                    }
                ],
            },
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        ChartFolderResponse: {
            "id": 501,
            "parentId": 1,
            "externalId": "charts-folder-my_folder",
            "parentExternalId": "charts-folder-root",
            "name": "My Chart Folder",
        },
        AlertChannelResponse: {
            "id": 601,
            "parentId": 1,
            "externalId": "alert_channel_001",
            "parentExternalId": "root",
            "description": "Example Alert Channel",
        },
        AppResponse: {
            "externalId": "my-app",
            "name": "My App",
        },
        ApplicationResponse: {
            "id": "f4a3e291-7682-4148-89c0-be3a8f17eb23",
            "name": "My Data Portal",
            "allowedOrigins": ["https://*.example.com"],
            "projectNames": ["my-project"],
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        SAPInstanceResponse: {
            "externalId": "sap_instance_001",
            "gatewayUrl": "https://sap.example.com",
            "client": 100,
            "username": "sap-user",
            # Password is required to create an instance and is not returned by the API.
            "password": "secret",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        SAPEndpointResponse: {
            "externalId": "sap_endpoint_001",
            "endpointType": "notification",
            "instanceId": "sap_instance_001",
            "mappingId": "schema_mapping_001",
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        SchemaMappingResponse: {
            "externalId": "schema_mapping_001",
            "expression": '{ "SAPFieldA": input.CDFFieldA }',
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        WritebackRequestResponse: {
            "requestId": "request-001",
            "status": "pending",
            "request": [{"key": "observation-1", "payload": {"NotificationText": "Test"}}],
            "createdTime": 1622547800000,
            "lastUpdatedTime": 1622547800000,
        },
        PostgresGatewayUserResponse: {
            "username": "pg_user_001",
            "createdTime": 1622547800000,
            "passwordValidUntil": 1638099800000,
        },
        RawRowsTableResponse: {
            "username": "pg_user_001",
            "tablename": "my_table",
            "type": "raw_rows",
            "columns": {"key": {"type": "TEXT"}},
            "options": {"database": "my_db", "table": "my_table"},
        },
    }
    try:
        return responses[resource_cls]
    except KeyError:
        raise ValueError(f"No example response defined for {resource_cls}")


def iterate_cdf_resources() -> Iterable[tuple]:
    yield pytest.param(
        CDFResource(
            response_cls=AssetResponse,
            request_cls=AssetRequest,
            example_data=get_example_minimum_responses(AssetResponse),
            api_class=AssetsAPI,
        ),
        id="Asset",
    )
    yield pytest.param(
        CDFResource(
            response_cls=TimeSeriesResponse,
            request_cls=TimeSeriesRequest,
            example_data=get_example_minimum_responses(TimeSeriesResponse),
            api_class=TimeSeriesAPI,
        ),
        id="TimeSeries",
    )
    yield pytest.param(
        CDFResource(
            response_cls=EventResponse,
            request_cls=EventRequest,
            example_data=get_example_minimum_responses(EventResponse),
            api_class=EventsAPI,
        ),
        id="Event",
    )
    yield pytest.param(
        CDFResource(
            response_cls=FileMetadataResponse,
            request_cls=FileMetadataRequest,
            example_data=get_example_minimum_responses(FileMetadataResponse),
            # FileMetadata API requires custom mocking.
        ),
        id="FileMetadata",
    )
    yield pytest.param(
        CDFResource(
            response_cls=AgentResponse,
            request_cls=AgentRequest,
            example_data=get_example_minimum_responses(AgentResponse),
            api_class=AgentsAPI,
        ),
        id="Agent",
    )
    yield pytest.param(
        CDFResource(
            response_cls=AgentProjectConfigResponse,
            request_cls=AgentProjectConfigRequest,
            example_data=get_example_minimum_responses(AgentProjectConfigResponse),
            # AgentProjectConfigAPI is a singleton API (retrieve() takes no IDs), tested in test_agent_project_config.py.
        ),
        id="AgentProjectConfig",
    )
    yield pytest.param(
        CDFResource(
            response_cls=AppResponse,
            request_cls=AppRequest,
            example_data=get_example_minimum_responses(AppResponse),
            api_class=AppsAPI,
        ),
        id="App",
    )
    yield pytest.param(
        CDFResource(
            response_cls=ApplicationResponse,
            request_cls=ApplicationRequest,
            example_data=get_example_minimum_responses(ApplicationResponse),
            # ApplicationsAPI needs a ProjectAPI to look up the organization, so it has its own tests.
        ),
        id="Application",
    )
    yield pytest.param(
        CDFResource(
            response_cls=AnnotationResponse,
            request_cls=AnnotationRequest,
            example_data=get_example_minimum_responses(AnnotationResponse),
            # We cannot use the generic tests AnnotationsAPI for the Annotation resource, as it
            # requires an Annotation filter in the list/iterate/paginate methods.
        ),
        id="Annotation",
    )
    yield pytest.param(
        CDFResource(
            response_cls=RAWDatabaseResponse,
            request_cls=RAWDatabaseRequest,
            example_data=get_example_minimum_responses(RAWDatabaseResponse),
            api_class=RawDatabasesAPI,
        ),
        id="RAWDatabase",
    )
    yield pytest.param(
        CDFResource(
            response_cls=RAWTableResponse,
            request_cls=RAWTableRequest,
            example_data=get_example_minimum_responses(RAWTableResponse),
            is_dump_equal_to_example=False,
            # We cannot use the generic tests RAWTableAPI for the RAWTable resource, as it requires db_name as
            # a path parameter and thus custom endpoint mocking.
        ),
        id="RAWTable",
    )
    yield pytest.param(
        CDFResource(
            response_cls=RAWRowResponse,
            request_cls=RAWRowRequest,
            example_data=get_example_minimum_responses(RAWRowResponse),
            is_dump_equal_to_example=False,
            # Database and table name are path parameters and are excluded from the response dump.
        ),
        id="RAWRow",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SimulatorModelResponse,
            request_cls=SimulatorModelRequest,
            example_data=get_example_minimum_responses(SimulatorModelResponse),
            api_class=SimulatorModelsAPI,
        ),
        id="SimulatorModel",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SimulatorRoutineResponse,
            request_cls=SimulatorRoutineRequest,
            example_data=get_example_minimum_responses(SimulatorRoutineResponse),
            api_class=SimulatorRoutinesAPI,
        ),
        id="SimulatorRoutine",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SimulatorModelRevisionResponse,
            request_cls=SimulatorModelRevisionRequest,
            example_data=get_example_minimum_responses(SimulatorModelRevisionResponse),
            api_class=SimulatorModelRevisionsAPI,
        ),
        id="SimulatorModelRevision",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SimulatorRoutineRevisionResponse,
            request_cls=SimulatorRoutineRevisionRequest,
            example_data=get_example_minimum_responses(SimulatorRoutineRevisionResponse),
            api_class=SimulatorRoutineRevisionsAPI,
        ),
        id="SimulatorRoutineRevision",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SpaceResponse,
            request_cls=SpaceRequest,
            example_data=get_example_minimum_responses(SpaceResponse),
            api_class=SpacesAPI,
        ),
        id="Space",
    )
    yield pytest.param(
        CDFResource(
            response_cls=ContainerResponse,
            request_cls=ContainerRequest,
            example_data=get_example_minimum_responses(ContainerResponse),
            api_class=ContainersAPI,
        ),
        id="Container",
    )
    yield pytest.param(
        CDFResource(
            response_cls=DataModelResponse,
            request_cls=DataModelRequest,
            example_data=get_example_minimum_responses(DataModelResponse),
            api_class=DataModelsAPI,
        ),
        id="DataModel",
    )
    yield pytest.param(
        CDFResource(
            response_cls=ViewResponse,
            request_cls=ViewRequest,
            example_data=get_example_minimum_responses(ViewResponse),
            api_class=ViewsAPI,
        ),
        id="View",
    )
    yield pytest.param(
        CDFResource(
            response_cls=NodeResponse,
            request_cls=NodeRequest,
            example_data=get_example_minimum_responses(NodeResponse),
        ),
        id="Node",
    )
    yield pytest.param(
        CDFResource(
            response_cls=EdgeResponse,
            request_cls=EdgeRequest,
            example_data=get_example_minimum_responses(EdgeResponse),
        ),
        id="Edge",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SecurityCategoryResponse,
            request_cls=SecurityCategoryRequest,
            example_data=get_example_minimum_responses(SecurityCategoryResponse),
            api_class=SecurityCategoriesAPI,
        ),
        id="SecurityCategory",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SequenceResponse,
            request_cls=SequenceRequest,
            example_data=get_example_minimum_responses(SequenceResponse),
            api_class=SequencesAPI,
        ),
        id="Sequence",
    )
    yield pytest.param(
        CDFResource(
            response_cls=DataSetResponse,
            request_cls=DataSetRequest,
            example_data=get_example_minimum_responses(DataSetResponse),
            api_class=DataSetsAPI,
        ),
        id="DataSet",
    )
    yield pytest.param(
        CDFResource(
            response_cls=LabelResponse,
            request_cls=LabelRequest,
            example_data=get_example_minimum_responses(LabelResponse),
            api_class=LabelsAPI,
        ),
        id="Label",
    )
    yield pytest.param(
        CDFResource(
            response_cls=ExtractionPipelineResponse,
            request_cls=ExtractionPipelineRequest,
            example_data=get_example_minimum_responses(ExtractionPipelineResponse),
            api_class=ExtractionPipelinesAPI,
        ),
        id="ExtractionPipeline",
    )
    yield pytest.param(
        CDFResource(
            response_cls=KafkaSourceResponse,
            request_cls=KafkaSourceRequest,
            example_data=get_example_minimum_responses(KafkaSourceResponse),
            api_class=HostedExtractorSourcesAPI,
        ),
        id="HostedExtractorKafkaSource",
    )
    yield pytest.param(
        CDFResource(
            response_cls=MQTTSourceResponse,
            request_cls=MQTTSourceRequest,
            example_data=get_example_minimum_responses(MQTTSourceResponse),
            api_class=HostedExtractorSourcesAPI,
        ),
        id="HostedExtractorMQTTSource",
    )
    yield pytest.param(
        CDFResource(
            response_cls=MQTTBrokerSourceResponse,
            request_cls=MQTTBrokerSourceRequest,
            example_data=get_example_minimum_responses(MQTTBrokerSourceResponse),
            api_class=HostedExtractorSourcesAPI,
        ),
        id="HostedExtractorMQTTBrokerSource",
    )
    yield pytest.param(
        CDFResource(
            response_cls=RESTSourceResponse,
            request_cls=RESTSourceRequest,
            example_data=get_example_minimum_responses(RESTSourceResponse),
            api_class=HostedExtractorSourcesAPI,
        ),
        id="HostedExtractorRESTSource",
    )
    yield pytest.param(
        CDFResource(
            response_cls=HostedExtractorMappingResponse,
            request_cls=HostedExtractorMappingRequest,
            example_data=get_example_minimum_responses(HostedExtractorMappingResponse),
            api_class=HostedExtractorMappingsAPI,
        ),
        id="HostedExtractorMapping",
    )
    yield pytest.param(
        CDFResource(
            response_cls=HostedExtractorJobResponse,
            request_cls=HostedExtractorJobRequest,
            example_data=get_example_minimum_responses(HostedExtractorJobResponse),
            api_class=HostedExtractorJobsAPI,
        ),
        id="HostedExtractorJob",
    )
    yield pytest.param(
        CDFResource(
            response_cls=HostedExtractorDestinationResponse,
            request_cls=HostedExtractorDestinationRequest,
            example_data=get_example_minimum_responses(HostedExtractorDestinationResponse),
            api_class=HostedExtractorDestinationsAPI,
        ),
        id="HostedExtractorDestination",
    )
    yield pytest.param(
        CDFResource(
            response_cls=TransformationResponse,
            request_cls=TransformationRequest,
            example_data=get_example_minimum_responses(TransformationResponse),
            api_class=TransformationsAPI,
        ),
        id="Transformation",
    )
    yield pytest.param(
        CDFResource(
            response_cls=TransformationScheduleResponse,
            request_cls=TransformationScheduleRequest,
            example_data=get_example_minimum_responses(TransformationScheduleResponse),
            api_class=TransformationSchedulesAPI,
        ),
        id="TransformationSchedule",
    )
    yield pytest.param(
        CDFResource(
            response_cls=TransformationNotificationResponse,
            request_cls=TransformationNotificationRequest,
            example_data=get_example_minimum_responses(TransformationNotificationResponse),
            api_class=TransformationNotificationsAPI,
        ),
        id="TransformationNotification",
    )

    yield pytest.param(
        CDFResource(
            response_cls=WorkflowResponse,
            request_cls=WorkflowRequest,
            example_data=get_example_minimum_responses(WorkflowResponse),
            # Workflows cannot be tested in generic API tests due to
            # custom endpoint mocking.
        ),
        id="Workflow",
    )
    yield pytest.param(
        CDFResource(
            response_cls=WorkflowVersionResponse,
            request_cls=WorkflowVersionRequest,
            example_data=get_example_minimum_responses(WorkflowVersionResponse),
            # WorkflowVersion cannot be tested in generic API test due to custom
            # endpoint mocking.
        ),
        id="WorkflowVersion",
    )
    yield pytest.param(
        CDFResource(
            response_cls=WorkflowTriggerResponse,
            request_cls=WorkflowTriggerRequest,
            example_data=get_example_minimum_responses(WorkflowTriggerResponse),
            is_dump_equal_to_example=True,
            is_as_request_possible=False,
            # WorkflowTrigger cannot be tested in generic API due to
            # it cannot create as_request from response.
        ),
        id="WorkflowTrigger",
    )
    yield pytest.param(
        CDFResource(
            response_cls=GroupResponse,
            request_cls=GroupRequest,
            example_data=get_example_minimum_responses(GroupResponse),
            api_class=GroupsAPI,
        ),
        id="Group",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SequenceRowsResponse,
            request_cls=SequenceRowsRequest,
            example_data=get_example_minimum_responses(SequenceRowsResponse),
        ),
        id="SequenceRows",
    )
    yield pytest.param(
        CDFResource(
            response_cls=NumericDatapointsResponse,
            request_cls=DatapointsRequest,
            example_data=get_example_minimum_responses(NumericDatapointsResponse),
        ),
        id="Datapoints",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SearchConfigResponse,
            request_cls=SearchConfigRequest,
            example_data=get_example_minimum_responses(SearchConfigResponse),
            # SearchConfig cannot be tested in generic API tests due to
            # custom endpoint mocking.
        ),
        id="SearchConfig",
    )
    yield pytest.param(
        CDFResource(
            response_cls=GraphQLDataModelResponse,
            request_cls=GraphQLDataModelRequest,
            example_data=get_example_minimum_responses(GraphQLDataModelResponse),
            # GraphQLDataModel cannot be tested in generic API tests due to
            # custom endpoint mocking.
        ),
        id="GraphQLDataModel",
    )
    yield pytest.param(
        CDFResource(
            response_cls=FunctionResponse,
            request_cls=FunctionRequest,
            example_data=get_example_minimum_responses(FunctionResponse),
            api_class=FunctionsAPI,
        ),
        id="Function",
    )
    yield pytest.param(
        CDFResource(
            response_cls=FunctionAppResponse,
            request_cls=FunctionAppRequest,
            example_data=get_example_minimum_responses(FunctionAppResponse),
        ),
        id="FunctionApp",
    )
    yield pytest.param(
        CDFResource(
            response_cls=FunctionScheduleResponse,
            request_cls=FunctionScheduleRequest,
            example_data=get_example_minimum_responses(FunctionScheduleResponse),
            is_dump_equal_to_example=False,
            is_as_request_possible=False,
            # FunctionSchedule cannot be tested in generic API due to
            # it cannot create as_request from response.
        ),
        id="FunctionSchedule",
    )
    yield pytest.param(
        CDFResource(
            response_cls=StreamlitResponse,
            request_cls=StreamlitRequest,
            example_data=get_example_minimum_responses(StreamlitResponse),
        ),
        id="Streamlit",
    )
    yield pytest.param(
        CDFResource(
            response_cls=LocationFilterResponse,
            request_cls=LocationFilterRequest,
            example_data=get_example_minimum_responses(LocationFilterResponse),
            # LocationFilter API requires custom mocking.
        ),
        id="LocationFilter",
    )
    yield pytest.param(
        CDFResource(
            response_cls=RelationshipResponse,
            request_cls=RelationshipRequest,
            example_data=get_example_minimum_responses(RelationshipResponse),
            api_class=RelationshipsAPI,
        ),
        id="Relationship",
    )
    yield pytest.param(
        CDFResource(
            response_cls=CogniteFileResponse,
            request_cls=CogniteFileRequest,
            example_data=get_example_minimum_responses(CogniteFileResponse),
        ),
        id="CogniteFile",
    )
    yield pytest.param(
        CDFResource(
            response_cls=ResourceViewMappingResponse,
            request_cls=ResourceViewMappingRequest,
            example_data=get_example_minimum_responses(ResourceViewMappingResponse),
        ),
        id="ResourceViewMapping",
    )
    yield pytest.param(
        CDFResource(
            response_cls=APMConfigResponse,
            request_cls=APMConfigRequest,
            example_data=get_example_minimum_responses(APMConfigResponse),
        ),
        id="APMConfig",
    )
    yield pytest.param(
        CDFResource(
            response_cls=StreamResponse,
            request_cls=StreamRequest,
            example_data=get_example_minimum_responses(StreamResponse),
            # StreamsAPI uses path parameters for retrieve/delete, so generic API tests
            # do not work directly without custom mocking.
        ),
        id="Stream",
    )
    yield pytest.param(
        CDFResource(
            response_cls=ThreeDModelClassicResponse,
            request_cls=ThreeDModelClassicRequest,
            example_data=get_example_minimum_responses(ThreeDModelClassicResponse),
            # Needs custom mocking due to the retrieve method requires modelId in the path parameter.
        ),
        id="ThreeDClassicModel",
    )
    yield pytest.param(
        CDFResource(
            response_cls=DataProductResponse,
            request_cls=DataProductRequest,
            example_data=get_example_minimum_responses(DataProductResponse),
            api_class=DataProductsAPI,
        ),
        id="DataProduct",
    )
    yield pytest.param(
        CDFResource(
            response_cls=RecordResponse,
            request_cls=RecordRequest,
            example_data=get_example_minimum_responses(RecordResponse),
        ),
        id="Record",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SAPInstanceResponse,
            request_cls=SAPInstanceRequest,
            example_data=get_example_minimum_responses(SAPInstanceResponse),
            api_class=SAPInstancesAPI,
        ),
        id="SAPInstance",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SAPEndpointResponse,
            request_cls=SAPEndpointRequest,
            example_data=get_example_minimum_responses(SAPEndpointResponse),
            api_class=SAPEndpointsAPI,
        ),
        id="SAPEndpoint",
    )
    yield pytest.param(
        CDFResource(
            response_cls=SchemaMappingResponse,
            request_cls=SchemaMappingRequest,
            example_data=get_example_minimum_responses(SchemaMappingResponse),
            api_class=SchemaMappingsAPI,
        ),
        id="SchemaMapping",
    )
    yield pytest.param(
        CDFResource(
            response_cls=WritebackRequestResponse,
            request_cls=WritebackRequestRequest,
            example_data=get_example_minimum_responses(WritebackRequestResponse),
            is_as_request_possible=False,
            # The request ID is assigned by the API, and the create payload is not returned.
        ),
        id="WritebackRequest",
    )
    yield pytest.param(
        CDFResource(
            response_cls=PostgresGatewayUserResponse,
            request_cls=PostgresGatewayUserRequest,
            example_data=get_example_minimum_responses(PostgresGatewayUserResponse),
            # No api_class: create returns the password and host, which list and retrieve do not.
        ),
        id="PostgresGatewayUser",
    )
    yield pytest.param(
        CDFResource(
            response_cls=OrgResponse,
            request_cls=OrgRequest,
            example_data=get_example_minimum_responses(OrgResponse),
            # No api_class: the API is org-scoped and served from auth.cognite.com.
        ),
        id="Org",
    )
    yield pytest.param(
        CDFResource(
            response_cls=OrgProjectCreateResponse,
            request_cls=OrgProjectRequest,
            example_data=get_example_minimum_responses(OrgProjectCreateResponse),
        ),
        id="OrgProject",
    )
    yield pytest.param(
        CDFResource(
            response_cls=RawRowsTableResponse,
            request_cls=RawRowsTableRequest,
            example_data=get_example_minimum_responses(RawRowsTableResponse),
            is_dump_equal_to_example=False,
            # No api_class: the username is a path parameter and thus requires custom endpoint mocking.
        ),
        id="PostgresGatewayTable",
    )
