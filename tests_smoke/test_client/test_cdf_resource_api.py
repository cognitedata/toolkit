import io
import textwrap
import time
import types
import zipfile
from collections.abc import Callable, Hashable, Iterable, Set
from pathlib import Path
from typing import Annotated, Any, cast, get_args, get_origin
from uuid import uuid4

import pytest

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client._resource_base import ResponseResource, T_ResponseResource
from cognite_toolkit._cdf_tk.client.api.agent_project_config import AgentProjectConfigAPI
from cognite_toolkit._cdf_tk.client.api.alert_channels import AlertChannelsAPI
from cognite_toolkit._cdf_tk.client.api.annotations import AnnotationsAPI
from cognite_toolkit._cdf_tk.client.api.applications import ApplicationsAPI
from cognite_toolkit._cdf_tk.client.api.apps import AppsAPI
from cognite_toolkit._cdf_tk.client.api.chart_scheduled_calculations import ChartScheduledCalculationsAPI
from cognite_toolkit._cdf_tk.client.api.charts_monitoring_job import ChartMonitoringJobsAPI
from cognite_toolkit._cdf_tk.client.api.cognite_files import CogniteFilesAPI
from cognite_toolkit._cdf_tk.client.api.data_product_role_access_filters import DataProductRoleAccessFiltersAPI
from cognite_toolkit._cdf_tk.client.api.data_product_roles import DataProductRolesAPI
from cognite_toolkit._cdf_tk.client.api.data_product_versions import DataProductVersionsAPI
from cognite_toolkit._cdf_tk.client.api.data_products import DataProductsAPI
from cognite_toolkit._cdf_tk.client.api.datapoint_subscription import DatapointSubscriptionsAPI
from cognite_toolkit._cdf_tk.client.api.datapoints import DatapointsAPI
from cognite_toolkit._cdf_tk.client.api.datasets import DataSetsAPI
from cognite_toolkit._cdf_tk.client.api.documents import DocumentsAPI
from cognite_toolkit._cdf_tk.client.api.extraction_pipeline_config import ExtractionPipelineConfigsAPI
from cognite_toolkit._cdf_tk.client.api.extraction_pipeline_runs import ExtractionPipelineRunsAPI
from cognite_toolkit._cdf_tk.client.api.extractors import (
    ExtractorReleasesAPI,
    ExtractorsAPI,
    ExtractorSolutionsAPI,
    ExtractorSourceSystemsAPI,
)
from cognite_toolkit._cdf_tk.client.api.function_app_calls import FunctionAppCallsAPI
from cognite_toolkit._cdf_tk.client.api.function_apps import FunctionAppsAPI
from cognite_toolkit._cdf_tk.client.api.function_calls import FunctionCallsAPI
from cognite_toolkit._cdf_tk.client.api.function_schedules import FunctionSchedulesAPI
from cognite_toolkit._cdf_tk.client.api.functions import FunctionsAPI
from cognite_toolkit._cdf_tk.client.api.hosted_extractor_jobs import HostedExtractorJobsAPI
from cognite_toolkit._cdf_tk.client.api.infield import APMConfigAPI, InFieldCDMConfigAPI
from cognite_toolkit._cdf_tk.client.api.instances import InstancesAPI, WrappedInstancesAPI
from cognite_toolkit._cdf_tk.client.api.integrations import (
    IntegrationActionsAPI,
    IntegrationConfigurationAPI,
    IntegrationErrorsAPI,
    IntegrationTasksAPI,
)
from cognite_toolkit._cdf_tk.client.api.limits import LimitsAPI
from cognite_toolkit._cdf_tk.client.api.location_filters import LocationFiltersAPI
from cognite_toolkit._cdf_tk.client.api.metering import MeteringAPI
from cognite_toolkit._cdf_tk.client.api.migration import ResourceViewMappingsAPI
from cognite_toolkit._cdf_tk.client.api.organization_users import OrganizationUsersAPI
from cognite_toolkit._cdf_tk.client.api.organizations import (
    OrganizationAdminAPI,
    OrganizationAdminProjectsAPI,
    OrganizationProjectsAPI,
    OrganizationsAPI,
)
from cognite_toolkit._cdf_tk.client.api.postgres_gateway_tables import PostgresGatewayTablesAPI
from cognite_toolkit._cdf_tk.client.api.postgres_gateway_users import PostgresGatewayUsersAPI
from cognite_toolkit._cdf_tk.client.api.principals import PrincipalLoginSessionsAPI, PrincipalsAPI
from cognite_toolkit._cdf_tk.client.api.raw import RawDatabasesAPI, RawRowsAPI, RawTablesAPI
from cognite_toolkit._cdf_tk.client.api.ruleset_versions import RuleSetVersionsAPI
from cognite_toolkit._cdf_tk.client.api.rulesets import RuleSetsAPI
from cognite_toolkit._cdf_tk.client.api.sap_writeback import SAPEndpointsAPI, SAPInstancesAPI, SAPWritebackAPI
from cognite_toolkit._cdf_tk.client.api.search_config import SearchConfigurationsAPI
from cognite_toolkit._cdf_tk.client.api.security_categories import SecurityCategoriesAPI
from cognite_toolkit._cdf_tk.client.api.sequence_rows import SequenceRowsAPI
from cognite_toolkit._cdf_tk.client.api.sessions import SessionAPI
from cognite_toolkit._cdf_tk.client.api.signal_subscriptions import SignalSubscriptionsAPI
from cognite_toolkit._cdf_tk.client.api.signals import SignalsAPI
from cognite_toolkit._cdf_tk.client.api.simulator_integrations import SimulatorIntegrationsAPI
from cognite_toolkit._cdf_tk.client.api.simulator_logs import SimulatorLogsAPI
from cognite_toolkit._cdf_tk.client.api.simulator_model_revisions import SimulatorModelRevisionsAPI
from cognite_toolkit._cdf_tk.client.api.simulator_models import SimulatorModelsAPI
from cognite_toolkit._cdf_tk.client.api.simulator_routine_revisions import SimulatorRoutineRevisionsAPI
from cognite_toolkit._cdf_tk.client.api.simulator_routines import SimulatorRoutinesAPI
from cognite_toolkit._cdf_tk.client.api.simulator_runs import SimulatorRunsAPI
from cognite_toolkit._cdf_tk.client.api.statistics import SpaceStatisticsAPI, StatisticsAPI
from cognite_toolkit._cdf_tk.client.api.streams import StreamsAPI
from cognite_toolkit._cdf_tk.client.api.three_d import (
    ThreeDClassicAssetMappingAPI,
    ThreeDClassicModelsAPI,
    ThreeDClassicRevisionsAPI,
    ThreeDDMAssetMappingAPI,
    ThreeDFilesAPI,
    ThreeDJobsAPI,
    ThreeDNodesAPI,
)
from cognite_toolkit._cdf_tk.client.api.transformation_externaldata import TransformationExternalDataSourcesAPI
from cognite_toolkit._cdf_tk.client.api.transformation_jobs import TransformationJobsAPI
from cognite_toolkit._cdf_tk.client.api.transformation_notifications import TransformationNotificationsAPI
from cognite_toolkit._cdf_tk.client.api.transformation_schedules import TransformationSchedulesAPI
from cognite_toolkit._cdf_tk.client.api.transformation_schema import TransformationSchemaAPI
from cognite_toolkit._cdf_tk.client.api.transformations import TransformationsAPI
from cognite_toolkit._cdf_tk.client.api.units import UnitsAPI
from cognite_toolkit._cdf_tk.client.api.user_profiles import UserProfilesAPI
from cognite_toolkit._cdf_tk.client.api.workflow_executions import WorkflowExecutionsAPI
from cognite_toolkit._cdf_tk.client.api.workflow_processing_items import WorkflowProcessingItemsAPI
from cognite_toolkit._cdf_tk.client.api.workflow_tasks import WorkflowTasksAPI
from cognite_toolkit._cdf_tk.client.api.workflow_triggers import WorkflowTriggersAPI
from cognite_toolkit._cdf_tk.client.api.workflow_versions import WorkflowVersionsAPI
from cognite_toolkit._cdf_tk.client.api.workflow_workers import WorkflowWorkersAPI
from cognite_toolkit._cdf_tk.client.cdf_client.api import CDFResourceAPI, Endpoint
from cognite_toolkit._cdf_tk.client.http_client import HTTPClient, RequestMessage, SuccessResponse, ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import (
    ApplicationId,
    DataModelId,
    ExternalId,
    ExtractionPipelineConfigId,
    InternalId,
    InternalUnwrappedId,
    NodeId,
    PostgresGatewayTableId,
    PostgresGatewayUserId,
    RawDatabaseId,
    SpaceId,
    ThreeDModelRevisionId,
    ViewId,
    WorkflowVersionId,
)
from cognite_toolkit._cdf_tk.client.request_classes.filters import (
    AnnotationFilter,
    EpochTimestampRange,
    FunctionCallFilter,
    SequenceRowFilter,
    WorkflowExecutionFilter,
    WorkflowFilter,
    WorkflowFilterItem,
)
from cognite_toolkit._cdf_tk.client.resource_classes.agent import AgentResponse
from cognite_toolkit._cdf_tk.client.resource_classes.agent_project_config import (
    AgentProjectConfigRequest,
    SystemAgentExtensionContentRequest,
)
from cognite_toolkit._cdf_tk.client.resource_classes.annotation import AnnotationRequest, AnnotationResponse
from cognite_toolkit._cdf_tk.client.resource_classes.apm_config_v1 import APMConfigRequest, APMConfigResponse
from cognite_toolkit._cdf_tk.client.resource_classes.app import AppRequest, AppResponse
from cognite_toolkit._cdf_tk.client.resource_classes.application import ApplicationRequest
from cognite_toolkit._cdf_tk.client.resource_classes.asset import AssetRequest, AssetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.chart import ChartRequest, ChartResponse
from cognite_toolkit._cdf_tk.client.resource_classes.chart_monitoring_job import (
    ChartMonitoringJobModel,
    ChartMonitoringJobRequest,
)
from cognite_toolkit._cdf_tk.client.resource_classes.chart_scheduled_calculation import (
    MINUTE_MS,
    CalculationGraph,
    CalculationInput,
    CalculationStep,
    ChartScheduledCalculationRequest,
)
from cognite_toolkit._cdf_tk.client.resource_classes.charts_data import ChartData
from cognite_toolkit._cdf_tk.client.resource_classes.cognite_file import CogniteFileRequest, CogniteFileResponse
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    ContainerResponse,
    CountAggregate,
    DataModelResponse,
    EdgeRequest,
    EdgeResponse,
    NodeRequest,
    NodeResponse,
    SpaceResponse,
    ViewResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.datapoint_subscription import (
    DatapointSubscriptionRequest,
    DatapointSubscriptionResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.dataset import DataSetRequest, DataSetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.documents import DOCUMENT_PROPERTY_OPTIONS, DocumentPropertyPath
from cognite_toolkit._cdf_tk.client.resource_classes.event import EventRequest, EventResponse
from cognite_toolkit._cdf_tk.client.resource_classes.externaldata import (
    ExternalDataSourceResponse,
    OneLakeExternalDataSourceRequest,
)
from cognite_toolkit._cdf_tk.client.resource_classes.extraction_pipeline import (
    ExtractionPipelineRequest,
    ExtractionPipelineResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.extraction_pipeline_config import (
    ExtractionPipelineConfigRequest,
    ExtractionPipelineConfigResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.extractor import ExtractorReleaseResponse
from cognite_toolkit._cdf_tk.client.resource_classes.filemetadata import FileMetadataRequest, FileMetadataResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function import FunctionRequest, FunctionResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function_app import FunctionAppRequest
from cognite_toolkit._cdf_tk.client.resource_classes.function_call import FunctionCallResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function_schedule import (
    FunctionScheduleRequest,
    FunctionScheduleResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.graphql_data_model import (
    GraphQLDataModelResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.group import GroupResponse
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_destination import (
    HostedExtractorDestinationRequest,
    HostedExtractorDestinationResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_job import (
    HostedExtractorJobRequest,
    HostedExtractorJobResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_mapping import (
    HostedExtractorMappingResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.hosted_extractor_source import (
    EventHubSourceResponse,
    KafkaSourceRequest,
    KafkaSourceResponse,
    MQTTSourceResponse,
    RESTSourceResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.infield import (
    InFieldCDMLocationConfigRequest,
    InFieldCDMLocationConfigResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.integration import (
    AvailableIntegrationAction,
    GeneralIntegrationError,
    IntegrationActionRequest,
    IntegrationCheckinRequest,
    IntegrationConfigRequest,
    IntegrationExtractor,
    IntegrationRequest,
    IntegrationResponse,
    IntegrationStartupRequest,
    IntegrationTask,
    IntegrationTaskEvent,
)
from cognite_toolkit._cdf_tk.client.resource_classes.label import LabelResponse
from cognite_toolkit._cdf_tk.client.resource_classes.location_filter import (
    LocationFilterRequest,
    LocationFilterResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.postgres_gateway_table import (
    PostgresGatewayColumn,
    RawRowsTableRequest,
    RawTableOptions,
)
from cognite_toolkit._cdf_tk.client.resource_classes.postgres_gateway_user import (
    PostgresGatewayUserRequest,
    SessionCredentials,
)
from cognite_toolkit._cdf_tk.client.resource_classes.raw import (
    RAWDatabaseRequest,
    RAWDatabaseResponse,
    RAWRowRequest,
    RAWTableRequest,
    RAWTableResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.relationship import RelationshipResponse
from cognite_toolkit._cdf_tk.client.resource_classes.resource_view_mapping import (
    ResourceViewMappingRequest,
    ResourceViewMappingResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.ruleset import RuleSetRequest, RuleSetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.ruleset_version import (
    RuleSetVersionRequest,
    RuleSetVersionResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.sap_writeback import (
    SAPEndpointResponse,
    SAPInstanceResponse,
    SchemaMappingResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.search_config import SearchConfigRequest, SearchConfigResponse
from cognite_toolkit._cdf_tk.client.resource_classes.securitycategory import (
    SecurityCategoryRequest,
    SecurityCategoryResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.sequence import (
    SequenceColumnRequest,
    SequenceRequest,
    SequenceResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.sequence_rows import SequenceRowsRequest, SequenceRowsResponse
from cognite_toolkit._cdf_tk.client.resource_classes.session import (
    OneshotTokenExchangeSessionRequest,
)
from cognite_toolkit._cdf_tk.client.resource_classes.signal_sink import SignalSinkRequest, SignalSinkResponse
from cognite_toolkit._cdf_tk.client.resource_classes.signal_subscription import (
    CurrentUserSinkRef,
    SignalSubscriptionRequest,
    SignalSubscriptionResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.skill import SkillResponse
from cognite_toolkit._cdf_tk.client.resource_classes.streamlit_ import StreamlitResponse
from cognite_toolkit._cdf_tk.client.resource_classes.streams import StreamRequest, StreamResponse
from cognite_toolkit._cdf_tk.client.resource_classes.three_d import (
    AssetMappingClassicResponse,
    AssetMappingDMResponse,
    ThreeDModelClassicRequest,
    ThreeDModelClassicResponse,
    ThreeDRevisionClassicRequest,
    ThreeDRevisionClassicResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.timeseries import TimeSeriesRequest, TimeSeriesResponse
from cognite_toolkit._cdf_tk.client.resource_classes.transformation import (
    NonceCredentials as TransformationNonceCredentials,
)
from cognite_toolkit._cdf_tk.client.resource_classes.transformation import (
    SchemaType,
    TransformationRequest,
    TransformationResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.transformation_notification import (
    TransformationNotificationRequest,
    TransformationNotificationResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.transformation_schedule import (
    TransformationScheduleRequest,
    TransformationScheduleResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow import WorkflowRequest, WorkflowResponse
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_execution import WorkflowExecutionDetailedResponse
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_processing_item import (
    ProcessingItemCountResult,
    ProcessingItemWrite,
    ProcessItemRequest,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_trigger import (
    NonceCredentials,
    WorkflowTriggerRequest,
    WorkflowTriggerResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.workflow_version import (
    WorkflowVersionRequest,
    WorkflowVersionResponse,
)
from cognite_toolkit._cdf_tk.utils import humanize_collection
from cognite_toolkit._cdf_tk.utils._auxiliary import get_concrete_subclasses
from tests_smoke.constants import (
    ASSET_EXTERNAL_ID,
    CHART_EXTERNAL_ID,
    EVENT_EXTERNAL_ID,
    EXTRACTION_PIPELINE_CONFIG,
    SEQUENCE_COLUMN_ID,
    SEQUENCE_EXTERNAL_ID,
    SMOKE_SPACE,
    SMOKE_TEST_CONTAINER_EXTERNAL_ID,
    SMOKE_TEST_STREAM,
    SMOKE_TEST_VIEW_EXTERNAL_ID,
    TIMESERIES_EXTERNAL_ID,
)
from tests_smoke.exceptions import EndpointAssertionError
from tests_smoke.utils import best_effort_cleanup, retry_api_call

NOT_GENERIC_TESTED: Set[type[CDFResourceAPI]] = frozenset(
    {
        # Needs special handling as it needs an existing simulator to create models.
        SimulatorModelsAPI,
        SimulatorRoutinesAPI,
        SimulatorModelRevisionsAPI,
        SimulatorRoutineRevisionsAPI,
        # Runs need a routine and a connected simulator. Integrations are created by connectors, and logs are read-only.
        SimulatorRunsAPI,
        SimulatorIntegrationsAPI,
        SimulatorLogsAPI,
        # Do not support delete.
        DataSetsAPI,
        # RAW tables depend on existing RAW databases, so they are tested together.
        # RAW rows depend on an existing table and use path parameters for the database and table.
        RawDatabasesAPI,
        RawTablesAPI,
        RawRowsAPI,
        # Job depends on source and destination, so tested together.
        HostedExtractorJobsAPI,
        # Edge depend on nodes
        InstancesAPI,
        # WorkflowTrigger, WorkflowVersion, and WorkflowExecutions depend on existing workflows
        WorkflowVersionsAPI,
        WorkflowTriggersAPI,
        WorkflowExecutionsAPI,
        # Tasks only exist inside a running workflow execution and only support update.
        WorkflowTasksAPI,
        # Processing items need a data-aware workflow.
        WorkflowProcessingItemsAPI,
        # Workers need a worker principal and running tasks.
        WorkflowWorkersAPI,
        # The unit catalog is read-only and global, so it has no create, update, or delete.
        UnitsAPI,
        # 3D Models are expensive to create, and AssetMappings depend on existing models and assets/nodes.
        ThreeDClassicModelsAPI,
        ThreeDDMAssetMappingAPI,
        ThreeDClassicAssetMappingAPI,
        ThreeDClassicRevisionsAPI,
        # Requires special handling of list call,
        ExtractionPipelineConfigsAPI,
        # Runs are scoped to an existing extraction pipeline and cannot be deleted.
        ExtractionPipelineRunsAPI,
        # Cannot be deleted and recreated frequently.
        StreamsAPI,
        AppsAPI,
        # SecurityCategories can easily hit a bad state.
        SecurityCategoriesAPI,
        # Created response cannot be made into a request.
        InFieldCDMConfigAPI,
        APMConfigAPI,
        ResourceViewMappingsAPI,
        CogniteFilesAPI,
        # Update and list have to be specially handled due to the way the API works.
        LocationFiltersAPI,
        # Dependency between Functions and FunctionSchedules makes it hard to test them in a generic way.
        FunctionsAPI,
        FunctionSchedulesAPI,
        # Does not support delete
        SearchConfigurationsAPI,
        # Dependencies between APIs
        TransformationsAPI,
        TransformationSchedulesAPI,
        TransformationNotificationsAPI,
        # Jobs are created by running a transformation; no create/delete.
        TransformationJobsAPI,
        # Requires special handling of requests.
        # GraphQLDataModelsAPI,
        # List method requires an argument,
        SequenceRowsAPI,
        # The dataproduct API is not yet supported in CDF.
        DataProductsAPI,
        DataProductVersionsAPI,
        DataProductRolesAPI,
        DataProductRoleAccessFiltersAPI,
        # Datapoints subscription has a special update method
        DatapointSubscriptionsAPI,
        # Statistics are read-only and have no items to create, update, or delete.
        StatisticsAPI,
        SpaceStatisticsAPI,
        # Limits are read-only and have no items to create, update, or delete.
        LimitsAPI,
        # No create methods
        PrincipalsAPI,
        # Read-only, tested in test_organization_users_list.
        OrganizationUsersAPI,
        # Create payload is not a response resource, and delete is revoke.
        SessionAPI,
        PrincipalLoginSessionsAPI,
        UserProfilesAPI,
        # Metering is read-only (list/retrieve) and alpha.
        MeteringAPI,
        # The extractor catalog is read-only and global, so it has no create, update, or delete.
        ExtractorsAPI,
        ExtractorReleasesAPI,
        ExtractorSolutionsAPI,
        ExtractorSourceSystemsAPI,
        # Creating and deleting organizations and projects is not safe to do in a smoke test.
        OrganizationsAPI,
        OrganizationProjectsAPI,
        OrganizationAdminAPI,
        OrganizationAdminProjectsAPI,
        # Org-scoped with a server-generated client ID, so there is no fixed example identifier.
        ApplicationsAPI,
        # Search/list/aggregate only; no request examples for generic CRUDL.
        DocumentsAPI,
        # Special handling due to need for file Id and update.
        AnnotationsAPI,
        # Subscriptions depend on existing sinks and have no retrieve method.
        SignalSubscriptionsAPI,
        # Signals are read-only, created by CDF services, and listing requires a sink.
        SignalsAPI,
        # Rule sets: parent/child relationship, versions require parent in path.
        RuleSetsAPI,
        RuleSetVersionsAPI,
        # Requires a timeseries.
        ChartMonitoringJobsAPI,
        ChartScheduledCalculationsAPI,
        # For channels, we only have list, thus these cannot be
        # generically tested.
        AlertChannelsAPI,
        # Do not have secret in the response, so cannot be recreated from the response.
        TransformationExternalDataSourcesAPI,
        # We do not have an SAP instance to test against, so we cannot create an SAPInstance and without
        # an SAPInstance we cannot create an SAPEndpoint. Thus, we cannot test these endpoints at all.
        SAPInstancesAPI,
        SAPEndpointsAPI,
        # Creating a request sends it to SAP and requires an existing endpoint.
        SAPWritebackAPI,
        # Tasks, actions, configuration, and errors are scoped to an existing integration.
        IntegrationTasksAPI,
        IntegrationActionsAPI,
        IntegrationConfigurationAPI,
        IntegrationErrorsAPI,
        # Needs a function deployed to test against
        FunctionCallsAPI,
        # Beta, read-only and calls need a deployed function app.
        FunctionAppsAPI,
        FunctionAppCallsAPI,
        # Needs a 3D model processed
        ThreeDNodesAPI,
        ThreeDFilesAPI,
        # Jobs require a session nonce and 3D source data, and have no retrieve or update.
        ThreeDJobsAPI,
        # Datapoints API requires a timeseries to exists.
        DatapointsAPI,
        # Schema do not have a create/update/delete, and the retrieve method requires a schema type.
        TransformationSchemaAPI,
        # The username is generated by the API and creating a user requires a session nonce.
        PostgresGatewayUsersAPI,
        # Tables require a postgres gateway user and a RAW table.
        PostgresGatewayTablesAPI,
        # Singleton project-level config with no delete endpoint; systemAgentExtensions is feature-flagged.
        AgentProjectConfigAPI,
    }
)


def crud_cdf_resource_apis() -> Iterable[tuple]:
    subclasses = get_concrete_subclasses(CDFResourceAPI)  # type: ignore[type-abstract]
    for api_cls in subclasses:
        if api_cls in NOT_GENERIC_TESTED:
            continue
        base_cls = next(
            (
                base
                for base in getattr(api_cls, "__orig_bases__", ())
                if get_origin(base) in (CDFResourceAPI, WrappedInstancesAPI)
            ),
            None,
        )
        assert base_cls is not None, f"Could not find generic base class for {api_cls.__name__}"
        response_cls = get_args(base_cls)[-1]
        if get_origin(response_cls) is Annotated:
            union_type = get_args(response_cls)[0]
            if get_origin(union_type) is not types.UnionType:
                raise NotImplementedError("Only Union Annotated types are supported in tests.")
            response_classes: tuple[type[ResponseResource], ...] = get_args(union_type)
        else:
            response_classes = (response_cls,)
        for cls_ in response_classes:
            try:
                examples = get_examples_minimum_requests(cls_)
            except NotImplementedError:
                # Handled by a separate test to check that we are covering all APIs.
                continue
            id_str = f"{api_cls.__name__}"
            if len(response_classes) > 1:
                id_str += f" {cls_.__name__}"
            if len(examples) == 1:
                yield pytest.param(examples[0], cls_, api_cls, id=id_str)
            else:
                for no, example in enumerate(examples, start=1):
                    yield pytest.param(example, cls_, api_cls, id=f"{id_str} example {no}")


GRAPHQL_MODEL = """"The smoke tests for GraphQL"
type SmokeTest {
  name: String! @limits(maxTextSize: 255)
  data: JSONObject!
}
"""


def get_examples_minimum_requests(request_cls: type[ResponseResource]) -> list[dict[str, Any]]:
    """Return an example with the only required and identifier fields for the given resource class."""
    response: dict[type[ResponseResource], list[dict[str, Any]]] = {
        AgentResponse: [{"externalId": "smoke-test-agent", "name": "Smoke Test Agent"}],
        AppResponse: [{"externalId": "smoke-test-app", "name": "Smoke Test App"}],
        AnnotationResponse: [
            {
                "annotatedResourceId": 1,
                "annotatedResourceType": "file",
                "annotationType": "diagrams.AssetLink",
                "creatingApp": "smoke-test-app",
                "creatingAppVersion": "1.0.0",
                "creatingUser": "smoke-test-user",
                "status": "approved",
                "data": {
                    "assetRef": {"externalId": ASSET_EXTERNAL_ID},
                    "textRegion": {"xMin": 0, "yMin": 0, "xMax": 1, "yMax": 1},
                },
            }
        ],
        APMConfigResponse: [
            {
                "externalId": "smoke-test-apm-config",
            }
        ],
        AssetResponse: [{"name": "smoke-test-asset", "externalId": "smoke-test-asset"}],
        ChartResponse: [
            {
                "externalId": "smoke-test-chart",
                "visibility": "PRIVATE",
                "data": {
                    "name": "Smoke test chart",
                    "version": 1,
                    "dateFrom": "2024-01-01T00:00:00Z",
                    "dateTo": "2026-03-02T00:00:00Z",
                },
            }
        ],
        CogniteFileResponse: [{"externalId": "smoke-test-file", "space": SMOKE_SPACE}],
        DatapointSubscriptionResponse: [
            {
                "externalId": "smoke-test-datapoint-subscription",
                "partitionCount": 1,
                "filter": {"prefix": {"property": ["externalId"], "value": "smoke-test"}},
            }
        ],
        DataSetResponse: [{"externalId": "smoke-tests-crudl-dataset"}],
        EventResponse: [{"externalId": "smoke-test-event"}],
        FileMetadataResponse: [{"name": "smoke-test-file", "externalId": "smoke-test-file"}],
        FunctionResponse: [{"externalId": "smoke-test-function", "name": "smoke-test-function", "fileId": -1}],
        FunctionScheduleResponse: [
            {
                "name": "smoke-test-function-schedule",
                "cronExpression": "0 0 * * *",
            }
        ],
        ExtractionPipelineResponse: [
            {
                "name": "smoke-test-pipeline",
                "externalId": "smoke-test-pipeline",
                "dataSetId": -1,
            }
        ],
        ExtractionPipelineConfigResponse: [
            {
                "externalId": EXTRACTION_PIPELINE_CONFIG,
            }
        ],
        KafkaSourceResponse: [
            {
                "type": "kafka",
                "externalId": "smoke-test-kafka-source",
                "bootstrapBrokers": [
                    {"host": "host1.kafka.local", "port": 9092},
                ],
            }
        ],
        RESTSourceResponse: [
            {
                "type": "rest",
                "externalId": "smoke-test-rest-source",
                "host": "smoke-test-endpoint",
            }
        ],
        MQTTSourceResponse: [
            {
                "type": "mqtt5",
                "externalId": "smoke-test-mqtt-source",
                "host": "smoke-test-mqtt-broker",
            }
        ],
        EventHubSourceResponse: [
            {
                "type": "eventhub",
                "externalId": "smoke-test-eventhub-source",
                "host": "myHost",
                "eventHubName": "smoke-test-hub",
                "authentication": {
                    "type": "basic",
                    "username": "smoke-test-username",
                },
            }
        ],
        HostedExtractorJobResponse: [
            {
                "externalId": "smoke-test-extractor-job",
                "sourceId": "smoke-test-kafka-source",
                "destinationId": "smoke-test-extractor-destination",
                "format": {"type": "cognite"},
                "config": {"topic": "smoke-test-topic"},
            }
        ],
        HostedExtractorMappingResponse: [
            {
                "externalId": "smoke-test-extractor-mapping",
                "published": True,
                "mapping": {"expression": "2 * 3"},
            }
        ],
        HostedExtractorDestinationResponse: [{"externalId": "smoke-test-extractor-destination"}],
        GraphQLDataModelResponse: [
            {
                "space": SMOKE_SPACE,
                "externalId": "smoke_test_graphql_data_model",
                "version": "v1",
                "graphQlDml": GRAPHQL_MODEL,
            }
        ],
        InFieldCDMLocationConfigResponse: [
            {
                "space": SMOKE_SPACE,
                "externalId": "smoke-test-infield-cdm-location-config",
            }
        ],
        GroupResponse: [{"name": "smoke-test-group"}],
        NodeResponse: [{"externalId": "smoke-test-node", "space": SMOKE_SPACE, "instanceType": "node"}],
        EdgeResponse: [
            {
                "externalId": "smoke-test-edge",
                "space": SMOKE_SPACE,
                "instanceType": "edge",
                "startNode": {
                    "space": SMOKE_SPACE,
                    "externalId": "smoke-test-node",
                },
                "endNode": {
                    "space": SMOKE_SPACE,
                    "externalId": "smoke-test-node",
                },
                "type": {
                    "space": SMOKE_SPACE,
                    "externalId": "smoke-test-node",
                },
            }
        ],
        LabelResponse: [{"name": "smoke-test-label", "externalId": "smoke-test-label"}],
        LocationFilterResponse: [{"externalId": "smoke-test-location-filter", "name": "smoke-test-location-filter"}],
        RAWDatabaseResponse: [{"name": "smoke-test-raw-database"}],
        RAWTableResponse: [{"name": "smoke-test-raw-table", "dbName": "smoke-test-raw-database"}],
        SearchConfigResponse: [{"view": {"space": "cdf_cdm", "externalId": "CogniteAsset"}}],
        SecurityCategoryResponse: [{"name": "smoke-test-security-category"}],
        SignalSinkResponse: [
            {
                "type": "email",
                "externalId": "smoke-test-signal-sink",
                "emailAddress": "smoke-test@example.com",
            }
        ],
        SignalSubscriptionResponse: [
            {
                "externalId": "smoke-test-signal-subscription",
                "sink": {"type": "email", "externalId": "smoke-test-signal-sink"},
                "filter": {"topic": "cognite_workflows", "resource": "smoke-test-workflow"},
            }
        ],
        SkillResponse: [
            {
                "externalId": "smoke-test-skill",
                "name": "smoke-test-skill",
                "description": "Smoke test skill",
                "content": """---
name: smoke-test-skill
description: Smoke test skill
---

# Smoke test skill

Used by toolkit smoke tests.
""",
            }
        ],
        SequenceResponse: [
            {"externalId": "smoke-test-sequence", "columns": [{"externalId": "smoke-test-sequence-column"}]}
        ],
        SequenceRowsResponse: [
            {
                "externalId": SEQUENCE_EXTERNAL_ID,
                "columns": [SEQUENCE_COLUMN_ID],
                "rows": [{"rowNumber": 1, "values": [37]}],
            }
        ],
        StreamlitResponse: [
            {"externalId": "smoke-test-streamlit", "name": "Smoke Test Streamlit App", "creator": "doctrino"}
        ],
        StreamResponse: [{"externalId": SMOKE_TEST_STREAM, "settings": {"template": {"name": "ImmutableTestStream"}}}],
        ThreeDModelClassicResponse: [{"name": "smoke-test-3d-model-classic"}],
        # ThreeDModelDMSResponse: [{"name": "smoke-test-3d-model-dms", "space": SMOKE_SPACE, "type": "CAD"}],
        ThreeDRevisionClassicResponse: [{"fileId": -1, "modelId": -1}],
        AssetMappingClassicResponse: [{"externalId": "smoke-test-asset-mapping-classic", "model3dId": 1, "assetId": 1}],
        AssetMappingDMResponse: [
            {
                "externalId": "smoke-test-asset-mapping-dm",
                "model3dId": 1,
                "nodeId": "smoke-test-node",
            }
        ],
        RuleSetResponse: [
            {"externalId": "smoke-test-ruleset", "name": "Smoke Test Rule Set"},
        ],
        RuleSetVersionResponse: [
            {
                "ruleSetExternalId": "smoke-test-ruleset",
                "version": "1.0.0",
                "rules": [
                    """@prefix ex: <http://example.org/industrial/> .
@prefix rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#> .
@prefix xsd: <http://www.w3.org/2001/XMLSchema#> .

# Define a specific asset
ex:Pump_001
    rdf:type ex:CentrifugalPump ;
    ex:hasName "Main Feed Water Pump" ;
    ex:installedDate "2023-10-12"^^xsd:date ;
    ex:operatingPressure 15.5 ;
    ex:locatedIn ex:Oslo_Facility .

# Define the facility
ex:Oslo_Facility
    rdf:type ex:Site ;
    ex:country "Norway" .""",
                ],
            }
        ],
        RelationshipResponse: [
            {
                "externalId": "smoke-test-relationship",
                "sourceExternalId": ASSET_EXTERNAL_ID,
                "sourceType": "asset",
                "targetExternalId": EVENT_EXTERNAL_ID,
                "targetType": "event",
            }
        ],
        ResourceViewMappingResponse: [
            {
                "externalId": "my_mapping",
                "resourceType": "asset",
                "viewId": {
                    "space": "cdf_cdm",
                    "externalId": "CogniteAsset",
                    "type": "view",
                    "version": "v1",
                },
                "propertyMapping": {"name": "name"},
            }
        ],
        TimeSeriesResponse: [{"externalId": "smoke-test-timeseries"}],
        TransformationResponse: [
            {
                "name": "smoke-test-transformation",
                "externalId": "smoke-test-transformation",
                "ignoreNullFields": True,
                "query": "SELECT 1",
                "destination": {"type": "assets"},
            }
        ],
        ExternalDataSourceResponse: [
            {
                "externalId": "smoke-test-external-data-source",
                "name": "Smoke Test External Data Source",
                "dataSetId": -1,
                "settings": {
                    "credentials": {
                        "clientId": "00000000-0000-0000-0000-000000000001",
                        "tenantId": "00000000-0000-0000-0000-000000000002",
                        "clientSecret": "smoke-test-client-secret",
                    },
                    "locationDescription": {
                        "workspaceId": "00000000-0000-0000-0000-000000000003",
                        "containerId": "00000000-0000-0000-0000-000000000004",
                    },
                },
            }
        ],
        TransformationScheduleResponse: [{"externalId": "smoke-test-transformation", "interval": "0 0 * * *"}],
        TransformationNotificationResponse: [
            {"transformationExternalId": "smoke-test-transformation", "destination": "example@email.com"}
        ],
        WorkflowResponse: [{"externalId": "smoke-test-workflow"}],
        WorkflowTriggerResponse: [
            {
                "externalId": "smoke-test-workflow-trigger",
                "workflowExternalId": "smoke-test-workflow",
                "workflowVersion": "v1",
                "triggerRule": {
                    "triggerType": "schedule",
                    "cronExpression": "0 0 * * *",
                },
                "authentication": {"nonce": "smoke-test-nonce"},
            }
        ],
        WorkflowVersionResponse: [
            {
                "workflowExternalId": "smoke-test-workflow",
                "version": "v1",
                "workflowDefinition": {
                    "tasks": [
                        {
                            "externalId": "task1",
                            "type": "cdf",
                            "parameters": {
                                "cdfRequest": {
                                    "resourcePath": "/timeseries/list",
                                    "method": "GET",
                                }
                            },
                        }
                    ]
                },
            }
        ],
        SpaceResponse: [{"space": "smoke_test_space"}],
        ContainerResponse: [
            {
                "externalId": "smoke_test_container",
                "space": SMOKE_SPACE,
                "properties": {
                    "name": {"type": {"type": "text"}},
                },
                "constraints": {
                    "nameUnique": {
                        "constraintType": "uniqueness",
                        "properties": ["name"],
                        "bySpace": True,
                    }
                },
                "indexes": {
                    "nameIndex": {
                        "indexType": "btree",
                        "properties": ["name"],
                        "bySpace": True,
                        "cursorable": True,
                    }
                },
            }
        ],
        ViewResponse: [
            {
                "externalId": "smoke_test_view",
                "space": SMOKE_SPACE,
                "version": "v1",
                "properties": {
                    "name": {
                        "container": {
                            "space": SMOKE_SPACE,
                            "externalId": SMOKE_TEST_CONTAINER_EXTERNAL_ID,
                        },
                        "containerPropertyIdentifier": "name",
                    },
                },
            }
        ],
        SAPInstanceResponse: [
            {
                "externalId": "smoke-test-sap-instance",
                "gatewayUrl": "https://sap.example.com",
                "client": 100,
                "username": "smoke-test",
                "password": "smoke-test",
            }
        ],
        SAPEndpointResponse: [
            {
                "externalId": "smoke-test-sap-endpoint",
                "endpointType": "notification",
                "instanceId": "smoke-test-sap-instance",
            }
        ],
        SchemaMappingResponse: [
            {
                "externalId": "smoke-test-schema-mapping",
                "expression": '{ "SAPFieldA": input.CDFFieldA }',
            }
        ],
        IntegrationResponse: [
            {
                "externalId": "smoke-test-integration",
                "extractor": {"externalId": "toolkit-smoke"},
            }
        ],
        DataModelResponse: [
            {
                "externalId": "smoke_test_data_model",
                "space": SMOKE_SPACE,
                "version": "v1",
                "views": [
                    {
                        "space": SMOKE_SPACE,
                        "externalId": SMOKE_TEST_VIEW_EXTERNAL_ID,
                        "version": "v1",
                    }
                ],
            }
        ],
    }
    try:
        return response[request_cls]
    except KeyError:
        raise NotImplementedError(f"No example request defined for {request_cls.__name__}")


@pytest.fixture(scope="session")
def smoke_extraction_pipeline(
    toolkit_client: ToolkitClient, smoke_dataset: DataSetResponse
) -> Iterable[ExtractionPipelineResponse]:
    pipeline = ExtractionPipelineRequest(
        external_id=EXTRACTION_PIPELINE_CONFIG,
        name="Pipeline for smoke tests of configs",
        data_set_id=smoke_dataset.id,
    )

    retrieved = toolkit_client.extraction_pipelines.retrieve([pipeline.as_id()], ignore_unknown_ids=True)
    if len(retrieved) == 0:
        yield toolkit_client.extraction_pipelines.create([pipeline])[0]
    else:
        yield retrieved[0]

    toolkit_client.extraction_pipelines.delete([pipeline.as_id()], ignore_unknown_ids=True)


FUNCTION_LOG_LINE = "Print statements will be shown in the logs."
PERSISTENT_FUNCTION_EXTERNAL_ID = "smoke-test-persistent-function"
PERSISTENT_FUNCTION_FILE_EXTERNAL_ID = "smoke-test-persistent-function-code"


def _wait_until_function_ready(
    client: ToolkitClient,
    function_id: ExternalId,
    timeout_seconds: float = 600.0,
    poll_interval: float = 10.0,
) -> FunctionResponse:
    """Poll until a function is Ready. Used when the persistent function is first deployed."""
    endpoint = client.functions._method_endpoint_map["retrieve"]
    start_time = time.monotonic()
    status: str | None = None
    while (time.monotonic() - start_time) < timeout_seconds:
        try:
            retrieved = client.functions.retrieve([function_id])
        except ToolkitAPIError as e:
            raise EndpointAssertionError(endpoint.path, f"Retrieving function status failed: {e!s}") from e
        if len(retrieved) != 1:
            raise EndpointAssertionError(endpoint.path, f"Expected 1 function, got {len(retrieved)}")
        function = retrieved[0]
        status = function.status
        if status == "Ready":
            return function
        if status in {"Failed", "Retired"}:
            error_message = function.error.message if function.error is not None else None
            raise EndpointAssertionError(
                endpoint.path, f"Function deployment failed with status {status}: {error_message}"
            )
        time.sleep(poll_interval)
    raise EndpointAssertionError(
        endpoint.path,
        f"Function did not become Ready within {timeout_seconds:.0f}s. Last status: {status}.",
    )


def _persistent_function_file(client: ToolkitClient) -> FileMetadataResponse:
    metadata = FileMetadataRequest(
        name="Smoke test persistent function code",
        external_id=PERSISTENT_FUNCTION_FILE_EXTERNAL_ID,
        mime_type="application/zip",
    )
    file_response = client.filemetadata.retrieve([metadata.as_id()], ignore_unknown_ids=True)
    if file_response:
        if not file_response[0].uploaded:
            raise EndpointAssertionError(
                "/filemetadata",
                "The persistent function file exists but is not uploaded.",
            )
        return file_response[0]

    code = textwrap.dedent(
        f"""\
        from cognite.client import CogniteClient


        def handle(client: CogniteClient, data: dict, function_call_info: dict) -> dict:
            print("{FUNCTION_LOG_LINE}")
            print("Running with the following configuration:")
            return {{
                "data": data,
                "functionInfo": function_call_info,
            }}
        """
    )
    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(zip_buffer, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("handler.py", code)
    created = client.filemetadata.create([metadata])
    if len(created) != 1:
        raise EndpointAssertionError("/filemetadata", f"Expected 1 created file metadata, got {len(created)}")
    file = created[0]
    if file.upload_url is None:
        raise EndpointAssertionError("/filemetadata", "No upload URL returned for the persistent function file.")
    response = client.http_client.request_single_retries(
        RequestMessage(
            endpoint_url=file.upload_url,
            method="PUT",
            content_type="application/zip",
            data_content=zip_buffer.getvalue(),
        )
    )
    if not isinstance(response, SuccessResponse):
        raise EndpointAssertionError(
            "/filemetadata",
            f"Failed to upload persistent function code. {response!s}",
        )
    return file


@pytest.fixture(scope="session")
def persistent_function(toolkit_client: ToolkitClient) -> FunctionResponse:
    """Return the long-lived smoke function, creating it only on the first run."""
    function_id = ExternalId(external_id=PERSISTENT_FUNCTION_EXTERNAL_ID)
    retrieved = toolkit_client.functions.retrieve([function_id], ignore_unknown_ids=True)
    if retrieved:
        function = retrieved[0]
        if function.status == "Ready":
            return function
        if function.status in {"Failed", "Retired"}:
            error_message = function.error.message if function.error is not None else None
            raise EndpointAssertionError(
                "/functions",
                f"Persistent function {PERSISTENT_FUNCTION_EXTERNAL_ID} is {function.status}: {error_message}",
            )
        return _wait_until_function_ready(toolkit_client, function_id)

    file = _persistent_function_file(toolkit_client)
    request = FunctionRequest(
        name=PERSISTENT_FUNCTION_EXTERNAL_ID,
        external_id=PERSISTENT_FUNCTION_EXTERNAL_ID,
        file_id=file.id,
    )
    try:
        created = toolkit_client.functions.create([request])
    except ToolkitAPIError as e:
        raise EndpointAssertionError("/functions", f"Creating persistent function failed: {e!s}") from e
    if len(created) != 1:
        raise EndpointAssertionError("/functions", f"Expected 1 created persistent function, got {len(created)}")
    return _wait_until_function_ready(toolkit_client, function_id)


@pytest.fixture(scope="module")
def function_code(toolkit_client: ToolkitClient) -> FileMetadataResponse:
    metadata = FileMetadataRequest(
        name="Smoke test function code",
        external_id="smoke-test-function-code",
        mime_type="application/zip",
    )

    file_response = toolkit_client.filemetadata.retrieve([metadata.as_id()], ignore_unknown_ids=True)
    if file_response:
        if not file_response[0].uploaded:
            raise EndpointAssertionError(
                "/filemetadata",
                "A file with the same external ID already exists but is not uploaded. Please delete or change the external ID of the existing file.",
            )
        return file_response[0]
    code = """from cognite.client import CogniteClient


    def handle(client: CogniteClient, data: dict, function_call_info: dict) -> str:
        print("Print statements will be shown in the logs.")
        print("Running with the following configuration:\n")
        return {
            "data": data,
            "functionInfo": function_call_info,
        }
    """
    # Create zip file in memory with handler.py
    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(zip_buffer, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("handler.py", code)
    zip_content = zip_buffer.getvalue()

    created = toolkit_client.filemetadata.create([metadata])
    if len(created) != 1:
        raise EndpointAssertionError("/filemetadata", f"Expected 1 created file metadata, got {len(created)}")
    file = created[0]
    if file.upload_url is None:
        raise EndpointAssertionError("/filemetadata", "No upload URL returned for the created file metadata.")
    response = toolkit_client.http_client.request_single_retries(
        RequestMessage(
            endpoint_url=file.upload_url,
            method="PUT",
            content_type="application/zip",
            data_content=zip_content,
        )
    )
    if not isinstance(response, SuccessResponse):
        raise EndpointAssertionError(
            "/filemetadata",
            f"Failed to upload function code to the provided upload URL. {response!s}",
        )
    return file


@pytest.fixture(scope="session")
def smoke_asset(toolkit_client: ToolkitClient) -> AssetResponse:
    asset_request = AssetRequest(name="smoke-test-asset", external_id=ASSET_EXTERNAL_ID)
    retrieved = toolkit_client.assets.retrieve([asset_request.as_id()], ignore_unknown_ids=True)
    if len(retrieved) == 0:
        try:
            return toolkit_client.assets.create([asset_request])[0]
        except ToolkitAPIError as e:
            if e.code == 403:
                pytest.skip("Cannot run test due to missing access")
            raise
    return retrieved[0]


@pytest.fixture(scope="session")
def smoke_event(toolkit_client: ToolkitClient) -> EventResponse:
    event_request = EventRequest(external_id=EVENT_EXTERNAL_ID, source="smoke-test")
    retrieved = toolkit_client.events.retrieve([event_request.as_id()], ignore_unknown_ids=True)
    if len(retrieved) == 0:
        return toolkit_client.events.create([event_request])[0]
    return retrieved[0]


@pytest.fixture(scope="session")
def smoke_sequence(toolkit_client: ToolkitClient) -> SequenceResponse:
    sequence_request = SequenceRequest(
        external_id=SEQUENCE_EXTERNAL_ID, columns=[SequenceColumnRequest(external_id=SEQUENCE_COLUMN_ID)]
    )
    retrieved = toolkit_client.sequences.retrieve([sequence_request.as_id()], ignore_unknown_ids=True)
    if len(retrieved) == 0:
        return toolkit_client.sequences.create([sequence_request])[0]
    return retrieved[0]


@pytest.fixture(scope="session")
def smoke_timeseries(toolkit_client: ToolkitClient, smoke_dataset: DataSetResponse) -> TimeSeriesResponse:
    client = toolkit_client
    timeseries_request = TimeSeriesRequest(
        external_id=TIMESERIES_EXTERNAL_ID,
        name="Smoke Test Timeseries",
        is_string=False,
        is_step=True,
    )
    retrieved = client.timeseries.retrieve([timeseries_request.as_id()], ignore_unknown_ids=True)
    if len(retrieved) == 0:
        return toolkit_client.timeseries.create([timeseries_request])[0]
    return retrieved[0]


@pytest.fixture(scope="session")
def smoke_chart(toolkit_client: ToolkitClient) -> ChartResponse:
    chart_request = ChartRequest(
        external_id=CHART_EXTERNAL_ID,
        visibility="PRIVATE",
        data=ChartData(
            version=1,
            name="Smoke Test Chart",
            date_from="2024-01-01T00:00:00Z",
            date_to="2026-03-02T00:00:00Z",
        ),
    )
    try:
        return toolkit_client.charts.retrieve([chart_request.as_id()])[0]
    except ToolkitAPIError as e:
        if "Not Found" in str(e):
            return toolkit_client.charts.create([chart_request])[0]
        raise EndpointAssertionError("/charts", f"Failed to retrieve or create chart for smoke tests: {e!s}") from e


@pytest.mark.usefixtures("smoke_space", "smoke_event", "smoke_container", "smoke_view")
class TestCDFResourceAPI:
    def assert_endpoint_method(
        self, method: Callable[[], list[T_ResponseResource]], name: str, endpoint: Endpoint, id: Hashable | None = None
    ) -> Hashable:
        try:
            response_list = method()
        except ToolkitAPIError as e:
            raise EndpointAssertionError(endpoint.path, f"{name} method failed with error: {e!s}") from e

        if len(response_list) != 1:
            raise EndpointAssertionError(endpoint.path, f"Expected 1 {name} item, got {len(response_list)}")
        response = response_list[0]
        response_id = response.as_request_resource().as_id()
        if id is None:
            return response_id
        if response_id != id:
            raise EndpointAssertionError(endpoint.path, f"{name.title()} item's ID does not match the requested ID.")
        return response_id

    @pytest.mark.usefixtures("smoke_asset")
    @pytest.mark.parametrize("example_data, response_cls, api_cls", crud_cdf_resource_apis())
    def test_crudl(
        self,
        example_data: dict[str, Any],
        response_cls: type[ResponseResource],
        api_cls: Callable[[HTTPClient], CDFResourceAPI],
        toolkit_client: ToolkitClient,
        smoke_dataset: DataSetResponse,
    ) -> None:
        """Generic test for CRUDL (create, retrieve, update, delete, list) operations of CDFResourceAPI subclasses.

        API endpoints that do not follow the standard CRUDL pattern or require special setup/teardown

        Args:
            example_data: Example data for creating the resource.
            response_cls: The RequestResource subclass for the resource.
            api_cls: The CDFResourceAPI subclass to test.
            toolkit_client: The ToolkitClient fixture.
            smoke_dataset: The smoke test dataset fixture.
        Raises:
            EndpointAssertionError: If any of the CRUDL operations do not behave as expected.

        """

        # Set up
        if "dataSetId" in example_data:
            example_data["dataSetId"] = smoke_dataset.id
        request_cls = response_cls.request_cls()
        request = request_cls.model_validate(example_data)
        try:
            id: Hashable | None = request.as_id()
        except ValueError as _:
            # If the request does not have enough info to create an identifier yet, we set id to None
            id = None

        # Subclasses are constructed with the HTTP client. The base class also requires an endpoint map.
        api = api_cls(toolkit_client.http_client)
        methods = api._method_endpoint_map

        create = getattr(api, "create", None)
        created = create is None
        try:
            if create is not None:
                create_endpoint = methods["create"] if "create" in methods else methods["upsert"]
                id = self.assert_endpoint_method(lambda: create([request]), "create", create_endpoint, id)
                created = True
            retrieve = getattr(api, "retrieve", None)
            if retrieve is not None:
                retrieve_endpoint = methods["retrieve"]
                self.assert_endpoint_method(lambda: retrieve([id]), "retrieve", retrieve_endpoint, id)
            update = getattr(api, "update", None)
            if update is not None:
                updated_endpoint = methods["update"] if "update" in methods else methods["upsert"]
                self.assert_endpoint_method(lambda: update([request]), "update", updated_endpoint, id)
            list_ = getattr(api, "list", None)
            if list_ is not None:
                list_endpoint = methods["list"]
                try:
                    listed_items = self.wait_until_has_value(lambda: list(list_(limit=1)))
                except TypeError:
                    listed_items = list_()
                if len(listed_items) == 0:
                    raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed item, got 0")
        finally:
            delete = getattr(api, "delete", None)
            if delete is not None and id is not None and created:
                best_effort_cleanup(lambda: delete([id]))

    def wait_until_has_value(
        self,
        list_func: Callable[[], list],
        timeout_seconds: float = 30.0,
        poll_interval: float = 1.0,
    ) -> list:
        """Retry list until it returns it has value or timeout expires.

        This is to account for eventual consistency between listing and retrieving.
        """
        start_time = time.monotonic()
        result = list_func()
        while len(result) != 1 and (time.monotonic() - start_time) < timeout_seconds:
            time.sleep(poll_interval)
            result = list_func()
        return result

    def wait_until_function_call_finished(
        self,
        client: ToolkitClient,
        function_id: int,
        call_id: InternalId,
        timeout_seconds: float = 180.0,
        poll_interval: float = 5.0,
    ) -> FunctionCallResponse:
        """Poll until a function call leaves the Running status."""
        endpoint = client.functions.calls._method_endpoint_map["retrieve"]
        start_time = time.monotonic()
        while (time.monotonic() - start_time) < timeout_seconds:
            try:
                retrieved = client.functions.calls.retrieve(function_id, [call_id])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoint.path, f"Retrieving function call failed: {e!s}") from e
            if len(retrieved) != 1:
                raise EndpointAssertionError(endpoint.path, f"Expected 1 function call, got {len(retrieved)}")
            function_call = retrieved[0]
            if function_call.status != "Running":
                return function_call
            time.sleep(poll_interval)
        raise EndpointAssertionError(
            endpoint.path,
            f"Function call {call_id.id} stayed Running for {timeout_seconds:.0f}s.",
        )

    def wait_for_function_log_line(
        self,
        client: ToolkitClient,
        function_id: int,
        call_id: int,
        expected_message: str,
        timeout_seconds: float = 30.0,
        poll_interval: float = 5.0,
    ) -> list[str]:
        """Poll call logs until the expected line is present."""
        logs_path = f"/functions/{function_id}/calls/{call_id}/logs"
        start_time = time.monotonic()
        messages: list[str] = []
        while (time.monotonic() - start_time) < timeout_seconds:
            try:
                logs = client.functions.calls.get_logs(function_id, call_id)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(logs_path, f"Retrieving function call logs failed: {e!s}") from e
            messages = [entry.message or "" for entry in logs]
            if any(expected_message in message for message in messages):
                return messages
            time.sleep(poll_interval)
        raise EndpointAssertionError(logs_path, f"Expected log line {expected_message!r}, got {messages}")

    @classmethod
    def cancel_running_executions(
        cls,
        client: ToolkitClient,
        workflow_version_id: WorkflowVersionId,
        timeout_seconds: float = 60.0,
        poll_interval: float = 1.0,
    ) -> None:
        """Cancel active executions for a workflow and wait until none remain.

        Workflows cannot be deleted while they have running executions. Listing by
        status is eventually consistent and can miss a just-retried run, so known
        execution IDs are retrieved directly and non-terminal statuses are cancelled.
        """
        start_time = time.monotonic()
        while (time.monotonic() - start_time) < timeout_seconds:
            running_executions = client.workflows.executions.list(
                filter=WorkflowExecutionFilter(
                    workflow_filters=[
                        WorkflowFilterItem(
                            external_id=workflow_version_id.workflow_external_id, version=workflow_version_id.version
                        )
                    ],
                    status=["RUNNING"],
                )
            )
            if not running_executions:
                return
            try:
                client.workflows.executions.cancel(
                    [execution.as_id() for execution in running_executions], reason="smoke test cleanup"
                )
            except ToolkitAPIError:
                pass
            time.sleep(poll_interval)

        raise EndpointAssertionError(
            "/workflows/executions/{executionId}/cancel",
            "Timed out waiting for executions to stop running.",
        )

    def test_all_cdf_resource_apis_registered(self) -> None:
        """Test that all CDFResourceAPI subclasses are registered in ToolkitClient."""
        existing_api = set(get_concrete_subclasses(CDFResourceAPI))  # type: ignore[type-abstract]
        generic_tested: set[type[CDFResourceAPI]] = {param[0][2] for param in crud_cdf_resource_apis()}

        missing_tests = existing_api - (generic_tested | NOT_GENERIC_TESTED)
        if missing_tests:
            missing_names = [cls.__name__ for cls in missing_tests]
            raise AssertionError(
                f"CDFResourceAPI subclasses missing {humanize_collection(missing_names)} tests in TestCDFResourceAPI.test_crud_list"
            )

    def test_classic_3D_model_and_revision_crudl(
        self, toolkit_client: ToolkitClient, three_d_file: FileMetadataResponse
    ) -> None:
        model_example = get_examples_minimum_requests(ThreeDModelClassicResponse)[0]
        model_request = ThreeDModelClassicRequest.model_validate(model_example)

        revision = get_examples_minimum_requests(ThreeDRevisionClassicResponse)[0]
        revision_request = ThreeDRevisionClassicRequest.model_validate(revision)
        revision_request.file_id = three_d_file.id

        model_id: InternalId | None = None
        revision_id: ThreeDModelRevisionId | None = None
        try:
            ### 3D Model Classic CRUDL ###
            model_id = cast(
                InternalId,
                self.assert_endpoint_method(
                    lambda: toolkit_client.three_d.models_classic.create([model_request]),
                    "create",
                    toolkit_client.three_d.models_classic._method_endpoint_map["create"],
                ),
            )

            self.assert_endpoint_method(
                lambda: toolkit_client.three_d.models_classic.retrieve([model_id]),
                "retrieve",
                toolkit_client.three_d.models_classic._method_endpoint_map["retrieve"],
                model_id,
            )
            # Need to set ID for update.
            model_request.id = model_id.id
            self.assert_endpoint_method(
                lambda: toolkit_client.three_d.models_classic.update([model_request]),
                "update",
                toolkit_client.three_d.models_classic._method_endpoint_map["update"],
                model_id,
            )

            list_endpoint = toolkit_client.three_d.models_classic._method_endpoint_map["list"]
            try:
                listed_models = list(toolkit_client.three_d.models_classic.list(limit=1))
            except ToolkitAPIError as e:
                raise EndpointAssertionError(list_endpoint.path, f"List method failed with error: {e!s}") from e
            if len(listed_models) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed model, got 0")

            ### 3D Revision Classic CRUDL ###
            revision_request.model_id = model_id.id
            revision_id = cast(
                ThreeDModelRevisionId,
                self.assert_endpoint_method(
                    lambda: toolkit_client.three_d.revisions_classic.create([revision_request]),
                    "create",
                    toolkit_client.three_d.revisions_classic._method_endpoint_map["create"],
                ),
            )

            # Need to set ID for update
            revision_request.id = revision_id.id
            self.assert_endpoint_method(
                lambda: toolkit_client.three_d.revisions_classic.update([revision_request]),
                "update",
                toolkit_client.three_d.revisions_classic._method_endpoint_map["update"],
                revision_id,
            )

            try:
                listed_revisions = toolkit_client.three_d.revisions_classic.list(model_id=model_id.id, limit=1)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(
                    toolkit_client.three_d.revisions_classic._method_endpoint_map["list"].path,
                    f"List method failed with error: {e!s}",
                ) from e
            if len(list(listed_revisions)) == 0:
                raise EndpointAssertionError(
                    toolkit_client.three_d.revisions_classic._method_endpoint_map["list"].path,
                    "Expected at least 1 listed revision, got 0",
                )
        finally:
            if revision_id is not None:
                toolkit_client.three_d.revisions_classic.delete([revision_id])
            if model_id is not None:
                toolkit_client.three_d.models_classic.delete([model_id])

    def test_raw_tables_and_databases_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        database_example = get_examples_minimum_requests(RAWDatabaseResponse)[0]
        table_example = get_examples_minimum_requests(RAWTableResponse)[0]
        db = RAWDatabaseRequest.model_validate(database_example)
        table = RAWTableRequest.model_validate(table_example)

        try:
            # Create database
            db_endpoints = client.raw.databases._method_endpoint_map
            db_create = db_endpoints["create"]
            created_db = client.raw.databases.create([db])
            if len(created_db) != 1:
                raise EndpointAssertionError(db_create.path, f"Expected 1 created database, got {len(created_db)}")
            if created_db[0].name != db.name:
                raise EndpointAssertionError(db_create.path, "Created database name does not match requested name.")

            # List databases
            db_list = db_endpoints["list"]
            listed_dbs = list(client.raw.databases.list(limit=1))
            if len(listed_dbs) == 0:
                raise EndpointAssertionError(db_list.path, "Expected at least 1 listed database, got 0")

            # Create table
            table_endpoints = client.raw.tables._method_endpoint_map
            table_create = table_endpoints["create"]
            created_table = client.raw.tables.create([table])
            if len(created_table) != 1:
                raise EndpointAssertionError(table_create.path, f"Expected 1 created table, got {len(created_table)}")
            if created_table[0].name != table.name:
                raise EndpointAssertionError(table_create.path, "Created table name does not match requested name.")

            # List tables
            table_list = table_endpoints["list"]
            listed_tables = list(client.raw.tables.list(limit=1, db_name=db.name))
            if len(listed_tables) == 0:
                raise EndpointAssertionError(table_list.path, "Expected at least 1 listed table, got 0")
            if listed_tables[0].db_name != db.name:
                raise EndpointAssertionError(
                    table_list.path, "Listed table database name does not match the requested database name."
                )
        finally:
            # Clean up
            try:
                client.raw.tables.delete([table.as_id()])
            except ToolkitAPIError:
                pass
            try:
                client.raw.databases.delete([db.as_id()])
            except ToolkitAPIError:
                pass

    def test_raw_rows_crudl(self, toolkit_client: ToolkitClient) -> None:
        """Insert, retrieve, list, and delete one row in a long-lived RAW table.

        The database and table are created on the first run through ``ensure_parent`` and kept afterwards.
        """
        client = toolkit_client
        row = RAWRowRequest(
            db_name="smoke-persistent-raw-db",
            table_name="smoke-persistent-raw-table",
            key="smoke-test-row",
            columns={"source": "smoke-test"},
        )
        row_id = row.as_id()
        rows = client.raw.tables.rows
        created = False
        try:
            create_endpoint = rows._method_endpoint_map["create"]
            try:
                rows.create([row], ensure_parent=True)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(create_endpoint.path, f"Creating raw row failed: {e!s}") from e
            created = True

            retrieve_endpoint = rows._method_endpoint_map["retrieve"]
            try:
                retrieved = rows.retrieve([row_id])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(retrieve_endpoint.path, f"Retrieving raw row failed: {e!s}") from e
            if len(retrieved) != 1 or retrieved[0].key != row.key or retrieved[0].columns != row.columns:
                raise EndpointAssertionError(
                    retrieve_endpoint.path, "Retrieved raw row does not match the inserted row."
                )
            if retrieved[0].db_name != row.db_name or retrieved[0].table_name != row.table_name:
                raise EndpointAssertionError(
                    retrieve_endpoint.path, "Retrieved raw row database or table does not match."
                )

            list_endpoint = rows._method_endpoint_map["list"]
            try:
                listed = rows.list(db_name=row.db_name, table_name=row.table_name, limit=100)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(list_endpoint.path, f"Listing raw rows failed: {e!s}") from e
            if not any(item.key == row.key and item.columns == row.columns for item in listed):
                raise EndpointAssertionError(list_endpoint.path, "Inserted raw row was not found when listing rows.")

            delete_endpoint = rows._method_endpoint_map["delete"]
            try:
                rows.delete([row_id])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(delete_endpoint.path, f"Deleting raw row failed: {e!s}") from e
            created = False
        finally:
            if created:
                try:
                    rows.delete([row_id])
                except ToolkitAPIError:
                    pass

    def test_datasets_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client
        dataset_example = get_examples_minimum_requests(DataSetResponse)[0]
        dataset_request = DataSetRequest.model_validate(dataset_example)
        identifier = dataset_request.as_id()
        # Retrieve
        retrieved = client.datasets.retrieve([identifier], ignore_unknown_ids=True)
        if len(retrieved) == 0:
            create_endpoint = client.datasets._method_endpoint_map["create"]
            self.assert_endpoint_method(
                lambda: client.datasets.create([dataset_request]), "create", create_endpoint, identifier
            )
            retrieved = client.datasets.retrieve([identifier])

        retrieve_endpoint = client.datasets._method_endpoint_map["retrieve"]
        if len(retrieved) != 1:
            raise EndpointAssertionError(retrieve_endpoint.path, f"Expected 1 retrieved dataset, got {len(retrieved)}")
        if retrieved[0].external_id != dataset_request.external_id:
            raise EndpointAssertionError(
                retrieve_endpoint.path, "Retrieved dataset external ID does not match requested external ID."
            )
        update_endpoint = client.datasets._method_endpoint_map["update"]
        self.assert_endpoint_method(
            lambda: client.datasets.update([dataset_request]), "update", update_endpoint, identifier
        )

        # List datasets
        ds_list = client.datasets._method_endpoint_map["list"]
        listed_ds = list(client.datasets.list(limit=1))
        if len(listed_ds) == 0:
            raise EndpointAssertionError(ds_list.path, "Expected at least 1 listed dataset, got 0")

        # DataSets cannot be deleted, so we do not test delete here.

    def test_stream_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        stream_example = get_examples_minimum_requests(StreamResponse)[0]
        stream_request = StreamRequest.model_validate(stream_example)
        stream_id = stream_request.as_id()

        # Retrieve
        retrieved = client.streams.retrieve([stream_id], ignore_unknown_ids=True)
        if len(retrieved) == 0:
            create_endpoint = client.streams._method_endpoint_map["create"]
            self.assert_endpoint_method(
                lambda: client.streams.create([stream_request]), "create", create_endpoint, stream_id
            )
            retrieved = client.streams.retrieve([stream_id])
        retrieve_endpoint = client.streams._method_endpoint_map["retrieve"]
        if len(retrieved) != 1:
            raise EndpointAssertionError(retrieve_endpoint.path, f"Expected 1 retrieved stream, got {len(retrieved)}")
        if retrieved[0].external_id != stream_request.external_id:
            raise EndpointAssertionError(
                retrieve_endpoint.path, "Retrieved stream external ID does not match requested external ID."
            )

        # List streams
        stream_list_endpoint = client.streams._method_endpoint_map["list"]
        listed_streams = list(client.streams.list())
        if len(listed_streams) == 0:
            raise EndpointAssertionError(stream_list_endpoint.path, "Expected at least 1 listed stream, got 0")

        # We do not delete the stream as there are limits to delete/recreate of it.

    def test_app_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        app_example = get_examples_minimum_requests(AppResponse)[0]
        app_request = AppRequest.model_validate(app_example)
        app_id = app_request.as_id()

        retrieved = client.apps.retrieve([app_id], ignore_unknown_ids=True)
        if len(retrieved) == 0:
            create_endpoint = client.apps._method_endpoint_map["create"]
            self.assert_endpoint_method(lambda: client.apps.create([app_request]), "create", create_endpoint, app_id)
            retrieved = client.apps.retrieve([app_id])
        retrieve_endpoint = client.apps._method_endpoint_map["retrieve"]
        if len(retrieved) != 1:
            raise EndpointAssertionError(retrieve_endpoint.path, f"Expected 1 retrieved app, got {len(retrieved)}")
        if retrieved[0].external_id != app_request.external_id:
            raise EndpointAssertionError(
                retrieve_endpoint.path, "Retrieved app external ID does not match requested external ID."
            )

        list_endpoint = client.apps._method_endpoint_map["list"]
        listed_apps = client.apps.list()
        if len(listed_apps) == 0:
            raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed app, got 0")

        # We do not delete the app as they have a soft-delete period (similar to streams)

    def test_hosted_extractors_crudl(self, toolkit_client: ToolkitClient, smoke_dataset: DataSetResponse) -> None:
        client = toolkit_client

        source_example = get_examples_minimum_requests(KafkaSourceResponse)[0]
        source_request = KafkaSourceRequest.model_validate(source_example)
        source_id = source_request.as_id()

        dest_example = get_examples_minimum_requests(HostedExtractorDestinationResponse)[0]
        dest_request = HostedExtractorDestinationRequest.model_validate(dest_example)
        dest_id = dest_request.as_id()

        job_example = get_examples_minimum_requests(HostedExtractorJobResponse)[0]
        job_request = HostedExtractorJobRequest.model_validate(job_example)
        job_id = job_request.as_id()

        try:
            # Create source
            source_create_endpoint = client.hosted_extractors.sources._method_endpoint_map["create"]
            self.assert_endpoint_method(
                lambda: client.hosted_extractors.sources.create([source_request]),
                "create",
                source_create_endpoint,
                source_id,
            )

            # Create destination
            destination_create_endpoint = client.hosted_extractors.destinations._method_endpoint_map["create"]
            self.assert_endpoint_method(
                lambda: client.hosted_extractors.destinations.create([dest_request]),
                "create",
                destination_create_endpoint,
                dest_id,
            )

            # Create job (dependent on source and destination)
            job_create_endpoint = client.hosted_extractors.jobs._method_endpoint_map["create"]
            self.assert_endpoint_method(
                lambda: client.hosted_extractors.jobs.create([job_request]), "create", job_create_endpoint, job_id
            )

            # Retrieve job
            job_retrieve_endpoint = client.hosted_extractors.jobs._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.hosted_extractors.jobs.retrieve([job_id]), "retrieve", job_retrieve_endpoint, job_id
            )

            # List jobs
            job_list_endpoint = client.hosted_extractors.jobs._method_endpoint_map["list"]
            listed_jobs = list(client.hosted_extractors.jobs.list(limit=1))
            if len(listed_jobs) == 0:
                raise EndpointAssertionError(job_list_endpoint.path, "Expected at least 1 listed job, got 0")

            # Update job
            job_update_endpoint = client.hosted_extractors.jobs._method_endpoint_map["update"]
            self.assert_endpoint_method(
                lambda: client.hosted_extractors.jobs.update([job_request]), "update", job_update_endpoint, job_id
            )

        finally:
            # Clean up
            client.hosted_extractors.jobs.delete([job_id], ignore_unknown_ids=True)
            client.hosted_extractors.destinations.delete([dest_id], ignore_unknown_ids=True)
            client.hosted_extractors.sources.delete([source_id], ignore_unknown_ids=True, force=True)

    def test_instances_crudl(self, toolkit_client: ToolkitClient, smoke_view: ViewResponse) -> None:
        client = toolkit_client

        node_example = get_examples_minimum_requests(NodeResponse)[0]
        node_request = NodeRequest.model_validate(node_example)
        node_id = node_request.as_id()

        edge_example = get_examples_minimum_requests(EdgeResponse)[0]
        edge_request = EdgeRequest.model_validate(edge_example)
        edge_id = edge_request.as_id()

        try:
            # Create node
            create_endpoint = client.instances._method_endpoint_map["upsert"]
            try:
                created_node = client.instances.create([node_request])
            except ToolkitAPIError:
                raise EndpointAssertionError(create_endpoint.path, "Creating node instance failed.")
            if len(created_node) != 1:
                raise EndpointAssertionError(create_endpoint.path, f"Expected 1 created node, got {len(created_node)}")
            if created_node[0].as_id() != node_id:
                raise EndpointAssertionError(create_endpoint.path, "Created node ID does not match requested node ID.")

            # Create edge (dependent on node)
            try:
                created_edge = client.instances.create([edge_request])
            except ToolkitAPIError:
                raise EndpointAssertionError(create_endpoint.path, "Creating edge instance failed.")
            if len(created_edge) != 1:
                raise EndpointAssertionError(create_endpoint.path, f"Expected 1 created edge, got {len(created_edge)}")
            if created_edge[0].as_id() != edge_id:
                raise EndpointAssertionError(create_endpoint.path, "Created edge ID does not match requested edge ID.")

            # Retrieve edge
            retrieve_endpoint = client.instances._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.instances.retrieve([edge_id]), "retrieve", retrieve_endpoint, edge_id
            )

            # Retrieve node
            self.assert_endpoint_method(
                lambda: client.instances.retrieve([node_id]), "retrieve", retrieve_endpoint, node_id
            )

            # List instances
            list_endpoint = client.instances._method_endpoint_map["list"]
            listed = list(client.instances.list(limit=2))
            if len(listed) <= 1:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 2 listed instances, got 0")

            # Search instances
            search_endpoint = client.instances._method_endpoint_map["search"]
            try:
                _ = client.instances.search(view=smoke_view.as_id(), limit=2)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(search_endpoint.path, f"Searching instances failed: {e!s}") from e

            # Aggregate instances
            aggregate_endpoint = client.instances._method_endpoint_map["aggregate"]
            try:
                _ = client.instances.aggregate(
                    smoke_view.as_id(),
                    aggregates=[CountAggregate(property="name")],
                    limit=2,
                )
            except ToolkitAPIError as e:
                raise EndpointAssertionError(aggregate_endpoint.path, f"Aggregating instances failed: {e!s}") from e

        finally:
            # Clean up
            client.instances.delete([edge_id])
            client.instances.delete([node_id])

    def test_extraction_pipeline_config_crudl(
        self, toolkit_client: ToolkitClient, smoke_extraction_pipeline: ExtractionPipelineResponse
    ) -> None:
        client = toolkit_client

        example = get_examples_minimum_requests(ExtractionPipelineConfigResponse)[0]
        request = ExtractionPipelineConfigRequest.model_validate(example)

        method_map = client.extraction_pipelines.configs._method_endpoint_map
        config_id = cast(
            ExtractionPipelineConfigId,
            self.assert_endpoint_method(
                lambda: client.extraction_pipelines.configs.create([request]),
                "create",
                method_map["create"],
            ),
        )

        self.assert_endpoint_method(
            lambda: client.extraction_pipelines.configs.retrieve([config_id]),
            "retrieve",
            method_map["retrieve"],
            config_id,
        )

        # List configs
        try:
            listed_configs = client.extraction_pipelines.configs.list(
                external_id=smoke_extraction_pipeline.external_id, limit=1
            )
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                method_map["list"].path, f"Listing extraction pipeline configs failed with error: {e!s}"
            ) from e
        if len(listed_configs) != 1:
            raise EndpointAssertionError(
                method_map["list"].path, "Expected at 1 listed extraction pipeline config, got 0"
            )

    def test_integration_tasks_actions_configuration_and_errors(self, toolkit_client: ToolkitClient) -> None:
        external_id = f"smoke-test-integration-{uuid4().hex[:8]}"
        action_external_id = f"{external_id}-action"
        client = toolkit_client
        integration_id = None
        try:
            created = client.integrations.create(
                [
                    IntegrationRequest(
                        external_id=external_id,
                        extractor=IntegrationExtractor(external_id="toolkit-smoke"),
                    )
                ]
            )
            if len(created) != 1:
                raise EndpointAssertionError("/integrations", f"Expected 1 created integration, got {len(created)}")
            integration_id = created[0].as_id()

            config = client.integrations.configuration.create(
                [IntegrationConfigRequest(external_id=external_id, config="smoke: true")]
            )
            if len(config) != 1 or config[0].config != "smoke: true":
                raise EndpointAssertionError("/integrations/config", "Creating a config revision failed")
            retrieved_config = client.integrations.configuration.retrieve([config[0].as_id()])
            if len(retrieved_config) != 1 or retrieved_config[0].revision != config[0].revision:
                raise EndpointAssertionError("/integrations/config", "Retrieving the config revision failed")
            listed_configs = client.integrations.configuration.list(integration_external_id=external_id, limit=10)
            if not any(item.revision == config[0].revision for item in listed_configs):
                raise EndpointAssertionError("/integrations/config/revisions", "Created revision was not listed")

            started = client.integrations.startup(
                IntegrationStartupRequest(
                    external_id=external_id,
                    extractor=IntegrationExtractor(external_id="toolkit-smoke", version="1.0.0"),
                    tasks=[IntegrationTask(type="continuous", name="smoke-task")],
                    available_actions=[AvailableIntegrationAction(name="smoke-restart", type="custom")],
                )
            )
            if started.external_id != external_id:
                raise EndpointAssertionError("/integrations/startup", "Startup response external ID did not match")

            now = int(time.time() * 1000)
            checked_in = client.integrations.checkin(
                IntegrationCheckinRequest(
                    external_id=external_id,
                    task_events=[IntegrationTaskEvent(type="started", name="smoke-task", timestamp=now)],
                    errors=[
                        GeneralIntegrationError(
                            level="warning",
                            description="smoke test",
                            start_time=now,
                            task="smoke-task",
                        )
                    ],
                )
            )
            if checked_in.external_id != external_id:
                raise EndpointAssertionError("/integrations/checkin", "Check-in response external ID did not match")

            history = self.wait_until_has_value(
                lambda: [
                    item
                    for item in client.integrations.tasks.list(
                        integration_external_id=external_id, task_name="smoke-task", limit=10
                    )
                    if item.task_name == "smoke-task"
                ]
            )
            if len(history) != 1:
                raise EndpointAssertionError("/integrations/history", "Expected the started task in history")

            synced = client.integrations.tasks.sync(
                external_id, include_errors=True, include_task_updates=True, limit=10
            )
            if not synced.next_cursor:
                raise EndpointAssertionError("/integrations/sync", "Sync did not return a cursor")

            actions = client.integrations.actions.create(
                [
                    IntegrationActionRequest(
                        external_id=action_external_id,
                        action_name="smoke-restart",
                        integration_external_id=external_id,
                    )
                ]
            )
            if len(actions) != 1:
                raise EndpointAssertionError("/integrations/actions", f"Expected 1 created action, got {len(actions)}")
            retrieved_actions = client.integrations.actions.retrieve([actions[0].as_id()])
            if len(retrieved_actions) != 1 or retrieved_actions[0].external_id != action_external_id:
                raise EndpointAssertionError("/integrations/actions/byids", "Retrieving the action failed")
            listed_actions = client.integrations.actions.list(integration_external_id=external_id, limit=10)
            if not any(item.external_id == action_external_id for item in listed_actions):
                raise EndpointAssertionError("/integrations/actions", "Created action was not listed")
            cancelled = client.integrations.actions.cancel([actions[0].as_id()])
            if len(cancelled) != 1 or cancelled[0].status not in {"cancel_pending", "canceled"}:
                raise EndpointAssertionError("/integrations/actions/cancel", "Cancelling the action failed")

            errors = self.wait_until_has_value(
                lambda: [
                    item
                    for item in client.integrations.errors.list(
                        integration_external_id=external_id, task="smoke-task", limit=10
                    )
                    if item.description == "smoke test"
                ]
            )
            if len(errors) != 1:
                raise EndpointAssertionError("/integrations/errors", "Expected the reported error")
        except ToolkitAPIError as error:
            raise EndpointAssertionError("/integrations", str(error)) from error
        finally:
            if integration_id is not None:
                try:
                    client.integrations.delete([integration_id])
                except ToolkitAPIError:
                    pass

    def test_workflow_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        workflow_example = get_examples_minimum_requests(WorkflowResponse)[0]
        workflow_request = WorkflowRequest.model_validate(workflow_example)
        workflow_id = workflow_request.as_id()

        workflow_version = get_examples_minimum_requests(WorkflowVersionResponse)[0]
        workflow_version_request = WorkflowVersionRequest.model_validate(workflow_version)
        workflow_version_id = workflow_version_request.as_id()

        workflow_trigger = get_examples_minimum_requests(WorkflowTriggerResponse)[0]
        workflow_trigger_request = WorkflowTriggerRequest.model_validate(workflow_trigger)
        workflow_trigger_id = workflow_trigger_request.as_id()
        workflow_trigger_request.authentication = NonceCredentials(
            nonce=toolkit_client.sessions.create_one_shot_token_exchange_session().nonce
        )

        try:
            # Create workflow
            create_endpoint = client.workflows._method_endpoint_map["upsert"]
            self.assert_endpoint_method(
                lambda: client.workflows.create([workflow_request]),
                "create",
                create_endpoint,
                workflow_id,
            )

            # Create workflow version
            version_create_endpoint = client.workflows.versions._method_endpoint_map["upsert"]
            self.assert_endpoint_method(
                lambda: client.workflows.versions.create([workflow_version_request]),
                "create",
                version_create_endpoint,
                workflow_version_id,
            )
            # Create workflow trigger
            trigger_create_endpoint = client.workflows.triggers._method_endpoint_map["upsert"]
            created_triggers = client.workflows.triggers.create([workflow_trigger_request])
            if len(created_triggers) != 1:
                raise EndpointAssertionError(
                    trigger_create_endpoint.path, f"Expected 1 created workflow trigger, got {len(created_triggers)}"
                )
            if created_triggers[0].as_id() != workflow_trigger_id:
                raise EndpointAssertionError(
                    trigger_create_endpoint.path, "Created workflow trigger ID does not match requested ID."
                )

            # Retrieve workflow version
            version_retrieve_endpoint = client.workflows.versions._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.workflows.versions.retrieve([workflow_version_id]),
                "retrieve",
                version_retrieve_endpoint,
                workflow_version_id,
            )

            # List workflow versions
            version_list_endpoint = client.workflows.versions._method_endpoint_map["list"]
            listed_versions = list(
                client.workflows.versions.list(
                    filter=WorkflowFilter(
                        workflow_filters=[WorkflowFilterItem(external_id=workflow_request.external_id)]
                    ),
                    limit=1,
                )
            )
            if len(listed_versions) == 0:
                raise EndpointAssertionError(
                    version_list_endpoint.path, "Expected at least 1 listed workflow version, got 0"
                )
            # List workflow triggers
            trigger_list_endpoint = client.workflows.triggers._method_endpoint_map["list"]
            listed_triggers = list(client.workflows.triggers.list(limit=1))
            if len(listed_triggers) == 0:
                raise EndpointAssertionError(
                    trigger_list_endpoint.path, "Expected at least 1 listed workflow trigger, got 0"
                )

            # Run, retrieve, list, and cancel a workflow execution
            run_path = (
                f"/workflows/{workflow_version_id.workflow_external_id}/versions/{workflow_version_id.version}/run"
            )
            try:
                execution = client.workflows.executions.run(
                    workflow_version_id,
                    nonce=toolkit_client.sessions.create_one_shot_token_exchange_session().nonce,
                )
            except ToolkitAPIError as e:
                raise EndpointAssertionError(run_path, f"run method failed with error: {e!s}") from e
            retrieve_endpoint = client.workflows.executions._method_endpoint_map["retrieve"]
            try:
                retrieved_executions = client.workflows.executions.retrieve([execution.as_id()])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(retrieve_endpoint.path, f"retrieve method failed with error: {e!s}") from e
            if len(retrieved_executions) != 1:
                raise EndpointAssertionError(
                    retrieve_endpoint.path, f"Expected 1 retrieved execution, got {len(retrieved_executions)}"
                )
            if retrieved_executions[0].as_id() != execution.as_id():
                raise EndpointAssertionError(retrieve_endpoint.path, "Retrieved execution ID does not match.")
            if not isinstance(retrieved_executions[0], WorkflowExecutionDetailedResponse):
                raise EndpointAssertionError(
                    retrieve_endpoint.path, "Expected a detailed workflow execution in the retrieve response."
                )

            list_endpoint = client.workflows.executions._method_endpoint_map["list"]
            try:
                listed_executions = client.workflows.executions.list(
                    filter=WorkflowExecutionFilter(
                        workflow_filters=[WorkflowFilterItem(external_id=workflow_version_id.workflow_external_id)]
                    ),
                    limit=1,
                )
            except ToolkitAPIError as e:
                raise EndpointAssertionError(list_endpoint.path, f"list method failed with error: {e!s}") from e
            if len(listed_executions) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed execution, got 0")

            cancel_path = f"/workflows/executions/{execution.id}/cancel"
            try:
                canceled = client.workflows.executions.cancel([execution.as_id()], reason="smoke test")
            except ToolkitAPIError as e:
                current = client.workflows.executions.retrieve([execution.as_id()], ignore_unknown_ids=True)
                if current and current[0].status == "RUNNING":
                    raise EndpointAssertionError(cancel_path, f"cancel method failed with error: {e!s}") from e
            else:
                if len(canceled) != 1:
                    raise EndpointAssertionError(cancel_path, f"Expected 1 canceled execution, got {len(canceled)}")

                retry_path = f"/workflows/executions/{execution.id}/retry"
                try:
                    retried = client.workflows.executions.retry(
                        [execution.as_id()],
                        nonce=toolkit_client.sessions.create_one_shot_token_exchange_session().nonce,
                    )
                except ToolkitAPIError as e:
                    raise EndpointAssertionError(retry_path, f"retry method failed with error: {e!s}") from e
                if len(retried) != 1:
                    raise EndpointAssertionError(retry_path, f"Expected 1 retried execution, got {len(retried)}")

        finally:
            # Triggers can start new runs; remove them before cancelling executions.
            client.workflows.triggers.delete([workflow_trigger_id])
            self.cancel_running_executions(client, workflow_version_id)
            client.workflows.versions.delete([workflow_version_id])
            retry_api_call(lambda: client.workflows.delete([workflow_id]), timeout_seconds=10.0)

    def test_workflow_processing_items(self, toolkit_client: ToolkitClient, smoke_space: SpaceResponse) -> None:
        """A data-aware pipeline requires source data and a data-aware task, so this runs the processing item
        endpoints against a classic workflow version without processing data."""
        client = toolkit_client
        suffix = uuid4().hex[:8]
        workflow_request = WorkflowRequest.model_validate(get_examples_minimum_requests(WorkflowResponse)[0])
        workflow_request.external_id = f"smoke-test-processing-items-{suffix}"
        version_request = WorkflowVersionRequest.model_validate(
            get_examples_minimum_requests(WorkflowVersionResponse)[0]
        )
        version_request.workflow_external_id = workflow_request.external_id
        version_id = version_request.as_id()
        api = client.workflows.processing_items
        base_path = f"/workflows/{version_id.workflow_external_id}/versions/{version_id.version}/items"
        node = NodeId(space=smoke_space.space, external_id=f"smoke_processing_item_{suffix}")

        try:
            client.workflows.create([workflow_request])
            client.workflows.versions.create([version_request])

            try:
                aggregates = api.aggregate(version_id, {"total": {"count": {}}})
            except ToolkitAPIError as e:
                if e.code == 400 and "not enabled" in e.message:
                    pytest.skip("The data-aware workflows feature is not enabled for the smoke test project")
                raise EndpointAssertionError(f"{base_path}/aggregate", f"aggregate failed with error: {e!s}") from e
            if aggregates != {"total": ProcessingItemCountResult(count=0)}:
                raise EndpointAssertionError(f"{base_path}/aggregate", f"Expected a count of 0, got {aggregates}")

            try:
                listed = api.list(version_id, limit=10)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(f"{base_path}/list", f"list method failed with error: {e!s}") from e
            if listed:
                raise EndpointAssertionError(f"{base_path}/list", f"Expected no processing items, got {len(listed)}")

            try:
                retrieved = api.retrieve(version_id, [node])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(f"{base_path}/byids", f"retrieve failed with error: {e!s}") from e
            if retrieved:
                raise EndpointAssertionError(f"{base_path}/byids", "Expected an unprocessed item to be omitted")

            rejected_calls: list[tuple[str, Callable[[], object]]] = [
                (
                    f"{base_path}/process",
                    lambda: api.process(
                        [
                            ProcessItemRequest(
                                workflow_external_id=version_id.workflow_external_id,
                                version=version_id.version,
                                space=node.space,
                                external_id=node.external_id,
                            )
                        ],
                        nonce=client.sessions.create_one_shot_token_exchange_session().nonce,
                    ),
                ),
                (
                    f"{base_path}/write",
                    lambda: api.write(
                        [
                            ProcessingItemWrite(
                                workflow_external_id=version_id.workflow_external_id,
                                version=version_id.version,
                                space=node.space,
                                external_id=node.external_id,
                                action="ACCEPT",
                            )
                        ],
                    ),
                ),
            ]
            for path, call in rejected_calls:
                try:
                    call()
                except ToolkitAPIError as e:
                    if e.code not in {400, 404, 409, 422}:
                        raise EndpointAssertionError(path, f"Unexpected error: {e!s}") from e
                else:
                    raise EndpointAssertionError(
                        path, "Expected the call to be rejected for a classic workflow without processing data"
                    )
        finally:
            self.cancel_running_executions(client, version_id)
            client.workflows.versions.delete([version_id])
            retry_api_call(lambda: client.workflows.delete([workflow_request.as_id()]), timeout_seconds=10.0)

    def test_workflow_workers(self, toolkit_client: ToolkitClient) -> None:
        """Polling requires a running workflow with a worker task type, so this verifies that the endpoints respond,
        that the poll response parses, and that unknown tasks are rejected."""
        workers = toolkit_client.workflows.workers
        poll_path = "/workflows/workers/tasks/poll"
        try:
            tasks = workers.poll(f"toolkit_smoke_unused_{uuid4().hex[:8]}", limit=1)
        except ToolkitAPIError as e:
            if e.code == 403:
                pytest.skip("The smoke test principal is not allowed to act as a workflow worker")
            raise EndpointAssertionError(poll_path, f"poll method failed with error: {e!s}") from e
        if tasks:
            raise EndpointAssertionError(poll_path, f"Expected no tasks for an unused task type, got {len(tasks)}")

        unknown_task_id = str(uuid4())
        calls: list[tuple[str, Callable[[], object]]] = [
            ("/workflows/workers/tasks/extendlease", lambda: workers.extend_lease(unknown_task_id)),
            ("/workflows/workers/tasks/update", lambda: workers.update(unknown_task_id, "COMPLETED")),
        ]
        for path, call in calls:
            try:
                call()
            except ToolkitAPIError as e:
                if e.code not in {400, 404, 409}:
                    raise EndpointAssertionError(path, f"Unexpected error for an unknown task: {e!s}") from e
            else:
                raise EndpointAssertionError(path, "Expected an unknown task ID to be rejected")

    def test_organizations_read(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client
        org = client.project.get_organization_id()
        try:
            retrieved = client.organizations.retrieve()
        except ToolkitAPIError as e:
            if e.code == 403:
                pytest.skip("The smoke test principal is not an organization admin")
            elif e.code == 401:
                pytest.skip("The smoke test principal is not issued by CogIDP.")
            raise
        if retrieved.id != org:
            raise EndpointAssertionError(
                client.organizations._method_endpoint_map["retrieve"].path, f"Expected org {org}, got {retrieved.id}"
            )
        try:
            client.organizations.list_children(limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                client.organizations._method_endpoint_map["list"].path, f"List child orgs failed: {e!s}"
            ) from e
        try:
            client.organizations.projects.list(limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                client.organizations.projects._method_endpoint_map["list"].path, f"List projects failed: {e!s}"
            ) from e

        admin = client.organizations.admin
        try:
            admin_retrieved = admin.retrieve()
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                admin._method_endpoint_map["retrieve"].path, f"Admin retrieve org failed: {e!s}"
            ) from e
        if admin_retrieved.id != org:
            raise EndpointAssertionError(
                admin._method_endpoint_map["retrieve"].path, f"Expected org {org}, got {admin_retrieved.id}"
            )
        try:
            admin.list_children(limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                admin._method_endpoint_map["list"].path, f"Admin list child orgs failed: {e!s}"
            ) from e
        try:
            admin.projects.list(limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                admin.projects._method_endpoint_map["list"].path, f"Admin list projects failed: {e!s}"
            ) from e

    def test_rulesets_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        ruleset_example = get_examples_minimum_requests(RuleSetResponse)[0]
        ruleset_request = RuleSetRequest.model_validate(ruleset_example)
        ruleset_id = ruleset_request.as_id()

        ruleset_version_example = get_examples_minimum_requests(RuleSetVersionResponse)[0]
        ruleset_version_request = RuleSetVersionRequest.model_validate(ruleset_version_example)
        ruleset_version_id = ruleset_version_request.as_id()

        try:
            # Probe: skip if Rule Sets API is not enabled on the project
            client.rulesets.list(limit=1)
        except ToolkitAPIError as e:
            if "403" in str(e) and "Rule Sets API is not enabled" in str(e):
                pytest.skip("Rule Sets API is not enabled for this project")
            raise

        try:
            # Create rule set
            create_endpoint = client.rulesets._method_endpoint_map["create"]
            self.assert_endpoint_method(
                lambda: client.rulesets.create([ruleset_request]),
                "create",
                create_endpoint,
                ruleset_id,
            )

            # Create rule set version
            version_create_endpoint = client.rulesets.versions._method_endpoint_map["create"]
            self.assert_endpoint_method(
                lambda: client.rulesets.versions.create([ruleset_version_request]),
                "create",
                version_create_endpoint,
                ruleset_version_id,
            )

            # Retrieve rule set
            retrieve_endpoint = client.rulesets._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.rulesets.retrieve([ruleset_id], ignore_unknown_ids=True),
                "retrieve",
                retrieve_endpoint,
                ruleset_id,
            )

            # Retrieve rule set version
            version_retrieve_endpoint = client.rulesets.versions._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.rulesets.versions.retrieve([ruleset_version_id], ignore_unknown_ids=True),
                "retrieve",
                version_retrieve_endpoint,
                ruleset_version_id,
            )

            # List rule set versions
            version_list_endpoint = client.rulesets.versions._method_endpoint_map["list"]
            listed_versions = client.rulesets.versions.list(rule_set_external_id=ruleset_request.external_id, limit=1)
            if len(listed_versions) == 0:
                raise EndpointAssertionError(
                    version_list_endpoint.path, "Expected at least 1 listed rule set version, got 0"
                )

            # List rule sets
            list_endpoint = client.rulesets._method_endpoint_map["list"]
            listed_rulesets = client.rulesets.list(limit=1)
            if len(listed_rulesets) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed rule set, got 0")
        finally:
            # Clean up
            client.rulesets.versions.delete([ruleset_version_id])
            client.rulesets.delete([ruleset_id])

    def test_security_categories_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        security_category_example = get_examples_minimum_requests(SecurityCategoryResponse)[0]
        security_category_request = SecurityCategoryRequest.model_validate(security_category_example)

        # Cleanup any existing security categories with the same name
        existing_list = client.security_categories.list(limit=None)
        to_delete: list[InternalUnwrappedId] = []
        for existing in existing_list:
            if existing.name == security_category_request.name:
                to_delete.append(existing.as_id())
        if to_delete:
            client.security_categories.delete(to_delete)

        try:
            # Create security category
            create_endpoint = client.security_categories._method_endpoint_map["create"]
            created_id = self.assert_endpoint_method(
                lambda: client.security_categories.create([security_category_request]),
                "create",
                create_endpoint,
            )

            # List security categories
            list_endpoint = client.security_categories._method_endpoint_map["list"]
            listed = list(client.security_categories.list(limit=1))
            if len(listed) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed security category, got 0")
        finally:
            # Clean up
            if isinstance(created_id, InternalUnwrappedId):
                client.security_categories.delete([created_id])

    def test_infield_cdm_location_config_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        location_config_example = get_examples_minimum_requests(InFieldCDMLocationConfigResponse)[0]
        location_config_request = InFieldCDMLocationConfigRequest.model_validate(location_config_example)
        location_config_id = location_config_request.as_id()

        try:
            # Create location config
            create_endpoint = client.infield.cdm_config._method_endpoint_map["upsert"]
            try:
                created = client.infield.cdm_config.create([location_config_request])
            except ToolkitAPIError:
                raise EndpointAssertionError(create_endpoint.path, "Creating location config instance failed.")
            if len(created) != 1:
                raise EndpointAssertionError(create_endpoint.path, f"Expected 1 created node, got {len(created)}")
            if created[0].as_id() != location_config_id:
                raise EndpointAssertionError(create_endpoint.path, "Created node ID does not match requested node ID.")

            # Retrieve location config
            retrieve_endpoint = client.infield.cdm_config._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.infield.cdm_config.retrieve([location_config_id]),
                "retrieve",
                retrieve_endpoint,
                location_config_id,
            )

        finally:
            # Clean up
            client.infield.cdm_config.delete([location_config_id])

    def test_apm_config_crudls(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        apm_config_example = get_examples_minimum_requests(APMConfigResponse)[0]
        apm_config_request = APMConfigRequest.model_validate(apm_config_example)
        apm_config_id = apm_config_request.as_id()

        try:
            # Create APM config
            create_endpoint = client.infield.apm_config._method_endpoint_map["upsert"]
            try:
                created = client.infield.apm_config.create([apm_config_request])
            except ToolkitAPIError:
                raise EndpointAssertionError(create_endpoint.path, "Creating APM config instance failed.")
            if len(created) != 1:
                raise EndpointAssertionError(create_endpoint.path, f"Expected 1 created APM config, got {len(created)}")
            if created[0].as_id() != apm_config_id:
                raise EndpointAssertionError(create_endpoint.path, "Created APM config ID does not match requested ID.")

            # Retrieve APM config
            retrieve_endpoint = client.infield.apm_config._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.infield.apm_config.retrieve([apm_config_id]),
                "retrieve",
                retrieve_endpoint,
                apm_config_id,
            )

        finally:
            # Clean up
            client.infield.apm_config.delete([apm_config_id])

    def test_resource_view_mapping_crudls(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        mapping_example = get_examples_minimum_requests(ResourceViewMappingResponse)[0]
        mapping_request = ResourceViewMappingRequest.model_validate(mapping_example)
        mapping_id = mapping_request.as_id()

        try:
            # Create resource view mapping
            create_endpoint = client.migration.resource_view_mapping._method_endpoint_map["upsert"]
            try:
                created = client.migration.resource_view_mapping.create([mapping_request])
            except ToolkitAPIError:
                raise EndpointAssertionError(create_endpoint.path, "Creating resource view mapping instance failed.")
            if len(created) != 1:
                raise EndpointAssertionError(
                    create_endpoint.path, f"Expected 1 created resource view mapping, got {len(created)}"
                )
            if created[0].as_id() != mapping_id:
                raise EndpointAssertionError(
                    create_endpoint.path, "Created resource view mapping ID does not match requested ID."
                )

            # Retrieve resource view mapping
            retrieve_endpoint = client.migration.resource_view_mapping._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.migration.resource_view_mapping.retrieve([mapping_id]),
                "retrieve",
                retrieve_endpoint,
                mapping_id,
            )

            # List resource view mappings
            list_endpoint = client.migration.resource_view_mapping._method_endpoint_map["list"]
            try:
                listed_mappings = list(
                    client.migration.resource_view_mapping.list(resource_type=mapping_request.resource_type, limit=1)
                )
            except ToolkitAPIError:
                raise EndpointAssertionError(list_endpoint.path, "Listing resource view mappings failed.")
            if len(listed_mappings) == 0:
                raise EndpointAssertionError(
                    list_endpoint.path, "Expected at least 1 listed resource view mapping, got 0"
                )

        finally:
            # Clean up
            client.migration.resource_view_mapping.delete([mapping_id])

    def test_cognite_file_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        file_example = get_examples_minimum_requests(CogniteFileResponse)[0]
        file_request = CogniteFileRequest.model_validate(file_example)
        file_id = file_request.as_id()

        try:
            # Create file
            create_endpoint = client.cognite_files._method_endpoint_map["upsert"]
            try:
                created = client.cognite_files.create([file_request])
            except ToolkitAPIError:
                raise EndpointAssertionError(create_endpoint.path, "Creating file instance failed.")
            if len(created) != 1:
                raise EndpointAssertionError(create_endpoint.path, f"Expected 1 created file, got {len(created)}")
            if created[0].as_id() != file_id:
                raise EndpointAssertionError(create_endpoint.path, "Created file ID does not match requested ID.")

            # Retrieve file
            retrieve_endpoint = client.cognite_files._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.cognite_files.retrieve([file_id]), "retrieve", retrieve_endpoint, file_id
            )

            # List files
            list_endpoint = client.cognite_files._method_endpoint_map["list"]
            listed_files = list(client.cognite_files.list(limit=1))
            if len(listed_files) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed file, got 0")
        finally:
            # Clean up
            client.cognite_files.delete([file_id])

    def test_location_filter_crudls(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        example = get_examples_minimum_requests(LocationFilterResponse)[0]
        request = LocationFilterRequest.model_validate(example)
        location_filter_id: InternalId | None = None
        try:
            # Create location filter
            create_endpoint = client.location_filters._method_endpoint_map["create"]
            try:
                created = client.location_filters.create([request])
            except ToolkitAPIError:
                raise EndpointAssertionError(create_endpoint.path, "Creating location filter instance failed.")
            if len(created) != 1:
                raise EndpointAssertionError(
                    create_endpoint.path, f"Expected 1 created location filter, got {len(created)}"
                )

            # Get location filter ID
            request = created[0].as_request_resource()
            location_filter_id = request.as_id()
            # Retrieve location filter
            retrieve_endpoint = client.location_filters._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.location_filters.retrieve([location_filter_id]),
                "retrieve",
                retrieve_endpoint,
                id=location_filter_id,
            )

            # Update location filter
            update_endpoint = client.location_filters._method_endpoint_map["update"]
            self.assert_endpoint_method(
                lambda: client.location_filters.update([request]),
                "update",
                update_endpoint,
                id=location_filter_id,
            )

            # List location filters
            list_endpoint = client.location_filters._method_endpoint_map["list"]
            listed = client.location_filters.list()
            if len(listed) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed location filter, got 0")
        finally:
            # Clean up
            if location_filter_id is not None:
                client.location_filters.delete([location_filter_id])

    def test_function_crudls(self, toolkit_client: ToolkitClient, function_code: FileMetadataResponse) -> None:
        client = toolkit_client

        function_example = get_examples_minimum_requests(FunctionResponse)[0]
        function_example["fileId"] = function_code.id
        function_request = FunctionRequest.model_validate(function_example)
        function_id = function_request.as_id()

        schedule_example = get_examples_minimum_requests(FunctionScheduleResponse)[0]
        function_schedule_request = FunctionScheduleRequest.model_validate(schedule_example)

        schedule_id: InternalId | None = None

        try:
            # Create function
            create_endpoint = client.functions._method_endpoint_map["create"]
            try:
                created_list = client.functions.create([function_request])
            except ToolkitAPIError:
                raise EndpointAssertionError(create_endpoint.path, "Creating function instance failed.")
            if len(created_list) != 1:
                raise EndpointAssertionError(
                    create_endpoint.path, f"Expected 1 created function, got {len(created_list)}"
                )
            if created_list[0].as_request_resource().as_id() != function_id:
                raise EndpointAssertionError(create_endpoint.path, "Created function ID does not match requested ID.")
            created = created_list[0]

            # Retrieve function
            retrieve_endpoint = client.functions._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.functions.retrieve([function_id]),
                "retrieve",
                retrieve_endpoint,
                function_id,
            )
            # List functions
            list_endpoint = client.functions._method_endpoint_map["list"]
            listed = list(client.functions.list(limit=1))
            if len(listed) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed function, got 0")

            # Create function schedule (dependent on function)
            function_schedule_request.function_id = created.id
            function_schedule_request.nonce = toolkit_client.sessions.create_one_shot_token_exchange_session().nonce
            schedule_create_endpoint = client.functions.schedules._method_endpoint_map["create"]
            try:
                created_schedule_list = client.functions.schedules.create([function_schedule_request])
            except ToolkitAPIError:
                raise EndpointAssertionError(
                    schedule_create_endpoint.path, "Creating function schedule instance failed."
                )
            if len(created_schedule_list) != 1:
                raise EndpointAssertionError(
                    schedule_create_endpoint.path,
                    f"Expected 1 created function schedule, got {len(created_schedule_list)}",
                )
            created_schedule = created_schedule_list[0]
            schedule_id = created_schedule.as_request_resource().as_id()
            self.assert_endpoint_method(
                lambda: client.functions.schedules.retrieve([schedule_id]),
                "retrieve",
                client.functions.schedules._method_endpoint_map["retrieve"],
                schedule_id,
            )

            # List function schedules
            schedule_list_endpoint = client.functions.schedules._method_endpoint_map["list"]
            try:
                listed_schedules = client.functions.schedules.list(function_id=created.id, limit=1)
            except ToolkitAPIError:
                raise EndpointAssertionError(schedule_list_endpoint.path, "Listing function schedules failed.")
            if len(listed_schedules) == 0:
                raise EndpointAssertionError(
                    schedule_list_endpoint.path, "Expected at least 1 listed function schedule, got 0"
                )
        finally:
            # Clean up
            if schedule_id is not None:
                best_effort_cleanup(lambda: client.functions.schedules.delete([schedule_id]))
            best_effort_cleanup(lambda: client.functions.delete([function_id], ignore_unknown_ids=True))

    def test_persistent_function_calls(
        self, toolkit_client: ToolkitClient, persistent_function: FunctionResponse
    ) -> None:
        client = toolkit_client
        function_id = persistent_function.id
        call_path = f"/functions/{function_id}/call"
        try:
            function_call = client.functions.calls.call(
                function_id=function_id,
                nonce=toolkit_client.sessions.create_one_shot_token_exchange_session().nonce,
                data={"smoke": True},
            )
        except ToolkitAPIError as e:
            raise EndpointAssertionError(call_path, f"Calling function failed: {e!s}") from e

        call_retrieve_endpoint = client.functions.calls._method_endpoint_map["retrieve"]
        call_identifier = InternalId(id=function_call.id)
        try:
            retrieved_calls = client.functions.calls.retrieve(function_id, [call_identifier])
        except ToolkitAPIError as e:
            raise EndpointAssertionError(call_retrieve_endpoint.path, f"Retrieving function call failed: {e!s}") from e
        if len(retrieved_calls) != 1 or retrieved_calls[0].id != function_call.id:
            raise EndpointAssertionError(
                call_retrieve_endpoint.path,
                f"Expected to retrieve function call {function_call.id}, got {len(retrieved_calls)}",
            )

        finished_call = self.wait_until_function_call_finished(client, function_id, call_identifier)
        logs_path = f"/functions/{function_id}/calls/{function_call.id}/logs"
        if finished_call.status != "Completed":
            try:
                failed_logs = client.functions.calls.get_logs(function_id, function_call.id)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(logs_path, f"Retrieving function call logs failed: {e!s}") from e
            log_text = "\n".join(entry.message or "" for entry in failed_logs)
            raise EndpointAssertionError(
                call_path,
                f"Function call finished with status {finished_call.status}: {finished_call.error}\n{log_text}",
            )
        self.wait_for_function_log_line(client, function_id, function_call.id, FUNCTION_LOG_LINE)

        call_list_endpoint = client.functions.calls._method_endpoint_map["list"]
        try:
            listed_calls = client.functions.calls.list(
                function_id=function_id,
                filter=FunctionCallFilter(start_time=EpochTimestampRange(min_=function_call.start_time)),
                limit=25,
            )
        except ToolkitAPIError as e:
            raise EndpointAssertionError(call_list_endpoint.path, f"Listing function calls failed: {e!s}") from e
        if not any(item.id == function_call.id for item in listed_calls):
            raise EndpointAssertionError(
                call_list_endpoint.path,
                f"Expected listed calls to include {function_call.id}, got {[item.id for item in listed_calls]}",
            )

    def test_function_apps_crudl(self, toolkit_client: ToolkitClient, function_code: FileMetadataResponse) -> None:
        apps = toolkit_client.functions.apps
        request = FunctionAppRequest(
            external_id="smoke_test_function_app", name="Smoke test function app", file_id=function_code.id
        )
        app_id = request.as_id()
        # Remove leftovers from a previous failed run.
        best_effort_cleanup(lambda: apps.delete([app_id], ignore_unknown_ids=True))
        try:
            create_endpoint = apps._method_endpoint_map["create"]
            try:
                created = apps.create([request])
            except ToolkitAPIError as e:
                # 403: API flag off, missing ACL, or no user identity. 404: the create flag is off.
                if e.code in (403, 404):
                    pytest.skip(f"Creating function apps is not available in this project: {e!s}")
                raise EndpointAssertionError(create_endpoint.path, f"Creating function app failed: {e!s}") from e
            if len(created) != 1 or created[0].as_id() != app_id:
                raise EndpointAssertionError(create_endpoint.path, f"Expected 1 created function app with ID {app_id}")

            self.assert_endpoint_method(
                lambda: apps.retrieve([app_id]), "retrieve", apps._method_endpoint_map["retrieve"], app_id
            )

            list_endpoint = apps._method_endpoint_map["list"]
            try:
                listed = apps.list()
            except ToolkitAPIError as e:
                raise EndpointAssertionError(list_endpoint.path, f"Listing function apps failed: {e!s}") from e
            if not any(item.as_id() == app_id for item in listed):
                raise EndpointAssertionError(list_endpoint.path, f"Expected listed function apps to include {app_id}")

            delete_endpoint = apps._method_endpoint_map["delete"]
            try:
                apps.delete([app_id])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(delete_endpoint.path, f"Deleting function app failed: {e!s}") from e
            if apps.retrieve([app_id], ignore_unknown_ids=True):
                raise EndpointAssertionError(delete_endpoint.path, "Function app still exists after delete.")
        finally:
            best_effort_cleanup(lambda: apps.delete([app_id], ignore_unknown_ids=True))

    def test_search_config_crudls(self, toolkit_client: ToolkitClient) -> None:
        # Search Config does not support delete.
        client = toolkit_client
        search_config_example = get_examples_minimum_requests(SearchConfigResponse)[0]
        search_config_request = SearchConfigRequest.model_validate(search_config_example)
        search_config_id = search_config_request.as_id()

        # List existing search config
        list_endpoint = client.search_configurations._method_endpoint_map["list"]
        try:
            listed_configs = list(client.search_configurations.list())
        except ToolkitAPIError:
            raise EndpointAssertionError(list_endpoint.path, "Listing search configs failed.")
        for config in listed_configs:
            if config.as_id() == search_config_id:
                search_config_request.id = config.id

        # Update existing or create new search config
        create_endpoint = client.search_configurations._method_endpoint_map["upsert"]
        try:
            created = client.search_configurations.create([search_config_request])
        except ToolkitAPIError:
            raise EndpointAssertionError(create_endpoint.path, "Creating search config instance failed.")
        if len(created) != 1:
            raise EndpointAssertionError(create_endpoint.path, f"Expected 1 created search config, got {len(created)}")
        if created[0].as_id() != search_config_id:
            raise EndpointAssertionError(create_endpoint.path, "Created search config ID does not match requested ID.")

    @pytest.mark.usefixtures("smoke_sequence")
    def test_sequence_rows_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        sequence_rows_example = get_examples_minimum_requests(SequenceRowsResponse)[0]
        sequence_rows_request = SequenceRowsRequest.model_validate(sequence_rows_example)
        sequence_id = sequence_rows_request.as_id()

        try:
            # Create sequence rows
            create_endpoint = client.sequences.rows._method_endpoint_map["create"]
            try:
                client.sequences.rows.create([sequence_rows_request])
            except ToolkitAPIError:
                raise EndpointAssertionError(create_endpoint.path, "Creating sequence rows instance failed.")

            # Retrieve latest
            latest_endpoint = client.sequences.rows._latest_endpoint
            try:
                latest = client.sequences.rows.latest(external_id=sequence_id.external_id)
            except ToolkitAPIError:
                raise EndpointAssertionError(latest_endpoint.path, "Retrieving latest sequence rows failed.")
            if latest.external_id != sequence_id.external_id:
                raise EndpointAssertionError(
                    latest_endpoint.path, "Retrieved latest sequence rows external ID does not match requested ID."
                )

            # List sequence rows
            list_endpoint = client.sequences.rows._method_endpoint_map["list"]
            try:
                listed_rows = client.sequences.rows.list(
                    SequenceRowFilter(external_id=sequence_id.external_id), limit=1
                )
            except ToolkitAPIError:
                raise EndpointAssertionError(list_endpoint.path, "Listing sequence rows failed.")
            if len(listed_rows) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed sequence row, got 0")
        finally:
            # Clean up
            client.sequences.rows.delete([sequence_id])

    def test_transformation_crudls(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        transformation_example = get_examples_minimum_requests(TransformationResponse)[0]
        transformation_request = TransformationRequest.model_validate(transformation_example)
        transformation_id = transformation_request.as_id()
        schedule_example = get_examples_minimum_requests(TransformationScheduleResponse)[0]
        schedule_request = TransformationScheduleRequest.model_validate(schedule_example)
        notification = get_examples_minimum_requests(TransformationNotificationResponse)[0]
        notification_request = TransformationNotificationRequest.model_validate(notification)
        schedule_id: InternalId | None = None
        notification_id: InternalId | None = None

        session = toolkit_client.sessions.create_one_shot_token_exchange_session()
        credentials = TransformationNonceCredentials(
            session_id=session.id,
            nonce=session.nonce,
            cdf_project_name=toolkit_client.config.project,
        )
        transformation_request.source_nonce = credentials
        transformation_request.destination_nonce = credentials

        # Clean up any existing transformation with the same ID
        try:
            client.transformations.delete([transformation_id], ignore_unknown_ids=True)
        except ToolkitAPIError:
            pass

        try:
            # Create transformation
            created_endpoint = client.transformations._method_endpoint_map["create"]
            self.assert_endpoint_method(
                lambda: client.transformations.create([transformation_request]),
                "create",
                created_endpoint,
                transformation_id,
            )

            # Retrieve transformation
            retrieve_endpoint = client.transformations._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.transformations.retrieve([transformation_id]),
                "retrieve",
                retrieve_endpoint,
                transformation_id,
            )

            # List transformations
            list_endpoint = client.transformations._method_endpoint_map["list"]
            try:
                listed = list(client.transformations.list(limit=1))
            except ToolkitAPIError:
                raise EndpointAssertionError(list_endpoint.path, "Listing transformations failed.")
            if len(listed) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed transformation, got 0")

            ### Jobs ###
            jobs_list_endpoint = client.transformations.jobs._method_endpoint_map["list"]
            try:
                client.transformations.jobs.list(transformation_external_id=transformation_id.external_id, limit=1)
            except ToolkitAPIError:
                raise EndpointAssertionError(jobs_list_endpoint.path, "Listing transformation jobs failed.")

            ### Schedules ###
            # Create transformation schedule (dependent on transformation)
            schedule_create_endpoint = client.transformations.schedules._method_endpoint_map["create"]
            self.assert_endpoint_method(
                lambda: client.transformations.schedules.create([schedule_request]),
                "create",
                schedule_create_endpoint,
                transformation_id,
            )
            # Retrieve transformation schedule
            schedule_retrieve_endpoint = client.transformations.schedules._method_endpoint_map["retrieve"]
            schedule_id = cast(
                InternalId,
                self.assert_endpoint_method(
                    lambda: client.transformations.schedules.retrieve([schedule_request.as_id()]),
                    "retrieve",
                    schedule_retrieve_endpoint,
                    schedule_request.as_id(),
                ),
            )

            # List transformation schedules
            schedule_list_endpoint = client.transformations.schedules._method_endpoint_map["list"]
            try:
                listed_schedules = client.transformations.schedules.list(limit=1)
            except ToolkitAPIError:
                raise EndpointAssertionError(schedule_list_endpoint.path, "Listing transformation schedules failed.")
            if len(listed_schedules) == 0:
                raise EndpointAssertionError(
                    schedule_list_endpoint.path, "Expected at least 1 listed transformation schedule, got 0"
                )

            ### Notifications ###

            # Create transformation notification (dependent on transformation)
            notification_create_endpoint = client.transformations.notifications._method_endpoint_map["create"]
            notification_id = cast(
                InternalId,
                self.assert_endpoint_method(
                    lambda: client.transformations.notifications.create([notification_request]),
                    "create",
                    notification_create_endpoint,
                ),
            )

            # List transformation notifications
            notification_list_endpoint = client.transformations.notifications._method_endpoint_map["list"]
            try:
                listed_notifications = client.transformations.notifications.list(limit=1)
            except ToolkitAPIError:
                raise EndpointAssertionError(
                    notification_list_endpoint.path, "Listing transformation notifications failed."
                )
            if len(listed_notifications) == 0:
                raise EndpointAssertionError(
                    notification_list_endpoint.path, "Expected at least 1 listed transformation notification, got 0"
                )
        finally:
            # Clean up
            if notification_id is not None:
                client.transformations.notifications.delete([notification_id])
            if schedule_id is not None:
                client.transformations.schedules.delete([schedule_id], ignore_unknown_ids=True)
            client.transformations.delete([transformation_id], ignore_unknown_ids=True)

    def test_transformation_external_data_source_crudls(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        data_source_example = get_examples_minimum_requests(ExternalDataSourceResponse)[0]
        data_source_request = OneLakeExternalDataSourceRequest.model_validate(data_source_example)
        data_source_id = data_source_request.as_id()

        try:
            # Create external data source
            create_endpoint = client.transformations.external_data_sources._method_endpoint_map["create"]
            try:
                created = client.transformations.external_data_sources.create([data_source_request])
            except ToolkitAPIError as e:
                if e.code != 500:
                    raise EndpointAssertionError(
                        create_endpoint.path,
                        f"Transformation external data source no longer returns 500. Error: {e!s}. Update the smoke tests to reflect the new behavior.",
                    )
                pytest.skip("Transformation external data source creation is not supported in this project.")
            if len(created) != 1:
                raise EndpointAssertionError(
                    create_endpoint.path, f"Expected 1 created external data source, got {len(created)}"
                )
            if created[0].as_id() != data_source_id:
                raise EndpointAssertionError(
                    create_endpoint.path, "Created external data source ID does not match requested ID."
                )
            # List external data sources
            list_endpoint = client.transformations.external_data_sources._method_endpoint_map["list"]
            try:
                listed = list(client.transformations.external_data_sources.list(limit=1))
            except ToolkitAPIError:
                raise EndpointAssertionError(list_endpoint.path, "Listing external data sources failed.")
            if len(listed) == 0:
                raise EndpointAssertionError(
                    list_endpoint.path, "Expected at least 1 listed external data source, got 0"
                )
        finally:
            # Clean up
            client.transformations.external_data_sources.delete([data_source_id], ignore_unknown_ids=True)

    @pytest.mark.parametrize("schema_type", get_args(SchemaType))
    def test_transformation_retrieve_schema(self, toolkit_client: ToolkitClient, schema_type: SchemaType) -> None:
        client = toolkit_client

        try:
            schema = client.transformations.schema.retrieve(schema_type)
        except ToolkitAPIError:
            raise EndpointAssertionError(
                client.transformations.schema._method_endpoint_map["retrieve"].path,
                f"Retrieving transformation schema for {schema_type} failed.",
            )
        if not schema:
            raise EndpointAssertionError(
                client.transformations.schema._method_endpoint_map["retrieve"].path,
                f"Retrieved transformation schema for {schema_type} is empty.",
            )

    def test_transformation_schema_retrieve_views(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        try:
            views = client.transformations.schema.retrieve_view_instances(
                "upsert",
                view=ViewId(space="cdf_cdm", external_id="CogniteAsset", version="v1"),
                instance_type="nodes",
                with_instance_space=True,
            )
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                client.transformations.schema._method_endpoint_map["retrieve"].path,
                f"Retrieving transformation schema views failed: {e}",
            )
        if not views:
            raise EndpointAssertionError(
                client.transformations.schema._method_endpoint_map["retrieve"].path,
                "Retrieved transformation schema views are empty.",
            )

    def test_transformation_schema_retrieve_data_model(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        try:
            columns = client.transformations.schema.retrieve_data_model_instances(
                "upsert", DataModelId(space="cdf_cdm", external_id="CogniteCore", version="v1"), type="CogniteAsset"
            )
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                client.transformations.schema._method_endpoint_map["retrieve"].path,
                f"Retrieving transformation schema data model instances failed: {e}",
            )

        if not columns:
            raise EndpointAssertionError(
                client.transformations.schema._method_endpoint_map["retrieve"].path,
                "Retrieved transformation schema data model instances are empty.",
            )

    def test_datapoints_subscription_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        subscription_example = get_examples_minimum_requests(DatapointSubscriptionResponse)[0]
        subscription_request = DatapointSubscriptionRequest.model_validate(subscription_example)
        subscription_id = subscription_request.as_id()

        client.datapoint_subscriptions.delete([subscription_id], ignore_unknown_ids=True)

        try:
            endpoint_map = client.datapoint_subscriptions._method_endpoint_map
            # Create datapoints subscription
            self.assert_endpoint_method(
                lambda: client.datapoint_subscriptions.create([subscription_request]),
                "create",
                endpoint_map["create"],
                subscription_id,
            )

            # Retrieve datapoints subscription
            self.assert_endpoint_method(
                lambda: client.datapoint_subscriptions.retrieve([subscription_id]),
                "retrieve",
                endpoint_map["retrieve"],
                subscription_id,
            )

            # Update datapoints subscription
            self.assert_endpoint_method(
                lambda: client.datapoint_subscriptions.update([subscription_request.as_update()]),
                "update",
                endpoint_map["update"],
                subscription_id,
            )
            # List members
            try:
                _ = client.datapoint_subscriptions.list_members(subscription_request.external_id, limit=None)
            except ToolkitAPIError:
                raise EndpointAssertionError(
                    client.datapoint_subscriptions._list_members.path,
                    "Listing datapoints subscription members failed.",
                )

            # List datapoints subscriptions
            listed_subscriptions = list(client.datapoint_subscriptions.list(limit=1))
            if len(listed_subscriptions) == 0:
                raise EndpointAssertionError(
                    endpoint_map["list"].path, "Expected at least 1 listed datapoints subscription, got 0"
                )
        finally:
            # Clean up
            client.datapoint_subscriptions.delete([subscription_id])

    def test_session_create_retrieve_list_revoke(self, toolkit_client: ToolkitClient) -> None:
        sessions = toolkit_client.sessions
        endpoints = sessions._method_endpoint_map
        session_id: InternalId | None = None
        revoked = False
        try:
            try:
                created = sessions.create([OneshotTokenExchangeSessionRequest()])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(
                    endpoints["create"].path, f"Creating one-shot session failed: {e!s}"
                ) from e
            if len(created) != 1:
                raise EndpointAssertionError(
                    endpoints["create"].path, f"Expected 1 created session, got {len(created)}"
                )
            created_session = created[0]
            if created_session.type != "ONESHOT_TOKEN_EXCHANGE" or not created_session.nonce:
                raise EndpointAssertionError(
                    endpoints["create"].path,
                    "Created session is missing one-shot type or nonce.",
                )
            session_id = created_session.as_id()

            try:
                retrieved = sessions.retrieve([session_id])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(
                    endpoints["retrieve"].path, f"Retrieving session {session_id.id} failed: {e!s}"
                ) from e
            if len(retrieved) != 1 or retrieved[0].id != session_id.id:
                raise EndpointAssertionError(
                    endpoints["retrieve"].path,
                    f"Expected to retrieve session {session_id.id}, got {len(retrieved)}",
                )
            if retrieved[0].type != "ONESHOT_TOKEN_EXCHANGE":
                raise EndpointAssertionError(
                    endpoints["retrieve"].path,
                    f"Expected one-shot session, got {retrieved[0].type}",
                )

            try:
                listed = sessions.list(limit=1000)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["list"].path, f"Listing sessions failed: {e!s}") from e
            if not listed:
                raise EndpointAssertionError(
                    endpoints["list"].path, f"Created session {session_id.id} was not returned by list"
                )

            try:
                revoked_sessions = sessions.revoke([session_id])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(
                    endpoints["delete"].path, f"Revoking session {session_id.id} failed: {e!s}"
                ) from e
            revoked = True
            if len(revoked_sessions) != 1 or revoked_sessions[0].id != session_id.id:
                raise EndpointAssertionError(
                    endpoints["delete"].path,
                    f"Expected to revoke session {session_id.id}, got {len(revoked_sessions)}",
                )
        finally:
            if session_id is not None and not revoked:
                sessions.revoke([session_id])

    def test_postgres_gateway_users_crudl(self, toolkit_client: ToolkitClient) -> None:
        users = toolkit_client.postgres_gateway.users
        endpoints = users._method_endpoint_map
        sessions = toolkit_client.sessions
        user_id: PostgresGatewayUserId | None = None
        try:
            request = PostgresGatewayUserRequest(
                credentials=SessionCredentials(nonce=sessions.create_one_shot_token_exchange_session().nonce)
            )
            try:
                created = users.create([request])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["create"].path, f"Creating user failed: {e!s}") from e
            if len(created) != 1 or not created[0].password:
                raise EndpointAssertionError(endpoints["create"].path, "Expected 1 created user with a password")
            created_id = user_id = created[0].as_id()

            self.assert_endpoint_method(
                lambda: users.retrieve([created_id]), "retrieve", endpoints["retrieve"], created_id
            )
            update = PostgresGatewayUserRequest(
                username=created_id.username,
                credentials=SessionCredentials(nonce=sessions.create_one_shot_token_exchange_session().nonce),
            )
            self.assert_endpoint_method(lambda: users.update([update]), "update", endpoints["update"], created_id)

            try:
                listed = users.list(limit=None)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["list"].path, f"Listing users failed: {e!s}") from e
            if created_id not in {user.as_id() for user in listed}:
                raise EndpointAssertionError(endpoints["list"].path, f"Created user {created_id} was not listed")
        finally:
            if user_id is not None:
                users.delete([user_id], ignore_unknown_ids=True)

    def test_postgres_gateway_tables_crdl(self, toolkit_client: ToolkitClient) -> None:
        tables = toolkit_client.postgres_gateway.tables
        endpoints = tables._method_endpoint_map
        db_name = "toolkit_smoke_postgres_gateway"
        user_id: PostgresGatewayUserId | None = None
        try:
            toolkit_client.raw.tables.create([RAWTableRequest(db_name=db_name, name="rows")], ensure_parent=True)
            nonce = toolkit_client.sessions.create_one_shot_token_exchange_session().nonce
            created_user = toolkit_client.postgres_gateway.users.create(
                [PostgresGatewayUserRequest(credentials=SessionCredentials(nonce=nonce))]
            )
            user_id = created_user[0].as_id()
            table_id = PostgresGatewayTableId(username=user_id.username, tablename="smoke_raw_rows")
            request = RawRowsTableRequest(
                username=table_id.username,
                tablename=table_id.tablename,
                options=RawTableOptions(database=db_name, table="rows", primary_key="key"),
                columns={"key": PostgresGatewayColumn(type="TEXT"), "value": PostgresGatewayColumn(type="BIGINT")},
            )

            self.assert_endpoint_method(lambda: tables.create([request]), "create", endpoints["create"], table_id)
            self.assert_endpoint_method(
                lambda: tables.retrieve([table_id]), "retrieve", endpoints["retrieve"], table_id
            )
            self.assert_endpoint_method(lambda: tables.list(table_id.username), "list", endpoints["list"], table_id)

            try:
                tables.delete([table_id])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["delete"].path, f"Deleting table failed: {e!s}") from e
            if tables.retrieve([table_id], ignore_unknown_ids=True):
                raise EndpointAssertionError(endpoints["delete"].path, f"Table {table_id} was not deleted")
        finally:
            if user_id is not None:
                toolkit_client.postgres_gateway.users.delete([user_id], ignore_unknown_ids=True)
            toolkit_client.raw.databases.delete([RawDatabaseId(name=db_name)], recursive=True)

    def test_principals_crudls(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        # Retrieve "me" principal
        try:
            _ = client.principals.me()
        except ToolkitAPIError as e:
            if e.code == 401:
                # We have not authenticated with a CogIdp principal, which is required for these endpoints.
                return
            raise EndpointAssertionError(
                client.principals._me_endpoint.path, f"Retrieving 'me' principal failed. Error: {e!s}"
            ) from None

        # List principals
        list_endpoint = client.principals._method_endpoint_map["list"]
        try:
            listed_principals = client.principals.list(limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(list_endpoint.path, f"Listing principals failed: {e!s}")
        if len(listed_principals) != 1:
            raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed principal, got 0")

        identifier = listed_principals[0].as_id()
        try:
            retrieved = client.principals.retrieve([identifier])
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                client.principals._method_endpoint_map["retrieve"].path,
                f"Retrieving principal with identifier {identifier} failed: {e!s}",
            ) from None
        if len(retrieved) != 1 or retrieved[0].as_id() != identifier:
            raise EndpointAssertionError(
                client.principals._method_endpoint_map["retrieve"].path,
                f"Expected to retrieve 1 principal with identifier {identifier}, got {len(retrieved)}",
            )

        try:
            _ = client.principals.login_sessions.list(identifier.id)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                client.principals.login_sessions._method_endpoint_map["retrieve"].path,
                f"Retrieving login sessions for principal with identifier {identifier} failed: {e!s}",
            ) from None

        # We do not test revoke session as it would revoke the session used for testing and
        # potentially cause issues for other tests.

    def test_organization_users_list(self, toolkit_client: ToolkitClient) -> None:
        list_endpoint = toolkit_client.organization_users._method_endpoint_map["list"]
        try:
            listed = toolkit_client.organization_users.list(limit=1)
        except ToolkitAPIError as e:
            if e.code in (401, 403):
                pytest.skip(f"Not allowed to list organization users: {e!s}")
            raise EndpointAssertionError(list_endpoint.path, f"Listing organization users failed: {e!s}") from None
        if len(listed) != 1:
            raise EndpointAssertionError(list_endpoint.path, f"Expected 1 listed organization user, got {len(listed)}")

    def test_user_profile_crudls(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        endpoints = client.user_profiles._method_endpoint_map
        try:
            me = client.user_profiles.me()
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                client.user_profiles._me_endpoint.path, f"Retrieving user profile failed. Error: {e!s}"
            ) from None

        try:
            retrieved = client.user_profiles.retrieve([me.as_id()])
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                endpoints["retrieve"].path, f"Retrieving user profile with ID {me.as_id()} failed: {e!s}"
            ) from None
        if len(retrieved) != 1 or retrieved[0].as_id() != me.as_id():
            raise EndpointAssertionError(
                endpoints["retrieve"].path,
                f"Expected to retrieve 1 user profile with ID {me.as_id()}, got {len(retrieved)}",
            )

        try:
            listed = client.user_profiles.list(limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(endpoints["list"].path, f"Listing user profiles failed: {e!s}") from None
        if len(listed) == 0:
            raise EndpointAssertionError(endpoints["list"].path, "Expected at least 1 listed user profile, got 0")

        try:
            _ = client.user_profiles.search("a", limit=25)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                client.user_profiles._search_endpoint.path, f"Searching user profiles failed: {e!s}"
            ) from None
        # We only care about a 200 response, not whether we got a hit.

    def test_metering_list_retrieve(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client
        endpoints = client.metering._method_endpoint_map
        try:
            listed = client.metering.list(limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(endpoints["list"].path, f"Listing meters failed: {e!s}") from None
        if not listed:
            pytest.skip("No meters available in the project")

        meter_id = listed[0].as_id()
        now = int(time.time() * 1000)
        try:
            retrieved = client.metering.retrieve(
                [meter_id], start=now - 7 * 24 * 60 * 60 * 1000, end=now, number_of_datapoints=7
            )
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                endpoints["retrieve"].path, f"Retrieving meter {meter_id} failed: {e!s}"
            ) from None
        if len(retrieved) != 1 or retrieved[0].as_id() != meter_id:
            raise EndpointAssertionError(
                endpoints["retrieve"].path, f"Expected to retrieve meter {meter_id}, got {len(retrieved)} items"
            )

    def test_openai_list_models(self, toolkit_client: ToolkitClient) -> None:
        try:
            models = toolkit_client.openai.list_models()
        except ToolkitAPIError as e:
            if e.code in (403, 404):
                pytest.skip(f"OpenAI-compatible models API is not available in this project: {e!s}")
            raise EndpointAssertionError("/ai/openai/models", f"Listing models failed: {e!s}") from None
        if not models:
            raise EndpointAssertionError("/ai/openai/models", "Expected at least one model")

    def test_applications_crudl(self, toolkit_client: ToolkitClient) -> None:
        applications = toolkit_client.applications
        endpoints = applications._method_endpoint_map
        request = ApplicationRequest(
            name="toolkit_smoke_test_application", project_names=[toolkit_client.config.project]
        )
        application_id: ApplicationId | None = None
        try:
            try:
                created = applications.create([request])
            except ToolkitAPIError as e:
                if e.code == 403:
                    pytest.skip("Missing permission to create applications in the organization")
                elif e.code == 401:
                    pytest.skip("The smoke test principal is not issued by CogIDP.")
                raise EndpointAssertionError(endpoints["create"].path, f"Creating application failed: {e!s}") from e
            if len(created) != 1:
                raise EndpointAssertionError(endpoints["create"].path, f"Expected 1 created item, got {len(created)}")
            created_id = application_id = created[0].as_id()

            self.assert_endpoint_method(
                lambda: applications.retrieve([created_id]), "retrieve", endpoints["retrieve"], created_id
            )

            update = request.model_copy(
                update={
                    "id": created_id.id,
                    "description": "Updated by the Toolkit smoke test",
                    "allowed_origins": ["https://toolkit-smoke-test.example.com"],
                }
            )
            self.assert_endpoint_method(
                lambda: applications.update([update]), "update", endpoints["update"], created_id
            )
            retrieved = applications.retrieve([created_id])
            if retrieved[0].description != update.description or retrieved[0].allowed_origins != update.allowed_origins:
                raise EndpointAssertionError(endpoints["update"].path, "Updated application fields were not persisted")

            try:
                listed = applications.list(limit=None)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["list"].path, f"Listing applications failed: {e!s}") from e
            if created_id not in {application.as_id() for application in listed}:
                raise EndpointAssertionError(endpoints["list"].path, f"Created application {created_id} was not listed")

            try:
                applications.delete([created_id])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["delete"].path, f"Deleting application failed: {e!s}") from e
            application_id = None
            if applications.retrieve([created_id], ignore_unknown_ids=True):
                raise EndpointAssertionError(endpoints["delete"].path, f"Application {created_id} was not deleted")
        finally:
            if application_id is not None:
                best_effort_cleanup(lambda: applications.delete([application_id]))

    def test_statistics(self, toolkit_client: ToolkitClient) -> None:
        """Smoke-test project and space statistics endpoints (read-only)."""
        client = toolkit_client
        project_endpoint = client.statistics._method_endpoint_map["retrieve"]
        try:
            _ = client.statistics.retrieve()
        except ToolkitAPIError as e:
            raise EndpointAssertionError(project_endpoint.path, f"Retrieving project statistics failed: {e!s}") from e

        spaces = client.statistics.spaces
        list_endpoint = spaces._method_endpoint_map["list"]
        listed_space = None
        start_time = time.monotonic()
        while listed_space is None and (time.monotonic() - start_time) < 30.0:
            try:
                listed = spaces.list()
            except ToolkitAPIError as e:
                raise EndpointAssertionError(list_endpoint.path, f"Listing space statistics failed: {e!s}") from e
            listed_space = next((item for item in listed if item.space == SMOKE_SPACE), None)
            if listed_space is None:
                time.sleep(1.0)
        if listed_space is None:
            raise EndpointAssertionError(list_endpoint.path, f"Expected space {SMOKE_SPACE} in listed statistics.")

        retrieve_endpoint = spaces._method_endpoint_map["retrieve"]
        try:
            retrieved = spaces.retrieve([SpaceId(space=SMOKE_SPACE)])
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                retrieve_endpoint.path, f"Retrieving statistics for space {SMOKE_SPACE} failed: {e!s}"
            ) from e
        if len(retrieved) != 1 or retrieved[0].space != SMOKE_SPACE:
            raise EndpointAssertionError(
                retrieve_endpoint.path,
                f"Expected statistics for space {SMOKE_SPACE}, got {[item.space for item in retrieved]}.",
            )

    def test_limits_list_retrieve(self, toolkit_client: ToolkitClient) -> None:
        """Smoke-test the read-only Limits API (alpha)."""
        client = toolkit_client
        endpoints = client.limits._method_endpoint_map
        try:
            listed = client.limits.list(limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(endpoints["list"].path, f"Listing limits failed: {e!s}") from e
        if not listed:
            raise EndpointAssertionError(endpoints["list"].path, "Expected at least 1 listed limit, got 0")
        limit_id = listed[0].as_id()

        service_prefix = limit_id.limit_id.split(".", maxsplit=1)[0] + "."
        try:
            filtered = client.limits.list(prefix=service_prefix, limit=10)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(endpoints["list"].path, f"Listing limits by prefix failed: {e!s}") from e
        if not filtered or not all(item.limit_id.startswith(service_prefix) for item in filtered):
            raise EndpointAssertionError(
                endpoints["list"].path, f"Expected only limits with prefix {service_prefix!r}, got {filtered}"
            )

        try:
            retrieved = client.limits.retrieve([limit_id])
        except ToolkitAPIError as e:
            raise EndpointAssertionError(endpoints["retrieve"].path, f"Retrieving limit failed: {e!s}") from e
        if len(retrieved) != 1 or retrieved[0].as_id() != limit_id:
            raise EndpointAssertionError(endpoints["retrieve"].path, f"Expected {limit_id}, got {retrieved}")

    def test_extractor_catalog(self, toolkit_client: ToolkitClient) -> None:
        """Smoke-test the read-only extractor catalog: list and retrieve each API, and fetch one schema."""
        extractors = toolkit_client.extractors

        def list_and_retrieve(name: str, api: Any) -> Any:
            endpoints = api._method_endpoint_map
            try:
                listed = api.list(limit=1)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["list"].path, f"Listing {name} failed: {e!s}") from e
            if len(listed) != 1:
                raise EndpointAssertionError(endpoints["list"].path, f"Expected 1 listed {name}, got {len(listed)}")
            item_id = listed[0].as_id()
            try:
                retrieved = api.retrieve([item_id])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["retrieve"].path, f"Retrieving {name} failed: {e!s}") from e
            if len(retrieved) != 1 or retrieved[0].as_id() != item_id:
                raise EndpointAssertionError(endpoints["retrieve"].path, f"Expected {item_id}, got {retrieved}")
            return listed[0]

        list_and_retrieve("extractors", extractors)
        list_and_retrieve("solutions", extractors.solutions)
        list_and_retrieve("source systems", extractors.source_systems)
        release: ExtractorReleaseResponse = list_and_retrieve("releases", extractors.releases)

        schema_path = extractors._schema_path
        try:
            schema = extractors.schema(release.external_id, release.version)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(schema_path, f"Getting schema for {release.as_id()} failed: {e!s}") from e
        if not isinstance(schema, dict):
            raise EndpointAssertionError(schema_path, f"Expected a JSON schema object, got {type(schema).__name__}")

    def test_documents_list_search_aggregate(self, toolkit_client: ToolkitClient) -> None:
        """Smoke-test Documents API list, search, and aggregate helpers (read-only)."""
        client = toolkit_client
        documents = client.documents
        endpoints = documents._method_endpoint_map
        list_endpoint = endpoints["list"]
        search_endpoint = endpoints["search"]
        aggregate_endpoint = endpoints["aggregate"]

        try:
            _ = documents.list(limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(list_endpoint.path, f"documents.list failed: {e!s}") from e

        try:
            _ = documents.search(limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(search_endpoint.path, f"documents.search failed: {e!s}") from e

        try:
            _ = documents.count()
        except ToolkitAPIError as e:
            raise EndpointAssertionError(aggregate_endpoint.path, f"documents.count failed: {e!s}") from e

        property_: DocumentPropertyPath = ("mimeType",)
        try:
            cardinality = documents.cardinality(property_)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(aggregate_endpoint.path, f"documents.cardinality failed: {e!s}") from e

        try:
            unique_vals = documents.unique(property_, limit=10_000)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(aggregate_endpoint.path, f"documents.unique failed: {e!s}") from e

        if len(unique_vals) == cardinality:
            raise EndpointAssertionError(
                aggregate_endpoint.path,
                "The documents cardinality has been fixed. It now returns the cardinality and not the total.",
            )

    def test_classic_resource_aggregates(self, toolkit_client: ToolkitClient) -> None:
        """Smoke-test asset, event, time series, file, and sequence aggregate endpoints (read-only)."""
        client = toolkit_client
        checks: list[tuple[str, Callable[[], object]]] = [
            ("/assets/aggregate", lambda: client.assets.count()),
            ("/assets/aggregate", lambda: client.assets.cardinality(("name",))),
            ("/assets/aggregate", lambda: client.assets.cardinality(("metadata",))),
            ("/assets/aggregate", lambda: client.assets.unique(("name",))),
            ("/assets/aggregate", lambda: client.assets.unique(("metadata",))),
            ("/events/aggregate", lambda: client.events.count()),
            ("/events/aggregate", lambda: client.events.cardinality(("source",))),
            ("/events/aggregate", lambda: client.events.cardinality(("metadata",))),
            ("/events/aggregate", lambda: client.events.unique(("source",))),
            ("/events/aggregate", lambda: client.events.unique(("metadata",))),
            ("/timeseries/aggregate", lambda: client.timeseries.count()),
            ("/timeseries/aggregate", lambda: client.timeseries.cardinality(("unit",))),
            ("/timeseries/aggregate", lambda: client.timeseries.cardinality(("metadata",))),
            ("/timeseries/aggregate", lambda: client.timeseries.unique(("unit",))),
            ("/timeseries/aggregate", lambda: client.timeseries.unique(("metadata",))),
            ("/files/aggregate", lambda: client.filemetadata.count()),
            ("/sequences/aggregate", lambda: client.sequences.count()),
            ("/sequences/aggregate", lambda: client.sequences.cardinality(("name",))),
            ("/sequences/aggregate", lambda: client.sequences.cardinality(("metadata",))),
            ("/sequences/aggregate", lambda: client.sequences.unique(("name",))),
            ("/sequences/aggregate", lambda: client.sequences.unique(("metadata",))),
        ]
        for path, call in checks:
            try:
                _ = call()
            except ToolkitAPIError as e:
                raise EndpointAssertionError(path, f"Aggregate call failed: {e!s}") from e

    @pytest.mark.parametrize(
        "property_",
        [pytest.param(option, id=str(option)) for option in DOCUMENT_PROPERTY_OPTIONS],
    )
    def test_document_cardinality_properties(
        self, property_: DocumentPropertyPath, toolkit_client: ToolkitClient
    ) -> None:
        """Every DocumentPropertyPath variant is accepted by documents.cardinality (read-only aggregate)."""
        documents = toolkit_client.documents
        aggregate_path = documents._method_endpoint_map["aggregate"].path
        try:
            _ = documents.cardinality(property_)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                aggregate_path,
                f"documents.cardinality({property_!r}) failed: {e!s}",
            ) from e

    def test_annotations_crudls(self, toolkit_client: ToolkitClient, function_code: FileMetadataResponse) -> None:
        client = toolkit_client

        annotation_example = get_examples_minimum_requests(AnnotationResponse)[0]
        annotation_example["annotatedResourceId"] = function_code.id
        annotation_request = AnnotationRequest.model_validate(annotation_example)

        try:
            # Create annotation
            annotation_id = self.assert_endpoint_method(
                lambda: client.annotations.create([annotation_request]),
                "create",
                client.annotations._method_endpoint_map["create"],
            )
            if not isinstance(annotation_id, InternalId):
                raise EndpointAssertionError(
                    client.annotations._method_endpoint_map["create"].path,
                    "Expected created annotation ID to be of type InternalId.",
                )
            annotation_request.id = annotation_id.id

            # Retrieve annotation
            retrieve_endpoint = client.annotations._method_endpoint_map["retrieve"]
            self.assert_endpoint_method(
                lambda: client.annotations.retrieve([annotation_id]),
                "retrieve",
                retrieve_endpoint,
                annotation_id,
            )

            # List annotations
            list_endpoint = client.annotations._method_endpoint_map["list"]
            filter = AnnotationFilter(
                annotated_resource_type="file",
                annotated_resource_ids=[InternalId(id=function_code.id)],
            )
            try:
                listed_annotations = list(client.annotations.list(filter=filter, limit=1))
            except ToolkitAPIError:
                raise EndpointAssertionError(list_endpoint.path, "Listing annotations failed.")
            if len(listed_annotations) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed annotation, got 0")
        finally:
            # Clean up
            client.annotations.delete([annotation_request.as_id()])

    # TODO: Reinstate when signal subscription delete API bug is fixed (ignoreUnknownIds returns 404).
    @pytest.mark.skip(reason="Signal subscription delete ignores ignoreUnknownIds (CDF bug, reported)")
    def test_signal_subscriptions_crudl(self, toolkit_client: ToolkitClient) -> None:
        client = toolkit_client

        sink_example = get_examples_minimum_requests(SignalSinkResponse)[0]
        sink_request = SignalSinkRequest.model_validate(sink_example)
        sink_id = sink_request.as_id()

        subscription_example = get_examples_minimum_requests(SignalSubscriptionResponse)[0]
        subscription_request = SignalSubscriptionRequest.model_validate(subscription_example)
        subscription_id = subscription_request.as_id()

        workflow_example = get_examples_minimum_requests(WorkflowResponse)[0]
        workflow_request = WorkflowRequest.model_validate(workflow_example)
        workflow_id = workflow_request.as_id()

        try:
            # Clean up stale resources from previous runs
            # TODO: Remove when signal subscription delete API bug is fixed (ignoreUnknownIds returns 404).
            client.signal_subscriptions.delete([subscription_id], ignore_unknown_ids=True)
            client.signal_sinks.delete([sink_id], ignore_unknown_ids=True)

            # Create workflow (subscription filter references it)
            client.workflows.create([workflow_request])

            # Create sink (subscription depends on it)
            sink_endpoints = client.signal_sinks._method_endpoint_map
            self.assert_endpoint_method(
                lambda: client.signal_sinks.create([sink_request]),
                "create",
                sink_endpoints["create"],
                sink_id,
            )

            # Create subscription
            sub_endpoints = client.signal_subscriptions._method_endpoint_map
            self.assert_endpoint_method(
                lambda: client.signal_subscriptions.create([subscription_request]),
                "create",
                sub_endpoints["create"],
                subscription_id,
            )

            # Update subscription
            self.assert_endpoint_method(
                lambda: client.signal_subscriptions.update([subscription_request]),
                "update",
                sub_endpoints["update"],
                subscription_id,
            )

            # List subscriptions
            list_endpoint = sub_endpoints["list"]
            listed = client.signal_subscriptions.list(limit=1)
            if len(listed) == 0:
                raise EndpointAssertionError(list_endpoint.path, "Expected at least 1 listed subscription, got 0")
        finally:
            client.signal_subscriptions.delete([subscription_id], ignore_unknown_ids=True)
            client.signal_sinks.delete([sink_id], ignore_unknown_ids=True)
            client.workflows.delete([workflow_id])

    def test_signals_topics_list_sync(self, toolkit_client: ToolkitClient) -> None:
        """Signals are created by CDF services, so the smoke project may have none. This verifies the endpoints
        respond and that the responses parse, not that signals exist."""
        client = toolkit_client
        sink = CurrentUserSinkRef()

        try:
            topics = client.signals.topics()
        except ToolkitAPIError as e:
            raise EndpointAssertionError(SignalsAPI._TOPICS_ENDPOINT, f"Listing signal topics failed: {e!s}") from e
        if not topics:
            raise EndpointAssertionError(SignalsAPI._TOPICS_ENDPOINT, "Expected at least 1 signal topic, got 0")

        list_endpoint = client.signals._method_endpoint_map["list"]
        try:
            client.signals.list(sink, limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(list_endpoint.path, f"Listing signals failed: {e!s}") from e

        try:
            synced = client.signals.sync(sink, limit=1)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(SignalsAPI._SYNC_ENDPOINT, f"Syncing signals failed: {e!s}") from e
        if not synced.next_cursor:
            raise EndpointAssertionError(SignalsAPI._SYNC_ENDPOINT, "Expected sync to return a next cursor.")

    def test_chart_monitoring_job(
        self,
        toolkit_client: ToolkitClient,
        smoke_chart: ChartResponse,
        smoke_timeseries: TimeSeriesResponse,
    ) -> None:
        client = toolkit_client
        endpoints = client.charts.monitoring_jobs._method_endpoint_map
        channels = client.alerts.channels.list()
        if len(channels) == 0:
            raise AssertionError("Could not find an alert channel for testing Chart monitoring job.")

        request = ChartMonitoringJobRequest(
            external_id="smoke-test-chart-monitoring-job",
            name="Smoke test chart monitoring job",
            channel_id=channels[0].id,
            model=ChartMonitoringJobModel(timeseries_external_id=smoke_timeseries.external_id, lower_threshold=1.0),
            source_id=smoke_chart.external_id,
            nonce=client.sessions.create_one_shot_token_exchange_session().nonce,
        )
        job_id = request.as_id()
        try:
            client.charts.monitoring_jobs.delete([job_id])
        except ToolkitAPIError:
            pass

        try:
            _ = self.assert_endpoint_method(
                lambda: client.charts.monitoring_jobs.create([request]),
                "create",
                endpoints["create"],
                request.as_id(),
            )

            _ = self.assert_endpoint_method(
                lambda: client.charts.monitoring_jobs.retrieve([job_id]),
                "retrieve",
                endpoints["retrieve"],
                job_id,
            )

            upsert_request = request.model_copy(
                update={
                    "name": "upsert_name",
                    "nonce": client.sessions.create_one_shot_token_exchange_session().nonce,
                }
            )
            try:
                upserted = client.charts.monitoring_jobs.upsert([upsert_request])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["upsert"].path, f"Failed to upsert {e!s}")
            if len(upserted) != 1:
                raise EndpointAssertionError(endpoints["upsert"].path, f"Expected 1 upserted job, got {len(upserted)}")
            if upserted[0].name != "upsert_name":
                raise EndpointAssertionError(
                    endpoints["upsert"].path, "Upsert did not update the job name as expected."
                )

            try:
                listed = client.charts.monitoring_jobs.list(limit=100)
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["list"].path, f"Failed to list chart monitoring jobs: {e!s}")
            if not listed:
                raise EndpointAssertionError(
                    endpoints["list"].path, "Expected at least 1 listed chart monitoring job, got 0"
                )

            update_request = request.model_copy(update={"name": "updated_name"})
            try:
                updated = client.charts.monitoring_jobs.update([update_request])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["update"].path, f"Failed to update chart monitoring job: {e!s}")
            if len(updated) != 1:
                raise EndpointAssertionError(endpoints["update"].path, f"Expected 1 updated job, got {len(updated)}")
            if updated[0].name != "updated_name":
                raise EndpointAssertionError(
                    endpoints["update"].path, "Update did not update the job name as expected."
                )
        finally:
            try:
                client.charts.monitoring_jobs.delete([job_id])
            except ToolkitAPIError:
                pass

    def test_chart_scheduled_calculation(
        self,
        toolkit_client: ToolkitClient,
        smoke_timeseries: TimeSeriesResponse,
    ) -> None:
        client = toolkit_client
        endpoints = client.charts.scheduled_calculations._method_endpoint_map

        source_ts_external_id = smoke_timeseries.external_id
        if source_ts_external_id is None:
            raise AssertionError("smoke_timeseries must have external_id for scheduled calculation smoke test.")

        output_ts_request = TimeSeriesRequest(
            external_id="smoke-test-chart-scheduled-calculation-output-ts",
            name="Smoke test scheduled calculation output",
            is_string=False,
            is_step=True,
        )
        output_ts_id = output_ts_request.as_id()
        retrieved_output = client.timeseries.retrieve([output_ts_id], ignore_unknown_ids=True)
        if len(retrieved_output) == 0:
            client.timeseries.create([output_ts_request])

        period_ms = 5 * MINUTE_MS
        graph = CalculationGraph(
            granularity="5m",
            steps=[
                CalculationStep(
                    op="PASSTHROUGH",
                    version=1.0,
                    inputs=[CalculationInput(type="ts", value=source_ts_external_id, param="series")],
                    raw=True,
                    step=0,
                )
            ],
        )
        request = ChartScheduledCalculationRequest(
            external_id="smoke-test-chart-scheduled-calculation",
            name="Smoke test chart scheduled calculation",
            period=period_ms,
            window_size=period_ms,
            target_timeseries_external_id=output_ts_request.external_id,
            graph=graph,
            nonce=client.sessions.create_one_shot_token_exchange_session().nonce,
        )
        calc_id = request.as_id()
        try:
            client.charts.scheduled_calculations.delete([calc_id])
        except ToolkitAPIError:
            pass

        try:
            _ = self.assert_endpoint_method(
                lambda: client.charts.scheduled_calculations.create([request]),
                "create",
                endpoints["create"],
                request.as_id(),
            )

            _ = self.assert_endpoint_method(
                lambda: client.charts.scheduled_calculations.retrieve([calc_id]),
                "retrieve",
                endpoints["retrieve"],
                calc_id,
            )

            try:
                listed = client.charts.scheduled_calculations.list()
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["list"].path, f"Failed to list scheduled calculations: {e!s}")
            if not listed:
                raise EndpointAssertionError(
                    endpoints["list"].path, "Expected at least 1 listed scheduled calculation, got 0"
                )
            if not any(item.external_id == request.external_id for item in listed):
                raise EndpointAssertionError(
                    endpoints["list"].path,
                    "Listed scheduled calculations did not include the smoke test calculation.",
                )

            update_request = request.model_copy(update={"name": "updated_name"})
            try:
                updated = client.charts.scheduled_calculations.update([update_request])
            except ToolkitAPIError as e:
                raise EndpointAssertionError(endpoints["update"].path, f"Failed to update scheduled calculation: {e!s}")
            if len(updated) != 1:
                raise EndpointAssertionError(
                    endpoints["update"].path, f"Expected 1 updated calculation, got {len(updated)}"
                )
            if updated[0].name != "updated_name":
                raise EndpointAssertionError(
                    endpoints["update"].path, "Update did not update the calculation name as expected."
                )
        finally:
            try:
                client.charts.scheduled_calculations.delete([calc_id])
            except ToolkitAPIError:
                pass

    def test_upload_large_file(
        self, toolkit_client: ToolkitClient, smoke_dataset: DataSetResponse, tmp_path: Path
    ) -> None:
        api = toolkit_client.filemetadata

        # Create a 10 MB file (each part must be at least 5MB for multipart upload)
        content_to_repeat = b"This is a smoke test"
        file_size = 12 * 1024 * 1024  # 10 MB
        repetitions = file_size // len(content_to_repeat) + 1

        file_path = tmp_path / "large_test_file.txt"
        file_path.write_bytes(content_to_repeat * repetitions)

        request = FileMetadataRequest(
            external_id="Smoke test large file",
            name="Smoke test large file",
            data_set_id=smoke_dataset.id,
            mime_type="text/plain",
        )
        try:
            result = api.upload_multi_parts(request, overwrite=True, parts=2)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                api._multipart_file_upload_link.path,
                f"Failed to initiate multipart upload: {e!s}",
            ) from e

        if not result.upload_urls or len(result.upload_urls) != 2:
            raise EndpointAssertionError(
                api._multipart_file_upload_link.path,
                f"Expected 2 upload URLs, got {len(result.upload_urls) if result.upload_urls else 0}",
            )
        if not result.upload_id:
            raise EndpointAssertionError(
                api._multipart_file_upload_link.path,
                "Expected upload_id in response, got None",
            )

        try:
            api.upload_file_multiparts(file_path, result.upload_urls)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                api._multipart_file_upload_link.path,
                f"Failed to upload file parts: {e!s}",
            ) from e

        try:
            api.complete_multipart_upload(result.as_internal_id(), result.upload_id)
        except ToolkitAPIError as e:
            raise EndpointAssertionError(
                "/files/completemultipartupload",
                f"Failed to complete multipart upload: {e!s}",
            ) from e

        try:
            api.delete([result.as_id()], ignore_unknown_ids=True)
        except ToolkitAPIError:
            pass

    def test_agent_project_config_retrieve_and_upsert(self, toolkit_client: ToolkitClient) -> None:
        """Smoke-test the singleton Agent Project Config API (internal/beta)."""
        client = toolkit_client
        endpoints = client.agent_project_config._method_endpoint_map
        try:
            original = client.agent_project_config.retrieve()
        except ToolkitAPIError as e:
            if e.code in (403, 404):
                pytest.skip(f"Agent project config API is not available on this project: {e!s}")
            raise EndpointAssertionError(
                endpoints["retrieve"].path, f"Retrieving agent project config failed: {e!s}"
            ) from e

        if original.external_id != client.config.project:
            raise EndpointAssertionError(
                endpoints["retrieve"].path,
                f"Expected externalId {client.config.project!r}, got {original.external_id!r}",
            )

        updated_request = AgentProjectConfigRequest(
            default_agent=original.default_agent,
            system_agent_extensions=[
                SystemAgentExtensionContentRequest(
                    type="draft",
                    additional_instructions="Smoke test draft extension.",
                    additional_skills=[],
                    additional_subagents=[],
                )
            ],
        )
        try:
            try:
                upserted = client.agent_project_config.upsert([updated_request])[0]
            except ToolkitAPIError as e:
                if e.code in (400, 403):
                    pytest.skip(f"Agent project config upsert is not enabled or permitted on this project: {e!s}")
                raise EndpointAssertionError(
                    endpoints["upsert"].path, f"Upserting agent project config failed: {e!s}"
                ) from e
            if not upserted.system_agent_extensions or upserted.system_agent_extensions[0].type != "draft":
                raise EndpointAssertionError(
                    endpoints["upsert"].path, f"Expected draft extension in response, got {upserted}"
                )
        finally:
            try:
                client.agent_project_config.upsert([original.as_request_resource()])
            except ToolkitAPIError:
                pass
