"""Toolkit resource classes are pydantic models that represent the YAML file format the Cognite Toolkit uses.

This is means that we have three set of resource classes we use in Toolkit:

1. Toolkit resource classes (this module): Represent the YAML configuration format the Toolkit uses.
2. Write resource classes (from cognite-sdk): Represent the write/request format the Cognite resources.
3. Read resource classes (from cognite-sdk): Represent the read/response format the Cognite resources.
"""

from .agent import AgentYAML
from .agent_project_config import AgentProjectConfigYAML
from .app import AppYAML
from .app_version import AppVersionYAML
from .asset import AssetYAML
from .base import BaseModelResource, ToolkitResource
from .cognitefile import CogniteFileYAML
from .containers import ContainerYAML
from .data_model import DataModelYAML
from .data_product import DataProductYAML
from .data_product_version import DataProductVersionYAML
from .datapoint_subscription import DatapointSubscriptionYAML
from .dataset import DataSetYAML
from .event import EventYAML
from .externaldata import ExternalDataSourceYAML
from .extraction_pipeline import ExtractionPipelineYAML
from .extraction_pipeline_config import ExtractionPipelineConfigYAML
from .filemetadata import FileMetadataYAML
from .function_schedule import FunctionScheduleYAML
from .functions import FunctionAppYAML, FunctionsYAML
from .graphql_model import GraphQLDataModelYAML
from .groups import GroupYAML
from .hosted_extractor_destination import HostedExtractorDestinationYAML
from .hosted_extractor_job import HostedExtractorJobYAML
from .hosted_extractor_mapping import HostedExtractorMappingYAML
from .hosted_extractor_source import HostedExtractorSourceYAML
from .infield_cdm_location_config import InFieldCDMLocationConfigYAML
from .infield_location_config import InfieldLocationConfigYAML
from .infield_v1 import InfieldV1YAML
from .instance import EdgeYAML, NodeYAML
from .integration import IntegrationConfigYAML, IntegrationYAML
from .labels import LabelsYAML
from .location import LocationYAML
from .migration import ResourceViewMappingYAML
from .neat import NeatFormat
from .postgres_gateway_table import PostgresGatewayTableYAML
from .postgres_gateway_user import PostgresGatewayUserYAML
from .raw_database_table import DatabaseYAML, TableYAML
from .relationship import RelationshipYAML
from .ruleset import RuleSetYAML
from .ruleset_version import RuleSetVersionYAML
from .sap_writeback import SAPEndpointYAML, SAPInstanceYAML, SchemaMappingYAML
from .search_config import SearchConfigYAML
from .securitycategories import SecurityCategoriesYAML
from .sequence import SequenceRowYAML, SequenceYAML
from .signal_sink import EmailSinkYAML, SignalSinkYAML, UserSinkYAML
from .signal_subscription import SignalSubscriptionYAML
from .simulator_model import SimulatorModelYAML
from .simulator_model_revision import SimulatorModelRevisionYAML
from .simulator_routine import SimulatorRoutineYAML
from .simulator_routine_revision import SimulatorRoutineRevisionYAML
from .skill import SkillYAML
from .space import SpaceYAML
from .streamlit_ import StreamlitYAML
from .streams import StreamYAML
from .threedmodels import ThreeDModelYAML
from .timeseries import TimeSeriesYAML
from .transformation_notification import TransformationNotificationYAML
from .transformation_schedule import TransformationScheduleYAML
from .transformations import TransformationYAML
from .views import ViewYAML
from .workflow import WorkflowYAML
from .workflow_trigger import WorkflowTriggerYAML
from .workflow_version import WorkflowVersionYAML

__all__ = [
    "AgentProjectConfigYAML",
    "AgentYAML",
    "AppVersionYAML",
    "AppYAML",
    "AssetYAML",
    "BaseModelResource",
    "CogniteFileYAML",
    "ContainerYAML",
    "DataModelYAML",
    "DataProductVersionYAML",
    "DataProductYAML",
    "DataSetYAML",
    "DatabaseYAML",
    "DatapointSubscriptionYAML",
    "EdgeYAML",
    "EmailSinkYAML",
    "EventYAML",
    "ExternalDataSourceYAML",
    "ExtractionPipelineConfigYAML",
    "ExtractionPipelineYAML",
    "FileMetadataYAML",
    "FunctionAppYAML",
    "FunctionScheduleYAML",
    "FunctionsYAML",
    "GraphQLDataModelYAML",
    "GroupYAML",
    "HostedExtractorDestinationYAML",
    "HostedExtractorJobYAML",
    "HostedExtractorMappingYAML",
    "HostedExtractorSourceYAML",
    "InFieldCDMLocationConfigYAML",
    "InfieldLocationConfigYAML",
    "InfieldV1YAML",
    "IntegrationConfigYAML",
    "IntegrationYAML",
    "LabelsYAML",
    "LocationYAML",
    "NeatFormat",
    "NodeYAML",
    "PostgresGatewayTableYAML",
    "PostgresGatewayUserYAML",
    "RelationshipYAML",
    "ResourceViewMappingYAML",
    "RuleSetVersionYAML",
    "RuleSetYAML",
    "SAPEndpointYAML",
    "SAPInstanceYAML",
    "SchemaMappingYAML",
    "SearchConfigYAML",
    "SecurityCategoriesYAML",
    "SequenceRowYAML",
    "SequenceYAML",
    "SignalSinkYAML",
    "SignalSubscriptionYAML",
    "SimulatorModelRevisionYAML",
    "SimulatorModelYAML",
    "SimulatorRoutineRevisionYAML",
    "SimulatorRoutineYAML",
    "SkillYAML",
    "SpaceYAML",
    "StreamYAML",
    "StreamlitYAML",
    "TableYAML",
    "ThreeDModelYAML",
    "TimeSeriesYAML",
    "ToolkitResource",
    "TransformationNotificationYAML",
    "TransformationScheduleYAML",
    "TransformationYAML",
    "UserSinkYAML",
    "ViewYAML",
    "WorkflowTriggerYAML",
    "WorkflowVersionYAML",
    "WorkflowYAML",
]
