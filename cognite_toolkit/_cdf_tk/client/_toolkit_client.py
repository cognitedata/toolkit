from rich.console import Console

from cognite_toolkit._cdf_tk.client.api.agent_project_config import AgentProjectConfigAPI
from cognite_toolkit._cdf_tk.client.api.charts import ChartsAPI
from cognite_toolkit._cdf_tk.client.api.location_filters import LocationFiltersAPI
from cognite_toolkit._cdf_tk.client.http_client import HTTPClient

from .api.agents import AgentsAPI
from .api.alerts import AlertsAPI
from .api.annotations import AnnotationsAPI
from .api.applications import ApplicationsAPI
from .api.apps import AppsAPI
from .api.assets import AssetsAPI
from .api.canvas import IndustrialCanvasAPI
from .api.cognite_files import CogniteFilesAPI
from .api.containers import ContainersAPI
from .api.data_models import DataModelsAPI
from .api.data_products import DataProductsAPI
from .api.datapoint_subscription import DatapointSubscriptionsAPI
from .api.datasets import DataSetsAPI
from .api.documents import DocumentsAPI
from .api.events import EventsAPI
from .api.extraction_pipelines import ExtractionPipelinesAPI
from .api.extractors import ExtractorsAPI
from .api.filemetadata import FileMetadataAPI
from .api.functions import FunctionsAPI
from .api.graphql_data_models import GraphQLDataModelsAPI
from .api.groups import GroupsAPI
from .api.hosted_extractors import HostedExtractorsAPI
from .api.infield import InfieldAPI
from .api.instances import InstancesAPI
from .api.integrations import IntegrationsAPI
from .api.labels import LabelsAPI
from .api.limits import LimitsAPI
from .api.lookup import LookUpGroup
from .api.metering import MeteringAPI
from .api.migration import MigrationAPI
from .api.openai import OpenAIAPI
from .api.organization_users import OrganizationUsersAPI
from .api.organizations import OrganizationsAPI
from .api.postgres_gateway import PostgresGatewayAPI
from .api.principals import PrincipalsAPI
from .api.project import ProjectAPI
from .api.raw import RawAPI
from .api.records import RecordsAPI
from .api.relationships import RelationshipsAPI
from .api.rulesets import RuleSetsAPI
from .api.sap_writeback import SAPWritebackAPI
from .api.search_config import SearchConfigurationsAPI
from .api.security_categories import SecurityCategoriesAPI
from .api.sequences import SequencesAPI
from .api.sessions import SessionAPI
from .api.signal_sinks import SignalSinksAPI
from .api.signal_subscriptions import SignalSubscriptionsAPI
from .api.signals import SignalsAPI
from .api.simulators import SimulatorsAPI
from .api.skills import SkillsAPI
from .api.spaces import SpacesAPI
from .api.statistics import StatisticsAPI
from .api.streamlit_ import StreamlitAPI
from .api.streams import StreamsAPI
from .api.three_d import ThreeDAPI
from .api.timeseries import TimeSeriesAPI
from .api.token import ToolkitTokenAPI
from .api.transformations import TransformationsAPI
from .api.units import UnitsAPI
from .api.user_profiles import UserProfilesAPI
from .api.views import ViewsAPI
from .api.workflows import WorkflowsAPI
from .config import ToolkitClientConfig


class ToolkitClient:
    def __init__(
        self,
        config: ToolkitClientConfig,
        console: Console | None = None,
    ) -> None:
        self.config = config
        http_client = HTTPClient(config, console=console)
        self.http_client = http_client
        self.console: Console = console or Console(markup=True)
        self.agents = AgentsAPI(http_client)
        self.agent_project_config = AgentProjectConfigAPI(http_client)
        self.skills = SkillsAPI(http_client)
        self.apps = AppsAPI(http_client)
        self.annotations = AnnotationsAPI(http_client)
        self.assets = AssetsAPI(http_client)
        self.cognite_files = CogniteFilesAPI(http_client)
        self.datasets = DataSetsAPI(http_client)
        self.documents = DocumentsAPI(http_client)
        self.datapoint_subscriptions = DatapointSubscriptionsAPI(http_client)
        self.events = EventsAPI(http_client)
        self.extraction_pipelines = ExtractionPipelinesAPI(http_client)
        self.extractors = ExtractorsAPI(http_client)
        self.functions = FunctionsAPI(http_client)
        self.groups = GroupsAPI(http_client)
        self.hosted_extractors = HostedExtractorsAPI(http_client)
        self.instances = InstancesAPI(http_client)
        self.spaces = SpacesAPI(http_client)
        self.views = ViewsAPI(http_client)
        self.containers = ContainersAPI(http_client)
        self.data_models = DataModelsAPI(http_client)
        self.graphql_data_models = GraphQLDataModelsAPI(http_client)
        self.labels = LabelsAPI(http_client)
        self.location_filters = LocationFiltersAPI(http_client)
        self.filemetadata = FileMetadataAPI(http_client)
        self.raw = RawAPI(http_client)
        self.rulesets = RuleSetsAPI(http_client)
        self.security_categories = SecurityCategoriesAPI(http_client)
        self.relationships = RelationshipsAPI(http_client)
        self.sequences = SequencesAPI(http_client)
        self.search_configurations = SearchConfigurationsAPI(http_client)
        self.simulators = SimulatorsAPI(http_client)
        self.three_d = ThreeDAPI(http_client)
        self.token = ToolkitTokenAPI(http_client)
        self.timeseries = TimeSeriesAPI(http_client)
        self.transformations = TransformationsAPI(http_client)
        self.units = UnitsAPI(http_client)
        self.workflows = WorkflowsAPI(http_client)
        self.data_products = DataProductsAPI(http_client)
        self.signal_sinks = SignalSinksAPI(http_client)
        self.signal_subscriptions = SignalSubscriptionsAPI(http_client)
        self.signals = SignalsAPI(http_client)
        self.streamlit = StreamlitAPI(http_client)
        self.lookup = LookUpGroup(self)
        self.canvas = IndustrialCanvasAPI(http_client)
        self.migration = MigrationAPI(self.instances, http_client)
        self.charts = ChartsAPI(http_client)
        self.project = ProjectAPI(http_client)
        self.organization_users = OrganizationUsersAPI(http_client=http_client, project_api=self.project)
        self.applications = ApplicationsAPI(http_client=http_client, project_api=self.project)
        self.principals = PrincipalsAPI(http_client=http_client, project_api=self.project)
        self.organizations = OrganizationsAPI(http_client=http_client, project_api=self.project)
        self.sessions = SessionAPI(http_client)
        self.user_profiles = UserProfilesAPI(http_client)
        self.infield = InfieldAPI(http_client)
        self.records = RecordsAPI(http_client)
        self.statistics = StatisticsAPI(http_client)
        self.streams = StreamsAPI(http_client)
        self.alerts = AlertsAPI(http_client)
        self.sap_writeback = SAPWritebackAPI(http_client)
        self.integrations = IntegrationsAPI(http_client)
        self.limits = LimitsAPI(http_client)
        self.metering = MeteringAPI(http_client)
        self.openai = OpenAIAPI(http_client)
        self.postgres_gateway = PostgresGatewayAPI(http_client)
