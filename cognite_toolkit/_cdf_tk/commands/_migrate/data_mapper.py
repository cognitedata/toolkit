import json
import math
from abc import ABC, abstractmethod
from collections import defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, ClassVar, Generic, Literal, TypeVar, cast
from uuid import uuid4

from cognite.client.exceptions import CogniteException
from pydantic import JsonValue

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.identifiers import ContainerId, EdgeTypeId, ExternalId, InstanceId, InternalId
from cognite_toolkit._cdf_tk.client.resource_classes.annotation import (
    AnnotationPoint,
    AnnotationResponse,
    ImageAssetLinkData,
)
from cognite_toolkit._cdf_tk.client.resource_classes.canvas import (
    ContainerReferenceItem,
    FdmInstanceContainerReferenceItem,
    IndustrialCanvasRequest,
    IndustrialCanvasResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.chart import ChartRequest, ChartResponse
from cognite_toolkit._cdf_tk.client.resource_classes.chart_monitoring_job import (
    ChartMonitoringJobRequest,
    ChartMonitoringJobResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.chart_scheduled_calculation import (
    CalculationGraph,
    CalculationInput,
    CalculationStep,
    ChartScheduledCalculationRequest,
    ChartScheduledCalculationResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.charts_data import (
    ChartActivity,
    ChartCoreTimeseriesUIElement,
    ChartScheduledCalculationUIElement,
    ChartSource,
    ChartThreshold,
    ChartTimeseriesUIElement,
    ChartWorkflowUIElement,
    FlowElement,
    MonitoringJobReference,
)
from cognite_toolkit._cdf_tk.client.resource_classes.cognite_file import CogniteFileResponse
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    ContainerPropertyDefinition,
    DirectNodeRelation,
    EdgeRequest,
    EdgeResponse,
    InstanceSource,
    NodeId,
    NodeOrEdgeRequest,
    NodeOrEdgeResponse,
    NodeRequest,
    NodeResponse,
    ViewCorePropertyResponse,
    ViewId,
    ViewResponse,
    ViewResponseProperty,
)
from cognite_toolkit._cdf_tk.client.resource_classes.group import AllScope
from cognite_toolkit._cdf_tk.client.resource_classes.group.acls import ChartsAdminAcl
from cognite_toolkit._cdf_tk.client.resource_classes.migration import INSTANCE_SPACE_RELOCATION_SOURCE_VIEW_ID
from cognite_toolkit._cdf_tk.client.resource_classes.record_property_mapping import RecordPropertyMapping
from cognite_toolkit._cdf_tk.client.resource_classes.records import RecordId, RecordRequest
from cognite_toolkit._cdf_tk.client.resource_classes.resource_view_mapping import (
    RESOURCE_VIEW_MAPPING_SPACE,
    ResourceViewMappingRequest,
)
from cognite_toolkit._cdf_tk.client.resource_classes.three_d import (
    AssetMappingClassicResponse,
    AssetMappingDMRequestId,
    RevisionStatus,
    ThreeDModelClassicResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.view_to_view_mapping import ViewToViewMapping
from cognite_toolkit._cdf_tk.commands._migrate.conversion import (
    ConnectionCreator,
    ConversionContext,
    ConversionResult,
    CustomContainerPropertiesMapping,
    DirectRelationCache,
    EdgeOtherSide,
    InFieldUserMapping,
    InstanceMappingError,
    LocationSplitInstanceIdMapper,
    TargetSpaceResolutionError,
    asset_centric_to_dm,
    asset_centric_to_record,
    convert_container_properties,
    convert_edges,
)
from cognite_toolkit._cdf_tk.commands._migrate.data_classes import (
    Image360AnnotationItem,
    Image360Polygon,
    ThreeDMigrationRequest,
    ThreeDRevisionMigrationRequest,
)
from cognite_toolkit._cdf_tk.commands._migrate.default_mappings import create_default_mappings
from cognite_toolkit._cdf_tk.commands._migrate.image_360_mappings import (
    COGNITE_3D_REVISION_VIEW,
    COGNITE_360_IMAGE_VIEW,
    CUBEMAP_SOURCE_TO_DESTINATION_PROPERTY,
    LEGACY_IMAGE360_COLLECTION_SOURCE_VIEW,
    LEGACY_IMAGE360_SOURCE_VIEW,
    LEGACY_IMAGE360_STATION_SOURCE_VIEW,
    create_360_image_data_mappings,
    load_image360_annotation_node_data,
)
from cognite_toolkit._cdf_tk.commands._migrate.issues import (
    CanvasMigrationIssue,
    ChartMigrationIssue,
    ConversionIssue,
    InstanceConversionIssue,
    MigrationEntryV2,
    ThreeDModelMigrationIssue,
    instance_conversion_issue_as_migration_entry,
)
from cognite_toolkit._cdf_tk.commands._migrate.location_split import (
    APP_DATA_PARENT_EDGE_BY_VIEW,
    APP_DATA_PARENT_EDGE_TYPES,
    APP_DATA_PARENT_PROPERTY_BY_VIEW,
    APP_DATA_ROOT_LOCATION_VIEWS,
    AssetExternalIdTargetSpaceResolver,
    as_external_id,
    get_view_property,
)
from cognite_toolkit._cdf_tk.constants import MISSING_INSTANCE_SPACE
from cognite_toolkit._cdf_tk.dataio import DataItem, T_DataRequest, T_DataResponse, T_Selector
from cognite_toolkit._cdf_tk.dataio.logger import DataLogger, NoOpLogger, Severity
from cognite_toolkit._cdf_tk.dataio.selectors import (
    CanvasSelector,
    ChartSelector,
    InstanceSelector,
    InstanceViewSelector,
    ThreeDSelector,
)
from cognite_toolkit._cdf_tk.exceptions import ToolkitMigrationError, ToolkitValueError
from cognite_toolkit._cdf_tk.utils import calculate_hash, humanize_collection
from cognite_toolkit._cdf_tk.utils.text import sanitize_instance_external_id
from cognite_toolkit._cdf_tk.utils.time import convert_data_modelling_timestamp, datetime_to_ms
from cognite_toolkit._cdf_tk.utils.useful_types2 import T_AssetCentricResourceExtended

from .data_classes import AssetCentricMapping
from .selectors import AssetCentricMigrationSelector, Image360AnnotationSelector


class DataMapper(Generic[T_Selector, T_DataResponse, T_DataRequest], ABC):
    def __init__(self, client: ToolkitClient) -> None:
        self.client = client
        self.logger: DataLogger = NoOpLogger()
        # Set by the migration command before running. When True, mappers should treat
        # just-mapped target instances as if they had been uploaded, so that downstream
        # steps' constraint checks do not falsely report them as missing in CDF.
        self.dry_run: bool = False
        # Subclasses that know the specific destination (e.g., a target view) for the data
        # being migrated in the current step can set this in prepare() so that upload failure
        # logs can report it instead of a generic destination label (e.g., the DataIO KIND).
        self.destination_label: str | None = None

    def prepare(self, source_selector: T_Selector) -> None:
        """Prepare the data mapper with the given source selector.

        Args:
            source_selector: The selector for the source data.

        """
        # Override in subclass if needed.
        pass

    def process_description(self, source_selector: T_Selector) -> str:
        """A short description of the conversion step, used for progress tracking.

        Args:
            source_selector: The selector for the source data being converted.

        """
        # Override in subclass to provide more context, e.g., the conversion target.
        return "Converting"

    @abstractmethod
    def map(self, source: Sequence[DataItem[T_DataResponse]]) -> Sequence[DataItem[T_DataRequest]]:
        """Map a chunk of source data to the target format.

        Args:
            source: The source data items to be mapped. Each DataItem carries a tracking_id
                that should be propagated (or replaced) in the returned DataItems.

        Returns:
            A sequence of mapped target DataItems. Items that cannot be mapped are omitted
            (rather than returning None), so the output length may differ from the input.

        """
        raise NotImplementedError("Subclasses must implement this method.")


class AssetCentricMapper(
    DataMapper[AssetCentricMigrationSelector, AssetCentricMapping[T_AssetCentricResourceExtended], T_DataRequest],
    Generic[T_AssetCentricResourceExtended, T_DataRequest],
    ABC,
):
    """Base class for mappers that convert asset-centric resources using a DirectRelationCache."""

    def __init__(self, client: ToolkitClient) -> None:
        super().__init__(client)
        self._direct_relation_cache = DirectRelationCache(client)

    @abstractmethod
    def _map_single_item(
        self, item: AssetCentricMapping[T_AssetCentricResourceExtended]
    ) -> tuple[T_DataRequest | None, ConversionIssue]:
        raise NotImplementedError

    def _migration_entries_for_conversion(
        self,
        item: AssetCentricMapping[T_AssetCentricResourceExtended],
        issue: ConversionIssue,
        mapping_failed: bool,
    ) -> list[MigrationEntryV2]:
        mapping = item.mapping
        item_id = str(mapping.as_asset_centric_id())
        source = f"{mapping.resource_type}:{mapping.id}"
        destination = str(mapping.instance_id)
        entries: list[MigrationEntryV2] = []
        if issue.missing_instance_space:
            entries.append(
                MigrationEntryV2(
                    id=item_id,
                    label="Missing instance space",
                    message=str(issue.missing_instance_space),
                    severity=Severity.failure,
                    source=source,
                    destination=destination,
                    attributes={issue.missing_instance_space},
                    attribute_display_name="space",
                )
            )
        if issue.no_mappable_properties:
            entries.append(
                MigrationEntryV2(
                    id=item_id,
                    label="No mappable properties",
                    message="No properties could be mapped to target",
                    severity=Severity.warning,
                    source=source,
                    destination=destination,
                )
            )
        if issue.failed_conversions:
            errors = "; ".join(conv.display_name for conv in issue.failed_conversions)
            entries.append(
                MigrationEntryV2(
                    id=item_id,
                    label="Failed conversions",
                    message=errors,
                    severity=Severity.warning,
                    source=source,
                    destination=destination,
                    attributes={conv.property_id for conv in issue.failed_conversions},
                    attribute_display_name="properties",
                )
            )
        if issue.invalid_instance_property_types:
            errors = "; ".join(prop.display_name for prop in issue.invalid_instance_property_types)
            entries.append(
                MigrationEntryV2(
                    id=item_id,
                    label="Invalid instance property types",
                    message=errors,
                    severity=Severity.warning,
                    source=source,
                    destination=destination,
                    attributes={prop.property_id for prop in issue.invalid_instance_property_types},
                    attribute_display_name="properties",
                )
            )
        if issue.missing_asset_centric_properties:
            entries.append(
                MigrationEntryV2(
                    id=item_id,
                    label="Missing asset-centric properties",
                    message=f"Missing: {humanize_collection(issue.missing_asset_centric_properties)}",
                    severity=Severity.warning,
                    source=source,
                    destination=destination,
                    attributes=set(issue.missing_asset_centric_properties),
                    attribute_display_name="properties",
                )
            )
        if issue.missing_instance_properties:
            entries.append(
                MigrationEntryV2(
                    id=item_id,
                    label="Missing data modeling properties",
                    message=f"Missing: {humanize_collection(issue.missing_instance_properties)}",
                    severity=Severity.warning,
                    source=source,
                    destination=destination,
                    attributes=set(issue.missing_instance_properties),
                    attribute_display_name="properties",
                )
            )
        if issue.ignored_asset_centric_properties:
            entries.append(
                MigrationEntryV2(
                    id=item_id,
                    label="Ignored asset-centric properties",
                    message="Some source properties were ignored",
                    severity=Severity.warning,
                    source=source,
                    destination=destination,
                    attributes=set(issue.ignored_asset_centric_properties),
                    attribute_display_name="ignored properties",
                )
            )
        if mapping_failed:
            msg = "Could not build target resource."
            if not entries and not issue.has_issues:
                msg = (
                    "No properties could be mapped to the target container, at least one property is required "
                    "to create a record"
                )
            entries.append(
                MigrationEntryV2(
                    id=item_id,
                    label="Conversion failed",
                    message=msg,
                    severity=Severity.failure,
                    source=source,
                    destination=destination,
                )
            )
        return entries

    def map(
        self, source: Sequence[DataItem[AssetCentricMapping[T_AssetCentricResourceExtended]]]
    ) -> Sequence[DataItem[T_DataRequest]]:
        self._direct_relation_cache.update(data_item.item.resource for data_item in source)
        output: list[DataItem[T_DataRequest]] = []
        log_entries: list[MigrationEntryV2] = []
        for data_item in source:
            result, conversion_issue = self._map_single_item(data_item.item)
            log_entries.extend(
                self._migration_entries_for_conversion(data_item.item, conversion_issue, result is None),
            )
            if result is not None:
                output.append(DataItem(tracking_id=data_item.tracking_id, item=result))
        if log_entries:
            self.logger.log(log_entries)
        return output


class AssetCentricToInstanceMapper(AssetCentricMapper[T_AssetCentricResourceExtended, NodeOrEdgeRequest]):
    def __init__(self, client: ToolkitClient) -> None:
        super().__init__(client)
        self._ingestion_view_by_id: dict[ViewId, ViewResponse] = {}
        self._view_mapping_by_id: dict[str, ResourceViewMappingRequest] = {}

    def prepare(self, source_selector: AssetCentricMigrationSelector) -> None:
        ingestion_view_ids = source_selector.get_ingestion_mappings()
        node_ids = NodeId.from_str_ids(ingestion_view_ids, space=RESOURCE_VIEW_MAPPING_SPACE)
        ingestion_views = self.client.migration.resource_view_mapping.retrieve(node_ids)
        defaults = {mapping.external_id: mapping for mapping in create_default_mappings()}
        # Custom mappings from CDF override the default mappings
        self._view_mapping_by_id = defaults | {view.external_id: view.as_request_resource() for view in ingestion_views}
        missing_mappings = set(ingestion_view_ids) - set(self._view_mapping_by_id.keys())
        if missing_mappings:
            raise ToolkitValueError(
                f"The following ingestion views were not found: {humanize_collection(missing_mappings)}"
            )

        view_ids = list(
            {
                ViewId(
                    space=mapping.view_id.space,
                    external_id=mapping.view_id.external_id,
                    version=mapping.view_id.version,
                )
                for mapping in self._view_mapping_by_id.values()
            }
        )
        views = self.client.views.retrieve(view_ids)
        self._ingestion_view_by_id = {view.as_id(): view for view in views}
        missing_views = set(view_ids) - set(self._ingestion_view_by_id.keys())
        if missing_views:
            raise ToolkitValueError(
                f"The following ingestion views were not found in Data Modeling: {humanize_collection(missing_views)}"
            )

    def _map_single_item(
        self, item: AssetCentricMapping[T_AssetCentricResourceExtended]
    ) -> tuple[NodeRequest | EdgeRequest | None, ConversionIssue]:
        mapping = item.mapping
        ingestion_view = mapping.get_ingestion_mapping()
        try:
            view_source = self._view_mapping_by_id[ingestion_view]
            view_ref = ViewId(
                space=view_source.view_id.space,
                external_id=view_source.view_id.external_id,
                version=view_source.view_id.version,
            )
            view_properties = self._ingestion_view_by_id[view_ref].properties
        except KeyError as e:
            raise RuntimeError(
                f"Failed to lookup mapping or view for ingestion view '{ingestion_view}'. Did you forget to call .prepare()?"
            ) from e
        instance, conversion_issue = asset_centric_to_dm(
            item.resource,
            instance_id=mapping.instance_id,
            view_source=view_source,
            view_properties=view_properties,
            direct_relation_cache=self._direct_relation_cache,
            preferred_consumer_view=mapping.preferred_consumer_view,
        )
        if mapping.instance_id.space == MISSING_INSTANCE_SPACE:
            conversion_issue.missing_instance_space = f"Missing instance space for dataset ID {mapping.data_set_id!r}"
        return instance, conversion_issue


class AssetCentricToRecordMapper(AssetCentricMapper[T_AssetCentricResourceExtended, RecordRequest]):
    def __init__(
        self,
        client: ToolkitClient,
        mappings_by_external_id: dict[str, RecordPropertyMapping],
        default_mapping: str | None = None,
    ) -> None:
        super().__init__(client)
        self._mappings_by_external_id = mappings_by_external_id
        self._default_mapping = default_mapping
        self._container_properties_by_mapping_external_id: dict[str, dict[str, ContainerPropertyDefinition]] = {}

    def prepare(self, source_selector: AssetCentricMigrationSelector) -> None:
        unique_container_ids = {m.container_id for m in self._mappings_by_external_id.values()}
        containers = self.client.containers.retrieve(list(unique_container_ids))
        container_properties_by_id = {container.as_id(): container.properties for container in containers}
        missing_container_ids = unique_container_ids - set(container_properties_by_id.keys())
        if missing_container_ids:
            raise ToolkitValueError(
                f"The following containers were not found in Data Modeling: {humanize_collection(missing_container_ids)}"
            )
        non_record_containers = [c for c in containers if c.used_for != "record"]
        if non_record_containers:
            raise ToolkitValueError(
                f"The following containers are not compatiable with records (requires usedFor='record'): "
                f"{humanize_collection([c.as_id() for c in non_record_containers])}"
            )
        self._container_properties_by_mapping_external_id = {
            external_id: container_properties_by_id[record_mapping.container_id]
            for external_id, record_mapping in self._mappings_by_external_id.items()
        }

    def _map_single_item(
        self, item: AssetCentricMapping[T_AssetCentricResourceExtended]
    ) -> tuple[RecordRequest | None, ConversionIssue]:
        mapping = item.mapping
        if mapping.resource_type != "event":
            raise ToolkitValueError("Records migration currently only supports Event mapping rows.")
        mapping_key = mapping.ingestion_mapping or self._default_mapping
        if mapping_key is None:
            raise ToolkitValueError(
                "No mapping key: set ingestionMapping on the CSV row or defaultMapping in the config file."
            )
        try:
            record_mapping = self._mappings_by_external_id[mapping_key]
        except KeyError as e:
            raise ToolkitValueError(
                f"No record property mapping for key {mapping_key!r}. "
                "Set ingestionMapping on the CSV row or defaultMapping in the config to match a key in the record property mappings."
            ) from e
        try:
            container_properties = self._container_properties_by_mapping_external_id[record_mapping.external_id]
        except KeyError as e:
            raise RuntimeError(
                f"Container properties for mapping {record_mapping.external_id!r} were not loaded before attempting to map. "
                "Did you forget to call .prepare()?"
            ) from e
        record, conversion_issue = asset_centric_to_record(
            item.resource,
            instance_id=RecordId(space=mapping.instance_id.space, external_id=mapping.instance_id.external_id),
            record_mapping=record_mapping,
            container_properties=container_properties,
            direct_relation_cache=self._direct_relation_cache,
        )
        if mapping.instance_id.space == MISSING_INSTANCE_SPACE:
            conversion_issue.missing_instance_space = f"Missing instance space for dataset ID {mapping.data_set_id!r}"
        return record, conversion_issue


_T_ChartCalculation = TypeVar("_T_ChartCalculation", ChartWorkflowUIElement, ChartScheduledCalculationUIElement)


class ChartMapper(DataMapper[ChartSelector, ChartResponse, ChartRequest]):
    DEFAULT_EVENT_VIEW = ViewId(space="cdf_cdm", external_id="CogniteActivity", version="v1")

    def __init__(self, client: ToolkitClient) -> None:
        super().__init__(client)
        self._classic_timeseries_ids: set[int] = set()
        self._classic_timeseries_external_ids: set[str] = set()

    def prepare(self, source_selector: ChartSelector) -> None:
        if missing_acl := self.client.token.verify_acls([ChartsAdminAcl(actions=["READ", "UPDATE"], scope=AllScope())]):
            raise self.client.token.create_error(missing_acl, action="migrate charts")

    def map(self, source: Sequence[DataItem[ChartResponse]]) -> Sequence[DataItem[ChartRequest]]:
        raw_items = [data_item.item for data_item in source]
        event_ids_by_chart_external_id = self._populate_cache(raw_items)
        output: list[DataItem[ChartRequest]] = []
        log_entries: list[MigrationEntryV2] = []
        chart_src = "Charts"
        chart_dest = "Charts (data modeling)"
        for data_item in source:
            item = data_item.item
            identifier = item.external_id

            if not item.data.time_series_collection and not self._has_legacy_backend_refs(item):
                self.logger.log(
                    MigrationEntryV2(
                        id=identifier,
                        label="No asset-centric timeseries in Chart",
                        severity=Severity.skipped,
                        message=f"There are only {len(item.data.core_timeseries_collection or [])} CogniteTimesSeries in the chart.",
                        source=chart_src,
                        destination=chart_dest,
                    )
                )
                continue
            mapped_item, issue = self._map_single_item(
                item, event_ids_by_chart_external_id.get(item.external_id, set())
            )

            if issue.missing_timeseries_ids:
                deleted_ids = issue.missing_timeseries_ids - self._classic_timeseries_ids
                unmigrated_ids = issue.missing_timeseries_ids & self._classic_timeseries_ids
                if deleted_ids:
                    log_entries.append(
                        MigrationEntryV2(
                            id=identifier,
                            label="Classic timeseries missing for ID",
                            message="No classic timeseries found for internal ID(s)",
                            severity=Severity.warning,
                            source=chart_src,
                            destination=chart_dest,
                            attributes={str(id_) for id_ in deleted_ids},
                            attribute_display_name="timeseries IDs",
                        )
                    )
                if unmigrated_ids:
                    log_entries.append(
                        MigrationEntryV2(
                            id=identifier,
                            label="Missing CogniteTimeSeries for ID",
                            message="No migrated instance found for classic timeseries with internal ID(s)",
                            severity=Severity.warning,
                            source=chart_src,
                            destination=chart_dest,
                            attributes={str(id_) for id_ in unmigrated_ids},
                            attribute_display_name="timeseries IDs",
                        )
                    )
            if issue.missing_timeseries_external_ids:
                deleted_external_ids = issue.missing_timeseries_external_ids - self._classic_timeseries_external_ids
                unmigrated_external_ids = issue.missing_timeseries_external_ids & self._classic_timeseries_external_ids
                if deleted_external_ids:
                    log_entries.append(
                        MigrationEntryV2(
                            id=identifier,
                            label="Classic timeseries missing for external ID",
                            message="No classic timeseries found for external ID(s)",
                            severity=Severity.warning,
                            source=chart_src,
                            destination=chart_dest,
                            attributes=set(deleted_external_ids),
                            attribute_display_name="timeseries external IDs",
                        )
                    )
                if unmigrated_external_ids:
                    log_entries.append(
                        MigrationEntryV2(
                            id=identifier,
                            label="Missing CogniteTimeSeries for external ID",
                            message="No migrated instance found for classic timeseries with external ID(s)",
                            severity=Severity.warning,
                            source=chart_src,
                            destination=chart_dest,
                            attributes=set(unmigrated_external_ids),
                            attribute_display_name="timeseries external IDs",
                        )
                    )
            if issue.missing_timeseries_identifier:
                log_entries.append(
                    MigrationEntryV2(
                        id=identifier,
                        label="Missing timeseries identifier",
                        message="One or more timeseries elements lack identifiers",
                        severity=Severity.warning,
                        source=chart_src,
                        destination=chart_dest,
                        attributes=set(issue.missing_timeseries_identifier),
                        attribute_display_name="timeseries identifiers",
                    )
                )

            if issue.has_issues and mapped_item is None:
                log_entries.append(
                    MigrationEntryV2(
                        id=identifier,
                        label="Chart migration failed",
                        message="; ".join(issue.errors) if issue.errors else "Chart could not be migrated",
                        severity=Severity.failure,
                        source=chart_src,
                        destination=chart_dest,
                    )
                )
            elif mapped_item is None:
                log_entries.append(
                    MigrationEntryV2(
                        id=identifier,
                        label="Chart migration failed",
                        message="Chart could not be migrated",
                        severity=Severity.failure,
                        source=chart_src,
                        destination=chart_dest,
                    )
                )
            if mapped_item is not None:
                output.append(DataItem(tracking_id=data_item.tracking_id, item=mapped_item))
        if log_entries:
            self.logger.log(log_entries)
        return output

    @staticmethod
    def _has_legacy_backend_refs(item: ChartResponse) -> bool:
        """Return True if the chart still has legacy ACDM references outside of timeSeriesCollection."""
        has_legacy_monitoring = any(
            job.model.timeseries_id is not None or bool(job.model.timeseries_external_id)
            for job in (item.monitoring_jobs or [])
        )
        if has_legacy_monitoring:
            return True
        return any(
            bool(calc.target_timeseries_external_id)
            or any(inp.type == "ts" and isinstance(inp.value, str) for step in calc.graph.steps for inp in step.inputs)
            for calc in (item.scheduled_calculations or [])
        )

    def _populate_cache(self, source: Sequence[ChartResponse]) -> dict[str, set[int]]:
        """Populate the internal cache with timeseries from the source charts.

        Collects classic identifiers from ``time_series_collection``, monitoring jobs,
        scheduled calculation targets and graph inputs, so batch lookup can run before
        per-chart mapping.

        Note that the consumption views are also cached as part of the timeseries lookup.
        """
        timeseries_ids: set[int] = set()
        timeseries_external_ids: set[str] = set()
        event_ids_by_chart_external_id: dict[str, set[int]] = defaultdict(set)
        for chart in source:
            for item in chart.data.time_series_collection or []:
                if item.ts_id:
                    timeseries_ids.add(item.ts_id)
                if item.ts_external_id:
                    timeseries_external_ids.add(item.ts_external_id)
            for job in chart.monitoring_jobs or []:
                model = job.model
                if model.timeseries_id is not None:
                    timeseries_ids.add(model.timeseries_id)
                if model.timeseries_external_id:
                    timeseries_external_ids.add(model.timeseries_external_id)
            for calculation in chart.scheduled_calculations or []:
                if calculation.target_timeseries_external_id:
                    timeseries_external_ids.add(calculation.target_timeseries_external_id)
                for step in calculation.graph.steps:
                    for inp in step.inputs:
                        if inp.type == "ts" and isinstance(inp.value, str):
                            timeseries_external_ids.add(inp.value)
            for event_filter in chart.data.event_filters or []:
                if not event_filter.filters:
                    continue
                # Copy to avoid mutating.
                api_filter = event_filter.filters.copy()

                # Assuming that it is always possible to do this conversion.
                data_to = convert_data_modelling_timestamp(chart.data.date_to)
                date_from = convert_data_modelling_timestamp(chart.data.date_from)
                api_filter["startTime"] = {"max": datetime_to_ms(data_to)}
                api_filter["endTime"] = {"min": datetime_to_ms(date_from)}

                events = self.client.events.list(filter=api_filter, limit=None)
                event_ids_by_chart_external_id[chart.external_id].update(event.id for event in events)

        if timeseries_ids:
            self.client.migration.lookup.time_series(list(timeseries_ids))
        if timeseries_external_ids:
            self.client.migration.lookup.time_series(external_id=list(timeseries_external_ids))
        self._classic_timeseries_ids.clear()
        self._classic_timeseries_external_ids.clear()
        # Retrieve by id and external ID separately. A chart timeseries often has both, and
        # mixing them in one /timeseries/byids call returns 409 conflicting references.
        if timeseries_ids:
            existing_by_id = self.client.timeseries.retrieve(
                [InternalId(id=timeseries_id) for timeseries_id in timeseries_ids],
                ignore_unknown_ids=True,
            )
            self._classic_timeseries_ids.update(timeseries.id for timeseries in existing_by_id)
            self._classic_timeseries_external_ids.update(
                timeseries.external_id for timeseries in existing_by_id if timeseries.external_id
            )
        remaining_external_ids = timeseries_external_ids - self._classic_timeseries_external_ids
        if remaining_external_ids:
            existing_by_external_id = self.client.timeseries.retrieve(
                [ExternalId(external_id=external_id) for external_id in remaining_external_ids],
                ignore_unknown_ids=True,
            )
            self._classic_timeseries_ids.update(timeseries.id for timeseries in existing_by_external_id)
            self._classic_timeseries_external_ids.update(
                timeseries.external_id for timeseries in existing_by_external_id if timeseries.external_id
            )
        if event_ids_by_chart_external_id:
            all_event_ids = list(
                {event_id for event_ids in event_ids_by_chart_external_id.values() for event_id in event_ids}
            )
            # This call will populate the cache for all events, such that we can do efficient lookup later
            # when we do a lookup on one by one event.
            self.client.migration.lookup.events(all_event_ids)
        return event_ids_by_chart_external_id

    def _classic_timeseries_exists(self, timeseries_id: int | None, timeseries_external_id: str | None) -> bool:
        return (timeseries_id is not None and timeseries_id in self._classic_timeseries_ids) or (
            timeseries_external_id is not None and timeseries_external_id in self._classic_timeseries_external_ids
        )

    def _record_unmigrated_timeseries_error(
        self,
        issue: ChartMigrationIssue,
        timeseries_id: int | None,
        timeseries_external_id: str | None,
    ) -> None:
        error = "Chart contains unmigrated timeseries."
        if self._classic_timeseries_exists(timeseries_id, timeseries_external_id) and error not in issue.errors:
            issue.errors.append(error)

    def _map_single_item(
        self, item: ChartResponse, event_ids: set[int]
    ) -> tuple[ChartRequest | None, ChartMigrationIssue]:
        issue = ChartMigrationIssue(chart_external_id=item.external_id, id=item.external_id)

        time_series_collection = item.data.time_series_collection or []
        timeseries_core_collection = self._create_timeseries_core_collection(time_series_collection, issue)
        mapped_monitoring_jobs = self._map_monitoring_jobs(item.monitoring_jobs or [], issue)
        mapped_scheduled_calculations = self._map_scheduled_calculations(item.scheduled_calculations or [], issue)
        if issue.errors:
            return None, issue

        migrated_ts_ui_ids = {core.id for core in timeseries_core_collection if core.id is not None}

        updated_source_collection = self._update_source_collection(
            item.data.source_collection or [], migrated_ts_ui_ids
        )
        updated_threshold_collection = self._update_threshold_collection(
            item.data.threshold_collection or [], migrated_ts_ui_ids
        )
        # WorkflowCollections = Calculations in the UI.
        updated_workflow_collection = self._update_chart_calculation(
            item.data.workflow_collection or [], migrated_ts_ui_ids
        )
        updated_scheduled_calculation_collection = self._update_chart_calculation(
            item.data.scheduled_calculation_collection or [], migrated_ts_ui_ids
        )
        updated_monitoring_job_references = self._update_monitoring_job_references(
            item.data.monitoring_jobs or [], migrated_ts_ui_ids
        )
        updated_activities_collection = self._create_activities_collection(event_ids, issue)

        # We cannot use item.as_request_resource() as we need ot set extra="allow" to include all unknown.
        dumped_response = item.model_dump(
            mode="json",
            by_alias=True,
            exclude_unset=True,
            exclude={
                # We manually remove the outer parameters that are response only
                "created_time",
                "last_updated_time",
                "owner_id",
            },
        )
        mapped_chart = ChartRequest.model_validate(dumped_response, extra="allow", by_alias=True)

        mapped_chart.data.core_timeseries_collection = (
            mapped_chart.data.core_timeseries_collection or []
        ) + timeseries_core_collection
        remaining_classic_timeseries = [
            ts_item for ts_item in time_series_collection if ts_item.id not in migrated_ts_ui_ids
        ]
        mapped_chart.data.time_series_collection = remaining_classic_timeseries or None
        mapped_chart.data.source_collection = updated_source_collection
        if updated_threshold_collection:
            mapped_chart.data.threshold_collection = updated_threshold_collection
        if updated_workflow_collection:
            mapped_chart.data.workflow_collection = updated_workflow_collection
        if item.data.scheduled_calculation_collection is not None:
            mapped_chart.data.scheduled_calculation_collection = updated_scheduled_calculation_collection
        if item.data.monitoring_jobs is not None:
            mapped_chart.data.monitoring_jobs = updated_monitoring_job_references
        if updated_activities_collection:
            mapped_chart.data.activities_collection = updated_activities_collection
            mapped_chart.data.event_filters = None
        if mapped_monitoring_jobs:
            mapped_chart.monitoring_jobs = mapped_monitoring_jobs
        if mapped_scheduled_calculations:
            mapped_chart.scheduled_calculations = mapped_scheduled_calculations
        return mapped_chart, issue

    def _create_timeseries_core_collection(
        self,
        time_series_collection: list[ChartTimeseriesUIElement],
        issue: ChartMigrationIssue,
    ) -> list[ChartCoreTimeseriesUIElement]:
        timeseries_core_collection: list[ChartCoreTimeseriesUIElement] = []
        for ts_item in time_series_collection or []:
            ids: list[InternalId | ExternalId] = []
            if ts_item.ts_external_id:
                ids.append(ExternalId(external_id=ts_item.ts_external_id))
            if ts_item.ts_id:
                ids.append(InternalId(id=ts_item.ts_id))
            node_id, consumer_view_id = self._get_node_id_consumer_view_id(ids)

            if node_id is None:
                if ts_item.ts_id is not None:
                    issue.missing_timeseries_ids.add(ts_item.ts_id)
                elif ts_item.ts_external_id is not None:
                    issue.missing_timeseries_external_ids.add(ts_item.ts_external_id)
                else:
                    issue.missing_timeseries_identifier.add(ts_item.id or "unknown")
                self._record_unmigrated_timeseries_error(issue, ts_item.ts_id, ts_item.ts_external_id)
                continue
            if ts_item.id is None:
                issue.errors.append(f"Missing timeseries id: {ts_item.ts_id!r}")
                continue
            core_timeseries = self._create_new_timeseries_core(ts_item, node_id, consumer_view_id, ts_item.id)
            timeseries_core_collection.append(core_timeseries)
        return timeseries_core_collection

    def _map_monitoring_jobs(
        self, jobs: list[ChartMonitoringJobResponse], issue: ChartMigrationIssue
    ) -> list[ChartMonitoringJobRequest]:
        new_jobs: list[ChartMonitoringJobRequest] = []
        for job in jobs:
            new_job = job.as_request_resource()
            ids: list[InternalId | ExternalId] = []
            if new_job.model.timeseries_id:
                ids.append(InternalId(id=new_job.model.timeseries_id))
            if new_job.model.timeseries_external_id:
                ids.append(ExternalId(external_id=new_job.model.timeseries_external_id))
            node_id, _ = self._get_node_id_consumer_view_id(ids)
            if node_id is None:
                if new_job.model.timeseries_external_id is not None:
                    issue.missing_timeseries_external_ids.add(new_job.model.timeseries_external_id)
                if new_job.model.timeseries_id:
                    issue.missing_timeseries_ids.add(new_job.model.timeseries_id)
                self._record_unmigrated_timeseries_error(
                    issue, new_job.model.timeseries_id, new_job.model.timeseries_external_id
                )
                continue
            new_model = job.model.model_copy(
                update={
                    "timeseries_id": None,
                    "timeseries_external_id": None,
                    "timeseries_instance_id": node_id,
                }
            )
            new_jobs.append(new_job.model_copy(update={"model": new_model}))
        return new_jobs

    def _map_scheduled_calculations(
        self, calculations: list[ChartScheduledCalculationResponse], issue: ChartMigrationIssue
    ) -> list[ChartScheduledCalculationRequest]:
        new_calculations: list[ChartScheduledCalculationRequest] = []
        for calculation in calculations:
            new_calculation = calculation.as_request_resource()
            if new_calculation.target_timeseries_external_id is not None:
                node_id = self.client.migration.lookup.time_series(
                    external_id=new_calculation.target_timeseries_external_id
                )
                if node_id is None:
                    issue.missing_timeseries_external_ids.add(new_calculation.target_timeseries_external_id)
                    self._record_unmigrated_timeseries_error(issue, None, new_calculation.target_timeseries_external_id)
                    continue
                new_calculation.target_timeseries_instance_id = node_id
                new_calculation.target_timeseries_external_id = None
            new_graph = self._map_calculation_graph(calculation.graph, issue)
            if new_graph is not None:
                new_calculation.graph = new_graph
            new_calculations.append(new_calculation)
        return new_calculations

    def _map_calculation_graph(self, graph: CalculationGraph, issue: ChartMigrationIssue) -> CalculationGraph | None:
        has_changed = False
        new_steps: list[CalculationStep] = []
        for step in graph.steps:
            has_changed_step = False
            new_inputs: list[CalculationInput] = []
            for input_ in step.inputs:
                if input_.type != "ts":
                    new_inputs.append(input_)
                    continue
                if isinstance(input_.value, str):
                    external_id = input_.value
                    node_id = self.client.migration.lookup.time_series(external_id=external_id)
                    if node_id is None:
                        issue.missing_timeseries_external_ids.add(external_id)
                        self._record_unmigrated_timeseries_error(issue, None, external_id)
                        new_inputs.append(input_)
                    else:
                        new_inputs.append(input_.model_copy(update={"value": node_id}))
                        has_changed_step = True
                else:
                    new_inputs.append(input_)
            if has_changed_step:
                new_steps.append(step.model_copy(update={"inputs": new_inputs}))
                has_changed = True
            else:
                new_steps.append(step)
        return graph.model_copy(update={"steps": new_steps}) if has_changed else None

    @classmethod
    def _create_new_timeseries_core(
        cls, ts_item: ChartTimeseriesUIElement, node_id: NodeId, consumer_view_id: ViewId | None, element_id: str
    ) -> ChartCoreTimeseriesUIElement:
        # Keep all fields (including unknown ones) except those that only apply to classic timeseries.
        classic_only_fields = set(ChartTimeseriesUIElement.model_fields) - set(
            ChartCoreTimeseriesUIElement.model_fields
        )
        dumped = ts_item.model_dump(mode="json", by_alias=True, exclude_unset=True, exclude=classic_only_fields)
        dumped["nodeReference"] = node_id
        dumped["viewReference"] = consumer_view_id
        dumped["id"] = element_id
        dumped["type"] = "coreTimeseries"
        return ChartCoreTimeseriesUIElement.model_validate(dumped, extra="allow")

    def _get_node_id_consumer_view_id(
        self, ids: Sequence[InternalId | ExternalId]
    ) -> tuple[NodeId | None, ViewId | None]:
        """Look up the node ID and consumer view ID for a given timeseries.

        Args:
            ids: The timeseries item IDs to look up

        Returns:
            A tuple containing the consumer view ID and node ID, or None if not found.
        """
        node_id: NodeId | None = None
        consumer_view_id: ViewId | None = None
        for identifier in ids:
            arg = identifier.dump(camel_case=False)
            node_id = self.client.migration.lookup.time_series(**arg)
            consumer_view_id = self.client.migration.lookup.time_series.consumer_view(**arg)
            if node_id is not None:
                break
        return node_id, consumer_view_id

    def _update_source_collection(
        self, source_collection: list[ChartSource], migrated_ts_ui_ids: set[str]
    ) -> list[ChartSource]:
        new_source_collection: list[ChartSource] = []
        for item in source_collection:
            if item.id in migrated_ts_ui_ids:
                new_source_collection.append(item.model_copy(update={"type": "coreTimeseries"}))
            else:
                new_source_collection.append(item)
        return new_source_collection

    def _update_threshold_collection(
        self, collection: list[ChartThreshold], migrated_ts_ui_ids: set[str]
    ) -> list[ChartThreshold]:
        updated_collection = []
        for threshold in collection:
            if threshold.source_id is not None and threshold.source_id in migrated_ts_ui_ids:
                # We clear out the calls to avoid referencing past timeseries.
                updated_collection.append(threshold.model_copy(update={"calls": []}))
            else:
                updated_collection.append(threshold)
        return updated_collection

    def _update_chart_calculation(
        self, collection: list[_T_ChartCalculation], migrated_ts_ui_ids: set[str]
    ) -> list[_T_ChartCalculation]:
        updated_collection: list[_T_ChartCalculation] = []
        for calculation in collection:
            if calculation.flow is None or calculation.flow.elements is None:
                updated_collection.append(calculation)
                continue
            if new_elements := self._update_flow_elements(calculation.flow.elements, migrated_ts_ui_ids):
                new_flow = calculation.flow.model_copy(update={"elements": new_elements})
                update: dict[str, Any] = {"flow": new_flow}
                if isinstance(calculation, ChartWorkflowUIElement):
                    # We clear out the calls to avoid referencing past timeseries.
                    update["calls"] = []
                updated_collection.append(calculation.model_copy(update=update))
            else:
                updated_collection.append(calculation)
        return updated_collection

    def _update_flow_elements(
        self, elements: list[FlowElement], migrated_ts_ui_ids: set[str]
    ) -> list[FlowElement] | None:
        has_changes = False
        updated_elements: list[FlowElement] = []
        for element in elements:
            if (
                element.data
                and element.data.selected_source_id is not None
                and element.data.selected_source_id in migrated_ts_ui_ids
            ):
                new_data = element.data.model_copy(update={"type": "coreTimeseries"})
                updated_elements.append(element.model_copy(update={"data": new_data}))
                has_changes = True
            else:
                updated_elements.append(element)
        return updated_elements if has_changes else None

    def _update_monitoring_job_references(
        self, references: list[MonitoringJobReference], migrated_ts_ui_ids: set[str]
    ) -> list[MonitoringJobReference]:
        updated: list[MonitoringJobReference] = []
        for ref in references:
            if ref.source_id and ref.source_id in migrated_ts_ui_ids and ref.source_type == "timeseries":
                updated.append(ref.model_copy(update={"source_type": "coreTimeseries"}))
            else:
                updated.append(ref)
        return updated

    def _create_activities_collection(self, event_ids: set[int], issue: ChartMigrationIssue) -> list[ChartActivity]:
        activities: list[ChartActivity] = []
        # Sort to ensure determinism.
        for event_id in sorted(event_ids):
            node_id = self.client.migration.lookup.events(event_id)
            if node_id is None:
                issue.errors.append(f"The event with internal ID {event_id} has not been migrated.")
                continue
            view_id = self.client.migration.lookup.events.consumer_view(event_id)
            activities.append(
                ChartActivity(
                    is_highlighted=False,
                    is_pinned=False,
                    node_reference=node_id,
                    view_reference=view_id or self.DEFAULT_EVENT_VIEW,
                )
            )

        return activities


class CanvasMapper(DataMapper[CanvasSelector, IndustrialCanvasResponse, IndustrialCanvasRequest]):
    # Note sequences are not supported in Canvas, so we do not include them here.
    asset_centric_resource_types = tuple(("asset", "event", "timeseries", "file"))
    DEFAULT_ASSET_VIEW = ViewId(space="cdf_cdm", external_id="CogniteAsset", version="v1")
    DEFAULT_EVENT_VIEW = ViewId(space="cdf_cdm", external_id="CogniteActivity", version="v1")
    DEFAULT_FILE_VIEW = ViewId(space="cdf_cdm", external_id="CogniteFile", version="v1")
    DEFAULT_TIMESERIES_VIEW = ViewId(space="cdf_cdm", external_id="CogniteTimeSeries", version="v1")

    def __init__(self, client: ToolkitClient, dry_run: bool, skip_on_missing_ref: bool = False) -> None:
        super().__init__(client)
        self.dry_run = dry_run
        self.skip_on_missing_ref = skip_on_missing_ref

    def map(self, source: Sequence[DataItem[IndustrialCanvasResponse]]) -> Sequence[DataItem[IndustrialCanvasRequest]]:
        raw_items = [data_item.item for data_item in source]
        file_node_ids = self._populate_cache(raw_items)
        cognite_file_by_id = {file.as_id(): file for file in self.client.cognite_files.retrieve(file_node_ids)}
        output: list[DataItem[IndustrialCanvasRequest]] = []
        log_entries: list[MigrationEntryV2] = []
        canvas_src = "Industrial Canvas"
        canvas_dest = "Industrial Canvas (data modeling)"
        for data_item in source:
            item = data_item.item
            mapped_item, issue = self._map_single_item(item, cognite_file_by_id)
            identifier = item.external_id

            if issue.missing_reference_ids:
                log_entries.append(
                    MigrationEntryV2(
                        id=identifier,
                        label="Missing reference IDs",
                        message=f"Missing {len(issue.missing_reference_ids)} reference(s)",
                        severity=Severity.warning,
                        source=canvas_src,
                        destination=canvas_dest,
                        attributes={str(ref) for ref in issue.missing_reference_ids},
                        attribute_display_name="timeseries/file/event/asset references",
                    )
                )
            if issue.files_missing_content:
                log_entries.append(
                    MigrationEntryV2(
                        id=identifier,
                        label="File missing content",
                        message=f"{len(issue.files_missing_content)} file(s) lack uploaded content",
                        severity=Severity.warning,
                        source=canvas_src,
                        destination=canvas_dest,
                        attributes={str(ref) for ref in issue.files_missing_content},
                        attribute_display_name="file references with missing content",
                    )
                )

            if mapped_item is None:
                log_entries.append(
                    MigrationEntryV2(
                        id=identifier,
                        label="Canvas migration failed",
                        message="Canvas could not be migrated",
                        severity=Severity.failure,
                        source=canvas_src,
                        destination=canvas_dest,
                    )
                )
            else:
                output.append(DataItem(tracking_id=data_item.tracking_id, item=mapped_item))
        if log_entries:
            self.logger.log(log_entries)
        return output

    @property
    def lookup_methods(self) -> dict[str, Callable]:
        return {
            "asset": self.client.migration.lookup.assets,
            "event": self.client.migration.lookup.events,
            "timeseries": self.client.migration.lookup.time_series,
            "file": self.client.migration.lookup.files,
        }

    def _populate_cache(self, source: Sequence[IndustrialCanvasResponse]) -> list[NodeId]:
        """Populate the internal cache with references from the source canvases.

        Note that the consumption views are also cached as part of the timeseries lookup.

        Returns:
            list[NodeId]: A list of node IDs for file references, which are used later for
                to check whether they have content.

        """
        ids_by_type: dict[str, set[int]] = defaultdict(set)
        for canvas in source:
            for ref in canvas.container_references or []:
                if ref.container_reference_type in self.asset_centric_resource_types:
                    ids_by_type[ref.container_reference_type].add(ref.resource_id)
        file_node_ids: list[NodeId] = []
        for resource_type, lookup_method in self.lookup_methods.items():
            ids = ids_by_type.get(resource_type)
            if ids:
                results = lookup_method(list(ids))
                if resource_type == "file":
                    file_node_ids.extend(results.values())
        return file_node_ids

    def _get_node_id(self, resource_id: int, resource_type: str) -> NodeId | None:
        """Look up the node ID for a given resource ID and type."""
        try:
            return self.lookup_methods[resource_type](resource_id)
        except KeyError:
            raise ToolkitValueError(f"Unsupported resource type '{resource_type}' for container reference migration.")

    def _get_consumer_view_id(self, resource_id: int, resource_type: str) -> ViewId:
        """Look up the consumer view ID for a given resource ID and type."""
        lookup_map = {
            "asset": (self.client.migration.lookup.assets.consumer_view, self.DEFAULT_ASSET_VIEW),
            "event": (self.client.migration.lookup.events.consumer_view, self.DEFAULT_EVENT_VIEW),
            "timeseries": (self.client.migration.lookup.time_series.consumer_view, self.DEFAULT_TIMESERIES_VIEW),
            "file": (self.client.migration.lookup.files.consumer_view, self.DEFAULT_FILE_VIEW),
        }
        if lookup_tuple := lookup_map.get(resource_type):
            method, fallback = lookup_tuple
            return method(resource_id) or fallback

        raise ToolkitValueError(f"Unsupported resource type '{resource_type}' for container reference migration.")

    def _map_single_item(
        self, canvas: IndustrialCanvasResponse, cognite_file_by_id: dict[NodeId, CogniteFileResponse]
    ) -> tuple[IndustrialCanvasRequest | None, CanvasMigrationIssue]:
        update = canvas.as_write()
        issue = CanvasMigrationIssue(canvas_external_id=canvas.external_id, canvas_name=canvas.name, id=canvas.name)

        remaining_container_references: list[IndustrialCanvasRequest] = []
        new_fdm_references: list[FdmInstanceContainerReferenceItem] = []
        uuid_generator: dict[str, str] = defaultdict(lambda: str(uuid4()))
        for ref in update.container_references or []:
            if ref.container_reference_type not in self.asset_centric_resource_types:
                remaining_container_references.append(ref)
                continue
            node_id = self._get_node_id(ref.resource_id, ref.container_reference_type)
            if node_id is None:
                issue.missing_reference_ids.append(ref.as_asset_centric_id())
                continue
            if ref.container_reference_type == "file" and node_id in cognite_file_by_id:
                if not cognite_file_by_id[node_id].is_uploaded:
                    issue.files_missing_content.append(node_id)

            consumer_view = self._get_consumer_view_id(ref.resource_id, ref.container_reference_type)
            fdm_ref = self.migrate_container_reference(ref, canvas.external_id, node_id, consumer_view, uuid_generator)
            new_fdm_references.append(fdm_ref)
        if issue.missing_reference_ids and self.skip_on_missing_ref:
            return None, issue

        update.container_references = remaining_container_references
        update.fdm_instance_container_references = (update.fdm_instance_container_references or []) + new_fdm_references
        if not self.dry_run:
            backup = canvas.as_request_resource().create_backup()
            try:
                self.client.canvas.create([backup])
            except CogniteException as e:
                raise ToolkitMigrationError(f"Failed to create backup for canvas '{canvas.name}': {e!s}. ") from e

        # There might annotations or other components that reference the old IDs, so we need to update those as well.
        update = update.replace_ids(uuid_generator)

        return update, issue

    @classmethod
    def migrate_container_reference(
        cls,
        reference: ContainerReferenceItem,
        canvas_external_id: str,
        instance_id: NodeId,
        consumer_view: ViewId,
        uuid_generator: dict[str, str],
    ) -> FdmInstanceContainerReferenceItem:
        """Migrate a single container reference by replacing the asset-centric ID with the data model instance ID."""
        new_id = uuid_generator[reference.id_]
        new_external_id = f"{canvas_external_id}_{new_id}"
        return FdmInstanceContainerReferenceItem(
            external_id=new_external_id,
            id_=new_id,
            container_reference_type="fdmInstance",
            instance_space=instance_id.space,
            instance_external_id=instance_id.external_id,
            view_space=consumer_view.space,
            view_external_id=consumer_view.external_id,
            view_version=consumer_view.version,
            label=reference.label,
            properties_=reference.properties_,
            x=reference.x,
            y=reference.y,
            width=reference.width,
            height=reference.height,
            max_width=reference.max_width,
            max_height=reference.max_height,
        )


class ThreeDMapper(DataMapper[ThreeDSelector, ThreeDModelClassicResponse, ThreeDMigrationRequest]):
    def map(self, source: Sequence[DataItem[ThreeDModelClassicResponse]]) -> Sequence[DataItem[ThreeDMigrationRequest]]:
        raw_items = [data_item.item for data_item in source]
        self._populate_cache(raw_items)
        output: list[DataItem[ThreeDMigrationRequest]] = []
        log_entries: list[MigrationEntryV2] = []
        src_3d = "3D models"
        dest_3d = "3D models (data modeling)"
        for data_item in source:
            item = data_item.item
            mapped_item, issue = self._map_single_item(item)
            identifier = item.name
            if mapped_item is None:
                log_entries.append(
                    MigrationEntryV2(
                        id=identifier,
                        label="3D model migration failed",
                        message="; ".join(issue.error_message)
                        if issue.error_message
                        else "Model could not be migrated",
                        severity=Severity.failure,
                        source=src_3d,
                        destination=dest_3d,
                    )
                )
            elif issue.error_message:
                log_entries.append(
                    MigrationEntryV2(
                        id=identifier,
                        label="3D model migration issue",
                        message="; ".join(issue.error_message),
                        severity=Severity.warning,
                        source=src_3d,
                        destination=dest_3d,
                    )
                )
            if mapped_item is not None:
                output.append(DataItem(tracking_id=data_item.tracking_id, item=mapped_item))
        if log_entries:
            self.logger.log(log_entries)
        return output

    def _populate_cache(self, source: Sequence[ThreeDModelClassicResponse]) -> None:
        dataset_ids: set[int] = set()
        for model in source:
            if model.data_set_id is not None:
                dataset_ids.add(model.data_set_id)
        self.client.migration.space_source.retrieve(list(dataset_ids))

    def _map_single_item(
        self, item: ThreeDModelClassicResponse
    ) -> tuple[ThreeDMigrationRequest | None, ThreeDModelMigrationIssue]:
        issue = ThreeDModelMigrationIssue(model_name=item.name, model_id=item.id, id=item.name)
        instance_space: str | None = None
        last_revision_id: int | None = None
        model_type: Literal["CAD", "PointCloud", "Image360"] | None = None
        if item.data_set_id is None:
            issue.error_message.append("3D model is not associated with any dataset.")
        else:
            space_source = self.client.migration.space_source.retrieve(item.data_set_id)
            if space_source is not None:
                instance_space = space_source.instance_space
        if instance_space is None and item.data_set_id is not None:
            issue.error_message.append(f"Missing instance space for dataset ID {item.data_set_id!r}")
        if item.last_revision_info is None:
            issue.error_message.append("3D model has no revisions.")
        else:
            model_type = self._get_type(item.last_revision_info)
            last_revision_id = item.last_revision_info.revision_id
            if last_revision_id is None:
                issue.error_message.append("3D model's last revision has no revision ID.")

        if model_type is None:
            issue.error_message.append("3D model's last revision has no recognized type.")

        if instance_space is None or last_revision_id is None or model_type is None or issue.has_issues:
            return None, issue

        mapped_request = ThreeDMigrationRequest(
            model_id=item.id,
            type=model_type,
            space=instance_space,
            revision=ThreeDRevisionMigrationRequest(
                space=instance_space,
                type=model_type,
                revision_id=last_revision_id,
                model=InstanceId(
                    instance_id=NodeId(
                        space=instance_space,
                        external_id=f"cog_3d_model_{item.id!s}",
                    )
                ),
            ),
        )
        return mapped_request, issue

    @staticmethod
    def _get_type(revision: RevisionStatus) -> Literal["CAD", "PointCloud", "Image360"] | None:
        types = revision.types or []
        if any("gltf-directory" in t for t in types):
            return "CAD"
        elif any("ept-pointcloud" in t for t in types):
            return "PointCloud"
        else:
            return None


class ThreeDAssetMapper(DataMapper[ThreeDSelector, AssetMappingClassicResponse, AssetMappingDMRequestId]):
    def map(
        self, source: Sequence[DataItem[AssetMappingClassicResponse]]
    ) -> Sequence[DataItem[AssetMappingDMRequestId]]:
        output: list[DataItem[AssetMappingDMRequestId]] = []
        log_entries: list[MigrationEntryV2] = []
        raw_items = [data_item.item for data_item in source]
        self._populate_cache(raw_items)
        src_map = "3D asset mappings"
        dest_map = "3D asset mappings (data modeling)"
        for data_item in source:
            item = data_item.item
            mapped_item, issue = self._map_single_item(item)
            identifier = f"AssetMapping_{item.model_id!s}_{item.revision_id!s}_{item.asset_id!s}"
            if mapped_item is None:
                log_entries.append(
                    MigrationEntryV2(
                        id=identifier,
                        label="Asset mapping migration failed",
                        message="; ".join(issue.error_message)
                        if issue.error_message
                        else "Mapping could not be migrated",
                        severity=Severity.failure,
                        source=src_map,
                        destination=dest_map,
                    )
                )
            elif issue.error_message:
                log_entries.append(
                    MigrationEntryV2(
                        id=identifier,
                        label="Asset mapping migration issue",
                        message="; ".join(issue.error_message),
                        severity=Severity.warning,
                        source=src_map,
                        destination=dest_map,
                    )
                )
            if mapped_item is not None:
                output.append(DataItem(tracking_id=data_item.tracking_id, item=mapped_item))
        if log_entries:
            self.logger.log(log_entries)
        return output

    def _populate_cache(self, source: Sequence[AssetMappingClassicResponse]) -> None:
        asset_ids: set[int] = set()
        for mapping in source:
            if mapping.asset_id is not None:
                asset_ids.add(mapping.asset_id)
        self.client.migration.lookup.assets(list(asset_ids))

    def _map_single_item(
        self, item: AssetMappingClassicResponse
    ) -> tuple[AssetMappingDMRequestId | None, ThreeDModelMigrationIssue]:
        issue = ThreeDModelMigrationIssue(
            model_name=f"AssetMapping_{item.model_id}", model_id=item.model_id, id=f"AssetMapping_{item.model_id}"
        )
        asset_instance_id = item.asset_instance_id
        if item.asset_id and asset_instance_id is None:
            asset_node_id = self.client.migration.lookup.assets(item.asset_id)
            if asset_node_id is None:
                issue.error_message.append(f"Missing asset instance for asset ID {item.asset_id!r}")
                return None, issue
            asset_instance_id = NodeId(space=asset_node_id.space, external_id=asset_node_id.external_id)

        if asset_instance_id is None:
            issue.error_message.append("Neither assetInstanceId nor assetId provided for mapping.")
            return None, issue
        mapped_request = AssetMappingDMRequestId(
            model_id=item.model_id,
            revision_id=item.revision_id,
            node_id=item.node_id,
            asset_instance_id=asset_instance_id,
        )
        return mapped_request, issue


class FDMtoCDMMapper(DataMapper[InstanceSelector, NodeOrEdgeResponse, NodeOrEdgeRequest]):
    """This mapper maps instances to instances accounting for the difference between older data models
    (back when they were called Flexible Data Models) and newer data models (backed by Cognite Core Data Model).

    This means in particular the following:

    - Supports converting edges to direct/reverse direct relations.
    - Supports converting timeseries/files references to direct relation pointing to the CogniteTimeSeries/CogniteFile
        views.

    Args:
        client: The ToolkitClient to use for lookups and caching.
        mappings: A sequence of ViewToViewMappings defining how to map source views to target views and how to convert properties and edges.
        connection_creator: A ConnectionCreator instance to handle the creation of connections
            (edges and direct/reverse direct relations) based on the provided mappings.
        custom_properties_mappings: Optional sequence of ContainerPropertiesMappings defining special cases for mapping container
            properties that cannot be handled by the general ViewToViewMappings.
        custom_instance_mappings: Optional mapping of view IDs to custom DataMappers for handling special cases of
        instance mapping that cannot be handled by the general ViewToViewMappings and ConnectionCreator.

    """

    def __init__(
        self,
        client: ToolkitClient,
        mappings: Sequence[ViewToViewMapping],
        connection_creator: ConnectionCreator,
        custom_properties_mappings: Sequence[CustomContainerPropertiesMapping] | None = None,
        custom_instance_mappings: Mapping[ViewId, DataMapper[InstanceSelector, NodeOrEdgeResponse, NodeOrEdgeRequest]]
        | None = None,
    ) -> None:
        super().__init__(client)
        self._connection_creator = connection_creator
        self._mappings_by_source_view: dict[ViewId, ViewToViewMapping] = {
            mapping.source_view: mapping for mapping in mappings
        }
        self._custom_properties_mapping: dict[ViewId, list[CustomContainerPropertiesMapping]] = defaultdict(list)
        for mapping in custom_properties_mappings or []:
            for view_id in mapping.VIEW_IDS:
                self._custom_properties_mapping[view_id].append(mapping)
        self._custom_instance_mappings = custom_instance_mappings
        # These data structures are used to validate required direct relations, i.e.,
        # direct relation properties that requires that the target has properties in a
        # given container.
        self._constrained_properties_by_view_id: dict[ViewId, dict[str, ContainerId]] = {}
        self._is_existing_by_node_id: dict[NodeId, bool] = {}
        # Set in prepare() so that reported issues can point to the specific source/destination
        # view of the current migration step, instead of a generic "FDM/CDM instances" label.
        self._current_issue_source: str = "FDM instances"
        self.destination_label: str | None = "CDM instances"

    def process_description(self, source_selector: InstanceSelector) -> str:
        destination_view = self._get_destination_view(source_selector)
        if destination_view is None or not isinstance(source_selector, InstanceViewSelector):
            return "Converting"
        message = f"Converting into {source_selector.instance_type}s"
        source_spaces = source_selector.get_instance_spaces()
        if source_spaces:
            destination_spaces = self._connection_creator.get_destination_spaces(source_spaces)
            if len(destination_spaces) == 1:
                message += f" in instance space {destination_spaces[0]}"
            elif len(destination_spaces) > 1:
                message += f" in {len(destination_spaces)} instance spaces"
        message += f" in view {destination_view!s}"
        return message

    def _get_destination_view(self, source_selector: InstanceSelector) -> ViewId | None:
        if not isinstance(source_selector, InstanceViewSelector) or source_selector.view.version is None:
            return None
        source_view = ViewId(
            space=source_selector.view.space,
            external_id=source_selector.view.external_id,
            version=source_selector.view.version,
        )
        mapping = self._mappings_by_source_view.get(source_view)
        return mapping.destination_view if mapping is not None else None

    def prepare(self, source_selector: InstanceSelector) -> None:
        view_ids = set(mapping.source_view for mapping in self._mappings_by_source_view.values()) | set(
            mapping.destination_view for mapping in self._mappings_by_source_view.values()
        )
        views = self.client.views.retrieve(list(view_ids))
        self._connection_creator.update_view_cache(views)
        self._current_issue_source = str(source_selector)
        mapping = None
        if isinstance(source_selector, InstanceViewSelector) and source_selector.view.version is not None:
            selected_view = ViewId(
                space=source_selector.view.space,
                external_id=source_selector.view.external_id,
                version=source_selector.view.version,
            )
            mapping = self._mappings_by_source_view.get(selected_view)
        self.destination_label = str(mapping.destination_view) if mapping is not None else "CDM instances"

    def map(self, source: Sequence[DataItem[NodeOrEdgeResponse]]) -> Sequence[DataItem[NodeOrEdgeRequest]]:
        raw_items = [data_item.item for data_item in source]
        if self._custom_instance_mappings and (
            intersecting_view_ids := (self._get_view_ids(raw_items) & set(self._custom_instance_mappings))
        ):
            if len(intersecting_view_ids) == 1:
                intersection_view_id = next(iter(intersecting_view_ids))
                custom_mapper = self._custom_instance_mappings[intersection_view_id]
                custom_mapper.logger = self.logger
                custom_mapper.dry_run = self.dry_run
                custom_mapped = custom_mapper.map(source)
                if self.dry_run:
                    for data_item in custom_mapped:
                        if isinstance(data_item.item, NodeRequest):
                            self._is_existing_by_node_id[data_item.item.as_id()] = True
                return custom_mapped
            raise NotImplementedError(
                "Bug in Toolkit: There should be at most one intersecting view when using custom mapping of instances."
            )
        self._connection_creator.update_cache(raw_items)
        nodes, other_side_by_edge_type_and_direction_by_source = self._as_nodes_and_edges(raw_items)
        output: list[DataItem[NodeOrEdgeRequest]] = []
        mapped_instances: list[NodeOrEdgeRequest] = []
        issue_by_source_node_id: dict[NodeId, InstanceConversionIssue] = {}
        source_id_by_target_id: dict[NodeId, NodeId] = {}
        target_view_ids: set[ViewId] = set()
        for node in nodes:
            source_node_id = node.as_id()
            try:
                mapped_node, edges, issue = self._map_single_node(
                    node, other_side_by_edge_type_and_direction_by_source[source_node_id]
                )
            except InstanceMappingError as error:
                issue_by_source_node_id[source_node_id] = InstanceConversionIssue(
                    id=str(source_node_id),
                    errors=[str(error)],
                    severity=error.severity,
                )
                continue
            source_id_by_target_id[mapped_node.as_id()] = source_node_id
            if issue.has_issues:
                issue_by_source_node_id[source_node_id] = issue
            target_view_ids.update(
                source_view_id
                for source_view_id in (node.properties or {}).keys()
                if isinstance(source_view_id, ViewId)
            )
            output.append(DataItem(tracking_id=str(node.as_id()), item=mapped_node))
            mapped_instances.append(mapped_node)
            for edge in edges:
                output.append(DataItem(tracking_id=str(node.as_id()), item=edge))
                mapped_instances.append(edge)

        # Post Validation - check that all direct relation with constraints exists.
        self._connection_creator.update_view_cache(view_ids=target_view_ids)
        self._update_existing_node_cache(mapped_instances)
        self._check_existence_of_required_targets(mapped_instances, issue_by_source_node_id, source_id_by_target_id)
        if self.dry_run:
            # In a real run these would be uploaded and visible to subsequent steps' constraint
            # checks. Pre-populate the cache so dry-run output reflects what a real run would do.
            for instance in mapped_instances:
                if isinstance(instance, NodeRequest):
                    self._is_existing_by_node_id[instance.as_id()] = True

        if issue_by_source_node_id:
            self.logger.log(
                [
                    instance_conversion_issue_as_migration_entry(
                        issue, source=self._current_issue_source, destination=self.destination_label or "CDM instances"
                    )
                    for issue in issue_by_source_node_id.values()
                ]
            )
        return output

    def _get_view_ids(self, source: Sequence[NodeOrEdgeResponse]) -> set[ViewId]:
        return {
            view_or_container_id
            for item in source
            for view_or_container_id in (item.properties or {}).keys()
            if isinstance(view_or_container_id, ViewId)
        }

    def _as_nodes_and_edges(
        self, source: Sequence[NodeResponse | EdgeResponse]
    ) -> tuple[
        list[NodeResponse],
        dict[NodeId, dict[EdgeTypeId, list[EdgeOtherSide]]],
    ]:
        nodes: list[NodeResponse] = []
        other_side_by_edge_type_and_direction_by_source: dict[NodeId, dict[EdgeTypeId, list[EdgeOtherSide]]] = (
            defaultdict(lambda: defaultdict(list))
        )
        for item in source:
            if isinstance(item, NodeResponse):
                nodes.append(item)
            elif isinstance(item, EdgeResponse):
                edge_id = item.as_id()
                other_side_by_edge_type_and_direction_by_source[item.start_node][
                    EdgeTypeId(type=item.type, direction="outwards")
                ].append(EdgeOtherSide(edge_id, item.end_node))

                other_side_by_edge_type_and_direction_by_source[item.end_node][
                    EdgeTypeId(type=item.type, direction="inwards")
                ].append(EdgeOtherSide(edge_id, item.start_node))
        return nodes, other_side_by_edge_type_and_direction_by_source

    def _map_single_node(
        self,
        node: NodeResponse,
        other_side_by_edge_type_and_direction: dict[EdgeTypeId, list[EdgeOtherSide]],
    ) -> tuple[NodeRequest, list[EdgeRequest], InstanceConversionIssue]:
        new_id = self._connection_creator.map_instance(node.as_id())
        sources, new_edges, issue = self._create_instance_data(new_id, node, other_side_by_edge_type_and_direction)

        return (
            NodeRequest(space=new_id.space, external_id=new_id.external_id, sources=sources or None),
            new_edges,
            issue,
        )

    def _create_instance_data(
        self,
        new_id: NodeId,
        node: NodeResponse,
        other_side_by_edge_type_and_direction: dict[EdgeTypeId, list[EdgeOtherSide]],
    ) -> tuple[list[InstanceSource], list[EdgeRequest], InstanceConversionIssue]:
        sources: list[InstanceSource] = []
        new_edges: list[EdgeRequest] = []
        # Issue id must reference the source node so it matches what the downloader registered
        # with the migration logger (the destination NodeId would not be in the registry).
        issue = InstanceConversionIssue(id=str(node.as_id()))
        for view_or_container_id, source_properties in (node.properties or {}).items():
            if not (context := self._create_context(view_or_container_id, issue, node.as_id(), new_id)):
                continue

            source_properties.update(
                {
                    "node.createdTime": node.created_time,
                    "node.lastUpdatedTime": node.last_updated_time,
                    "node.version": node.version,
                }
            )
            special_properties: dict[str, JsonValue | NodeId | list[NodeId]] = {}
            if context.mapping.source_view in self._custom_properties_mapping:
                for custom_mapper in self._custom_properties_mapping[context.mapping.source_view]:
                    special_results = custom_mapper.convert(source_properties, context)
                    issue.errors.extend(special_results.errors)
                    new_edges.extend(special_results.edges)
                    special_properties.update(special_results.container_properties)

            container_results = convert_container_properties(source_properties, context)
            edge_results = convert_edges(other_side_by_edge_type_and_direction, context)
            issue.errors.extend(container_results.errors)
            issue.errors.extend(edge_results.errors)
            new_edges.extend(container_results.edges)
            new_edges.extend(edge_results.edges)

            if overwritten := set(container_results.container_properties) & set(edge_results.container_properties):
                issue.errors.append(
                    f"Conflicting mapping. When converting container properties and edge for view "
                    f"'{context.mapping.source_view}' on node '{node.as_id()}' there were conflicting"
                    " destination properties. The properties from the edge will be prioritized for the "
                    f"conflicting properties: {humanize_collection(overwritten)}"
                )

            created_container_properties = {
                **container_results.container_properties,
                **edge_results.container_properties,
                # We overwrite the special properties.
                **special_properties,
            }

            if created_container_properties:
                sources.append(
                    InstanceSource(source=context.mapping.destination_view, properties=created_container_properties)
                )

        return sources, new_edges, issue

    def _create_context(
        self,
        view_or_container_id: ViewId | ContainerId,
        issue: InstanceConversionIssue,
        source_id: NodeId,
        new_id: NodeId,
    ) -> ConversionContext | None:
        if not isinstance(view_or_container_id, ViewId):
            issue.errors.append(
                f"Migration of ContainerReferenced properties is not supported. Found property with non-view ID '{view_or_container_id}' on node '{source_id}'."
            )
            return None
        mapping = self._mappings_by_source_view.get(view_or_container_id)
        if mapping is None:
            issue.errors.append(f"No mapping found for view '{view_or_container_id}'")
            return None
        destination_view = self._connection_creator.view_by_id.get(mapping.destination_view)
        if destination_view is None:
            issue.errors.append(
                f"Invalid mapping {mapping.external_id}': destination view {mapping.destination_view} not found."
            )
            return None
        if view_or_container_id not in self._connection_creator.view_by_id:
            issue.errors.append(
                f"View '{view_or_container_id}' not found in source data. This likely indicates that the view is missing from the cache. Did you forget to call .prepare()?"
            )
            return None

        return ConversionContext(
            mapping=mapping,
            destination_properties=destination_view.properties,
            connection_creator=self._connection_creator,
            source_view_id=view_or_container_id,
            new_id=new_id,
        )

    def _update_existing_node_cache(self, mapped_instances: Sequence[NodeOrEdgeRequest | EdgeRequest | None]) -> None:
        """Updates the existing nodes cache for all direct relations properties that have
        constraints on the target node.
        """
        to_check: list[NodeId] = []
        for _, direct_relation_property_ids, source in self._iterate_constrained_direct_relation_properties(
            mapped_instances
        ):
            if source.properties is None:
                continue
            for prop_id in direct_relation_property_ids.keys():
                value = source.properties[prop_id]
                if isinstance(value, NodeId):
                    to_check.append(value)
                elif isinstance(value, list):
                    to_check.extend([node_id for node_id in value if isinstance(node_id, NodeId)])

        missing_in_cache = set(to_check) - set(self._is_existing_by_node_id.keys())
        if missing_in_cache:
            existing_node_ids = {node.as_id() for node in self.client.instances.retrieve(list(missing_in_cache))}
            for node_id in missing_in_cache:
                self._is_existing_by_node_id[node_id] = node_id in existing_node_ids

    def _check_existence_of_required_targets(
        self,
        mapped_instances: Sequence[NodeRequest | EdgeRequest | None],
        issue_by_source_node_id: dict[NodeId, InstanceConversionIssue],
        source_id_by_target_id: dict[NodeId, NodeId],
    ) -> None:
        """This method removes all direct relations property values that have a container constraint
        where the target node does not exist, and adds an issue to the source node for each removed relation.

        Context: A direct relation can have a constraint that requires the target node to have properties in a given
        container. If the target node does not exist, we cannot auto-create it as we do not know how to
        populate the required container. This means the POST /models/instances endpoint will reject the creation
        of this node. To avoid that, this method removes all targets of direct relation properties
        with a constraint and logs the error.

        Note: This method removes all targets that are guaranteed to cause ingestion to fail. However,
        even if the target node exists, it can still cause ingestion to fail. The reason is that we do check
        that existing nodes have properties in the given container. There is no efficient way of checking
        this with the DMS API as you cannot retrieve node with properties in a given container only given view.

        Args:
            mapped_instances: Iterable of NodeOrEdgeRequest or EdgeRequest or None. CAVEAT: The node request are
                mutated by this function
            issue_by_node_id: The issues by node id. CAVEAT: The collection is mutated if any property value
                is removed.
        """

        for (
            target_node_id,
            direct_relation_property_ids,
            source,
        ) in self._iterate_constrained_direct_relation_properties(mapped_instances):
            if source.properties is None:
                continue
            source_node_id = source_id_by_target_id.get(target_node_id, target_node_id)
            for prop_id, required_container in direct_relation_property_ids.items():
                value = source.properties[prop_id]
                if isinstance(value, NodeId) and not self._is_existing_by_node_id.get(value, False):
                    message = f"Cannot create direct relation to {value!s}. The node does not exist and requires to have properties in the {required_container!s} container."
                    if source_node_id not in issue_by_source_node_id:
                        issue_by_source_node_id[source_node_id] = InstanceConversionIssue(
                            id=str(source_node_id), errors=[message]
                        )
                    else:
                        issue_by_source_node_id[source_node_id].errors.append(message)
                    del source.properties[prop_id]
                elif isinstance(value, list):
                    keep: list[NodeId | JsonValue] = []
                    missing_node_ids: set[NodeId] = set()
                    for target_id in value:
                        if not isinstance(target_id, NodeId):
                            # Should never happen as we know we have a direct relation, but
                            # default to not modify
                            keep.append(target_id)
                            continue
                        if self._is_existing_by_node_id.get(target_id, False):
                            keep.append(target_id)
                        else:
                            missing_node_ids.add(target_id)
                    if missing_node_ids:
                        error = f"Cannot create direct relations to {humanize_collection(missing_node_ids)}. These nodes does not exist and requires to have properties in the {required_container!s} container."
                        if source_node_id not in issue_by_source_node_id:
                            issue_by_source_node_id[source_node_id] = InstanceConversionIssue(
                                id=str(source_node_id), errors=[error]
                            )
                        else:
                            issue_by_source_node_id[source_node_id].errors.append(error)
                    source.properties[prop_id] = cast(Any, keep)

    def _iterate_constrained_direct_relation_properties(
        self, instances: Sequence[NodeOrEdgeRequest | EdgeRequest | None]
    ) -> Iterable[tuple[NodeId, dict[str, ContainerId], InstanceSource]]:
        for node in instances:
            if node is None or isinstance(node, EdgeRequest):
                # We assume edges do not have direct relations.
                continue
            for source in node.sources or []:
                if source.properties is None or not isinstance(source.source, ViewId):
                    continue
                if source.source not in self._constrained_properties_by_view_id:
                    view = self._connection_creator.view_by_id.get(source.source)
                    if view is None:
                        # Location-split nodes also write InstanceSpaceRelocationSource, which is not a mapped view
                        # and is never loaded into view_by_id.
                        self._constrained_properties_by_view_id[source.source] = {}
                        continue
                    self._constrained_properties_by_view_id[source.source] = {
                        prop_id: prop.type.container
                        for prop_id, prop in view.properties.items()
                        if isinstance(prop, ViewCorePropertyResponse)
                        and isinstance(prop.type, DirectNodeRelation)
                        # When the container is set on a DirectNodeRelation property, this means it requires
                        # that the target has properties in that container.
                        and prop.type.container is not None
                    }
                if property_ids := (
                    set(self._constrained_properties_by_view_id[source.source]).intersection(
                        set(source.properties.keys())
                    )
                ):
                    constraint_by_prop_id = {
                        prop_id: self._constrained_properties_by_view_id[source.source][prop_id]
                        for prop_id in property_ids
                    }
                    yield node.as_id(), constraint_by_prop_id, source


class LocationSplitFDMtoCDMMapper(FDMtoCDMMapper):
    """FDMtoCDMMapper that assigns each node a per-location target space and tags it with its legacy space.

    App-data views are hardcoded. Pass ``source_views`` (activity / operation / notification) for APM_SourceData.
    """

    def __init__(
        self,
        client: ToolkitClient,
        mappings: Sequence[ViewToViewMapping],
        connection_creator: ConnectionCreator,
        instance_id_mapper: LocationSplitInstanceIdMapper,
        target_by_root_asset: Mapping[str, str],
        *,
        source_views: Mapping[str, ViewId] | None = None,
        custom_properties_mappings: Sequence[CustomContainerPropertiesMapping] | None = None,
        custom_instance_mappings: Mapping[ViewId, DataMapper[InstanceSelector, NodeOrEdgeResponse, NodeOrEdgeRequest]]
        | None = None,
    ) -> None:
        super().__init__(
            client,
            mappings,
            connection_creator,
            custom_properties_mappings=custom_properties_mappings,
            custom_instance_mappings=custom_instance_mappings,
        )
        self._instance_id_mapper = instance_id_mapper
        self._target_by_root_asset = target_by_root_asset
        self._source_views = dict(source_views) if source_views is not None else None
        self._notification_resolver: AssetExternalIdTargetSpaceResolver | None = None
        if self._source_views is None:
            self._parent_property_by_view: Mapping[ViewId, str] = APP_DATA_PARENT_PROPERTY_BY_VIEW
        else:
            self._parent_property_by_view = {self._source_views["operation"]: "parentActivityId"}
            self._notification_resolver = AssetExternalIdTargetSpaceResolver(
                client,
                self._source_views["notification"],
                "assetExternalId",
                target_by_root_asset,
            )

    def map(self, source: Sequence[DataItem[NodeOrEdgeResponse]]) -> Sequence[DataItem[NodeOrEdgeRequest]]:
        source_views = self._source_views
        resolver = self._notification_resolver
        if source_views is not None and resolver is not None:
            notification_view = source_views["notification"]
            matching_nodes = [
                data_item.item
                for data_item in source
                if isinstance(data_item.item, NodeResponse) and notification_view in (data_item.item.properties or {})
            ]
            if matching_nodes:
                resolver.prepare_page(matching_nodes)
        self._instance_id_mapper.prefetch(self._relocation_tag_candidates(source))
        return list(super().map(source))

    def _relocation_tag_candidates(self, source: Sequence[DataItem[NodeOrEdgeResponse]]) -> list[str]:
        parent_property_by_view = self._parent_property_by_view
        candidates: list[str] = []
        for data_item in source:
            item = data_item.item
            if isinstance(item, NodeResponse):
                properties = item.properties or {}
                for view_id, parent_property in parent_property_by_view.items():
                    if view_id in properties:
                        parent_external_id = as_external_id(get_view_property(item, view_id, parent_property))
                        if parent_external_id is not None:
                            candidates.append(parent_external_id)
            elif isinstance(item, EdgeResponse) and item.type in APP_DATA_PARENT_EDGE_TYPES:
                candidates.append(item.start_node.external_id)

            if isinstance(item, EdgeResponse):
                if item.start_node.space == self._instance_id_mapper.source_space:
                    candidates.append(item.start_node.external_id)
                if item.end_node.space == self._instance_id_mapper.source_space:
                    candidates.append(item.end_node.external_id)
        return candidates

    def _map_single_node(
        self,
        node: NodeResponse,
        other_side_by_edge_type_and_direction: dict[EdgeTypeId, list[EdgeOtherSide]],
    ) -> tuple[NodeRequest, list[EdgeRequest], InstanceConversionIssue]:
        target_space = self._instance_id_mapper.get_registered_target_space(node.external_id)
        if target_space is None:
            target_space = self._resolve_target_space(node, other_side_by_edge_type_and_direction)
        self._instance_id_mapper.register(node.external_id, target_space)
        self._register_solution_tag_references(node, target_space)
        mapped_node, new_edges, issue = super()._map_single_node(node, other_side_by_edge_type_and_direction)
        if self.dry_run:
            return mapped_node, new_edges, issue
        return self._attach_relocation_source(mapped_node, node.space), new_edges, issue

    def _register_solution_tag_references(self, node: NodeResponse, target_space: str) -> None:
        """Point this node's solutionTags at the copy of each tag in ``target_space``."""
        for properties in (node.properties or {}).values():
            if not isinstance(properties, dict):
                continue
            value = properties.get("solutionTags")
            if not isinstance(value, list):
                continue
            for item in value:
                external_id = as_external_id(item)
                if external_id is not None:
                    self._instance_id_mapper.register(external_id, target_space)

    @staticmethod
    def _attach_relocation_source(mapped_node: NodeRequest, source_space: str) -> NodeRequest:
        if mapped_node.sources is None:
            mapped_node.sources = []
        mapped_node.sources.append(
            InstanceSource(
                source=INSTANCE_SPACE_RELOCATION_SOURCE_VIEW_ID,
                properties={"sourceSpace": source_space},
            )
        )
        return mapped_node

    def _resolve_target_space(
        self,
        node: NodeResponse,
        other_side_by_edge_type_and_direction: Mapping[EdgeTypeId, Sequence[EdgeOtherSide]],
    ) -> str:
        properties = node.properties or {}
        if self._source_views is None:
            for view_id in APP_DATA_ROOT_LOCATION_VIEWS:
                if view_id in properties:
                    return self._target_space_from_root_location(node, view_id)
            for view_id, parent_edge in APP_DATA_PARENT_EDGE_BY_VIEW.items():
                if view_id in properties:
                    return self._target_space_from_parent_edge(node, parent_edge, other_side_by_edge_type_and_direction)
            for view_id, parent_property in APP_DATA_PARENT_PROPERTY_BY_VIEW.items():
                if view_id in properties:
                    return self._target_space_from_parent_property(node, view_id, parent_property)
        else:
            activity_view = self._source_views["activity"]
            operation_view = self._source_views["operation"]
            if activity_view in properties:
                return self._target_space_from_root_location(node, activity_view)
            if operation_view in properties:
                return self._target_space_from_parent_property(node, operation_view, "parentActivityId")
            if self._notification_resolver is not None and self._source_views["notification"] in properties:
                return self._notification_resolver.resolve(node)
        raise RuntimeError(f"Bug in Toolkit: no location-split resolver configured for node {node.as_id()}.")

    def _target_space_from_root_location(self, node: NodeResponse, view_id: ViewId) -> str:
        node_label = f"{view_id.external_id} {node.as_id()!s}"
        root_location = as_external_id(get_view_property(node, view_id, "rootLocation"))
        if root_location is None:
            raise TargetSpaceResolutionError(
                f"{node_label} is missing rootLocation.",
                severity=Severity.failure,
            )
        target_space = self._target_by_root_asset.get(root_location)
        if target_space is None:
            raise TargetSpaceResolutionError(
                f"{node_label} has rootLocation {root_location!r} which has no CDM target space among "
                f"{humanize_collection(self._target_by_root_asset) or 'none'}.",
                severity=Severity.failure,
            )
        return target_space

    @staticmethod
    def _humanize_ids(ids: Iterable[str], max_items: int = 10) -> str:
        """Lists the given IDs, truncating the list if it is very long."""
        sorted_ids = sorted(set(ids))
        if len(sorted_ids) <= max_items:
            return humanize_collection(sorted_ids, sort=False)
        shown = humanize_collection(sorted_ids[:max_items], sort=False)
        return f"{shown} and {len(sorted_ids) - max_items} more"

    def _target_space_from_parent_edge(
        self,
        node: NodeResponse,
        parent_edge_type: EdgeTypeId,
        other_side_by_edge_type_and_direction: Mapping[EdgeTypeId, Sequence[EdgeOtherSide]],
    ) -> str:
        node_label = f"{node.as_id()!s}"
        edge_type_name = parent_edge_type.type.external_id
        parents = list(other_side_by_edge_type_and_direction.get(parent_edge_type, []))
        if not parents:
            raise TargetSpaceResolutionError(
                f"{node_label} has no inbound {edge_type_name!r} edge to a parent.",
                severity=Severity.failure,
            )
        parent_ids_by_target_space: dict[str, list[str]] = defaultdict(list)
        unresolved_parent_ids: list[str] = []
        for parent in parents:
            parent_external_id = parent.other_side.external_id
            target_space = self._instance_id_mapper.resolve_target_space(parent_external_id)
            if target_space is None:
                unresolved_parent_ids.append(parent_external_id)
            else:
                parent_ids_by_target_space[target_space].append(parent_external_id)
        if not parent_ids_by_target_space:
            raise TargetSpaceResolutionError(
                f"{node_label}: parent(s) {self._humanize_ids(unresolved_parent_ids)} via {edge_type_name!r} "
                "could not be assigned to a target space. Check that these parents exist and have a "
                "rootLocation with a configured CDM target space.",
                severity=Severity.failure,
            )
        if len(parent_ids_by_target_space) > 1:
            details = "; ".join(
                f"{space}: {self._humanize_ids(ids)}" for space, ids in sorted(parent_ids_by_target_space.items())
            )
            raise TargetSpaceResolutionError(
                f"{node_label}: parents via {edge_type_name!r} disagree on target space ({details}).",
                severity=Severity.failure,
            )
        return next(iter(parent_ids_by_target_space))

    def _target_space_from_parent_property(self, node: NodeResponse, view_id: ViewId, parent_property: str) -> str:
        node_label = f"{view_id.external_id} {node.as_id()!s}"
        parent_external_id = as_external_id(get_view_property(node, view_id, parent_property))
        if parent_external_id is None:
            raise TargetSpaceResolutionError(
                f"{node_label} is missing {parent_property}.",
                severity=Severity.failure,
            )
        target_space = self._instance_id_mapper.resolve_target_space(parent_external_id)
        if target_space is None:
            raise TargetSpaceResolutionError(
                f"{node_label}: parent {parent_external_id!r} via {parent_property} could not be assigned to a "
                "target space. Check that the parent exists and has a rootLocation with a configured CDM "
                "target space.",
                severity=Severity.failure,
            )
        return target_space


class InFieldLegacyToCDMScheduleMapper(DataMapper[InstanceSelector, NodeOrEdgeResponse, NodeOrEdgeRequest]):
    """This is a custom case for mapping InField legacy to InField on CDM.

    In legacy, the schedules are modeled with edge connections as follows:

    Template -> TemplateItem -> Schedule.

    This leads to lots of duplicated schedules as it is often just two unique schedules for each template.

    In the new CDM based model, the schedule is connected to the template and template item with direct relations
    instead of edges.

    Template <- Schedule.template
    TemplateItems <- Schedule.templateItems (many).

    This mapper assumes that the sequence of NodeOrEdgeResponses are all schedules connected to a single template,
    along with all the edges between the template and template items, as well as the template items and schedules.
    Note there should be no template or template items in the source, only schedules and edges.

    The mapper will then find all duplicated schedules based on their properties and use the edges to determine
    which direct relations to add to the single unique schedule that is created for each set of duplicated schedules.

    """

    SCHEDULE_VIEW = ViewId(space="cdf_apm", external_id="Schedule", version="v4")
    TEMPLATE_VIEW = ViewId(space="cdf_apm", external_id="Template", version="v8")
    TEMPLATE_EDGE_TYPE = NodeId(space="cdf_apm", external_id="referenceTemplateItems")
    TEMPLATE_ITEM_EDGE_TYPE = NodeId(space="cdf_apm", external_id="referenceSchedules")
    UNIQUE_SCHEDULE_PROPERTIES: ClassVar[tuple[str, ...]] = (
        "until",
        "byMonth",
        "byDay",
        "interval",
        "freq",
        "exceptionDates",
        "timezone",
        "startTime",
        "endTime",
    )

    def __init__(
        self,
        client: ToolkitClient,
        connection_creator: ConnectionCreator,
        mapping: ViewToViewMapping,
        location_split_id_mapper: LocationSplitInstanceIdMapper | None = None,
    ) -> None:
        super().__init__(client)
        self._connection_creator = connection_creator
        self._mapping = mapping
        self._location_split_id_mapper = location_split_id_mapper
        if self._mapping.source_view != self.SCHEDULE_VIEW:
            raise ValueError(
                f"Invalid mapping for InFieldLegacyToCDMScheduleMapper. Expected source view {self.SCHEDULE_VIEW}, got {self._mapping.source_view}"
            )

    def prepare(self, source_selector: InstanceSelector) -> None:
        # We need to have the view cache ready to be able to create the direct relations.
        retrieved = self.client.views.retrieve([self._mapping.destination_view])
        self._connection_creator.update_view_cache(retrieved)

    def map(self, source: Sequence[DataItem[NodeOrEdgeResponse]]) -> Sequence[DataItem[NodeOrEdgeRequest]]:
        raw_items = [data_item.item for data_item in source]
        schedules, template_edges, template_id_edges, issues = self._as_schedules_and_edges(raw_items)
        output: list[DataItem[NodeOrEdgeRequest]] = []
        for duplicated_schedules in schedules.values():
            # Sort for deterministic output.
            duplicated_schedules.sort(key=lambda item: item.external_id)
            mapped_item, issue = self._create_single_schedule(duplicated_schedules, template_edges, template_id_edges)
            if issue.has_issues:
                issues.append(issue)
            elif mapped_item is None:
                issues.append(issue)
            if mapped_item is not None:
                output.append(DataItem(tracking_id=str(mapped_item.as_id()), item=mapped_item))
        if issues:
            self.logger.log(
                [
                    instance_conversion_issue_as_migration_entry(
                        issue, source="InField schedules (legacy)", destination="InField schedules (CDM)"
                    )
                    for issue in issues
                ]
            )
        return output

    def _as_schedules_and_edges(
        self, source: Sequence[NodeOrEdgeResponse]
    ) -> tuple[
        dict[str, list[NodeResponse]],
        dict[NodeId, list[EdgeOtherSide]],
        dict[NodeId, list[EdgeOtherSide]],
        list[InstanceConversionIssue],
    ]:
        schedules: dict[str, list[NodeResponse]] = defaultdict(list)
        template_edges_by_item_id: dict[NodeId, list[EdgeOtherSide]] = defaultdict(list)
        template_item_edges_by_schedule_id: dict[NodeId, list[EdgeOtherSide]] = defaultdict(list)
        issues: list[InstanceConversionIssue] = []
        for item in source:
            if isinstance(item, NodeResponse):
                item_properties = item.properties or {}
                if schedule_properties := item_properties.get(self.SCHEDULE_VIEW):
                    schedule_hash = self._calculate_schedule_hash(schedule_properties)
                    schedules[schedule_hash].append(item)
                elif self.TEMPLATE_VIEW in item_properties:
                    # The template nodes are included to do pagination correctly (one page per template),
                    # but we do not need the templates, so we can safely ignore them.
                    continue
                else:
                    issues.append(
                        InstanceConversionIssue(
                            id=str(item.as_id()),
                            errors=[
                                f"Unexpected node with ID {item.as_id()} found in source that does not have the Schedule view."
                            ],
                        )
                    )
            elif isinstance(item, EdgeResponse):
                if item.type == self.TEMPLATE_EDGE_TYPE:
                    template_edges_by_item_id[item.end_node].append(
                        EdgeOtherSide(edge_id=item.as_id(), other_side=item.start_node)
                    )
                elif item.type == self.TEMPLATE_ITEM_EDGE_TYPE:
                    template_item_edges_by_schedule_id[item.end_node].append(
                        EdgeOtherSide(edge_id=item.as_id(), other_side=item.start_node)
                    )
                else:
                    issues.append(
                        InstanceConversionIssue(
                            id=str(item.as_id()),
                            errors=[
                                f"Unexpected edge with ID {item.as_id()} and type {item.type} found in source. Expected edge types are {self.TEMPLATE_EDGE_TYPE} and {self.TEMPLATE_ITEM_EDGE_TYPE}."
                            ],
                        )
                    )
        if (location_split_id_mapper := self._location_split_id_mapper) is not None:
            location_split_issue = self._register_location_split_schedules(
                location_split_id_mapper,
                [node for group in schedules.values() for node in group],
                template_edges_by_item_id,
                template_item_edges_by_schedule_id,
            )
            if location_split_issue is not None:
                return {}, {}, {}, [location_split_issue]
        return schedules, template_edges_by_item_id, template_item_edges_by_schedule_id, issues

    def _resolve_schedule_template(
        self,
        schedule_id: NodeId,
        template_edges_by_item_id: dict[NodeId, list[EdgeOtherSide]],
        template_item_edges_by_schedule_id: dict[NodeId, list[EdgeOtherSide]],
    ) -> NodeId | None:
        """Finds the Template a schedule belongs to by following Schedule -> TemplateItem -> Template edges.

        In normal InField usage, a Schedule node is only ever referenced by TemplateItems on a single
        Template. If that is somehow not the case (e.g. data written outside the app), we deterministically
        pick one template and rely on the caller to have logged/flagged the ambiguity if relevant.
        """
        templates = {
            template_edge.other_side
            for item_edge in template_item_edges_by_schedule_id.get(schedule_id, [])
            for template_edge in template_edges_by_item_id.get(item_edge.other_side, [])
        }
        if not templates:
            return None
        return min(templates, key=str)

    def _register_location_split_schedules(
        self,
        location_split_id_mapper: LocationSplitInstanceIdMapper,
        schedule_nodes: list[NodeResponse],
        template_edges_by_item_id: dict[NodeId, list[EdgeOtherSide]],
        template_item_edges_by_schedule_id: dict[NodeId, list[EdgeOtherSide]],
    ) -> InstanceConversionIssue | None:
        template_id_by_schedule_id: dict[NodeId, NodeId] = {}
        referenced_item_external_ids: set[str] = set()
        for schedule in schedule_nodes:
            template_id = self._resolve_schedule_template(
                schedule.as_id(), template_edges_by_item_id, template_item_edges_by_schedule_id
            )
            if template_id is None:
                return InstanceConversionIssue(
                    id="schedules-page",
                    errors=[
                        f"Could not resolve target space for schedule {schedule.as_id()}: no owning Template found."
                    ],
                    severity=Severity.failure,
                )
            template_id_by_schedule_id[schedule.as_id()] = template_id
            referenced_item_external_ids.update(
                item_edge.other_side.external_id
                for item_edge in template_item_edges_by_schedule_id.get(schedule.as_id(), [])
            )
        location_split_id_mapper.prefetch(
            [template_id.external_id for template_id in template_id_by_schedule_id.values()]
            + list(referenced_item_external_ids)
        )
        for schedule in schedule_nodes:
            template_id = template_id_by_schedule_id[schedule.as_id()]
            target_space = location_split_id_mapper.resolve_target_space(template_id.external_id)
            if target_space is None:
                return InstanceConversionIssue(
                    id="schedules-page",
                    errors=[
                        f"Could not resolve target space for schedules under Template {template_id}: "
                        "the Template has not been resolved to a target space."
                    ],
                    severity=Severity.failure,
                )
            location_split_id_mapper.register(schedule.external_id, target_space)
        return None

    def _calculate_schedule_hash(self, properties: dict[str, JsonValue | NodeId | list[NodeId]]) -> str:
        relevant_properties: dict[str, Any] = {}
        for key in self.UNIQUE_SCHEDULE_PROPERTIES:
            value = properties.get(key)
            if isinstance(value, list):
                relevant_properties[key] = sorted([str(item) for item in value])
            else:
                relevant_properties[key] = str(value)
        return calculate_hash(json.dumps(relevant_properties, sort_keys=True), shorten=True)

    def _create_single_schedule(
        self,
        duplicated_schedules: list[NodeResponse],
        template_edges_by_item_id: dict[NodeId, list[EdgeOtherSide]],
        template_item_edges_by_schedule_id: dict[NodeId, list[EdgeOtherSide]],
    ) -> tuple[NodeOrEdgeRequest | None, InstanceConversionIssue]:
        if not duplicated_schedules:
            raise ValueError("At least one schedule is required to create a schedule mapping.")
        first = duplicated_schedules[0]
        issue = InstanceConversionIssue(id=str(first.as_id()))
        try:
            new_id = self._connection_creator.map_instance(first.as_id())
        except InstanceMappingError as error:
            issue.errors.append(str(error))
            return None, issue
        if self._mapping.destination_view not in self._connection_creator.view_by_id:
            issue.errors.append(
                f"Destination view '{self._mapping.destination_view}' not found in view cache. This likely indicates that the view is missing from the cache. Did you forget to call .prepare()?"
            )
            return None, issue
        destination_view = self._connection_creator.view_by_id[self._mapping.destination_view]
        source_properties = (first.properties or {}).get(self.SCHEDULE_VIEW, {})

        context = ConversionContext(
            mapping=self._mapping,
            destination_properties=destination_view.properties,
            connection_creator=self._connection_creator,
            source_view_id=self._mapping.source_view,
            new_id=new_id,
        )
        result = convert_container_properties(source_properties, context)
        created_properties = result.container_properties

        template_edges, template_item_edges = self._find_schedule_edges(
            duplicated_schedules, template_edges_by_item_id, template_item_edges_by_schedule_id
        )
        template_and_template_item_properties = self._create_template_relations(
            template_edges, template_item_edges, destination_view.properties, issue
        )
        created_properties.update(template_and_template_item_properties)
        special_properties = InFieldUserMapping().convert(source_properties, context)
        issue.errors.extend(special_properties.errors)
        created_properties.update(special_properties.container_properties)

        mapped_item = NodeRequest(
            space=new_id.space,
            external_id=new_id.external_id,
            sources=[InstanceSource(source=self._mapping.destination_view, properties=created_properties)],
        )
        if self._location_split_id_mapper is not None and not self.dry_run:
            mapped_item = LocationSplitFDMtoCDMMapper._attach_relocation_source(mapped_item, first.space)
        return mapped_item, issue

    def _find_schedule_edges(
        self,
        duplicated_schedules: list[NodeResponse],
        template_edges_by_item_id: dict[NodeId, list[EdgeOtherSide]],
        template_item_edges_by_schedule_id: dict[NodeId, list[EdgeOtherSide]],
    ) -> tuple[list[EdgeOtherSide], list[EdgeOtherSide]]:
        template_item_edges: list[EdgeOtherSide] = []
        template_edges: list[EdgeOtherSide] = []
        for schedule in duplicated_schedules:
            for template_item_edge in template_item_edges_by_schedule_id.get(schedule.as_id(), []):
                template_item_edges.append(template_item_edge)
                for template_edge in template_edges_by_item_id.get(template_item_edge.other_side, []):
                    template_edges.append(template_edge)
        # Deduplicate by target: multiple edges to the same template/template item is expected
        # and not a real conversion ambiguity.
        deduped_template_edges = list({edge.other_side: edge for edge in template_edges}.values())
        deduped_template_item_edges = list({edge.other_side: edge for edge in template_item_edges}.values())
        return deduped_template_edges, deduped_template_item_edges

    def _create_template_relations(
        self,
        template_edges: list[EdgeOtherSide],
        template_item_edges: list[EdgeOtherSide],
        destination_properties: dict[str, ViewResponseProperty],
        issue: InstanceConversionIssue,
    ) -> dict[str, JsonValue | NodeId | list[NodeId]]:
        created_properties: dict[str, JsonValue | NodeId | list[NodeId]] = {}
        if template_relation := self._create_direct_relation(
            template_edges,
            "template",
            destination_properties,
            EdgeTypeId(type=self.TEMPLATE_EDGE_TYPE, direction="inwards"),
            issue,
        ):
            created_properties["template"] = template_relation
        if template_item_relations := self._create_direct_relation(
            template_item_edges,
            "templateItems",
            destination_properties,
            EdgeTypeId(type=self.TEMPLATE_ITEM_EDGE_TYPE, direction="inwards"),
            issue,
        ):
            created_properties["templateItems"] = template_item_relations
        return created_properties

    def _create_direct_relation(
        self,
        edges: list[EdgeOtherSide],
        prop_id: str,
        destination_properties: dict[str, ViewResponseProperty],
        source_edge_type: EdgeTypeId,
        issue: InstanceConversionIssue,
    ) -> JsonValue | NodeId | list[NodeId] | None:
        if not edges:
            return None
        if isinstance(dm_prop := destination_properties.get(prop_id), ViewCorePropertyResponse) and isinstance(
            dm_prop.type, DirectNodeRelation
        ):
            try:
                node_id, creation_issues = self._connection_creator.create_direct_relation_from_edges(
                    edges=edges,
                    dm_prop=dm_prop.type,
                    source_edge_type=source_edge_type,
                )
            except ValueError as err:
                issue.errors.append(f"Failed to create direct relation {dm_prop.type} from edge {edges}: {err!s}")
                return None
            issue.errors.extend(creation_issues)
            return node_id
        else:
            issue.errors.append(
                f"Cannot create direct relation for property '{prop_id}' as it is not a DirectNodeRelation property in the destination view."
            )
        return None


class LocationSplitSolutionTagMapper(FDMtoCDMMapper):
    """Copies each CogniteSolutionTag into every target space of a location split."""

    def __init__(
        self,
        client: ToolkitClient,
        connection_creator: ConnectionCreator,
        mapping: ViewToViewMapping,
        target_spaces: Iterable[str],
    ) -> None:
        super().__init__(client, [mapping], connection_creator)
        self._target_spaces = sorted(set(target_spaces))

    def map(self, source: Sequence[DataItem[NodeOrEdgeResponse]]) -> Sequence[DataItem[NodeOrEdgeRequest]]:
        output: list[DataItem[NodeOrEdgeRequest]] = []
        issues: list[InstanceConversionIssue] = []
        for data_item in source:
            node = data_item.item
            if not isinstance(node, NodeResponse):
                continue
            for target_space in self._target_spaces:
                new_id = NodeId(space=target_space, external_id=node.external_id)
                sources, _, issue = self._create_instance_data(new_id, node, {})
                if issue.has_issues:
                    issues.append(issue)
                output.append(
                    DataItem(
                        tracking_id=str(node.as_id()),
                        item=NodeRequest(space=new_id.space, external_id=new_id.external_id, sources=sources or None),
                    )
                )
        if issues:
            self.logger.log(
                [
                    instance_conversion_issue_as_migration_entry(
                        issue, source="CogniteSolutionTag (legacy)", destination="CogniteSolutionTag (CDM)"
                    )
                    for issue in issues
                ]
            )
        return output


class Image360FDMtoCDMMapper(FDMtoCDMMapper):
    """FDM→CDM mapper for 360-image migration.

    A Cognite360Image can only be created once all six cubemap face files have been migrated to
    CogniteFile instances. Images missing one or more faces are skipped (and logged) via the
    standard per-node InstanceMappingError path, to be retried after 'cdf migrate files'.
    """

    def __init__(
        self,
        client: ToolkitClient,
        connection_creator: ConnectionCreator,
        custom_properties_mappings: Sequence[CustomContainerPropertiesMapping] | None = None,
        custom_instance_mappings: Mapping[ViewId, DataMapper[InstanceSelector, NodeOrEdgeResponse, NodeOrEdgeRequest]]
        | None = None,
    ) -> None:
        super().__init__(
            client,
            create_360_image_data_mappings(),
            connection_creator,
            custom_properties_mappings=custom_properties_mappings,
            custom_instance_mappings=custom_instance_mappings,
        )

    @staticmethod
    def missing_cubemap_face_file_external_ids(
        source_node: NodeResponse,
        mapped_node: NodeRequest | None,
    ) -> list[str]:
        source_properties = (source_node.properties or {}).get(LEGACY_IMAGE360_SOURCE_VIEW)
        if not isinstance(source_properties, dict):
            return []

        mapped_face_properties: set[str] = set()
        if mapped_node is not None:
            for source in mapped_node.sources or []:
                if source.source == COGNITE_360_IMAGE_VIEW and source.properties is not None:
                    mapped_face_properties = set(source.properties.keys())

        missing_files: list[str] = []
        for (
            source_property,
            destination_property,
        ) in CUBEMAP_SOURCE_TO_DESTINATION_PROPERTY.items():
            if destination_property in mapped_face_properties:
                continue
            file_external_id = source_properties.get(source_property)
            if isinstance(file_external_id, str):
                missing_files.append(file_external_id)
        return missing_files

    def _map_single_node(
        self,
        node: NodeResponse,
        other_side_by_edge_type_and_direction: dict[EdgeTypeId, list[EdgeOtherSide]],
    ) -> tuple[NodeRequest, list[EdgeRequest], InstanceConversionIssue]:
        mapped_node, edges, issue = super()._map_single_node(node, other_side_by_edge_type_and_direction)
        if LEGACY_IMAGE360_SOURCE_VIEW in (node.properties or {}):
            missing_files = self.missing_cubemap_face_file_external_ids(node, mapped_node)
            if missing_files:
                message = (
                    "Cannot migrate this 360 image because one or more cubemap face files have not been "
                    "migrated to CogniteFile instances yet. Migrate the files first using 'cdf migrate files', "
                    "then re-run 'cdf migrate 360-images'."
                )
                # Batching all files initially to warmup cache and avoid individal API lookups:
                self.client.lookup.files.id(missing_files)
                file_descriptions = []
                for ext_id in missing_files:
                    internal_id = self.client.lookup.files.id(ext_id)
                    if internal_id is not None:
                        file_descriptions.append(f"{ext_id} (internalId={internal_id})")
                    else:
                        file_descriptions.append(ext_id)
                message += f" Unmigrated file external IDs: {humanize_collection(file_descriptions)}."
                raise InstanceMappingError(message, severity=Severity.failure)
        return mapped_node, edges, issue


class Image360CollectionMapper(DataMapper[InstanceSelector, NodeOrEdgeResponse, NodeOrEdgeRequest]):
    """Maps each legacy Image360Collection node to a Cognite360ImageCollection CDM node.

    When the collection was already migrated, the existing model3D reference is included in the
    mapped NodeRequest so that Image360CollectionInstanceIO skips model creation on re-runs.
    Otherwise, the node is emitted without model3D; Image360CollectionInstanceIO will create the
    Image360 3D model and patch the reference in during the upload step.

    Registered via FDMtoCDMMapper.custom_instance_mappings so it runs instead of the default
    ViewToViewMapping path for Image360Collection source nodes.
    """

    def map(self, source: Sequence[DataItem[NodeOrEdgeResponse]]) -> Sequence[DataItem[NodeOrEdgeRequest]]:
        raw_items = [data_item.item for data_item in source]
        collection_nodes = [node for node in raw_items if isinstance(node, NodeResponse)]
        migrated_ids = [
            NodeId(space=node.space, external_id=sanitize_instance_external_id(node.external_id, "_cdm"))
            for node in collection_nodes
        ]
        existing_migrated_by_id = (
            {
                node.as_id(): node
                for node in self.client.instances.retrieve(migrated_ids, source=COGNITE_3D_REVISION_VIEW)
                if isinstance(node, NodeResponse)
            }
            if migrated_ids
            else {}
        )

        results: list[DataItem[NodeOrEdgeRequest]] = []
        for data_item in source:
            node = data_item.item
            instance_space = node.space
            collection_ext_id = sanitize_instance_external_id(node.external_id, "_cdm")
            migrated_id = NodeId(space=instance_space, external_id=collection_ext_id)

            model_external_id: str | None = None
            migrated_node = existing_migrated_by_id.get(migrated_id)
            if migrated_node is not None:
                model_3d = ((migrated_node.properties or {}).get(COGNITE_3D_REVISION_VIEW) or {}).get("model3D")
                if isinstance(model_3d, dict) and (existing_external_id := model_3d.get("externalId")):
                    model_external_id = str(existing_external_id)

            revision_properties: dict[str, Any] = {
                "status": "Done",
                "published": True,
                "type": "Image360",
            }
            if model_external_id is not None:
                # Include the existing model3D reference so Image360CollectionInstanceIO
                # knows not to create a new 3D model on re-runs.
                revision_properties["model3D"] = {"space": instance_space, "externalId": model_external_id}

            results.append(
                DataItem(
                    tracking_id=data_item.tracking_id,
                    item=NodeRequest(
                        space=instance_space,
                        external_id=collection_ext_id,
                        sources=[
                            InstanceSource(
                                source=ContainerId(space="cdf_cdm_3d", external_id="Cognite3DRevision"),
                                properties=revision_properties,
                            ),
                            InstanceSource(
                                source=ContainerId(space="cdf_cdm", external_id="CogniteDescribable"),
                                properties={
                                    "name": (
                                        (node.properties or {}).get(LEGACY_IMAGE360_COLLECTION_SOURCE_VIEW) or {}
                                    ).get("label")
                                },
                            ),
                        ],
                    ),
                )
            )
        return results


class Station360PropertiesMapping(CustomContainerPropertiesMapping):
    """Injects groupType='Station360' into every Station360 → Cognite360ImageStation mapped node.

    The Cognite360ImageStation view filter requires hasData(Cognite3DGroup) AND
    groupType=='Station360'; without this injection the node is invisible to Reveal/Fusion.
    """

    VIEW_IDS: ClassVar[frozenset[ViewId]] = frozenset({LEGACY_IMAGE360_STATION_SOURCE_VIEW})

    def convert(self, source_properties: dict[str, Any], context: ConversionContext) -> ConversionResult:
        if context.source_view_id not in self.VIEW_IDS:
            return ConversionResult(container_properties={})
        return ConversionResult(container_properties={"groupType": "Station360"})


class Image360AnnotationMapper(DataMapper[Image360AnnotationSelector, AnnotationResponse, Image360AnnotationItem]):
    """Maps legacy 360-image annotations (images.AssetLink / images.InstanceLink) to the
    Image360AnnotationItem format consumed by POST /3d/contextualization/image360 (beta).

    Args:
        client: ToolkitClient instance for CDF API access.
    """

    @staticmethod
    def uv_and_face_to_spherical(face: str, u: float, v: float) -> tuple[float, float]:
        """Convert cubemap face UV coordinates to spherical coordinates in radians.

        Ports ``getNormalizedVectorFromUVAndFace`` from fusion/libs/3d, as well as the
        ``Vector3D.normalize`` and  ``Spherical.setFromVector3`` functions from THREE.js.
        Ref: https://github.com/cognitedata/fusion/blob/3b3b1dd/libs/3d/src/utils/360/getNormalizedVectorFromUVAndFace.ts#L7

        Args:
            face: Cubemap face name: "front", "back", "left", "right", "top", or "bottom".
            u: Horizontal coordinate in [0, 1] on the face image (x in annotation vertex).
            v: Vertical coordinate in [0, 1] on the face image (y in annotation vertex).

        Returns:
            (phi, theta) where phi ∈ [0, π] (polar angle from y-axis) and theta ∈ [0, 2π]
            (azimuthal angle around y-axis, measured from z-axis). The 3D API
            validates theta ∈ [0, 2π], so ``atan2`` output is normalised from [-π, π].
        """
        # getNormalizedVectorFromUVAndFace: map UV → face-local 3D direction
        uc = 2.0 * u - 1.0
        vc = 2.0 * v - 1.0
        if face == "left":
            x, y, z = 1.0, -uc, -vc
        elif face == "right":
            x, y, z = -1.0, uc, -vc
        elif face == "front":
            x, y, z = -uc, -1.0, -vc
        elif face == "back":
            x, y, z = uc, 1.0, -vc
        elif face == "top":
            x, y, z = -uc, -vc, 1.0
        elif face == "bottom":
            x, y, z = -uc, vc, -1.0
        else:
            raise ValueError(f"Unknown cubemap face: {face!r}")
        # From THREE.js Vector3.normalize:
        magnitude = math.sqrt(x**2 + y**2 + z**2)
        x, y, z = x / magnitude, y / magnitude, z / magnitude
        # From THREE.js Spherical.setFromCartesianCoords
        phi = math.acos(max(-1.0, min(1.0, y)))
        theta_raw = math.atan2(x, z)
        # THREE.js returns theta in [-π, π]; normalise to [0, 2π] as required by the 3D API
        theta = theta_raw if theta_raw >= 0.0 else theta_raw + 2.0 * math.pi
        return phi, theta

    def __init__(self, client: ToolkitClient) -> None:
        super().__init__(client)
        # file_external_id → (face_name, new_image360_node_id)
        self._face_by_file_ext_id: dict[str, tuple[str, NodeId]] = {}

    def prepare(self, source_selector: Image360AnnotationSelector) -> None:
        node_data = load_image360_annotation_node_data(self.client, source_selector.collections or ())
        self._face_by_file_ext_id = {
            file_ext_id: (face_name, image360_node_id)
            for file_ext_id, (face_name, image360_node_id, _) in node_data.items()
        }

    def map(self, source: Sequence[DataItem[AnnotationResponse]]) -> Sequence[DataItem[Image360AnnotationItem]]:
        """Convert a batch of AnnotationResponse objects to Image360AnnotationItem objects.

        Annotations whose file is not in the cache or whose data is malformed are skipped
        (logged and excluded from the output).

        Args:
            source: Batch of DataItem-wrapped AnnotationResponse objects from the Annotations API.

        Returns:
            Sequence of DataItem-wrapped Image360AnnotationItem (skipped items are excluded).
        """
        results: list[DataItem[Image360AnnotationItem]] = []
        for data_item in source:
            result = self._map_single_annotation(data_item.item)
            if result is not None:
                results.append(DataItem(tracking_id=data_item.tracking_id, item=result))
        return results

    def _map_single_annotation(self, annotation: AnnotationResponse) -> Image360AnnotationItem | None:
        file_ext_id = self.client.lookup.files.external_id(annotation.annotated_resource_id)
        if file_ext_id is None:
            self.logger.log(
                MigrationEntryV2(
                    id=str(annotation.id),
                    severity=Severity.skipped,
                    label="Skipped",
                    message=f"Could not resolve external ID for file with internal ID {annotation.annotated_resource_id}. The file may have been deleted.",
                    source="Image360 annotations",
                    destination="360-image-annotations",
                )
            )
            return None
        face, new_image360_node_id = self._face_by_file_ext_id[file_ext_id]

        annotation_data = annotation.data
        if not isinstance(annotation_data, ImageAssetLinkData):
            self.logger.log(
                MigrationEntryV2(
                    id=str(annotation.id),
                    severity=Severity.skipped,
                    label="Skipped",
                    message=f"Unsupported annotation type: {annotation.annotation_type!r}. Only 'images.AssetLink' is supported for 360 images in CDM.",
                    source="Image360 annotations",
                    destination="360-image-annotations",
                )
            )
            return None

        object_region = annotation_data.object_region
        if object_region is not None and object_region.polygon is not None:
            vertices = object_region.polygon.vertices
        else:
            if object_region is not None and object_region.bounding_box is not None:
                bb = object_region.bounding_box
            else:
                bb = annotation_data.text_region
            vertices = [
                AnnotationPoint(x=bb.x_min, y=bb.y_min),
                AnnotationPoint(x=bb.x_max, y=bb.y_min),
                AnnotationPoint(x=bb.x_max, y=bb.y_max),
                AnnotationPoint(x=bb.x_min, y=bb.y_max),
            ]
        if len(vertices) < 3:
            self.logger.log(
                MigrationEntryV2(
                    id=str(annotation.id),
                    severity=Severity.skipped,
                    label="Skipped",
                    message=f"Annotation polygon has fewer than 3 vertices (got {len(vertices)}).",
                    source="Image360 annotations",
                    destination="360-image-annotations",
                )
            )
            return None

        polygon_data: list[float] = [float(len(vertices))]
        for vertex in vertices:
            phi, theta = self.uv_and_face_to_spherical(face, vertex.x, vertex.y)
            polygon_data.extend([phi, theta])

        asset_node_id = self._resolve_asset_node_id(annotation.id, annotation_data)
        if asset_node_id is None:
            return None

        return Image360AnnotationItem(
            asset=InstanceId(instance_id=asset_node_id),
            image360=InstanceId(instance_id=new_image360_node_id),
            polygon=Image360Polygon(data=polygon_data),
        )

    def _resolve_asset_node_id(self, annotation_id: int, annotation_data: ImageAssetLinkData) -> NodeId | None:
        if isinstance(annotation_data.asset_ref, InternalId):
            asset_id = annotation_data.asset_ref.id
            node_id = self.client.migration.lookup.assets(asset_id)
        else:
            asset_external_id = annotation_data.asset_ref.external_id
            node_id = self.client.migration.lookup.assets(external_id=asset_external_id)
        if node_id is None:
            ref_desc = (
                f"internal ID {annotation_data.asset_ref.id}"
                if isinstance(annotation_data.asset_ref, InternalId)
                else f"external ID '{annotation_data.asset_ref.external_id}'"
            )
            self.logger.log(
                MigrationEntryV2(
                    id=str(annotation_id),
                    severity=Severity.skipped,
                    label="Skipped",
                    message=f"The asset with {ref_desc} has not been migrated.",
                    source="Image360 annotations",
                    destination="360-image-annotations",
                )
            )
        return node_id
