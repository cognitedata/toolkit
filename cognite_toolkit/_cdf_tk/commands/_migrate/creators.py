import uuid
from abc import ABC, abstractmethod
from collections import Counter
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from functools import cached_property
from typing import Any, Generic, cast

from cognite.client.data_classes import filters
from cognite.client.data_classes.documents import SourceFileProperty
from pydantic import JsonValue

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client._resource_base import T_Identifier, T_RequestResource, T_ResponseResource
from cognite_toolkit._cdf_tk.client.identifiers import ExternalId
from cognite_toolkit._cdf_tk.client.resource_classes.apm_config_v1 import (
    APM_CONFIG_SPACE,
    APMConfigResponse,
    Discipline,
    RootLocationConfiguration,
    RootLocationFeatureToggles,
)
from cognite_toolkit._cdf_tk.client.resource_classes.classic_aggregate import ClassicAggregateUniqueBucket
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    InstanceSource,
    NodeId,
    NodeRequest,
    SpaceId,
    SpaceRequest,
    ViewId,
)
from cognite_toolkit._cdf_tk.client.resource_classes.dataset import DataSetResponse
from cognite_toolkit._cdf_tk.client.resource_classes.documents import DocumentUniqueBucket
from cognite_toolkit._cdf_tk.client.resource_classes.infield import (
    INFIELD_ON_CDM_DATA_MODEL,
    DataStorage,
    InFieldCDMLocationConfigRequest,
)
from cognite_toolkit._cdf_tk.client.resource_classes.location_filter import LocationFilterRequest
from cognite_toolkit._cdf_tk.dataio.logger import ItemsResult, LabelResult, Severity, display_item_results
from cognite_toolkit._cdf_tk.exceptions import (
    ToolkitMigrationError,
    ToolkitMissingResourceError,
    ToolkitRequiredValueError,
)
from cognite_toolkit._cdf_tk.resource_ios import (
    InFieldCDMLocationConfigIO,
    LocationFilterIO,
    NodeIO,
    ResourceIO,
    SpaceIO,
)
from cognite_toolkit._cdf_tk.tk_warnings import HighSeverityWarning, LowSeverityWarning
from cognite_toolkit._cdf_tk.utils import humanize_collection
from cognite_toolkit._cdf_tk.utils.text import fix_invalid_space_name, warn_invalid_space_name

from .data_model import CREATED_SOURCE_SYSTEM_VIEW_ID, SPACE, SPACE_SOURCE_VIEW_ID
from .location_split import (
    CDM_SPACE_SUFFIX,
    CFG_SPACE_SUFFIX,
    build_infield_instance_space_name,
    find_shared_legacy_instance_spaces,
)


@dataclass
class CreatedResource(Generic[T_RequestResource]):
    resource: T_RequestResource
    config_data: dict[str, Any] | None = None
    filestem: str | None = None
    field_comments: dict[str, str] | None = None


@dataclass
class ToCreateResources(Generic[T_Identifier, T_RequestResource, T_ResponseResource]):
    resources: Sequence[CreatedResource[T_RequestResource]]
    crud_cls: type[ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, Any]]
    display_name: str
    store_linage: Callable[[], int] | None = None


class MigrationCreator(ABC):
    """Base class for migration resources configurations that are created resources."""

    def __init__(self, client: ToolkitClient) -> None:
        self.client = client

    @abstractmethod
    def create_resources(self) -> Iterable[ToCreateResources]:
        raise NotImplementedError("Subclasses should implement this method")


class InstanceSpaceCreator(MigrationCreator):
    """Creates instance spaces for migration."""

    def __init__(
        self,
        client: ToolkitClient,
        datasets: list[DataSetResponse] | None = None,
        data_set_external_ids: list[str] | None = None,
        auto_fix: bool = False,
    ) -> None:
        super().__init__(client)
        if sum([datasets is not None, data_set_external_ids is not None]) != 1:
            raise ValueError("Exactly one of datasets or data_set_external_ids must be provided.")
        self.data_set_external_ids = data_set_external_ids
        self.datasets = datasets or []
        self.auto_fix = auto_fix

    def create_resources(self) -> Iterable[ToCreateResources]:
        if self.data_set_external_ids is not None:
            self.datasets = self.client.datasets.retrieve(ExternalId.from_external_ids(self.data_set_external_ids))

        if missing_external_ids := [ds.id for ds in self.datasets if ds.external_id is None]:
            raise ToolkitRequiredValueError(
                f"Cannot create instance spaces for datasets with missing external IDs: {humanize_collection(missing_external_ids)}"
            )

        space_id_by_dataset = self._resolve_space_ids()

        created_resources: list[CreatedResource[SpaceRequest]] = []
        linage_nodes: list[NodeRequest] = []
        for dataset in self.datasets:
            data_set_external_id = cast(str, dataset.external_id)
            space_id = space_id_by_dataset.get(data_set_external_id)
            if space_id is None:
                continue
            space = SpaceRequest(
                space=space_id,
                name=dataset.name,
                description=dataset.description,
            )
            linage_node = NodeRequest(
                space=SPACE.space,
                external_id=space.space,
                sources=[
                    InstanceSource(
                        source=SPACE_SOURCE_VIEW_ID,
                        properties={
                            "instanceSpace": space.space,
                            "dataSetId": dataset.id,
                            "dataSetExternalId": data_set_external_id,
                        },
                    )
                ],
            )
            linage_nodes.append(linage_node)
            created_resources.append(
                CreatedResource(
                    resource=space,
                    config_data=space.dump(),
                    filestem=space.space,
                )
            )
        yield ToCreateResources(
            resources=created_resources,
            crud_cls=SpaceIO,
            display_name="Instance Space",
            store_linage=lambda: self.store_lineage(linage_nodes),
        )

    def _resolve_space_ids(self) -> dict[str, str]:
        """Compute the space ID for each dataset external ID, applying auto-fix if enabled.

        Raises ToolkitMigrationError if multiple dataset external IDs resolve to the same space ID.
        """
        space_id_to_external_ids: dict[str, list[str]] = {}
        result: dict[str, str] = {}

        for dataset in self.datasets:
            data_set_external_id = cast(str, dataset.external_id)
            warning_message = warn_invalid_space_name(data_set_external_id)
            space_id = data_set_external_id
            if warning_message and self.auto_fix:
                space_id = fix_invalid_space_name(data_set_external_id)
                LowSeverityWarning(
                    f"{warning_message}\nAutomatically fixing space name to {space_id!r}."
                ).print_warning(console=self.client.console)
            elif warning_message:
                HighSeverityWarning(
                    f"{warning_message}\nSkipping dataset. Run command with `--auto-fix` to automatically make the data set external ID a valid space ID."
                ).print_warning(console=self.client.console)
                continue

            result[data_set_external_id] = space_id
            space_id_to_external_ids.setdefault(space_id, []).append(data_set_external_id)

        duplicates = {
            space_id: external_ids
            for space_id, external_ids in space_id_to_external_ids.items()
            if len(external_ids) > 1
        }
        if duplicates:
            parts = [
                f"  space {space_id!r} <- datasets {humanize_collection(ext_ids)}"
                for space_id, ext_ids in duplicates.items()
            ]
            raise ToolkitMigrationError(
                "Multiple dataset external IDs resolve to the same space ID:\n" + "\n".join(parts)
            )

        return result

    def store_lineage(self, lineage_nodes: Sequence[NodeRequest]) -> int:
        res = self.client.instances.create(lineage_nodes)
        return len(res)


class SourceSystemCreator(MigrationCreator):
    COGNITE_SOURCE_SYSTEM_VIEW_ID = ViewId(space="cdf_cdm", external_id="CogniteSourceSystem", version="v1")

    def __init__(
        self,
        client: ToolkitClient,
        instance_space: str,
        data_set_external_id: str | None = None,
        hierarchy: str | None = None,
    ) -> None:
        super().__init__(client)
        if sum([data_set_external_id is not None, hierarchy is not None]) != 1:
            raise ValueError("Exactly one of data_set_external_id or hierarchy must be provided.")
        self._instance_space = instance_space
        self.data_set_external_id = data_set_external_id
        self.hierarchy = hierarchy

    def create_resources(self) -> Iterable[ToCreateResources]:
        existing_resources = self._get_existing_source_systems()
        seen: set[str] = set()
        to_create: list[CreatedResource[NodeRequest]] = []
        for source in self._lookup_sources():
            source_str = source.value
            if not isinstance(source_str, str) or source_str in seen:
                continue
            seen.add(source_str)
            if existing_id := existing_resources.get(source_str):
                self.client.console.print(f"Skipping {source_str} as it already exists in {existing_id!r}.")
                continue
            data_source = InstanceSource(source=self.COGNITE_SOURCE_SYSTEM_VIEW_ID, properties={"name": source_str})
            linage_source = InstanceSource(source=CREATED_SOURCE_SYSTEM_VIEW_ID, properties={"source": source_str})
            to_create.append(
                CreatedResource[NodeRequest](
                    resource=NodeRequest(
                        space=self._instance_space,
                        external_id=source_str,
                        sources=[data_source, linage_source],
                    ),
                    config_data=NodeRequest(
                        space=self._instance_space,
                        external_id=source_str,
                        sources=[data_source],
                    ).dump(),
                    filestem=source_str,
                )
            )
        yield ToCreateResources(
            resources=to_create,
            crud_cls=NodeIO,
            display_name="Source System",
            store_linage=lambda: len(to_create),
        )

    def _get_existing_source_systems(self) -> dict[str, NodeId]:
        all_existing = self.client.migration.created_source_system.list(limit=None)
        return {node.source: NodeId(space=node.space, external_id=node.external_id) for node in all_existing}

    def _lookup_sources(self) -> Iterable[ClassicAggregateUniqueBucket | DocumentUniqueBucket]:
        yield from self.client.assets.unique(("source",), filter=self._simple_filter)
        yield from self.client.events.unique(("source",), filter=self._simple_filter)
        yield from self.client.documents.unique(
            ("sourceFile", "source"), filter=self._advanced_filter.dump(), limit=1000
        )

    @cached_property
    def _simple_filter(self) -> dict[str, Any] | None:
        if self.data_set_external_id is not None:
            return {"dataSetIds": [{"externalId": self.data_set_external_id}]}
        if self.hierarchy is not None:
            return {"assetSubtreeIds": [{"externalId": self.hierarchy}]}
        return None

    @cached_property
    def _advanced_filter(self) -> filters.Filter:
        if self.data_set_external_id is not None:
            data_set_id = self.client.lookup.data_sets.id(self.data_set_external_id)
            if data_set_id is None:
                raise ToolkitMissingResourceError(f"Data set with external ID '{self.data_set_external_id}' not found.")
            return filters.Equals(SourceFileProperty.data_set_id, data_set_id)
        if self.hierarchy is not None:
            return filters.InAssetSubtree(SourceFileProperty.asset_external_ids, [self.hierarchy])
        else:
            raise ValueError("This should not happen.")


DATA_FILTERS_COMMENT = (
    "Defaulted time series and files to the asset instance space. If your timeseries or files live in a different space, "
    "update instanceSpaces under 'timeseries' and 'files' accordingly."
)

LOCATION_CONFIG_SPACE_COMMENT = (
    "This space controls who can see this location in InField (dataModelInstancesAcl READ). "
    "Defaulted to a dedicated config space (<appInstanceSpaceBase>_cfg). This space also controls "
    "write access to the Location config itself (dataModelInstancesAcl WRITE)."
)


class InfieldCDMConfigCreator(MigrationCreator):
    TARGET_SPACE = "APM_Config"

    def __init__(
        self,
        client: ToolkitClient,
        external_ids: Sequence[str] | None = None,
        apm_configs: Sequence[APMConfigResponse] | None = None,
    ) -> None:
        super().__init__(client)
        if sum([external_ids is not None, apm_configs is not None]) != 1:
            raise ValueError("Exactly one of external_ids or apm_configs must be provided.")
        self.external_ids = external_ids
        self.apm_configs = apm_configs

    def create_resources(self) -> Iterable[ToCreateResources]:
        if self.external_ids is not None:
            apm_configs = self.client.infield.apm_config.retrieve(
                NodeId.from_str_ids(self.external_ids, space=APM_CONFIG_SPACE)
            )
        else:
            # We know this is not None from the check in __init__
            apm_configs = list(cast(Sequence[APMConfigResponse], self.apm_configs))

        all_spaces: list[CreatedResource[SpaceRequest]] = []
        all_location_configs: list[CreatedResource[InFieldCDMLocationConfigRequest]] = []
        all_location_filters: list[CreatedResource[LocationFilterRequest]] = []
        seen_spaces: set[str] = set()
        success_count = 0
        skipped_external_ids_by_label: dict[str, list[str]] = {}
        shared_legacy_spaces = find_shared_legacy_instance_spaces(apm_configs)
        for apm_config in apm_configs:
            location_configs, location_filters, spaces = self._create_infield_cdm_config(
                apm_config, skipped_external_ids_by_label, shared_legacy_spaces
            )
            success_count += len(location_configs)
            all_location_configs.extend(
                CreatedResource(
                    resource=loc_config,
                    config_data=loc_config.dump(context="toolkit", exclude={"instance_type"}),
                    filestem=f"{apm_config.external_id}_location_{loc_config.name}",
                    field_comments={"space": LOCATION_CONFIG_SPACE_COMMENT, "dataFilters": DATA_FILTERS_COMMENT},
                )
                for loc_config in location_configs
            )
            all_location_filters.extend(
                CreatedResource(
                    resource=loc_filter,
                    config_data=loc_filter.dump(),
                    filestem=f"{apm_config.external_id}_filter_{loc_filter.name}",
                )
                for loc_filter in location_filters
            )
            for space in spaces:
                if space.space not in seen_spaces:
                    seen_spaces.add(space.space)
                    all_spaces.append(
                        CreatedResource(
                            resource=space,
                            config_data=space.dump(),
                            filestem=space.space,
                        )
                    )

        self._display_summary(success_count, skipped_external_ids_by_label)

        yield ToCreateResources(
            resources=all_spaces,
            crud_cls=SpaceIO,
            display_name="Instance Spaces",
        )
        yield ToCreateResources(
            resources=all_location_filters,
            crud_cls=LocationFilterIO,
            display_name="Location Filters",
        )
        yield ToCreateResources(
            resources=all_location_configs,
            crud_cls=InFieldCDMLocationConfigIO,
            display_name="InField CDM Location Configs",
        )

    def _create_infield_cdm_config(
        self,
        config: APMConfigResponse,
        skipped_external_ids_by_label: dict[str, list[str]],
        shared_legacy_spaces: set[str],
    ) -> tuple[list[InFieldCDMLocationConfigRequest], list[LocationFilterRequest], list[SpaceRequest]]:
        location_configs: list[InFieldCDMLocationConfigRequest] = []
        location_filters: list[LocationFilterRequest] = []
        spaces: list[SpaceRequest] = []
        if not config.feature_configuration:
            return location_configs, location_filters, spaces

        origin_space_names = {
            space_id
            for root in (config.feature_configuration.root_location_configurations or [])
            for space_id in [root.app_data_instance_space, root.source_data_instance_space]
            if space_id is not None
        }
        origin_space_ids = [SpaceId(space=space_name) for space_name in origin_space_names]
        origin_spaces = {s.space: s for s in self.client.spaces.retrieve(origin_space_ids)}
        legacy_toggles_by_root = self._lookup_legacy_feature_toggles(
            config.feature_configuration.root_location_configurations or []
        )

        for index, root_location_config in enumerate(config.feature_configuration.root_location_configurations or []):
            identifier = root_location_config.external_id or root_location_config.asset_external_id or f"index {index}"
            try:
                location_config = self._create_location_config(
                    root_location_config,
                    config.feature_configuration.disciplines,
                    index,
                    shared_legacy_spaces,
                    legacy_toggles_by_root.get(root_location_config.external_id or "")
                    or legacy_toggles_by_root.get(root_location_config.asset_external_id or ""),
                )
            except ToolkitMigrationError as error:
                skipped_external_ids_by_label.setdefault("Missing required fields", []).append(identifier)
                HighSeverityWarning(f"Skipping root location configuration: {error}").print_warning(
                    console=self.client.console
                )
                continue
            except ToolkitMissingResourceError as error:
                skipped_external_ids_by_label.setdefault("Root asset not migrated", []).append(identifier)
                HighSeverityWarning(f"Skipping root location configuration: {error}").print_warning(
                    console=self.client.console
                )
                continue
            for space_name in [
                root_location_config.app_data_instance_space,
                root_location_config.source_data_instance_space,
            ]:
                if space_name is not None:
                    origin = origin_spaces.get(space_name)
                    cdm_space = build_infield_instance_space_name(
                        space_name,
                        CDM_SPACE_SUFFIX,
                        asset_external_id=root_location_config.asset_external_id,
                        shared=space_name in shared_legacy_spaces,
                    )
                    spaces.append(
                        SpaceRequest(
                            space=cdm_space,
                            name=f"{origin.name} (CDM)" if origin and origin.name else None,
                            description=f"{origin.description} (migrated)" if origin and origin.description else None,
                        )
                    )
            if root_location_config.app_data_instance_space is not None:
                origin = origin_spaces.get(root_location_config.app_data_instance_space)
                cfg_space = build_infield_instance_space_name(
                    root_location_config.app_data_instance_space,
                    CFG_SPACE_SUFFIX,
                    asset_external_id=root_location_config.asset_external_id,
                    shared=root_location_config.app_data_instance_space in shared_legacy_spaces,
                )
                spaces.append(
                    SpaceRequest(
                        space=cfg_space,
                        name=f"{origin.name} (config)" if origin and origin.name else None,
                        description=f"{origin.description} (config)" if origin and origin.description else None,
                    )
                )
            location_filters.append(self._create_location_filter(root_location_config))
            location_configs.append(location_config)

        return location_configs, location_filters, spaces

    def _display_summary(self, success_count: int, skipped_external_ids_by_label: dict[str, list[str]]) -> None:
        items: list[ItemsResult] = []
        if success_count:
            items.append(ItemsResult(status="success", count=success_count, severity=Severity.info.value))
        skipped_total = sum(len(ids) for ids in skipped_external_ids_by_label.values())
        if skipped_total:
            labels = [
                LabelResult(
                    label=label,
                    count=len(identifiers),
                    attribute_counter=Counter(identifiers),
                    attribute_name="root location external IDs",
                )
                for label, identifiers in skipped_external_ids_by_label.items()
            ]
            items.append(
                ItemsResult(status="skipped", count=skipped_total, severity=Severity.skipped.value, labels=labels)
            )
        if items:
            display_item_results(items, title="InField Location Configs", console=self.client.console)

    def _lookup_legacy_feature_toggles(
        self, root_configs: list[RootLocationConfiguration]
    ) -> dict[str, dict[str, JsonValue]]:
        """The InField settings page stores feature toggles on InFieldLocationConfig nodes, not in APM_Config."""
        root_ids = [
            identifier
            for root in root_configs
            for identifier in [root.external_id, root.asset_external_id]
            if identifier is not None
        ]
        if not root_ids:
            return {}
        legacy_configs = self.client.infield.config.list_by_root_location(root_ids)
        return {
            legacy.root_location_external_id: legacy.feature_toggles
            for legacy in legacy_configs
            if legacy.root_location_external_id and legacy.feature_toggles
        }

    def _create_location_filter(self, config: RootLocationConfiguration) -> LocationFilterRequest:
        original_external_id = config.external_id or config.asset_external_id or str(uuid.uuid4())
        external_id = f"loc_{original_external_id}"
        name = config.display_name or config.asset_external_id or external_id

        instance_spaces = [
            space
            for space in [config.app_data_instance_space, config.source_data_instance_space]
            if space is not None and space != ""
        ]

        # Todo: Scene and views
        return LocationFilterRequest(
            external_id=external_id,
            name=name,
            description="InField location, migrated from old location configuration",
            instance_spaces=instance_spaces or None,
            data_models=[INFIELD_ON_CDM_DATA_MODEL],
            data_modeling_type="DATA_MODELING_ONLY",
        )

    def _create_location_config(
        self,
        config: RootLocationConfiguration,
        disciplines: list[Discipline] | None,
        index: int,
        shared_legacy_spaces: set[str],
        legacy_feature_toggles: dict[str, JsonValue] | None = None,
    ) -> InFieldCDMLocationConfigRequest:
        if (
            config.asset_external_id is None
            or config.app_data_instance_space is None
            or config.source_data_instance_space is None
        ):
            raise ToolkitMigrationError(
                f"Root location configuration with external ID '{config.external_id}' is missing required fields for migration."
            )
        root_node = self.client.migration.lookup.assets(external_id=config.asset_external_id)
        if not root_node:
            raise ToolkitMissingResourceError(
                f"Root asset with external ID '{config.asset_external_id}' not migrated. Cannot create location config for root location configuration with external ID '{config.external_id}'."
            )

        if config.external_id:
            external_id = config.external_id
        else:
            external_id = f"{config.asset_external_id}_{index}"

        feature_toggles: dict[str, Any] | None = None
        if isinstance(config.feature_toggles, RootLocationFeatureToggles):
            feature_toggles = config.feature_toggles.dump()
            if config.feature_toggles.observations:
                feature_toggles["observations"] = config.feature_toggles.observations.is_enabled
        else:
            # featureToggles was not set in the old location; default all toggles to True
            #   and look up any legacy feature toggles in the InFieldLocationConfig nodes.
            feature_toggles = {
                "threeD": True,
                "trends": True,
                "documents": True,
                "workorders": True,
                "notifications": True,
                "media": True,
                "templateChecklistFlow": True,
                "workorderChecklistFlow": True,
                "observations": True,
                "copilot": True,
            }

        for key, value in (legacy_feature_toggles or {}).items():
            if isinstance(value, dict) and "isEnabled" in value:
                value = value["isEnabled"]
            feature_toggles[key] = value

        access_management: dict[str, JsonValue] = {}
        if config.template_admins:
            # Todo Fetch and update groups. Jira ticket: CDF-27033
            # list[str] is a valid JsonValue
            access_management["templateAdmins"] = cast(JsonValue, config.template_admins)
        if config.checklist_admins:
            access_management["checklistAdmins"] = cast(JsonValue, config.checklist_admins)

        app_instance_space = build_infield_instance_space_name(
            config.app_data_instance_space,
            CDM_SPACE_SUFFIX,
            asset_external_id=config.asset_external_id,
            shared=config.app_data_instance_space in shared_legacy_spaces,
        )
        source_instance_space = build_infield_instance_space_name(
            config.source_data_instance_space,
            CDM_SPACE_SUFFIX,
            asset_external_id=config.asset_external_id,
            shared=config.source_data_instance_space in shared_legacy_spaces,
        )
        cfg_space = build_infield_instance_space_name(
            config.app_data_instance_space,
            CFG_SPACE_SUFFIX,
            asset_external_id=config.asset_external_id,
            shared=config.app_data_instance_space in shared_legacy_spaces,
        )
        # dataFilters.assets.instanceSpaces[0] must match dataStorage.rootLocation.space, otherwise the
        # asset hierarchy query (which filters on both) can silently return nothing.
        data_filters: dict[str, JsonValue] = {
            "assets": {"instanceSpaces": [root_node.space]},
        }
        for key in ["timeseries", "files"]:
            # appInstanceSpace must come first so that by-externalId lookups (which use the first
            # instance space as the view's default space) resolve to app-written data correctly.
            data_filters[key] = {"instanceSpaces": [root_node.space]}
        for key in ["maintenanceOrders", "operations", "notifications"]:
            data_filters[key] = {"instanceSpaces": [source_instance_space]}

        data_storage = DataStorage(
            root_location=root_node.dump(include_instance_type=False),
            app_instance_space=app_instance_space,
        )
        view_mappings: dict[str, JsonValue] = {}
        for key, default_view in [
            ("asset", ViewId(space="cdf_cdm", external_id="CogniteAsset", version="v1")),
            ("operation", ViewId(space="cdf_idm", external_id="CogniteOperation", version="v1")),
            ("notification", ViewId(space="cdf_idm", external_id="CogniteNotification", version="v1")),
            ("maintenanceOrder", ViewId(space="cdf_idm", external_id="CogniteMaintenanceOrder", version="v1")),
            ("file", ViewId(space="cdf_cdm", external_id="CogniteFile", version="v1")),
        ]:
            view_mappings[key] = default_view.dump()

        name = config.display_name or config.asset_external_id or external_id
        # The node's own space determines who can see this location in InField (dataModelInstancesAcl READ),
        # independent of appInstanceSpace, which only governs write access. We use a dedicated _cfg space
        # (same base as appInstanceSpace but with _cfg suffix) so location visibility is independently
        # access-controlled from app data writes. See LOCATION_CONFIG_SPACE_COMMENT.
        return InFieldCDMLocationConfigRequest(
            space=cfg_space,
            external_id=external_id,
            name=name,
            description="Migrated InField Location Configuration",
            feature_toggles=feature_toggles,
            access_management=access_management or None,
            data_filters=data_filters,
            disciplines=[discipline.dump() for discipline in disciplines] if disciplines else None,
            data_storage=data_storage,
            view_mappings=view_mappings,
        )
