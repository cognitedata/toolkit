import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date
from functools import partial
from pathlib import Path
from typing import Any, Literal, cast

import questionary
from cognite.client.data_classes.data_modeling import Edge
from pydantic import JsonValue
from rich import print
from rich.console import Console
from rich.panel import Panel

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client._resource_base import RequestItem
from cognite_toolkit._cdf_tk.client.http_client import (
    HTTPClient,
    ItemsFailedRequest,
    ItemsFailedResponse,
    ItemsRequest,
    ItemsSuccessResponse,
    RequestMessage,
    ToolkitAPIError,
)
from cognite_toolkit._cdf_tk.client.identifiers import (
    ContainerId,
    InstanceDefinitionId,
    InstanceId,
    InternalId,
    ViewId,
)
from cognite_toolkit._cdf_tk.client.request_classes.filters import ContainerFilter
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import NodeId, SpaceId
from cognite_toolkit._cdf_tk.client.resource_classes.group import (
    AclType,
    AllScope,
    AssetRootIDScope,
    AssetsAcl,
    DataModelInstancesAcl,
    DataModelsAcl,
    DataSetsAcl,
    DataSetScope,
    EventsAcl,
    ExtractionConfigsAcl,
    ExtractionPipelinesAcl,
    FilesAcl,
    IDScope,
    IDScopeLowerCase,
    LabelsAcl,
    RelationshipsAcl,
    SequencesAcl,
    SpaceIDScope,
    ThreeDAcl,
    TimeSeriesAcl,
    TransformationsAcl,
    WorkflowOrchestrationAcl,
)
from cognite_toolkit._cdf_tk.client.resource_classes.statistics import SpaceStatisticsResponse
from cognite_toolkit._cdf_tk.constants import HINT_LEAD_TEXT
from cognite_toolkit._cdf_tk.data_classes import DeployResults, ResourceDeployResult
from cognite_toolkit._cdf_tk.data_classes._tracking_info import DataTracking
from cognite_toolkit._cdf_tk.dataio import InstanceIO, Page
from cognite_toolkit._cdf_tk.dataio._base import DataItem
from cognite_toolkit._cdf_tk.dataio.logger import (
    FileWithAggregationLogger,
    ItemsResult,
    LogEntryV2,
    Severity,
    display_item_results,
)
from cognite_toolkit._cdf_tk.dataio.selectors import (
    InstanceSelector,
    InstanceSpaceSelector,
    InstanceViewSelector,
    SelectedView,
)
from cognite_toolkit._cdf_tk.exceptions import (
    AuthorizationError,
    ToolkitMissingResourceError,
    ToolkitValueError,
)
from cognite_toolkit._cdf_tk.protocols import ResourceResponseProtocol
from cognite_toolkit._cdf_tk.resource_ios import (
    AssetIO,
    ContainerIO,
    DataModelIO,
    EdgeIO,
    EventIO,
    ExtractionPipelineIO,
    FileMetadataIO,
    LabelIO,
    NodeIO,
    RelationshipIO,
    ResourceIO,
    SequenceIO,
    SpaceIO,
    ThreeDModelIO,
    TimeSeriesIO,
    TransformationIO,
    ViewIO,
    WorkflowIO,
)
from cognite_toolkit._cdf_tk.tk_warnings import (
    HighSeverityWarning,
    LimitedAccessWarning,
)
from cognite_toolkit._cdf_tk.utils import humanize_collection
from cognite_toolkit._cdf_tk.utils.aggregators import (
    AssetAggregator,
    EventAggregator,
    FileAggregator,
    LabelCountAggregator,
    RelationshipAggregator,
    SequenceAggregator,
    TimeSeriesAggregator,
)
from cognite_toolkit._cdf_tk.utils.file import ensure_ignored
from cognite_toolkit._cdf_tk.utils.fileio import NDJsonWriter, Uncompressed
from cognite_toolkit._cdf_tk.utils.producer_worker import ProducerWorkerExecutor
from cognite_toolkit._cdf_tk.utils.useful_types import JsonVal

from ._base import ToolkitCommand
from ._migrate.data_model import INSTANCE_SOURCE_VIEW_ID, INSTANCE_SPACE_RELOCATION_SOURCE_VIEW_ID
from ._utils import (
    confirm_by_typing_project_name,
    print_soft_delete_panel,
    validate_no_out_of_scope_view_references,
    validate_soft_delete_capacity,
)


@dataclass
class DeleteResults:
    deleted: int = 0
    failed: int = 0

    @classmethod
    def from_item_results(cls, items_results: list[ItemsResult]) -> "DeleteResults":
        deleted = 0
        failed = 0
        for result in items_results:
            if result.status in ("success", "success-with-warning", "pending", "pending-with-warning"):
                deleted += result.count
            elif result.status == "failure":
                failed += result.count
            # "skipped" items are neither deleted nor failed
        return cls(deleted=deleted, failed=failed)


class DeleteItem(RequestItem):
    item: JsonValue
    as_id_fun: Callable[[JsonValue], str]

    def dump(
        self,
        camel_case: bool = True,
        exclude_extra: bool = False,
        context: Literal["api", "toolkit"] = "api",
    ) -> dict[str, Any]:
        return cast(dict[str, Any], self.item)

    def __str__(self) -> str:
        return self.as_id_fun(self.item)


@dataclass
class ToDelete(ABC):
    crud: ResourceIO
    total: int
    delete_url: str

    @property
    def display_name(self) -> str:
        return self.crud.display_name

    @abstractmethod
    def get_process_function(
        self, client: ToolkitClient, logger: FileWithAggregationLogger
    ) -> Callable[[Page[ResourceResponseProtocol]], Page[JsonVal]]:
        raise NotImplementedError()

    def get_extra_fields(self) -> dict[str, JsonVal]:
        return {}

    def get_tracking_id(self, resource: ResourceResponseProtocol) -> str:
        """Get a tracking ID for a resource. Override this for custom ID formats."""
        return str(self.crud.get_id(resource))


@dataclass
class DataModelingToDelete(ToDelete):
    def get_process_function(
        self, client: ToolkitClient, logger: FileWithAggregationLogger
    ) -> Callable[[Page[ResourceResponseProtocol]], Page[JsonVal]]:
        def as_id(page: Page[ResourceResponseProtocol]) -> Page[JsonVal]:
            # We know that all data modeling resources implement as_id
            items = [
                DataItem(tracking_id=item.tracking_id, item=cast(Any, item.item).as_id().dump()) for item in page.items
            ]
            return page.create_from(items)

        return as_id


@dataclass
class EdgeToDelete(ToDelete):
    def get_process_function(
        self, client: ToolkitClient, logger: FileWithAggregationLogger
    ) -> Callable[[Page[ResourceResponseProtocol]], Page[JsonVal]]:
        def as_id(page: Page[ResourceResponseProtocol]) -> Page[JsonVal]:
            items: list[DataItem[JsonVal]] = [
                DataItem(
                    tracking_id=item.tracking_id,
                    item={
                        "space": cast(Edge, item.item).space,
                        "externalId": cast(Edge, item.item).external_id,
                        "instanceType": "edge",
                    },
                )
                for item in page.items
            ]
            return page.create_from(items)

        return as_id


@dataclass
class NodesToDelete(ToDelete):
    delete_datapoints: bool
    delete_file_content: bool

    def get_process_function(
        self, client: ToolkitClient, logger: FileWithAggregationLogger
    ) -> Callable[[Page[ResourceResponseProtocol]], Page[JsonVal]]:
        def check_for_data(page: Page[ResourceResponseProtocol]) -> Page[JsonVal]:
            tracking_by_node_id = {
                InstanceId(instance_id=cast(Any, item.item).as_id()): item.tracking_id for item in page.items
            }
            timeseries_ids: set[NodeId] = set()
            files_ids: set[NodeId] = set()
            if not self.delete_datapoints:
                timeseries = client.timeseries.retrieve(list(tracking_by_node_id), ignore_unknown_ids=True)
                timeseries_ids = {ts.instance_id for ts in timeseries if ts.instance_id is not None}
            if not self.delete_file_content:
                files = client.filemetadata.retrieve(list(tracking_by_node_id), ignore_unknown_ids=True)
                files_ids = {f.instance_id for f in files if f.instance_id is not None}
            for node_id in timeseries_ids:
                tracking_id = tracking_by_node_id.get(InstanceId(instance_id=node_id))
                if tracking_id:
                    logger.log(
                        LogEntryV2(
                            id=tracking_id,
                            severity=Severity.skipped,
                            label="Has datapoints",
                            message=f"Skipped node {node_id} as it has datapoints",
                        )
                    )
            for node_id in files_ids:
                tracking_id = tracking_by_node_id.get(InstanceId(instance_id=node_id))
                if tracking_id:
                    logger.log(
                        LogEntryV2(
                            id=tracking_id,
                            severity=Severity.skipped,
                            label="Has file content",
                            message=f"Skipped node {node_id} as it has file content",
                        )
                    )

            result: list[DataItem[JsonVal]] = []
            for item in page.items:
                node_id = cast(Any, item.item).as_id()
                if node_id not in timeseries_ids and node_id not in files_ids:
                    dumped = node_id.dump(include_instance_type=True)
                    result.append(DataItem(tracking_id=item.tracking_id, item=dumped))
            return page.create_from(result)

        return check_for_data


@dataclass
class IdResourceToDelete(ToDelete):
    def get_process_function(
        self, client: ToolkitClient, logger: FileWithAggregationLogger
    ) -> Callable[[Page[ResourceResponseProtocol]], Page[JsonVal]]:
        def as_id(page: Page[ResourceResponseProtocol]) -> Page[JsonVal]:
            # We know that all id resources have an id attribute
            items: list[DataItem[JsonVal]] = [
                DataItem(tracking_id=item.tracking_id, item={"id": cast(Any, item.item).id}) for item in page.items
            ]
            return page.create_from(items)

        return as_id

    def get_tracking_id(self, resource: ResourceResponseProtocol) -> str:
        return str(cast(Any, resource).id)


@dataclass
class ExternalIdToDelete(ToDelete):
    def get_process_function(
        self, client: ToolkitClient, logger: FileWithAggregationLogger
    ) -> Callable[[Page[ResourceResponseProtocol]], Page[JsonVal]]:
        def as_external_id(page: Page[ResourceResponseProtocol]) -> Page[JsonVal]:
            # We know that all external id resources have an external_id attribute
            items: list[DataItem[JsonVal]] = [
                DataItem(tracking_id=item.tracking_id, item={"externalId": cast(Any, item.item).external_id})
                for item in page.items
            ]
            return page.create_from(items)

        return as_external_id

    def get_tracking_id(self, resource: ResourceResponseProtocol) -> str:
        return str(cast(Any, resource).external_id)


@dataclass
class AssetToDelete(IdResourceToDelete):
    recursive: bool

    def get_extra_fields(self) -> dict[str, JsonVal]:
        return {"recursive": self.recursive}


class PurgeCommand(ToolkitCommand):
    BATCH_SIZE_DM = 1000
    DENIED_VIEW_IDS: frozenset[ViewId] = frozenset({INSTANCE_SOURCE_VIEW_ID, INSTANCE_SPACE_RELOCATION_SOURCE_VIEW_ID})

    def space(
        self,
        client: ToolkitClient,
        selected_space: str,
        log_dir: Path,
        include_space: bool = False,
        delete_datapoints: bool = False,
        delete_file_content: bool = False,
        dry_run: bool = False,
        verbose: bool = False,
    ) -> DeployResults:
        retrieved_stats = client.statistics.spaces.retrieve([SpaceId(space=selected_space)])
        if not retrieved_stats:
            raise ToolkitMissingResourceError(f"Space {selected_space!r} does not exist")
        stats = retrieved_stats[0]

        instance_count = stats.nodes + stats.edges

        # TEMPORARY: The GET /models/statistics endpoint requires datamodelsAcl:read with All scope.
        # This check will be removed once DMS limits are available through the limits service.
        if instance_count > 0 and client.token.verify_acls([DataModelsAcl(actions=["READ"], scope=AllScope())]):
            raise AuthorizationError(
                "Purging spaces containing instances currently requires datamodelsAcl:read with All scope."
            )

        if stats.total_containers > 0:
            container_ids = [
                ContainerId(space=c.space, external_id=c.external_id)
                for c in client.containers.list(
                    filter=ContainerFilter(space=selected_space, used_for=["node", "edge", "all", "record"])
                )
            ]
            inspect_results = client.containers.inspect(container_ids)
            in_scope_view_ids = [
                view
                for inspected in inspect_results
                for view in inspected.inspection_results.involved_views
                if view.space == selected_space
            ]
            validate_no_out_of_scope_view_references(
                inspect_results, in_scope_view_ids, action="purging this space", scope="space", console=client.console
            )

        if not dry_run:
            if instance_count > 0:
                project_instance_statistics = client.statistics.retrieve().instances
                validate_soft_delete_capacity(
                    project_instance_statistics.soft_deleted_instances,
                    project_instance_statistics.soft_deleted_instances_limit,
                    instance_count,
                    action="purging this space (including its instances)",
                )
                print_soft_delete_panel(
                    project_instance_statistics.soft_deleted_instances,
                    project_instance_statistics.soft_deleted_instances_limit,
                    instance_count,
                    client.console,
                )
                acknowledge_soft_delete = questionary.confirm(
                    "Do you understand the soft-delete resource limit impact and wish to continue?",
                    default=False,
                ).ask()
                if not acknowledge_soft_delete:
                    return DeployResults([], "purge", dry_run=dry_run)
            self._print_panel("space", selected_space)

            confirm = confirm_by_typing_project_name(
                f"You are about purge the {selected_space!r} space", client.config.project, client.console
            )
            if not confirm:
                return DeployResults([], "purge", dry_run=dry_run)
            self._validate_production(client, "space")

        # ValidateAuth
        # We check for write even in dry-run mode. This is because dry-run is expected to fail
        # if the user cannot perform the purge.
        required_acls: list[AclType] = []
        if include_space or (stats.total_containers + stats.views + stats.data_models) > 0:
            required_acls.append(
                DataModelsAcl(actions=["READ", "WRITE"], scope=SpaceIDScope(space_ids=[selected_space]))
            )
        if (stats.nodes + stats.edges) > 0:
            required_acls.append(
                DataModelInstancesAcl(actions=["READ", "WRITE"], scope=SpaceIDScope(space_ids=[selected_space]))
            )
        if required_acls and (missing := client.token.verify_acls(required_acls)):
            raise client.token.create_error(missing, action=f"purging {selected_space} space")

        to_delete = self._create_to_delete_list_purge_space(client, delete_datapoints, delete_file_content, stats)
        if dry_run:
            results = DeployResults([], "purge", dry_run=True)
            for item in to_delete:
                results[item.display_name] = ResourceDeployResult(item.display_name, deleted=item.total)
            if include_space:
                space_loader = SpaceIO(client)
                results[space_loader.display_name] = ResourceDeployResult(space_loader.display_name, deleted=1)
        else:
            results = self._delete_resources(to_delete, client, verbose, selected_space, None, log_dir)
            if include_space:
                self._delete_space(client, selected_space, results)
        print(results.counts_table(exclude_columns={"Created", "Changed", "Total"}))
        return results

    @staticmethod
    def _create_to_delete_list_purge_space(
        client: ToolkitClient, delete_datapoints: bool, delete_file_content: bool, stats: SpaceStatisticsResponse
    ) -> list[ToDelete]:
        config = client.config
        to_delete = [
            EdgeToDelete(EdgeIO(client), stats.edges, config.create_api_url("/models/instances/delete")),
            NodesToDelete(
                NodeIO(client),
                stats.nodes,
                config.create_api_url(
                    "/models/instances/delete",
                ),
                delete_datapoints=delete_datapoints,
                delete_file_content=delete_file_content,
            ),
            DataModelingToDelete(
                DataModelIO(client),
                stats.data_models,
                config.create_api_url("/models/datamodels/delete"),
            ),
            DataModelingToDelete(ViewIO(client), stats.views, config.create_api_url("/models/views/delete")),
            DataModelingToDelete(
                ContainerIO(client),
                stats.total_containers,
                config.create_api_url("/models/containers/delete"),
            ),
        ]
        return to_delete

    def _delete_space(self, client: ToolkitClient, selected_space: str, results: DeployResults) -> None:
        space_loader = SpaceIO(client)
        try:
            space_loader.delete([SpaceId(space=selected_space)])
            print(f"Space {selected_space} deleted")
        except ToolkitAPIError as e:
            self.warn(HighSeverityWarning(f"Failed to delete space {selected_space!r}: {e}"))
        else:
            results[space_loader.display_name] = ResourceDeployResult(space_loader.display_name, deleted=1)

    def _delete_resources(
        self,
        delete_plan: list[ToDelete],
        client: ToolkitClient,
        verbose: bool,
        space: str | None,
        data_set_external_id: str | None,
        log_dir: Path,
    ) -> DeployResults:
        results = DeployResults([], "purge", dry_run=False)
        console = Console()
        ensure_ignored(log_dir)
        with (
            HTTPClient(client.config, max_retries=10) as delete_client,
            NDJsonWriter(
                log_dir, kind="PurgeLogs", default_filestem=self._log_filestem(), compression=Uncompressed
            ) as log_writer,
        ):
            logger = FileWithAggregationLogger(log_writer)
            for step in delete_plan:
                if step.total == 0:
                    results[step.display_name] = ResourceDeployResult(step.display_name, deleted=0)
                    continue
                logger.reset()
                executor = ProducerWorkerExecutor[Page[ResourceResponseProtocol], Page[JsonVal]](
                    download_iterable=self._iterate_batch(
                        step, space, data_set_external_id, batch_size=self.BATCH_SIZE_DM, logger=logger
                    ),
                    process=step.get_process_function(client, logger),
                    write=partial(
                        self._purge_batch,
                        delete_item=step,
                        delete_url=step.delete_url,
                        delete_client=delete_client,
                        logger=logger,
                    ),
                    max_queue_size=10,
                    total_item_count=step.total,
                    download_description=f"Downloading {step.display_name}",
                    process_description=f"Preparing {step.display_name} for deletion",
                    write_description=f"Deleting {step.display_name}",
                    console=console,
                    verbose=verbose,
                )
                executor.run()
                item_result = logger.finalize(is_dry_run=False)

                display_item_results(item_result, title=f"{step.display_name} purge results", console=console)
                self.tracker.track(
                    DataTracking.from_item_results("PurgeResult", step.crud.display_name, item_result), client
                )
                logger.write_success()
                logger.force_write()
                # Adapt item results to ResourceDeployResult. It is another refactoring to remove the
                # ResourceDeployResult (together with deployv1)
                delete_results = DeleteResults.from_item_results(item_result)
                results[step.display_name] = ResourceDeployResult(
                    step.display_name, deleted=delete_results.deleted, unchanged=delete_results.failed
                )
                executor.raise_on_error()
        return results

    @staticmethod
    def _iterate_batch(
        step: ToDelete,
        selected_space: str | None,
        data_set_external_id: str | None,
        batch_size: int,
        logger: FileWithAggregationLogger,
    ) -> Iterable[Page[ResourceResponseProtocol]]:
        batch: list[DataItem[ResourceResponseProtocol]] = []
        for resource in step.crud.iterate(space=selected_space, data_set_external_id=data_set_external_id):
            tracking_id = step.get_tracking_id(resource)
            batch.append(DataItem(tracking_id=tracking_id, item=resource))
            if len(batch) >= batch_size:
                logger.register([item.tracking_id for item in batch])
                yield Page(worker_id="main", items=batch)
                batch = []
        if batch:
            logger.register([item.tracking_id for item in batch])
            yield Page(worker_id="main", items=batch)

    @staticmethod
    def _purge_batch(
        page: Page[JsonVal],
        delete_item: ToDelete,
        delete_url: str,
        delete_client: HTTPClient,
        logger: FileWithAggregationLogger,
    ) -> None:
        if not page.items:
            return

        responses = delete_client.request_items_retries(
            ItemsRequest(
                endpoint_url=delete_url,
                method="POST",
                items=page.items,
                extra_body_fields=delete_item.get_extra_fields(),
            )
        )
        for response in responses:
            if isinstance(response, ItemsSuccessResponse):
                pass
            elif isinstance(response, ItemsFailedRequest):
                for id in response.ids:
                    logger.log(
                        LogEntryV2(
                            id=id,
                            severity=Severity.failure,
                            label="Failed request",
                            message=response.error_message,
                        )
                    )
            elif isinstance(response, ItemsFailedResponse):
                for id in response.ids:
                    logger.log(
                        LogEntryV2(
                            id=id,
                            severity=Severity.failure,
                            label=f"Failed response {response.status_code}",
                            message=response.error_message,
                        )
                    )

    def dataset(
        self,
        client: ToolkitClient,
        selected_data_set_external_id: str,
        log_dir: Path,
        archive_dataset: bool = False,
        include_data: bool = True,
        include_configurations: bool = False,
        asset_recursive: bool = False,
        dry_run: bool = False,
        auto_yes: bool = False,
        verbose: bool = False,
    ) -> DeployResults:
        """Purge a dataset and all its content

        Args:
            client: The ToolkitClient to use
            selected_data_set_external_id:  The external ID of the dataset to purge
            archive_dataset:  Whether to archive the dataset itself after the purge
            include_data: Whether to include data (assets, events, time series, files, sequences, 3D models, relationships, labels) in the purge
            include_configurations: Whether to include configurations (workflows, transformations, extraction pipelines) in the purge
            asset_recursive: Whether to recursively delete assets.
            dry_run: Whether to perform a dry run
            auto_yes:  Whether to automatically confirm the purge
            verbose:  Whether to print verbose output

        Returns:
            DeployResults: The results of the purge operation

        """
        # Warning Messages
        if not dry_run:
            self._print_panel("dataSet", selected_data_set_external_id)
        if not dry_run and not auto_yes:
            confirm = confirm_by_typing_project_name(
                f"You are about to purge the {selected_data_set_external_id!r} dataSet",
                client.config.project,
                client.console,
            )
            if not confirm:
                return DeployResults([], "purge", dry_run=dry_run)
            self._validate_production(client, "dataset")

        # Validate Auth
        data_set_id = client.lookup.data_sets.id(selected_data_set_external_id)
        if data_set_id is None:
            raise ToolkitMissingResourceError(f"DataSet {selected_data_set_external_id!r} does not exist")
        actions: list[Literal["READ", "WRITE"]] = ["READ"] if dry_run else ["READ", "WRITE"]
        required_acls: list[AclType] = []
        if include_data:
            required_acls.extend(
                [
                    AssetsAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                    EventsAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                    TimeSeriesAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                    FilesAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                    SequencesAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                    RelationshipsAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                    LabelsAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                    ThreeDAcl(
                        actions=["READ"] if dry_run else ["READ", "DELETE"], scope=DataSetScope(ids=[data_set_id])
                    ),
                ]
            )
        if include_configurations:
            required_acls.extend(
                [
                    WorkflowOrchestrationAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                    TransformationsAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                    ExtractionConfigsAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                    ExtractionPipelinesAcl(actions=actions, scope=DataSetScope(ids=[data_set_id])),
                ]
            )
        if archive_dataset:
            required_acls.append(DataSetsAcl(actions=["READ", "WRITE"], scope=IDScope(ids=[data_set_id])))
        if include_data or include_configurations or archive_dataset:
            data_sets = client.datasets.retrieve([InternalId(id=data_set_id)], ignore_unknown_ids=True)
            if any(data_set.write_protected is True for data_set in data_sets):
                required_acls.append(DataSetsAcl(actions=["OWNER"], scope=IDScope(ids=[data_set_id])))
        if required_acls and (missing := client.token.verify_acls(required_acls)):
            raise client.token.create_error(missing, action=f"purging {selected_data_set_external_id} dataset")

        to_delete: list[ToDelete] = self._create_to_delete_list_purge_dataset(
            client,
            include_data,
            include_configurations,
            selected_data_set_external_id,
            asset_recursive,
        )
        if dry_run:
            results = DeployResults([], "purge", dry_run=True)
            for item in to_delete:
                results[item.display_name] = ResourceDeployResult(item.display_name, deleted=item.total)
        else:
            results = self._delete_resources(to_delete, client, verbose, None, selected_data_set_external_id, log_dir)
        print(results.counts_table(exclude_columns={"Created", "Changed", "Total"}))
        if archive_dataset and not dry_run:
            self._archive_dataset(client, selected_data_set_external_id)
        return results

    @staticmethod
    def _archive_dataset(client: ToolkitClient, data_set: str) -> None:
        # The Toolkit client does not have a way to update a dataset externalId, so
        # we use a direct HTTP request to do the update
        request = RequestMessage(
            endpoint_url=client.config.create_api_url("/datasets/update"),
            method="POST",
            body_content={
                "items": [
                    {
                        "externalId": data_set,
                        "update": {
                            "externalId": {"set": str(uuid.uuid4())},
                            "metadata": {"add": {"archived": "true"}},
                            "writeProtected": {"set": True},
                        },
                    }
                ]
            },
        )
        result = client.http_client.request_single_retries(request)
        _ = result.get_success_or_raise(request)
        print(f"DataSet {data_set} archived")

    @staticmethod
    def _create_to_delete_list_purge_dataset(
        client: ToolkitClient,
        include_data: bool,
        include_configurations: bool,
        data_set_external_id: str,
        asset_recursive: bool,
    ) -> list[ToDelete]:
        config = client.config
        to_delete: list[ToDelete] = []

        if include_data:
            three_d_crud = ThreeDModelIO(client)
            to_delete.extend(
                [
                    ExternalIdToDelete(
                        RelationshipIO(client),
                        RelationshipAggregator(client).count(data_set_external_id=data_set_external_id),
                        config.create_api_url("/relationships/delete"),
                    ),
                    IdResourceToDelete(
                        EventIO(client),
                        EventAggregator(client).count(data_set_external_id=data_set_external_id),
                        config.create_api_url("/events/delete"),
                    ),
                    IdResourceToDelete(
                        FileMetadataIO(client),
                        FileAggregator(client).count(data_set_external_id=data_set_external_id),
                        config.create_api_url("/files/delete"),
                    ),
                    IdResourceToDelete(
                        TimeSeriesIO(client),
                        TimeSeriesAggregator(client).count(data_set_external_id=data_set_external_id),
                        config.create_api_url("/timeseries/delete"),
                    ),
                    IdResourceToDelete(
                        SequenceIO(client),
                        SequenceAggregator(client).count(data_set_external_id=data_set_external_id),
                        config.create_api_url("/sequences/delete"),
                    ),
                    IdResourceToDelete(
                        three_d_crud,
                        sum(1 for _ in three_d_crud.iterate(data_set_external_id=data_set_external_id)),
                        config.create_api_url("/3d/models/delete"),
                    ),
                    AssetToDelete(
                        AssetIO(client),
                        AssetAggregator(client).count(data_set_external_id=data_set_external_id),
                        config.create_api_url("/assets/delete"),
                        recursive=asset_recursive,
                    ),
                    ExternalIdToDelete(
                        LabelIO(client),
                        LabelCountAggregator(client).count(data_set_external_id=data_set_external_id),
                        config.create_api_url("/labels/delete"),
                    ),
                ]
            )
        if include_configurations:
            transformation_crud = TransformationIO(client)
            workflow_crud = WorkflowIO(client)
            extraction_pipeline_crud = ExtractionPipelineIO(client)

            to_delete.extend(
                [
                    IdResourceToDelete(
                        transformation_crud,
                        sum(1 for _ in transformation_crud.iterate(data_set_external_id=data_set_external_id)),
                        config.create_api_url("/transformations/delete"),
                    ),
                    ExternalIdToDelete(
                        workflow_crud,
                        sum(1 for _ in workflow_crud.iterate(data_set_external_id=data_set_external_id)),
                        config.create_api_url("/workflows/delete"),
                    ),
                    IdResourceToDelete(
                        extraction_pipeline_crud,
                        sum(1 for _ in extraction_pipeline_crud.iterate(data_set_external_id=data_set_external_id)),
                        config.create_api_url("/extpipes/delete"),
                    ),
                ]
            )
        return to_delete

    @staticmethod
    def _print_panel(resource_type: str, resource: str) -> None:
        print(
            Panel(
                f"[red]WARNING:[/red] This operation [bold]cannot be undone[/bold]! "
                f"Resources in {resource!r} are permanently deleted",
                style="bold",
                title=f"Purge {resource_type}",
                title_align="left",
                border_style="red",
                expand=False,
            )
        )

    def instances(
        self,
        client: ToolkitClient,
        selector: InstanceSelector,
        log_dir: Path,
        dry_run: bool = False,
        unlink: bool = True,
        verbose: bool = False,
    ) -> DeleteResults:
        """Purge instances"""
        self.validate_not_purging_through_denied_view(selector)
        io = InstanceIO(client)
        console = client.console
        missing_acls = self.validate_instance_access(client, selector.get_instance_spaces())
        if unlink:
            missing_acls.extend(self.validate_timeseries_access(client))
            missing_acls.extend(self.validate_file_access(client))
        if missing_acls:
            raise client.token.create_error(missing_acls, action="purging instances")

        total = io.count(selector)
        if total is None or total == 0:
            print("No instances found.")
            return DeleteResults()
        if not dry_run:
            project_instance_statistics = client.statistics.retrieve().instances
            validate_soft_delete_capacity(
                project_instance_statistics.soft_deleted_instances,
                project_instance_statistics.soft_deleted_instances_limit,
                total,
                action="purging the selected instances",
            )
            print_soft_delete_panel(
                project_instance_statistics.soft_deleted_instances,
                project_instance_statistics.soft_deleted_instances_limit,
                total,
                client.console,
            )
            acknowledge_soft_delete = questionary.confirm(
                "Do you understand the soft-delete resource limit impact and wish to continue?",
                default=False,
            ).ask()
            if not acknowledge_soft_delete:
                return DeleteResults()
            self._print_panel("instances", str(selector))

            confirm_purge = confirm_by_typing_project_name(
                f"You are about to purge all {total:,} instances in {selector!s}", client.config.project, client.console
            )
            if not confirm_purge:
                return DeleteResults()
            self._validate_production(client, "instances")
        ensure_ignored(log_dir)
        with (
            HTTPClient(config=client.config) as delete_client,
            NDJsonWriter(
                log_dir, kind="PurgeLogs", default_filestem=self._log_filestem(), compression=Uncompressed
            ) as log_writer,
        ):
            logger = FileWithAggregationLogger(log_writer)
            io.logger = logger

            process: Callable[[Page[InstanceDefinitionId]], Page[InstanceDefinitionId]] = self._no_op
            if unlink:
                process = partial(self._unlink_prepare, client=client, dry_run=dry_run, logger=logger)

            process_str = "Would be unlinking" if dry_run else "Unlinking"
            write_str = "Would be deleting" if dry_run else "Deleting"

            executor = ProducerWorkerExecutor[Page[InstanceDefinitionId], Page[InstanceDefinitionId]](
                download_iterable=io.download_ids(selector),
                process=process,
                write=partial(self._delete_instance_ids, dry_run=dry_run, delete_client=delete_client, logger=logger),
                total_item_count=total,
                max_queue_size=10,
                download_description=f"Retrieving instances from {selector!s}",
                process_description=f"{process_str} instances from files/timeseries" if unlink else "",
                write_description=f"{write_str} instances",
                console=console,
                verbose=verbose,
            )
            executor.run()
            items_results = logger.finalize(is_dry_run=dry_run)
            display_item_results(items_results, title=f"Finished {selector.display_name}", console=console)
            self.tracker.track(DataTracking.from_item_results("PurgeResult", io.KIND, items_results), client)
            logger.write_success()
            logger.force_write()
            executor.raise_on_error()

        return DeleteResults.from_item_results(items_results)

    def _log_filestem(self) -> str:
        log_filestem = f"purge_{date.today().strftime('%Y%m%d')}"
        return log_filestem

    @classmethod
    def _validate_production(cls, client: ToolkitClient, resource_type: str) -> None:
        if "prod" in client.config.project.lower():
            confirm_prod = questionary.confirm(
                f"You are about to purge {resource_type} in {client.config.project} - this looks like a production project. "
                "Are you [bold]really[/bold] sure you want to continue?",
                default=False,
            ).ask()
            if not confirm_prod:
                raise ToolkitValueError(f"Aborted purge of {resource_type} in production project.")

    def validate_not_purging_through_denied_view(self, selector: InstanceSelector) -> None:
        view: SelectedView | None = None
        if isinstance(selector, InstanceViewSelector | InstanceSpaceSelector):
            view = selector.view
        if view is None or view.as_id() not in self.DENIED_VIEW_IDS:
            return
        raise ToolkitValueError(
            f"Cannot purge instances through the [bold]{view.space}:{view.external_id}/{view.version}[/bold] view directly. "
            "This view contains metadata for instances that [bold]also hold data in other views[/bold]. "
            "Deleting instances through this view would irreversibly delete data in those other views as well, "
            "which is likely not what you want.\n"
            f"{HINT_LEAD_TEXT}You may delete these instances through other means if you know what you are doing "
            "and are confident that you want to proceed with deleting them. For example you can use "
            "[bold yellow]cdf data purge space[/] instead or select other views containing the same instances."
        )

    def validate_instance_access(self, client: ToolkitClient, instance_spaces: list[str] | None) -> list[AclType]:
        """Returns the missing ACLs for purging instances."""
        available_scopes = client.token.check_available_scopes(DataModelInstancesAcl, ["READ", "WRITE"])
        space_ids: set[str] = set()
        for scope in available_scopes:
            if isinstance(scope, AllScope):
                # Full access
                return []
            elif isinstance(scope, SpaceIDScope):
                space_ids.update(scope.space_ids)
            else:
                raise RuntimeError("Bug in Toolkit: unexpected scope type returned from check_available_scopes")
        if not space_ids:
            return [DataModelInstancesAcl(actions=["READ", "WRITE"], scope=AllScope())]
        if instance_spaces is None:
            self.warn(
                LimitedAccessWarning(
                    f"You can only purge instances in the following instance spaces: {humanize_collection(space_ids)}."
                )
            )
        elif missing_ids := set(instance_spaces) - space_ids:
            return [DataModelInstancesAcl(actions=["READ", "WRITE"], scope=SpaceIDScope(space_ids=sorted(missing_ids)))]
        return []

    def validate_model_access(self, client: ToolkitClient, view: list[str] | None) -> None:
        space = view[0] if isinstance(view, list) and view and isinstance(view[0], str) else None
        available_scopes = client.token.check_available_scopes(DataModelsAcl, ["READ"])
        space_ids: set[str] = set()
        for scope in available_scopes:
            if isinstance(scope, AllScope):
                return
            elif isinstance(scope, SpaceIDScope):
                space_ids.update(scope.space_ids)
            else:
                raise RuntimeError("Bug in Toolkit: unexpected scope type returned from check_available_scopes")
        if space is not None and space not in space_ids:
            raise client.token.create_error(
                [DataModelsAcl(actions=["READ"], scope=SpaceIDScope(space_ids=[space]))],
                action="reading data models",
            )
        if space is None and space_ids:
            self.warn(
                LimitedAccessWarning(
                    f"You can only select views in the {len(space_ids)} spaces you have access to: {humanize_collection(space_ids)}."
                )
            )
        elif space is None:
            raise client.token.create_error(
                [DataModelsAcl(actions=["READ"], scope=AllScope())],
                action="reading data models",
            )
        return

    def validate_timeseries_access(self, client: ToolkitClient) -> list[AclType]:
        """Returns the missing ACLs for unlinking time series."""
        available_scopes = client.token.check_available_scopes(TimeSeriesAcl, ["READ", "WRITE"])
        if not available_scopes:
            return [TimeSeriesAcl(actions=["READ", "WRITE"], scope=AllScope())]
        ids_by_scope: dict[str, list[str]] = {}
        for scope in available_scopes:
            if isinstance(scope, AllScope):
                return []
            elif isinstance(scope, DataSetScope):
                ids_by_scope.setdefault("dataset", []).extend(client.lookup.data_sets.external_id(scope.ids))
            elif isinstance(scope, AssetRootIDScope):
                ids_by_scope.setdefault("asset root", []).extend(client.lookup.assets.external_id(scope.root_ids))
            elif isinstance(scope, IDScopeLowerCase):
                ids_by_scope.setdefault("time series", []).extend(client.lookup.time_series.external_id(scope.ids))
            else:
                raise RuntimeError("Bug in Toolkit: unexpected scope type returned from check_available_scopes")
        scope_str = humanize_collection(
            [f"{scope_name} ({humanize_collection(ids)})" for scope_name, ids in ids_by_scope.items()],
            bind_word="and",
        )
        self.warn(LimitedAccessWarning(f"You can only unlink time series in the following scopes: {scope_str}."))
        return []

    def validate_file_access(self, client: ToolkitClient) -> list[AclType]:
        """Returns the missing ACLs for unlinking files."""
        available_scopes = client.token.check_available_scopes(FilesAcl, ["READ", "WRITE"])
        if not available_scopes:
            return [FilesAcl(actions=["READ", "WRITE"], scope=AllScope())]
        ids_by_scope: dict[str, list[str]] = {}
        for scope in available_scopes:
            if isinstance(scope, AllScope):
                return []
            elif isinstance(scope, DataSetScope):
                ids_by_scope.setdefault("dataset", []).extend(client.lookup.data_sets.external_id(scope.ids))
            else:
                raise RuntimeError("Bug in Toolkit: unexpected scope type returned from check_available_scopes")
        scope_str = humanize_collection(
            [f"{scope_name} ({humanize_collection(ids)})" for scope_name, ids in ids_by_scope.items()],
            bind_word="and",
        )
        self.warn(LimitedAccessWarning(f"You can only unlink files in the following scopes: {scope_str}."))
        return []

    @staticmethod
    def _no_op(instance_ids: Page[InstanceDefinitionId]) -> Page[InstanceDefinitionId]:
        return instance_ids

    def _unlink_prepare(
        self,
        instance_ids: Page[InstanceDefinitionId],
        client: ToolkitClient,
        dry_run: bool,
        logger: FileWithAggregationLogger,
    ) -> Page[InstanceDefinitionId]:
        self._unlink_timeseries(instance_ids, client, dry_run, logger)
        self._unlink_files(instance_ids, client, dry_run, logger)
        return instance_ids

    @staticmethod
    def _delete_instance_ids(
        page: Page[InstanceDefinitionId],
        dry_run: bool,
        delete_client: HTTPClient,
        logger: FileWithAggregationLogger,
    ) -> None:
        if dry_run:
            logger.apply_to_all_unprocessed("Ready to delete", Severity.info)
            return

        responses = delete_client.request_items_retries(
            ItemsRequest(
                endpoint_url=delete_client.config.create_api_url("/models/instances/delete"),
                method="POST",
                items=page.items,
            )
        )
        for response in responses:
            if isinstance(response, ItemsFailedRequest):
                for id in response.ids:
                    logger.log(
                        LogEntryV2(
                            id=id, severity=Severity.failure, label="Failed request", message=response.error_message
                        )
                    )
            elif isinstance(response, ItemsFailedResponse):
                for id in response.ids:
                    logger.log(
                        LogEntryV2(
                            id=id,
                            severity=Severity.failure,
                            label=f"Failed response {response.status_code}",
                            message=response.error_message,
                        )
                    )

    @staticmethod
    def _unlink_timeseries(
        page: Page[InstanceDefinitionId],
        client: ToolkitClient,
        dry_run: bool,
        logger: FileWithAggregationLogger,
    ) -> None:
        node_items = {InstanceId(instance_id=item.item): item for item in page.items if isinstance(item.item, NodeId)}
        if node_items:
            timeseries = client.timeseries.retrieve(list(node_items.keys()), ignore_unknown_ids=True)
            migrated_timeseries_ids = {
                InternalId(id=ts.id): InstanceId(instance_id=ts.instance_id)
                for ts in timeseries
                if ts.instance_id and ts.pending_instance_id
            }
            if not dry_run and timeseries:
                client.timeseries.unlink_instance_ids(list(migrated_timeseries_ids.keys()))
                for internal_id, value in migrated_timeseries_ids.items():
                    data_item = node_items[value]
                    logger.log(
                        LogEntryV2(
                            id=data_item.tracking_id,
                            label="Unlinked timeseries",
                            severity=Severity.info,
                            message=f"Unlinked TimeSeries with internal ID {internal_id!s} from Node {data_item.item!r}",
                        )
                    )
            elif migrated_timeseries_ids:
                for internal_id, value in migrated_timeseries_ids.items():
                    data_item = node_items[value]
                    logger.log(
                        LogEntryV2(
                            id=data_item.tracking_id,
                            label="Ready to unlink timeseries",
                            severity=Severity.info,
                            message=f"Ready to unlink TimeSeries with internal ID {internal_id!s} from Node {data_item.item!r}",
                        )
                    )

    @staticmethod
    def _unlink_files(
        page: Page[InstanceDefinitionId],
        client: ToolkitClient,
        dry_run: bool,
        logger: FileWithAggregationLogger,
    ) -> None:
        node_items = {InstanceId(instance_id=item.item): item for item in page.items if isinstance(item.item, NodeId)}
        if node_items:
            files = client.filemetadata.retrieve(list(node_items.keys()), ignore_unknown_ids=True)
            migrated_file_ids = {
                InternalId(id=file.id): InstanceId(instance_id=file.instance_id)
                for file in files
                if file.instance_id and file.pending_instance_id
            }
            if not dry_run and files:
                client.filemetadata.unlink_instance_ids(list(migrated_file_ids.keys()))
                for internal_id, value in migrated_file_ids.items():
                    data_item = node_items[value]
                    logger.log(
                        LogEntryV2(
                            id=data_item.tracking_id,
                            label="Unlinked file",
                            severity=Severity.info,
                            message=f"Unlinked File with internal ID {internal_id!s} from Node {data_item.item!r}",
                        )
                    )
            elif migrated_file_ids:
                for internal_id, value in migrated_file_ids.items():
                    data_item = node_items[value]
                    logger.log(
                        LogEntryV2(
                            id=data_item.tracking_id,
                            label="Ready to unlink file",
                            severity=Severity.info,
                            message=f"Ready to unlink File with internal ID {internal_id!s} from Node {data_item.item!r}",
                        )
                    )
