# Copyright 2023 Cognite AS
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


import re
import sys
import time
from collections import defaultdict
from collections.abc import Hashable, Iterable, Mapping, Sequence
from graphlib import CycleError, TopologicalSorter
from pathlib import Path
from time import sleep
from typing import Any, Literal, final

from cognite.client import data_modeling as dm
from cognite.client.data_classes import filters
from pydantic import JsonValue, ValidationError
from rich import print
from rich.panel import Panel

from cognite_toolkit._cdf_tk import constants
from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client._resource_base import Identifier
from cognite_toolkit._cdf_tk.client.api.instances import INSTANCE_UPSERT_ENDPOINT
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import (
    ContainerConstraintId,
    ContainerId,
    ContainerIndexId,
    DataModelId,
    EdgeId,
    ExternalId,
    NodeId,
    NodeUntypedId,
    SpaceId,
    ViewId,
    ViewNoVersionId,
)
from cognite_toolkit._cdf_tk.client.request_classes.filters import (
    ContainerFilter,
    DataModelFilter,
    InstanceFilter,
    ViewFilter,
)
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    Container,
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
    View,
    ViewCorePropertyResponse,
    ViewRequest,
    ViewResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    DirectNodeRelation as ClientDirectNodeRelation,
)
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import (
    RequiresConstraintDefinition as ClientRequiresConstraintDefinition,
)
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling._instance import InstanceSlimDefinition
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling._view_property import (
    EdgeProperty,
    ReverseDirectRelationProperty,
    ViewCorePropertyRequest,
)
from cognite_toolkit._cdf_tk.client.resource_classes.graphql_data_model import (
    GraphQLDataModelRequest,
    GraphQLDataModelResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.group import (
    AclType,
    AllScope,
    DataModelInstancesAcl,
    DataModelsAcl,
    ScopeDefinition,
    SpaceIDScope,
)
from cognite_toolkit._cdf_tk.constants import (
    BUILD_FOLDER_ENCODING,
    CONTAINER_UPSERT_BATCH_LIMIT,
    HAS_DATA_FILTER_LIMIT,
    URL,
    VIEW_UPSERT_BATCH_LIMIT,
)
from cognite_toolkit._cdf_tk.exceptions import (
    GraphQLParseError,
    ToolkitCycleError,
    ToolkitFileNotFoundError,
    ToolkitValueError,
)
from cognite_toolkit._cdf_tk.feature_flags import Flags
from cognite_toolkit._cdf_tk.resource_ios._base_ios import (
    REJECTED_VALUE,
    FailedReadExtra,
    ReadExtra,
    ResourceContainerIO,
    ResourceIO,
    SuccessExtra,
    WarningHandler,
)
from cognite_toolkit._cdf_tk.rule_registry import ErrorRule, WarningRule
from cognite_toolkit._cdf_tk.utils import (
    GraphQLParser,
    calculate_hash,
    humanize_collection,
    load_yaml_inject_variables,
    quote_int_value_by_key_in_yaml,
    safe_read,
    to_diff,
)
from cognite_toolkit._cdf_tk.utils.acl_helper import as_instance_acl_actions, space_scoped_resource
from cognite_toolkit._cdf_tk.utils.diff_list import diff_list_identifiable, dm_identifier
from cognite_toolkit._cdf_tk.utils.tarjan import pack_into_batches
from cognite_toolkit._cdf_tk.yaml_classes import (
    ContainerYAML,
    DataModelYAML,
    EdgeYAML,
    GraphQLDataModelYAML,
    NodeYAML,
    SpaceYAML,
    ViewYAML,
)
from cognite_toolkit._cdf_tk.yaml_classes.container_field_definitions import (
    DirectNodeRelation,
    RequiresConstraintDefinition,
)
from cognite_toolkit._cdf_tk.yaml_classes.view_field_definitions import (
    ContainerViewProperty,
    EdgeConnectionDefinition,
    ReverseDirectRelationConnectionDefinition,
    ViewReference,
)

_UNSUPPORTED_SPACE_REMOVAL = WarningRule(
    code="UNSUPPORTED-RESOURCE-REMOVAL",
    resource_types=("Space",),
    context="Deploy",
    reported_when="The space is global and can't be deleted.",
)
_EXCEEDED_LIMIT = WarningRule(
    code="EXCEEDED-LIMIT",
    resource_types=("Container", "View"),
    context="Deploy",
    reported_when="A large set of resources depend on each other, and the deployment might fail because of API batch size limits.",
)
_EXCEEDED_DESCRIPTION_LIMIT = WarningRule(
    code="EXCEEDED-LIMIT",
    resource_types=("Data model",),
    context="Deploy",
    reported_when="The description is longer than the limit, and the Cognite Toolkit truncates it.",
)
_INVALID_CONTAINER_CHANGE = WarningRule(
    code="INVALID-RESOURCE-CHANGE",
    resource_types=("Container",),
    context="Deploy",
    reported_when="CDF doesn't apply a container change during deployment.",
)
_UNVERIFIED_REFERENCED_RESOURCE = WarningRule(
    code="UNVERIFIED-REFERENCED-RESOURCE",
    resource_types=("Container", "View"),
    context="Deploy",
    reported_when="The referenced containers or views weren't found, or you lack access to them.",
)
_MISSING_GRAPHQL_FILE = ErrorRule(
    code="MISSING-REFERENCED-FILE",
    resource_types=("Data model",),
    context="Build",
    reported_when="The GraphQL file for the data model is missing.",
)


@final
class SpaceIO(ResourceContainerIO[SpaceId, SpaceRequest, SpaceResponse, SpaceYAML]):
    item_name = "nodes and edges"
    folder_name = "data_modeling"
    resource_cls = SpaceResponse
    resource_write_cls = SpaceRequest
    kind = "Space"
    yaml_cls = SpaceYAML
    dependencies = frozenset()
    _doc_url = "Spaces/operation/ApplySpaces"
    delete_recreate_limit_seconds: int = 10

    def __init__(self, client: ToolkitClient, on_warning: WarningHandler | None = None) -> None:
        super().__init__(client, on_warning=on_warning)
        self._deleted_time_by_id: dict[SpaceId, float] = {}

    @property
    def display_name(self) -> str:
        return "spaces"

    @classmethod
    def get_minimum_scope(cls, items: Sequence[SpaceRequest]) -> ScopeDefinition:
        return space_scoped_resource(items)

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope | SpaceIDScope):
            yield DataModelsAcl(actions=sorted(actions), scope=scope)

    @classmethod
    def get_id(cls, item: SpaceRequest | SpaceResponse | SpaceId | dict) -> SpaceId:
        if isinstance(item, SpaceId):
            return item
        if isinstance(item, dict):
            return SpaceId(space=item["space"])
        return item.as_id()

    @classmethod
    def dump_id(cls, id: SpaceId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_dependencies(cls, resource: SpaceYAML) -> "Iterable[tuple[type[ResourceIO], Identifier]]":
        return []

    def dump_resource(self, resource: SpaceResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        dumped = resource.as_request_resource().dump()
        has_local = local is not None
        local = local or {}
        for key in ["description", "name"]:
            if has_local and dumped.get(key) is None and key not in local:
                # Set to null by server.
                dumped.pop(key, None)
        return dumped

    def create(self, items: Sequence[SpaceRequest]) -> list[SpaceResponse]:
        for item in items:
            item_id = self.get_id(item)
            if item_id in self._deleted_time_by_id:
                elapsed_since_delete = time.perf_counter() - self._deleted_time_by_id[item_id]
                if elapsed_since_delete < self.delete_recreate_limit_seconds:
                    time.sleep(self.delete_recreate_limit_seconds - elapsed_since_delete)
        return self.client.spaces.create(items)

    def retrieve(self, ids: Sequence[SpaceId]) -> list[SpaceResponse]:
        return self.client.spaces.retrieve(list(ids))

    def update(self, items: Sequence[SpaceRequest]) -> list[SpaceResponse]:
        return self.create(items)

    def delete(self, ids: Sequence[SpaceId]) -> list[SpaceId]:
        existing = self.client.spaces.retrieve(list(ids))
        is_global = {space.space for space in existing if space.is_global}
        if is_global:
            self._warn(
                _UNSUPPORTED_SPACE_REMOVAL,
                f"Spaces {humanize_collection(is_global)} are global and cannot be deleted, skipping delete, for these.",
                source_url=self.client.spaces.endpoint_url("delete"),
            )
        to_delete = [space_ref for space_ref in ids if space_ref.space not in is_global]
        self.client.spaces.delete(to_delete)
        for item_id in to_delete:
            self._deleted_time_by_id[item_id] = time.perf_counter()
        return to_delete

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[SpaceResponse]:
        if space:
            yield from self.client.spaces.retrieve([SpaceId(space=space)])
        else:
            for batch in self.client.spaces.iterate(limit=None):
                yield from batch

    def count(self, ids: Sequence[SpaceId]) -> int:
        # Bug in spec of aggregate requiring view_id to be passed in, so we cannot use it.
        # When this bug is fixed, it will be much faster to use aggregate.
        spaces = [space_ref.space for space_ref in ids]

        return sum(len(batch) for batch in self._iterate_over_nodes(spaces)) + sum(
            len(batch) for batch in self._iterate_over_edges(spaces)
        )

    def drop_data(self, ids: Sequence[SpaceId]) -> int:
        spaces = [space_ref.space for space_ref in ids]
        if not spaces:
            return 0
        print(f"[bold]Deleting existing data in spaces {ids}...[/]")
        nr_of_deleted = 0
        for edge_ids in self._iterate_over_edges(spaces):
            self.client.instances.delete(edge_ids)
            nr_of_deleted += len(edge_ids)
        for node_ids in self._iterate_over_nodes(spaces):
            self.client.instances.delete(node_ids)
            nr_of_deleted += len(node_ids)
        return nr_of_deleted

    def _iterate_over_nodes(self, spaces: list[str]) -> Iterable[list[NodeId]]:
        if not spaces:
            return
        filter_ = InstanceFilter(instance_type="node", space=spaces)
        for instances in self.client.instances.iterate(filter=filter_, limit=None):
            yield [inst.as_id() for inst in instances]  # type: ignore[misc]

    def _iterate_over_edges(self, spaces: list[str]) -> Iterable[list[EdgeId]]:
        if not spaces:
            return
        filter_ = InstanceFilter(instance_type="edge", space=spaces)
        for instances in self.client.instances.iterate(filter=filter_, limit=None):
            yield [inst.as_id() for inst in instances]  # type: ignore[misc]


class ContainerIO(ResourceContainerIO[ContainerId, ContainerRequest, ContainerResponse, ContainerYAML]):
    item_name = "nodes and edges"
    folder_name = "data_modeling"
    resource_cls = ContainerResponse
    resource_write_cls = ContainerRequest
    kind = "Container"
    dependencies = frozenset({SpaceIO})
    yaml_cls = ContainerYAML
    _doc_url = "Containers/operation/ApplyContainers"
    sub_folder_name = "containers"

    def __init__(self, client: ToolkitClient, on_warning: WarningHandler | None = None) -> None:
        super().__init__(client, on_warning=on_warning)
        self._container_by_id: dict[ContainerId, ContainerResponse] = {}

    @property
    def display_name(self) -> str:
        return "containers"

    @classmethod
    def get_minimum_scope(cls, items: Sequence[ContainerRequest]) -> ScopeDefinition:
        return space_scoped_resource(items)

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope | SpaceIDScope):
            yield DataModelsAcl(actions=sorted(actions), scope=scope)

    @classmethod
    def get_id(cls, item: ContainerRequest | ContainerResponse | ContainerId | dict) -> ContainerId:
        if isinstance(item, ContainerId):
            return item
        if isinstance(item, dict):
            if missing := tuple(k for k in ("space", "externalId") if k not in item):
                # We need to raise a KeyError with all missing keys to get the correct error message.
                raise KeyError(*missing)
            return ContainerId(space=item["space"], external_id=item["externalId"])
        return item.as_id()

    @classmethod
    def dump_id(cls, id: ContainerId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_dependencies(cls, resource: ContainerYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        """Get all external dependencies for a Container resource.

        This includes:
        - Space dependency
        - Container dependencies from DirectNodeRelation properties
        - Container dependencies from RequiresConstraintDefinition constraints
        """
        yield SpaceIO, SpaceId(space=resource.space)

        # Property-level dependencies
        if resource.properties:
            for prop in resource.properties.values():
                if isinstance(prop.type, DirectNodeRelation) and prop.type.container:
                    yield ContainerIO, prop.type.container.as_id()

        # Constraint-level dependencies
        if resource.constraints:
            for constraint in resource.constraints.values():
                if isinstance(constraint, RequiresConstraintDefinition):
                    yield ContainerIO, constraint.require.as_id()

    def dump_resource(self, resource: ContainerResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        dumped = resource.as_request_resource().dump()
        has_local = local is not None
        local = local or {}
        for key in ["description", "name"]:
            if has_local and dumped.get(key) is None and key not in local:
                # Set to null by server.
                dumped.pop(key, None)

        for key in ["constraints", "indexes"]:
            cdf_value = dumped.get(key)
            local_value = local.get(key)
            if isinstance(cdf_value, dict):
                # Drop server-populated read-only "state" field on each constraint/index.
                for cdf_item in cdf_value.values():
                    if isinstance(cdf_item, dict):
                        cdf_item.pop("state", None)
            if not cdf_value and not local_value:
                # Both sides represent "no constraints/indexes". The API and
                # the local YAML can each express this by not including the
                # keys, or setting them to null, or {}.
                # This normalizes the CDF side to match the shape used locally so the
                # diff doesn't flag a purely cosmetic mismatch.
                if key in local:
                    dumped[key] = local_value
                else:
                    dumped.pop(key, None)
                continue
            if isinstance((cdf_value := dumped.get(key)), dict) and isinstance((local_value := local.get(key)), dict):
                for cdf_id, cdf_item in cdf_value.items():
                    local_item = local_value.get(cdf_id)
                    if isinstance(local_item, dict) and isinstance(cdf_item, dict):
                        for index_prop, default_value in [("bySpace", False), ("cursorable", False)]:
                            if cdf_item.get(index_prop) == default_value and index_prop not in local_item:
                                cdf_item.pop(index_prop, None)
        local_prop_by_id = local.get("properties", {})
        for prop_id, cdf_prop in dumped.get("properties", {}).items():
            if prop_id not in local_prop_by_id:
                continue
            local_prop = local_prop_by_id[prop_id]
            for key, default in [("immutable", False), ("autoIncrement", False), ("nullable", True)]:
                if has_local and cdf_prop.get(key) is default and key not in local_prop:
                    cdf_prop.pop(key, None)
            cdf_type = cdf_prop.get("type", {})
            local_type = local_prop.get("type", {})
            for key, type_default in [("list", False), ("collation", "ucs_basic")]:
                if has_local and cdf_type.get(key) == type_default and key not in local_type:
                    cdf_type.pop(key, None)
            cdf_unit = cdf_type.get("unit", {})
            local_unit = local_type.get("unit", {})
            if (
                has_local
                and isinstance(cdf_unit, dict)
                and isinstance(local_unit, dict)
                and "space" not in local_unit
                and cdf_unit.get("space") == "cdf_units"
            ):
                cdf_unit.pop("space", None)
            if has_local and "usedFor" not in local and dumped.get("usedFor") == "node":
                # Only drop if set to default by server.
                dumped.pop("usedFor", None)
        return dumped

    def create(self, items: Sequence[ContainerRequest]) -> list[ContainerResponse]:
        return self._upsert(items, mode="create")

    def _upsert(self, items: Sequence[ContainerRequest], mode: Literal["create", "update"]) -> list[ContainerResponse]:
        created: list[ContainerResponse] = []
        for batch in self._compute_deploy_batches(items):
            if Flags.v010.is_enabled() and mode == "update":
                constraint_ids, index_ids = self._find_modified_or_deleted_constraints_and_indexes(batch)
                self.client.containers.delete_constraints(
                    sorted(constraint_ids, key=lambda x: (x.space, x.external_id, x.identifier))
                )
                self.client.containers.delete_indexes(
                    sorted(index_ids, key=lambda x: (x.space, x.external_id, x.identifier))
                )
            responses = self.client.containers.create(batch)
            # Keep the lookup cache in sync, otherwise retrieve() would return stale containers.
            for response in responses:
                self._container_by_id[response.as_id()] = response
            created.extend(responses)
        return created

    def _compute_deploy_batches(self, items: Sequence[ContainerRequest]) -> list[list[ContainerRequest]]:
        """Sorts containers into batches based on their dependency graph (requires constraints
        and direct relation container references).

        The API validates a container's dependencies against containers that already exist in CDF,
        as well as against other containers in the same batch. Computes the strongly connected components
        in topological order, then packs consecutive SCCs into batches up to
        CONTAINER_UPSERT_BATCH_LIMIT, so a container is always sent in the same or an earlier batch
        than containers depending on it.
        """
        containers_by_id = {self.get_id(item): item for item in items}

        dependencies_by_id: dict[ContainerId, set[ContainerId]] = defaultdict(set)
        for container_id, container in containers_by_id.items():
            dependencies_by_id[container_id].update(
                dependency
                for dependency in self._direct_container_references(container)
                if dependency in containers_by_id
            )

        batches, oversized_sccs = pack_into_batches(dependencies_by_id, containers_by_id, CONTAINER_UPSERT_BATCH_LIMIT)
        for scc in oversized_sccs:
            self._warn(
                _EXCEEDED_LIMIT,
                f"Found a strongly interdependent set of {len(scc)} containers: {humanize_collection(scc)}. "
                "This might indicate a data model design issue, and the deployment might fail due to API batch size limits.",
                source_url=self.client.containers.endpoint_url("upsert"),
            )
        return batches

    def _find_modified_or_deleted_constraints_and_indexes(
        self, items: list[ContainerRequest]
    ) -> tuple[set[ContainerConstraintId], set[ContainerIndexId]]:
        modified_deleted_constraints: set[ContainerConstraintId] = set()
        modified_deleted_indexes: set[ContainerIndexId] = set()
        cdf_container = self._lookup_containers([self.get_id(item) for item in items], warn=False)
        for item in items:
            item_id = self.get_id(item)
            if item_id not in cdf_container:
                continue
            local_dict = item.dump()
            # dump_resource normalizes server-set default values to match the local representation.
            cdf_dict = self.dump_resource(cdf_container[item_id], local_dict)

            local_constraints = local_dict.get("constraints") or {}
            for constraint_id, cdf_constraint in (cdf_dict.get("constraints") or {}).items():
                if local_constraints.get(constraint_id) != cdf_constraint:
                    modified_deleted_constraints.add(
                        ContainerConstraintId(space=item.space, external_id=item.external_id, identifier=constraint_id)
                    )

            local_indexes = local_dict.get("indexes") or {}
            for index_id, cdf_index in (cdf_dict.get("indexes") or {}).items():
                if local_indexes.get(index_id) != cdf_index:
                    modified_deleted_indexes.add(
                        ContainerIndexId(space=item.space, external_id=item.external_id, identifier=index_id)
                    )
        return modified_deleted_constraints, modified_deleted_indexes

    def retrieve(self, ids: Sequence[ContainerId]) -> list[ContainerResponse]:
        if Flags.v010.is_enabled():
            # We need the container in the update method to check which constraints and indexes have been modified or deleted,
            # so we cache them here to avoid a second API call.
            return list(self._lookup_containers(ids, warn=False).values())
        else:
            return self.client.containers.retrieve(list(ids))

    def update(self, items: Sequence[ContainerRequest]) -> list[ContainerResponse]:
        updated = self._upsert(items, mode="update")
        if not Flags.v010.is_enabled():
            # The API might silently fail to apply some changes.
            updated_by_id = {item.as_id(): item for item in updated}
            for local in items:
                item_id = local.as_id()
                local_dict = local.dump()
                if item_id not in updated_by_id:
                    raise ToolkitAPIError(
                        f"The container {item_id} was not updated due to an unknown error.",
                        code=500,
                    )
                cdf_dict = self.dump_resource(updated_by_id[item_id], local_dict)
                if cdf_dict != local_dict:
                    self._print_container_diff_warning(item_id, local_dict, cdf_dict)
        return updated

    def _print_container_diff_warning(
        self,
        item_id: ContainerId,
        local_dict: dict[str, Any],
        cdf_dict: dict[str, Any],
    ) -> None:
        only_in_cdf_props = sorted(set(cdf_dict.get("properties", {})) - set(local_dict.get("properties", {})))
        only_in_cdf_constraints = sorted(
            set(cdf_dict.get("constraints") or {}) - set(local_dict.get("constraints") or {})
        )
        only_in_cdf_indexes = sorted(set(cdf_dict.get("indexes") or {}) - set(local_dict.get("indexes") or {}))

        lines = [
            f"Container {item_id} has differing config in your local YAML as opposed to CDF.",
            "This may occur if you have tried to remove previously deployed properties, constraints or indexes from a container in your local YAML file.",
            "Please note that CDF containers do not support removing existing property definitions and CDF toolkit currently does not support removing constraints or indexes.",
            "This warning will persist until the discrepancies are resolved.",
        ]
        if only_in_cdf_props:
            lines.append(f"• Properties missing in your local YAML: {', '.join(only_in_cdf_props)}")
        if only_in_cdf_constraints:
            lines.append(f"• Constraints missing in your local YAML: {', '.join(only_in_cdf_constraints)}")
        if only_in_cdf_indexes:
            lines.append(f"• Indexes missing in your local YAML: {', '.join(only_in_cdf_indexes)}")

        self._warn(
            _INVALID_CONTAINER_CHANGE,
            "\n".join(lines),
            source_url=self.client.containers.endpoint_url("upsert"),
            fix=(
                "To remove this warning, you can run 'cdf modules pull' to retrieve the missing container config "
                "from CDF. This will overwrite your local YAML file(s). "
                f"For more details on allowed container changes, see {URL.dm_changes_docs}"
            ),
        )

        is_verbose = "-v" in sys.argv or "--verbose" in sys.argv
        if is_verbose:
            self.console.print(
                Panel(
                    "\n".join(to_diff(cdf_dict, local_dict)),
                    title=f"{self.display_name}: {item_id}",
                    expand=False,
                )
            )
        else:
            self.console.print("    Use -v/--verbose for a full diff.")

    def delete(self, ids: Sequence[ContainerId]) -> list[ContainerId]:
        id_list = list(ids)
        self.client.containers.delete(id_list)
        for container_id in id_list:
            self._container_by_id.pop(container_id, None)
        return id_list

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[ContainerResponse]:
        # By default, only node and edge containers are returned,
        # but we want all containers. Note that `all` means `node` and `edge` in the API.
        filter_ = ContainerFilter(used_for=["node", "edge", "all", "record"])
        if space:
            filter_.space = space
        for batch in self.client.containers.iterate(filter=filter_, limit=None):
            yield from batch

    def count(self, ids: Sequence[ContainerId]) -> int:
        # Bug in spec of aggregate requiring view_id to be passed in, so we cannot use it.
        # When this bug is fixed, it will be much faster to use aggregate.
        existing_containers = self.client.containers.retrieve(list(ids))
        return sum(len(batch) for batch in self._iterate_over_nodes(existing_containers)) + sum(
            len(batch) for batch in self._iterate_over_edges(existing_containers)
        )

    def drop_data(self, ids: Sequence[ContainerId]) -> int:
        nr_of_deleted = 0
        existing_containers = self.client.containers.retrieve(list(ids))
        for node_ids in self._iterate_over_nodes(existing_containers):
            self.client.instances.delete(node_ids)
            nr_of_deleted += len(node_ids)
        for edge_ids in self._iterate_over_edges(existing_containers):
            self.client.instances.delete(edge_ids)
            nr_of_deleted += len(edge_ids)
        return nr_of_deleted

    def _iterate_over_nodes(self, containers: list[ContainerResponse]) -> Iterable[list[NodeId]]:
        container_ids = [container.as_id() for container in containers if container.used_for in ["node", "all"]]
        if not container_ids:
            return
        for container_id_chunk in self._chunker(container_ids, HAS_DATA_FILTER_LIMIT):
            is_container = filters.HasData(
                containers=[dm.ContainerId(space=cid.space, external_id=cid.external_id) for cid in container_id_chunk]
            )
            for instances in self.client.instances.iterate(
                filter=InstanceFilter(instance_type="node", filter=is_container.dump()),
                limit=None,
            ):
                yield [NodeId(space=instance.space, external_id=instance.external_id) for instance in instances]

    def _iterate_over_edges(self, containers: list[ContainerResponse]) -> Iterable[list[EdgeId]]:
        container_ids = [container.as_id() for container in containers if container.used_for in ["edge", "all"]]
        if not container_ids:
            return

        for container_id_chunk in self._chunker(container_ids, HAS_DATA_FILTER_LIMIT):
            is_container = filters.HasData(
                containers=[dm.ContainerId(space=cid.space, external_id=cid.external_id) for cid in container_id_chunk]
            )
            for instances in self.client.instances.iterate(
                filter=InstanceFilter(instance_type="edge", filter=is_container.dump()),
                limit=None,
            ):
                yield [EdgeId(space=instance.space, external_id=instance.external_id) for instance in instances]

    def _lookup_containers(
        self, container_ids: Sequence[ContainerId], warn: bool = True
    ) -> dict[ContainerId, ContainerResponse]:
        ids_to_lookup = [container_id for container_id in container_ids if container_id not in self._container_by_id]
        if ids_to_lookup:
            retrieved_containers = self.client.containers.retrieve(ids_to_lookup)
            for container in retrieved_containers:
                self._container_by_id[container.as_id()] = container
        if warn and (missing_container_ids := set(container_ids) - set(self._container_by_id.keys())):
            self._warn(
                _UNVERIFIED_REFERENCED_RESOURCE,
                f"Containers {humanize_collection(missing_container_ids)} not found or you don't have permission to access them.",
                source_url=self.client.containers.endpoint_url("retrieve"),
            )
        return {
            container_id: self._container_by_id[container_id]
            for container_id in container_ids
            if container_id in self._container_by_id
        }

    @staticmethod
    def _direct_container_references(container: Container) -> Iterable[ContainerId]:
        """Yields the container ids directly referenced by a container's requires constraints
        and direct relation properties."""
        for constraint in (container.constraints or {}).values():
            if isinstance(constraint, ClientRequiresConstraintDefinition):
                yield constraint.require
        for prop in container.properties.values():
            if isinstance(prop.type, ClientDirectNodeRelation) and prop.type.container is not None:
                yield prop.type.container

    def _find_direct_container_dependencies(
        self, container_ids: Sequence[ContainerId]
    ) -> dict[ContainerId, set[ContainerId]]:
        containers_by_id = self._lookup_containers(container_ids)
        container_dependencies: dict[ContainerId, set[ContainerId]] = defaultdict(set)
        for container_id, container in containers_by_id.items():
            container_dependencies[container_id].update(self._direct_container_references(container))
        return container_dependencies

    def _propagate_indirect_container_dependencies(
        self,
        container_dependencies_by_id: dict[ContainerId, set[ContainerId]],
        dependants: Sequence[ContainerId],
    ) -> dict[ContainerId, set[ContainerId]]:
        """Propagate indirect container dependencies using a recursive approach.

        Args:
            container_dependencies_by_id: Mapping of container IDs to their direct dependencies
            dependants: Chain of dependant containers to propagate dependencies to

        Returns:
            Updated dictionary mapping each container ID to all its direct and indirect dependencies
        """
        current_container_id = dependants[0]
        dependencies_to_propagate: set[ContainerId] = set()
        for container_dependency in container_dependencies_by_id[current_container_id]:
            if container_dependency in container_dependencies_by_id:
                # If already processed, propagate its dependencies to current container instead of revisiting it
                dependencies_to_propagate.update(container_dependencies_by_id[container_dependency])
                continue
            self._propagate_indirect_container_dependencies(
                container_dependencies_by_id, [container_dependency, *dependants]
            )
        container_dependencies_by_id[current_container_id].update(dependencies_to_propagate)
        return container_dependencies_by_id

    def _find_direct_and_indirect_container_dependencies(
        self, container_ids: Sequence[ContainerId]
    ) -> dict[ContainerId, set[ContainerId]]:
        container_dependencies_by_id = self._find_direct_container_dependencies(container_ids)
        for container_id in list(container_dependencies_by_id.keys()):
            self._propagate_indirect_container_dependencies(container_dependencies_by_id, [container_id])
        return container_dependencies_by_id

    @staticmethod
    def _chunker(seq: Sequence, size: int) -> Iterable[Sequence]:
        return (seq[pos : pos + size] for pos in range(0, len(seq), size))


class ViewIO(ResourceIO[ViewId, ViewRequest, ViewResponse, ViewYAML]):
    folder_name = "data_modeling"
    resource_cls = ViewResponse
    resource_write_cls = ViewRequest
    kind = "View"
    # StreamIO is added in _streams.py to avoid a circular import.
    dependencies = frozenset({SpaceIO, ContainerIO})
    yaml_cls = ViewYAML
    _doc_url = "Views/operation/ApplyViews"
    sub_folder_name = "views"

    def __init__(
        self,
        client: ToolkitClient,
        topological_sort_implements: bool = False,
        on_warning: WarningHandler | None = None,
    ) -> None:
        super().__init__(client, on_warning=on_warning)
        self._topological_sort_implements = topological_sort_implements
        self._view_by_id: dict[ViewId, ViewResponse] = {}

    @property
    def display_name(self) -> str:
        return "views"

    @classmethod
    def get_minimum_scope(cls, items: Sequence[ViewRequest]) -> ScopeDefinition:
        return space_scoped_resource(items)

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope | SpaceIDScope):
            yield DataModelsAcl(actions=sorted(actions), scope=scope)

    @classmethod
    def get_id(cls, item: ViewRequest | ViewResponse | ViewId | dict) -> ViewId:
        if isinstance(item, ViewId):
            return item
        if isinstance(item, dict):
            if missing := tuple(k for k in ("space", "externalId", "version") if k not in item):
                # We need to raise a KeyError with all missing keys to get the correct error message.
                raise KeyError(*missing)
            return ViewId(space=item["space"], external_id=item["externalId"], version=str(item["version"]))

        return item.as_id()

    @classmethod
    def dump_id(cls, id: ViewId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_dependencies(cls, resource: ViewYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        from ._streams import StreamIO  # local import avoids circular import with _streams.py

        yield SpaceIO, SpaceId(space=resource.space)
        for stream_id in resource.stream_id or []:
            yield StreamIO, ExternalId(external_id=stream_id)

        for implement in resource.implements or []:
            yield ViewIO, implement.as_id()

        if resource.properties:
            for prop in resource.properties.values():
                if isinstance(prop, ContainerViewProperty):
                    yield ContainerIO, prop.container.as_id()
                    if prop.source:
                        yield ViewIO, prop.source.as_id()

                elif isinstance(prop, EdgeConnectionDefinition):
                    yield ViewIO, prop.source.as_id()
                    if prop.edge_source:
                        yield ViewIO, prop.edge_source.as_id()

                elif isinstance(prop, ReverseDirectRelationConnectionDefinition):
                    yield ViewIO, prop.source.as_id()
                    if prop.through.source:
                        yield (
                            (ViewIO if isinstance(prop.through.source, ViewReference) else ContainerIO),
                            prop.through.source.as_id(),
                        )

    @classmethod
    def safe_read(cls, filepath: Path | str) -> str:
        # The version is a string, but the user often writes it as an int.
        # YAML will then parse it as an int, for example, `3_0_2` will be parsed as `302`.
        # This is technically a user mistake, as you should quote the version in the YAML file.
        # However, we do not want to put this burden on the user (knowing the intricate workings of YAML),
        # so we fix it here.
        return quote_int_value_by_key_in_yaml(safe_read(filepath, encoding=BUILD_FOLDER_ENCODING), key="version")

    def dump_resource(self, resource: ViewResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        dumped = resource.as_request_resource().dump()
        local = local or {}
        if not dumped.get("properties") and not local.get("properties"):
            if "properties" in local:
                # In case the properties is an empty dict, we still want to keep it in the dump.
                # such that the dumped evaluates to the same as the local.
                dumped["properties"] = local["properties"]
            else:
                dumped.pop("properties", None)
        if not dumped.get("implements") and not local.get("implements"):
            if "implements" in local:
                # In case the implements is an empty list, we still want to keep it in the dump.
                # such that the dumped evaluates to the same as the local.
                dumped["implements"] = local["implements"]
            else:
                dumped.pop("implements", None)
        if resource.implements and len(resource.implements) > 1 and self._topological_sort_implements:
            # This is a special case that we want to do when we run the cdf dump datamodel command.
            # The issue is as follows:
            # 1. If a data model is deployed through GraphQL, the implements for a child view are sorted
            #   from parent, grandparent, etc.
            # 2. If the grand parent has a direct relation that the parent overwrites to update the source.
            #   The child will get the grandparent's source, not the parent's.
            # We sort the implements in topological order to ensure that the child view get the order grandparent,
            # parent, such that the parent's source is used.
            try:
                dumped["implements"] = [
                    view_id.dump() for view_id in self.topological_sort_implements(resource.implements)
                ]
            except ToolkitCycleError as e:
                self._warn(
                    REJECTED_VALUE,
                    f"Failed to sort implements for view {resource.as_id()}: {e}",
                    source_url=self.client.views.endpoint_url("retrieve"),
                )

        for key in ["filter", "name", "description"]:
            if dumped.get(key) is None and key not in local:
                # Set to null by server.
                dumped.pop(key, None)

        # Remove type = view from implements, if it is not set in local.
        if "implements" in dumped and isinstance((local_implements := local.get("implements")), list):
            try:
                has_type_by_id = {ViewId.model_validate(local): "type" in local for local in local_implements}
            except ValidationError:
                ...
            else:
                for cdf_implement_raw in dumped["implements"]:
                    try:
                        implement_id = ViewId.model_validate(cdf_implement_raw)
                    except ValidationError:
                        continue
                    if not has_type_by_id.get(implement_id, True) and "type" in cdf_implement_raw:
                        cdf_implement_raw.pop("type", None)

        for prop in dumped.get("properties", {}).values():
            if isinstance(prop, dict):
                # targetsList is a read-only field populated by the backend on reverse direct
                # relation connection properties. Drop it from the CDF dump so it doesn't
                # show up as a spurious diff.
                prop.pop("targetsList", None)
        local_properties = local.get("properties", {})
        for prop_id, prop in dumped.get("properties", {}).items():
            if prop_id not in local_properties:
                continue
            local_prop = local_properties[prop_id]
            if all(isinstance(v.get("container"), dict) for v in [prop, local_prop]):
                if prop["container"].get("type") == "container" and "type" not in local_prop["container"]:
                    prop["container"].pop("type", None)
            is_connection_prop = "connectionType" in prop
            is_local_connection_prop = "connectionType" in local_prop
            if (
                is_connection_prop
                and is_local_connection_prop
                and "direction" not in local_prop
                and prop.get("direction") == "outwards"
            ):
                # The API will set the direction to outwards by default, so we remove it from the dump.
                prop.pop("direction", None)
            for key, default in [("description", None), ("name", None), ("source", None), ("edgeSource", None)]:
                if prop.get(key) == default and key not in local_prop:
                    prop.pop(key, None)
        return dumped

    def diff_list(
        self, local: list[Any], cdf: list[Any], json_path: tuple[str | int, ...]
    ) -> tuple[dict[int, int], list[int]]:
        if json_path == ("implements",):
            return diff_list_identifiable(local, cdf, get_identifier=dm_identifier)
        return super().diff_list(local, cdf, json_path)

    def create(self, items: Sequence[ViewRequest]) -> list[ViewResponse]:
        creation_order = self._compute_deploy_batches(items)
        created: list[ViewResponse] = []
        for batch in creation_order:
            created.extend(self.client.views.create(batch))
        return created

    def _compute_deploy_batches(self, items: Sequence[ViewRequest]) -> list[list[ViewRequest]]:
        """Sorts views into batches based on their dependency graph (implements, reverse direct relations,
        and direct relation sources).

        Computes the strongly connected components in topological order, then packs
        consecutive SCCs into batches up to VIEW_UPSERT_BATCH_LIMIT.
        """
        views_by_id = {self.get_id(item): item for item in items}

        self._sort_implements_or_raise_cycle(views_by_id)

        dependencies_by_id: dict[ViewId, set[ViewId]] = defaultdict(set)
        for view_id, view in views_by_id.items():
            dependencies_by_id[view_id].update([parent for parent in view.implements or [] if parent in views_by_id])
            for view_property in (view.properties or {}).values():
                if isinstance(view_property, ReverseDirectRelationProperty):
                    if view_property.source in views_by_id:
                        dependencies_by_id[view_id].add(view_property.source)
                    through_source = view_property.through.source
                    if isinstance(through_source, ViewId) and through_source in views_by_id:
                        dependencies_by_id[view_id].add(through_source)
                elif isinstance(view_property, EdgeProperty):
                    if view_property.source in views_by_id:
                        dependencies_by_id[view_id].add(view_property.source)
                    if view_property.edge_source is not None and view_property.edge_source in views_by_id:
                        dependencies_by_id[view_id].add(view_property.edge_source)
                elif isinstance(view_property, ViewCorePropertyRequest) and view_property.source is not None:
                    if view_property.source in views_by_id:
                        dependencies_by_id[view_id].add(view_property.source)

        batches, oversized_sccs = pack_into_batches(dependencies_by_id, views_by_id, VIEW_UPSERT_BATCH_LIMIT)
        for scc in oversized_sccs:
            self._warn(
                _EXCEEDED_LIMIT,
                f"Found a strongly interdependent set of {len(scc)} views: {humanize_collection(scc)}. "
                "This might indicate a data model design issue, and the deployment might fail due to API batch size limits.",
                source_url=self.client.views.endpoint_url("upsert"),
            )
        return batches

    def retrieve(self, ids: Sequence[ViewId | ViewNoVersionId]) -> list[ViewResponse]:
        return self.client.views.retrieve(list(ids), include_inherited_properties=False)

    def update(self, items: Sequence[ViewRequest]) -> list[ViewResponse]:
        return self.create(items)

    def delete(self, ids: Sequence[ViewId]) -> list[ViewId]:
        to_delete = list(ids)
        attempt_count = 5
        for _attempt_no in range(attempt_count):
            self.client.views.delete(to_delete)
            existing = [view.as_id() for view in self.client.views.retrieve(to_delete)]
            if not existing:
                return list(ids)
            sleep(2)
            to_delete = existing
        msg = f"  [bold yellow]WARNING:[/] Could not delete views {to_delete} after {attempt_count} attempts."
        if self.console:
            self.console.print(msg)
        else:
            print(msg)
        remaining = set(to_delete)
        return [view_id for view_id in ids if view_id not in remaining]

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[ViewResponse]:
        # By default, only node and edge views are returned,
        # but we want all views. Note that 'all' means 'node' and 'edge' in the API.
        filter_ = ViewFilter(space=space, all_versions=True, used_for=["node", "edge", "all", "record"])
        for batch in self.client.views.iterate(filter=filter_, limit=None):
            yield from batch

    def _lookup_views(self, view_ids: list[ViewId]) -> dict[ViewId, ViewResponse]:
        """Looks up views by their IDs and caches them."""
        missing_ids = [view_id for view_id in view_ids if view_id not in self._view_by_id]
        if missing_ids:
            retrieved_views = self.client.views.retrieve(missing_ids, include_inherited_properties=True)
            for view in retrieved_views:
                self._view_by_id[view.as_id()] = view
        return {view_id: self._view_by_id[view_id] for view_id in view_ids if view_id in self._view_by_id}

    def get_readonly_properties(self, view_id: ViewId) -> set[str]:
        """Retrieve the set of read-only properties for a given view."""

        readonly_properties: set[str] = set()

        # Retrieve the view to check its properties
        view = self._lookup_views([view_id]).get(view_id)
        if view is None:
            return readonly_properties

        # Check each property in the view
        for property_identifier, property in view.properties.items():
            if isinstance(
                property, ViewCorePropertyResponse
            ) and property.container_property_identifier in constants.READONLY_CONTAINER_PROPERTIES.get(
                property.container.as_tuple(), set()
            ):
                readonly_properties.add(property_identifier)
        return readonly_properties

    @staticmethod
    def _build_view_implements_dependencies(
        view_by_ids: Mapping[ViewId, View], include: set[ViewId] | None = None
    ) -> dict[ViewId, set[ViewId]]:
        """Build a dependency graph based on view implements relationships.

        Args:
            view_by_ids: Mapping of view IDs to ViewResponse objects
            include: Optional set of view IDs to include in the dependencies, if None, all views are included.

        Returns:
            Dictionary mapping each view ID to the set of view IDs it depends on (implements)
        """
        dependencies: dict[ViewId, set[ViewId]] = {}
        for view_id, view in view_by_ids.items():
            dependencies[view_id] = set()
            for implemented_view_id in view.implements or []:
                if include is None or implemented_view_id in include:
                    dependencies[view_id].add(implemented_view_id)
        return dependencies

    @staticmethod
    def _sort_implements_or_raise_cycle(
        view_by_ids: Mapping[ViewId, View],
    ) -> list[ViewId]:
        """Builds the implements dependency graph and returns views in topological order.

        Raises ToolkitCycleError if there is a cycle in implements.
        """
        parents_by_child = ViewIO._build_view_implements_dependencies(view_by_ids)
        try:
            # static_order() returns a lazy generator in Python 3.11+; must be consumed to trigger CycleError
            return list(TopologicalSorter(parents_by_child).static_order())
        except CycleError as e:
            raise ToolkitCycleError(
                f"Failed to sort views topologically. This is likely due to a cycle in implements. {e.args[1]}"
            )

    def topological_sort_implements(self, view_ids: list[ViewId]) -> list[ViewId]:
        """Sorts the views in topological order based on their implements and through properties."""
        view_by_ids = self._lookup_views(view_ids)
        return self._sort_implements_or_raise_cycle(view_by_ids)

    def topological_sort_container_constraints(self, view_ids: list[ViewId]) -> tuple[list[ViewId], list[ViewId]]:
        """Sorts the views in topological order based on their container constraints.

        Returns:
            A tuple containing the sorted views and cyclic views that could not be sorted (if any).
        """

        view_by_ids = self._lookup_views(view_ids)
        if missing_view_ids := set(view_ids) - set(view_by_ids.keys()):
            self._warn(
                _UNVERIFIED_REFERENCED_RESOURCE,
                f"Views {humanize_collection(missing_view_ids)} not found or you don't have permission to access them, skipping dependency check.",
                source_url=self.client.views.endpoint_url("retrieve"),
            )
            return view_ids, []

        view_to_containers: dict[ViewId, set[ContainerId]] = {}
        container_to_views: defaultdict[ContainerId, set[ViewId]] = defaultdict(set)
        for view_id, view in view_by_ids.items():
            view_to_containers[view_id] = set(view.mapped_containers)
            for container_id in view_to_containers[view_id]:
                container_to_views[container_id].add(view_id)

        container_crud = ContainerIO(self.client, on_warning=self.on_warning)
        container_dependencies_by_id = container_crud._find_direct_and_indirect_container_dependencies(
            list(container_to_views.keys())
        )

        # First, add view dependencies based on implements relationships
        view_dependencies = self._build_view_implements_dependencies(view_by_ids, set(view_to_containers.keys()))

        # Then, add view dependencies based on mapped container constraints
        for view_id, mapped_containers in view_to_containers.items():
            for container_id in mapped_containers:
                # Get all containers this container depends on
                if container_id not in container_dependencies_by_id:
                    continue
                for required_container in container_dependencies_by_id[container_id]:
                    if required_container not in container_to_views:
                        continue
                    # If this view already implements the required container, the requirement is self-satisfied
                    # and we don't need to depend on other views that also implement it (they are peers).
                    if required_container in mapped_containers:
                        continue
                    # This view doesn't implement the required container, so depend on all views that do
                    view_dependencies[view_id].update(container_to_views[required_container])

        cyclic_views: list[ViewId] = []
        for _ in range(
            len(view_dependencies)
        ):  # Ensure an upper bound on the number of iterations we do when removing cycles.
            try:
                TopologicalSorter(view_dependencies).prepare()
                break
            except CycleError as e:
                cycle_nodes = set(e.args[1])
                cyclic_views.extend(cycle_nodes)
                view_dependencies = {k: v - cycle_nodes for k, v in view_dependencies.items() if k not in cycle_nodes}

        sorted_views = list(TopologicalSorter(view_dependencies).static_order())

        return sorted_views, cyclic_views


class GraphQLIO(
    ResourceContainerIO[DataModelId, GraphQLDataModelRequest, GraphQLDataModelResponse, GraphQLDataModelYAML]
):
    folder_name = "data_modeling"
    resource_cls = GraphQLDataModelResponse
    resource_write_cls = GraphQLDataModelRequest
    kind = "GraphQLSchema"
    dependencies = frozenset({SpaceIO, ContainerIO})
    item_name = "views"
    yaml_cls = GraphQLDataModelYAML
    _doc_url = "Data-models/operation/createDataModels"
    _hash_name = "CDFToolkitHash:"

    def __init__(self, client: ToolkitClient, on_warning: WarningHandler | None = None) -> None:
        super().__init__(client, on_warning=on_warning)
        self._graphql_filepath_cache: dict[DataModelId, Path] = {}
        self._datamodels_by_view_id: dict[ViewId, set[DataModelId]] = defaultdict(set)
        self._dependencies_by_datamodel_id: dict[DataModelId, set[ViewId | DataModelId]] = {}

    @property
    def display_name(self) -> str:
        return "graph QL schemas"

    @classmethod
    def get_id(cls, item: GraphQLDataModelRequest | GraphQLDataModelResponse | DataModelId | dict) -> DataModelId:
        if isinstance(item, DataModelId):
            return item
        if isinstance(item, dict):
            if missing := tuple(k for k in ("space", "externalId", "version") if k not in item):
                # We need to raise a KeyError with all missing keys to get the correct error message.
                raise KeyError(*missing)
            return DataModelId(space=item["space"], external_id=item["externalId"], version=str(item["version"]))
        return item.as_id()

    @classmethod
    def dump_id(cls, id: DataModelId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_minimum_scope(cls, items: Sequence[GraphQLDataModelRequest]) -> ScopeDefinition:
        return space_scoped_resource(items)

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope | SpaceIDScope):
            yield DataModelsAcl(actions=sorted(actions), scope=scope)

    @classmethod
    def get_dependencies(cls, resource: GraphQLDataModelYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        """Get all external dependencies for a GraphQL DataModel resource.

        This includes:
        - Space dependency
        """
        yield SpaceIO, SpaceId(space=resource.space)

    @classmethod
    def get_extra_files(cls, filepath: Path, identifier: DataModelId, item: dict[str, Any]) -> Iterable[ReadExtra]:
        """Get extra files for a GraphQL DataModel resource.

        This includes a required .graphql file with the schema.
        """
        graphql_file = cls._get_graphql_file(filepath, dml=item.get("dml"))

        if not graphql_file.is_file():
            yield FailedReadExtra(
                rule=_MISSING_GRAPHQL_FILE,
                error=f"Cannot find GraphQL file for data model {identifier}. Expected {graphql_file.name} adjacent to {filepath.as_posix()}.",
                source_path=graphql_file,
            )
            return

        content = safe_read(graphql_file, encoding=BUILD_FOLDER_ENCODING)
        source_hash = calculate_hash(content, shorten=True)
        yield SuccessExtra(
            source_path=graphql_file,
            source_hash=source_hash,
            suffix=".graphql",
            content=content,
            description="GraphQL schema",
            resource_field="graphQlDml",
            remove_fields=["graphqlFile"],
        )

    @classmethod
    def _get_graphql_file(cls, filepath: Path, dml: str | None = None) -> Path:
        if dml is not None:
            return filepath.parent / str(dml)

        filestem = filepath.stem
        if filestem.lower().endswith(cls.kind.lower()):
            filestem = filestem[: -len(cls.kind)].removesuffix(".").rstrip()

        graphql_file = filepath.parent / f"{filestem}.graphql"
        if not graphql_file.is_file() and filepath.with_suffix(".graphql").exists():
            # Fallback
            graphql_file = filepath.with_suffix(".graphql")

        return graphql_file

    @classmethod
    def safe_read(cls, filepath: Path | str) -> str:
        # The version is a string, but the user often writes it as an int.
        # YAML will then parse it as an int, for example, `3_0_2` will be parsed as `302`.
        # This is technically a user mistake, as you should quote the version in the YAML file.
        # However, we do not want to put this burden on the user (knowing the intricate workings of YAML),
        # so we fix it here.
        return quote_int_value_by_key_in_yaml(safe_read(filepath, encoding=BUILD_FOLDER_ENCODING), key="version")

    def load_resource_file(
        self, filepath: Path, environment_variables: dict[str, str | None] | None = None
    ) -> list[dict[str, Any]]:
        raw_yaml, warning = load_yaml_inject_variables(
            self.safe_read(filepath),
            environment_variables or {},
            original_filepath=filepath,
        )
        if warning:
            self._warn_missing_environment_variables(warning, filepath)
        raw_list = raw_yaml if isinstance(raw_yaml, list) else [raw_yaml]

        for item in raw_list:
            model_id = self.get_id(item)
            graphql_content = item.get("graphQlDml")
            if isinstance(graphql_content, str):
                # The GraphQL DML is already inlined, so we don't need to read the file.
                graphql_source = "inlined"
            else:
                # Find the GraphQL files adjacent to the DML files.
                # The 'dml' key in the YAML may point to a custom graphql file name.
                graphql_file = self._get_graphql_file(filepath, dml=item.get("dml"))
                if not graphql_file.is_file():
                    raise ToolkitFileNotFoundError(
                        f"Failed to find GraphQL file. Expected {graphql_file.name} adjacent to {filepath.as_posix()}"
                    )

                self._graphql_filepath_cache[model_id] = graphql_file
                graphql_content = safe_read(graphql_file, encoding=BUILD_FOLDER_ENCODING)
                graphql_source = graphql_file.as_posix()

            sdk_model_id = dm.DataModelId(
                space=model_id.space, external_id=model_id.external_id, version=model_id.version
            )
            parser = GraphQLParser(graphql_content, sdk_model_id)
            try:
                for view in parser.get_views():
                    view_ref = ViewId(space=view.space, external_id=view.external_id, version=str(view.version or ""))
                    self._datamodels_by_view_id[view_ref].add(model_id)
                deps: set[ViewId | DataModelId] = set()
                for dep in parser.get_dependencies():
                    if isinstance(dep, dm.DataModelId):
                        deps.add(DataModelId(space=dep.space, external_id=dep.external_id, version=str(dep.version)))
                    elif isinstance(dep, dm.ViewId):
                        deps.add(ViewId(space=dep.space, external_id=dep.external_id, version=str(dep.version or "")))
                self._dependencies_by_datamodel_id[model_id] = deps
            except Exception as e:
                # We catch a broad exception here to give a more user-friendly error message.
                raise GraphQLParseError(f"Failed to parse GraphQL file {graphql_source}: {e}") from e

            # Add hash to description
            description = item.get("description", "")
            hash_ = calculate_hash(graphql_content)[:8]
            suffix = f"{self._hash_name}{hash_}"
            if len(description) + len(suffix) > 1024:
                self._warn(
                    _EXCEEDED_DESCRIPTION_LIMIT,
                    f"Description is above limit for {model_id}. Truncating...",
                    source_file=filepath,
                )
                description = description[: 1024 - len(suffix) + 1 - 3] + "..."
            description += f" {suffix}"
            item["description"] = description
            item["graphqlFile"] = hash_
        return raw_list

    def dump_resource(self, resource: GraphQLDataModelResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        dumped = resource.as_request_resource().dump()
        local = local or {}
        for key in ["dml", "preserveDml"]:
            # Local values that are not returned from the API
            if key in local:
                dumped[key] = local[key]

        description = resource.description or ""
        if match := re.match(rf"(.|\n)*( {self._hash_name}([a-f0-9]{{8}}))$", description):
            dumped["graphqlFile"] = match.group(3)
            if "graphQlDml" in local:
                dumped["graphQlDml"] = local["graphQlDml"]
        return dumped

    def create(self, items: Sequence[GraphQLDataModelRequest]) -> list[GraphQLDataModelResponse]:
        creation_order = self._topological_sort(items)

        created_list: list[GraphQLDataModelResponse] = []
        for item in creation_order:
            item_id = item.as_id()
            if item.graph_ql_dml is None:
                graphql_file_content = self._get_graphql_content(item_id)
                if "--verbose" in sys.argv:
                    print(f"Deploying GraphQL schema {item_id}")

                item_with_dml = item.model_copy(update={"graph_ql_dml": graphql_file_content})
            else:
                item_with_dml = item
            created = self.client.graphql_data_models.create([item_with_dml])
            created_list.extend(created)
        return created_list

    def _get_graphql_content(self, data_model_id: DataModelId) -> str:
        filepath = self._graphql_filepath_cache.get(data_model_id)
        if filepath is None:
            raise ToolkitFileNotFoundError(f"Could not find the GraphQL file for {data_model_id}")
        return safe_read(filepath)

    def retrieve(self, ids: Sequence[DataModelId]) -> list[GraphQLDataModelResponse]:
        return self.client.graphql_data_models.retrieve(list(ids), inline_views=False)

    def update(self, items: Sequence[GraphQLDataModelRequest]) -> list[GraphQLDataModelResponse]:
        return self.create(items)

    def delete(self, ids: Sequence[DataModelId]) -> list[DataModelId]:
        retrieved = self.retrieve(ids)
        views = {view for dml in retrieved for view in dml.views or []}
        id_list = list(ids)
        self.client.graphql_data_models.delete(id_list)
        if views:
            self.client.views.delete(list(views))
        return id_list

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[GraphQLDataModelResponse]:
        filter_ = DataModelFilter(space=space) if space else None
        for batch in self.client.graphql_data_models.iterate(filter=filter_, limit=None):
            yield from batch

    def count(self, ids: Sequence[DataModelId]) -> int:
        retrieved = self.retrieve(ids)
        return sum(len(d.views or []) for d in retrieved)

    def drop_data(self, ids: Sequence[DataModelId]) -> int:
        retrieved = self.retrieve(ids)
        view_count = len({view for dml in retrieved for view in dml.views or []})
        return len(self.delete(ids)) + view_count

    def _topological_sort(self, items: Sequence[GraphQLDataModelRequest]) -> list[GraphQLDataModelRequest]:
        to_sort = {item.as_id(): item for item in items}
        dependencies: dict[DataModelId, set[DataModelId]] = {}
        for item in items:
            item_id = item.as_id()
            dependencies[item_id] = set()
            for dependency in self._dependencies_by_datamodel_id.get(item_id, []):
                if isinstance(dependency, DataModelId) and dependency in to_sort:
                    dependencies[item_id].add(dependency)
                elif isinstance(dependency, ViewId):
                    for model_id in self._datamodels_by_view_id.get(dependency, set()):
                        if model_id in to_sort:
                            dependencies[item_id].add(model_id)
        try:
            return [to_sort[item_id] for item_id in TopologicalSorter(dependencies).static_order()]
        except CycleError as e:
            raise ToolkitCycleError(
                f"Cannot create GraphQL schemas. Cycle detected between models {e.args} using the @import directive.",
                *e.args[1:],
            )


@final
class DataModelIO(ResourceIO[DataModelId, DataModelRequest, DataModelResponse, DataModelYAML]):
    folder_name = "data_modeling"
    resource_cls = DataModelResponse
    resource_write_cls = DataModelRequest
    kind = "DataModel"
    dependencies = frozenset({SpaceIO, ViewIO, GraphQLIO})
    yaml_cls = DataModelYAML
    _doc_url = "Data-models/operation/createDataModels"

    @property
    def display_name(self) -> str:
        return "data models"

    @classmethod
    def get_minimum_scope(cls, items: Sequence[DataModelRequest]) -> ScopeDefinition:
        return space_scoped_resource(items)

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope | SpaceIDScope):
            yield DataModelsAcl(actions=sorted(actions), scope=scope)

    @classmethod
    def get_id(cls, item: DataModelRequest | DataModelResponse | DataModelId | dict) -> DataModelId:
        if isinstance(item, DataModelId):
            return item
        if isinstance(item, dict):
            if missing := tuple(k for k in ("space", "externalId", "version") if k not in item):
                # We need to raise a KeyError with all missing keys to get the correct error message.
                raise KeyError(*missing)
            return DataModelId(space=item["space"], external_id=item["externalId"], version=str(item["version"]))
        return item.as_id()

    @classmethod
    def dump_id(cls, id: DataModelId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_dependencies(cls, resource: DataModelYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        """Get all external dependencies for a DataModel resource.

        This includes:
        - Space dependency
        - View dependencies
        """
        yield SpaceIO, SpaceId(space=resource.space)

        for view in resource.views or []:
            yield ViewIO, view.as_id()

    @classmethod
    def safe_read(cls, filepath: Path | str) -> str:
        # The version is a string, but the user often writes it as an int.
        # YAML will then parse it as an int, for example, `3_0_2` will be parsed as `302`.
        # This is technically a user mistake, as you should quote the version in the YAML file.
        # However, we do not want to put this burden on the user (knowing the intricate workings of YAML),
        # so we fix it here.
        return quote_int_value_by_key_in_yaml(safe_read(filepath, encoding=BUILD_FOLDER_ENCODING), key="version")

    def dump_resource(self, resource: DataModelResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        dumped = resource.as_request_resource().dump()
        local = local or {}
        if "views" not in dumped:
            return dumped
        for key in ["name", "description"]:
            if dumped.get(key) is None and key not in local:
                # Set to null by server.
                dumped.pop(key, None)
        # Sorting in the same order as the local file.
        view_order_by_id = {ViewId._load(v): no for no, v in enumerate(local.get("views", []))}
        end_of_list = len(view_order_by_id)
        dumped["views"] = sorted(dumped["views"], key=lambda v: view_order_by_id.get(ViewId._load(v), end_of_list))
        return dumped

    def diff_list(
        self, local: list[Any], cdf: list[Any], json_path: tuple[str | int, ...]
    ) -> tuple[dict[int, int], list[int]]:
        if json_path == ("views",):
            return diff_list_identifiable(local, cdf, get_identifier=dm_identifier)
        return super().diff_list(local, cdf, json_path)

    def create(self, items: Sequence[DataModelRequest]) -> list[DataModelResponse]:
        return self.client.data_models.create(items)

    def retrieve(self, ids: Sequence[DataModelId]) -> list[DataModelResponse]:
        return self.client.data_models.retrieve(list(ids))

    def update(self, items: Sequence[DataModelRequest]) -> list[DataModelResponse]:
        updated = self.client.data_models.create(items)
        # There is a bug in the API not raising an exception if view is removed from a data model.
        # So we check here that the update was fixed.
        updated_by_id = {item.as_id(): item for item in updated}
        for local in items:
            item_id = local.as_id()
            if item_id in updated_by_id:
                views_updated = set(updated_by_id[item_id].views or [])
                views_local = set(local.views or [])
                missing = views_local - views_updated
                extra = views_updated - views_local
                if missing or extra:
                    raise ToolkitAPIError(
                        f"The API did not update the data model, {item_id} correctly. You might have "
                        f"to increase the version number of the data model for it to update.\nMissing views in CDF: {missing}\n"
                        f"Extra views in the CDF: {extra}",
                        code=500,
                    )
            else:
                raise ToolkitAPIError(
                    f"The data model {item_id} was not updated. Please check the data model manually.",
                    code=500,
                )

        return updated

    def delete(self, ids: Sequence[DataModelId]) -> list[DataModelId]:
        id_list = list(ids)
        self.client.data_models.delete(id_list)
        return id_list

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[DataModelResponse]:
        for batch in self.client.data_models.iterate(
            filter=DataModelFilter(space=space, include_global=False, all_versions=True), limit=None
        ):
            yield from batch


@final
class NodeIO(ResourceContainerIO[NodeId, NodeRequest, NodeResponse, NodeYAML]):
    item_name = "nodes"
    folder_name = "data_modeling"
    resource_cls = NodeResponse
    resource_write_cls = NodeRequest
    kind = "Node"
    yaml_cls = NodeYAML
    dependencies = frozenset({SpaceIO, ViewIO, ContainerIO})
    _doc_url = "Instances/operation/applyNodeAndEdges"
    sub_folder_name = "nodes"

    def __init__(
        self,
        client: ToolkitClient,
        view_id: ViewId | None = None,
        on_warning: WarningHandler | None = None,
    ) -> None:
        super().__init__(client, on_warning=on_warning)
        # View ID is used to retrieve nodes with properties.
        self.view_id = view_id
        self._constrained_properties_by_source: dict[ViewId | ContainerId, set[str]] = {}

    @property
    def display_name(self) -> str:
        return "nodes"

    @classmethod
    def get_minimum_scope(cls, items: Sequence[NodeRequest]) -> ScopeDefinition:
        return space_scoped_resource(items)

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope | SpaceIDScope):
            yield DataModelInstancesAcl(actions=as_instance_acl_actions(actions), scope=scope)

    @classmethod
    def get_id(cls, item: NodeRequest | NodeResponse | NodeId | dict) -> NodeId:
        if isinstance(item, NodeId):
            return item
        if isinstance(item, dict):
            if missing := tuple(k for k in ("space", "externalId") if k not in item):
                # We need to raise a KeyError with all missing keys to get the correct error message.
                raise KeyError(*missing)
            return NodeId(space=item["space"], external_id=item["externalId"])
        return item.as_id()

    @classmethod
    def dump_id(cls, id: NodeId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_dependencies(cls, resource: NodeYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        """Get all external dependencies for a Node resource.

        This includes:
        - Space dependency
        - View or Container dependencies from sources
        """
        yield SpaceIO, SpaceId(space=resource.space)

        for source in resource.sources or []:
            if source.source:
                yield (ViewIO if isinstance(source.source, ViewReference) else ContainerIO), source.source.as_id()

        if resource.type:
            yield NodeIO, resource.type.as_id()

    def dump_resource(self, resource: NodeResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        # CDF resource does not have properties set, so we need to do a lookup
        local = local or {}
        sources = [ViewId._load(source["source"]) for source in local.get("sources", []) if "source" in source]

        # Default dump
        dumped = resource.as_request_resource().dump()
        if sources:
            try:
                node_id = resource.as_id()
                res = self.client.instances.retrieve([node_id], source=sources[0])
            except ToolkitAPIError:
                ...
            else:
                if res:
                    # Dump with properties populated.
                    dumped = res[0].as_request_resource().dump()

        if "existingVersion" not in local:
            # Existing version is typically not set when creating nodes, but we get it back
            # when we retrieve the node from the server.
            dumped.pop("existingVersion", None)

        if "instanceType" in dumped and "instanceType" not in local:
            # Toolkit uses file suffix to determine instanceType, so we need to remove it from the CDF resource
            # to match the local resource.
            dumped.pop("instanceType")

        return dumped

    def create(self, items: Sequence[NodeRequest]) -> list[NodeId]:
        created: list[InstanceSlimDefinition] = []
        for batch in self._compute_deploy_batches(items):
            created.extend(self.client.instances.create(batch))
        return [
            NodeId(space=item.space, external_id=item.external_id) for item in created if item.instance_type == "node"
        ]

    def _compute_deploy_batches(self, items: Sequence[NodeRequest]) -> list[list[NodeRequest]]:
        """Sorts nodes into batches based on container-constrained direct relations between them.

        DMS requires the target of a container-constrained direct relation to already have data in the
        target container, either by existing in CDF already or by being included in the same request.
        Computes the strongly connected components in topological order, then packs consecutive SCCs
        into batches up to the instances API's limit, such that a node is always sent in the same or an
        earlier batch than nodes referring to it through a constrained direct relation.
        """
        all_sources = {source.source for item in items for source in item.sources or []}
        self._lookup_constrained_properties(all_sources)
        if not any(self._constrained_properties_by_source.get(source) for source in all_sources):
            # Without constrained properties, we don't need to compute dependencies. The create call
            # chunks on the item limit.
            return [list(items)]

        nodes_by_id = {self.get_id(item): item for item in items}
        dependencies_by_id: dict[NodeId, set[NodeId]] = defaultdict(set)
        for node_id, node in nodes_by_id.items():
            dependencies_by_id[node_id].update(
                dependency for dependency in self._constrained_relation_references(node) if dependency in nodes_by_id
            )

        batches, oversized_sccs = pack_into_batches(
            dependencies_by_id, nodes_by_id, INSTANCE_UPSERT_ENDPOINT.item_limit
        )
        if oversized_sccs:
            raise ToolkitValueError(
                f"Found {len(oversized_sccs[0])} nodes that are interdependent through container-constrained direct relations "
                f"relations in a way that exceeds the instances API's limit of {INSTANCE_UPSERT_ENDPOINT.item_limit} items per request."
            )
        return batches

    def _lookup_constrained_properties(self, sources: Iterable[ViewId | ContainerId]) -> None:
        """Resolves, per source, the set of property names that are container-constrained direct relations.

        Populates self._constrained_properties_by_source for every source not yet cached.
        """
        to_resolve = {source for source in sources if source not in self._constrained_properties_by_source}
        if not to_resolve:
            # A source that cannot be resolved (not found, or missing schema read access) is left uncached. s
            # Since writing to that resource will fail later anyway if the target node is not already in CDF,
            # there is no point in caching it.
            return

        container_refs = [ref for ref in to_resolve if isinstance(ref, ContainerId)]
        if container_refs:
            for container in self.client.containers.retrieve(container_refs):
                self._constrained_properties_by_source[container.as_id()] = self._constrained_property_names(
                    container.properties
                )

        view_refs = [ref for ref in to_resolve if isinstance(ref, ViewId)]
        if view_refs:
            for view in self.client.views.retrieve(view_refs, include_inherited_properties=True):
                self._constrained_properties_by_source[view.as_id()] = self._constrained_property_names(view.properties)

    @staticmethod
    def _constrained_property_names(properties: Mapping[str, Any]) -> set[str]:
        """Returns the names of properties whose type is a direct relation with a container constraint.

        Works for both container properties (always carrying a `type`) and view properties, where
        connection properties (EdgeProperty, ReverseDirectRelationProperty) either have no `type` or a
        `type` that is not a direct relation, and are therefore excluded.
        """
        return {
            name
            for name, prop in properties.items()
            if isinstance(getattr(prop, "type", None), ClientDirectNodeRelation) and prop.type.container is not None
        }

    def _constrained_relation_references(self, node: NodeRequest) -> Iterable[NodeId]:
        """Yields the node ids referenced through this node's container-constrained direct relation properties."""
        for source in node.sources or []:
            constrained = self._constrained_properties_by_source.get(source.source, set())
            for prop_name, value in (source.properties or {}).items():
                if prop_name not in constrained:
                    continue
                yield from self._as_node_ids(value)

    @staticmethod
    def _as_node_ids(value: JsonValue | NodeUntypedId | list[NodeUntypedId]) -> Iterable[NodeId]:
        """Yields the node ids in a direct relation property value.

        The value may be a single id, or a list of ids for a listable direct relation. A value loaded
        from YAML stays a plain {"space": ..., "externalId": ...} dict, while a programmatically
        constructed value stays a NodeId, so both shapes are handled here.
        """
        for entry in value if isinstance(value, list) else [value]:
            if isinstance(entry, NodeId):
                yield entry
            elif isinstance(entry, dict) and entry.keys() == {"space", "externalId"}:
                space, external_id = entry["space"], entry["externalId"]
                if isinstance(space, str) and isinstance(external_id, str):
                    yield NodeId(space=space, external_id=external_id)

    def retrieve(self, ids: Sequence[NodeId]) -> list[NodeResponse]:
        source_ref = (
            ViewId(space=self.view_id.space, external_id=self.view_id.external_id, version=self.view_id.version)
            if self.view_id
            else None
        )
        results = self.client.instances.retrieve(list(ids), source=source_ref)
        return [r for r in results if isinstance(r, NodeResponse)]

    def update(self, items: Sequence[NodeRequest]) -> list[NodeId]:
        return self.create(items)

    def delete(self, ids: Sequence[NodeId]) -> list[NodeId]:
        try:
            deleted = self.client.instances.delete(list(ids))
        except ToolkitAPIError as e:
            if "not exist" in str(e) and "space" in str(e).lower():
                return []
            raise e
        return [
            NodeId(space=item.space, external_id=item.external_id) for item in deleted if item.instance_type == "node"
        ]

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[NodeResponse]:
        source_ref = (
            ViewId(space=self.view_id.space, external_id=self.view_id.external_id, version=self.view_id.version)
            if self.view_id
            else None
        )
        filter_ = InstanceFilter(
            instance_type="node",
            space=[space] if space else None,
            source=source_ref,
        )
        for batch in self.client.instances.iterate(filter=filter_, limit=None):
            for inst in batch:
                if isinstance(inst, NodeResponse):
                    yield inst

    def count(self, ids: Sequence[NodeId]) -> int:
        return len(ids)

    def drop_data(self, ids: Sequence[NodeId]) -> int:
        # Nodes will be deleted in .delete call.
        return 0


@final
class EdgeIO(ResourceContainerIO[EdgeId, EdgeRequest, EdgeResponse, EdgeYAML]):
    item_name = "edges"
    folder_name = "data_modeling"
    resource_cls = EdgeResponse
    resource_write_cls = EdgeRequest
    kind = "Edge"
    yaml_cls = EdgeYAML
    dependencies = frozenset({SpaceIO, ViewIO, ContainerIO, NodeIO})
    _doc_url = "Instances/operation/applyNodeAndEdges"

    @property
    def display_name(self) -> str:
        return "edges"

    @classmethod
    def get_minimum_scope(cls, items: Sequence[EdgeRequest]) -> ScopeDefinition:
        return space_scoped_resource(items)

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope | SpaceIDScope):
            yield DataModelInstancesAcl(actions=as_instance_acl_actions(actions), scope=scope)

    @classmethod
    def get_id(cls, item: EdgeRequest | EdgeResponse | EdgeId | dict) -> EdgeId:
        if isinstance(item, EdgeId):
            return item
        if isinstance(item, dict):
            if missing := tuple(k for k in ("space", "externalId") if k not in item):
                # We need to raise a KeyError with all missing keys to get the correct error message.
                raise KeyError(*missing)
            return EdgeId(space=item["space"], external_id=item["externalId"])
        return item.as_id()

    @classmethod
    def dump_id(cls, id: EdgeId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_dependencies(cls, resource: EdgeYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        """Get all external dependencies for an Edge resource.

        This includes:
        - Space dependency
        - View or Container dependencies from sources
        - Start, end, and type Node dependencies
        """
        yield SpaceIO, SpaceId(space=resource.space)

        for source in resource.sources or []:
            if source.source:
                yield (ViewIO if isinstance(source.source, ViewReference) else ContainerIO), source.source.as_id()

        yield NodeIO, resource.start_node.as_id()
        yield NodeIO, resource.end_node.as_id()
        yield NodeIO, resource.type.as_id()

    def dump_resource(self, resource: EdgeResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        # CDF resource does not have properties set, so we need to do a lookup
        local = local or {}
        sources = [ViewId._load(source["source"]) for source in local.get("sources", []) if "source" in source]

        # Default dump
        dumped = resource.as_request_resource().dump()
        if sources:
            try:
                node_id = resource.as_id()
                res = self.client.instances.retrieve([node_id], source=sources[0])
            except ToolkitAPIError:
                ...
            else:
                if res:
                    # Dump again with properties from the source view.
                    dumped = res[0].as_request_resource().dump()

        if "existingVersion" not in local:
            # Existing version is typically not set when creating nodes, but we get it back
            # when we retrieve the node from the server.
            dumped.pop("existingVersion", None)
        if dumped.get("instanceType") == "edge" and "instanceType" not in local:
            # Toolkit uses file suffix to determine instanceType, so we need to remove it from the CDF resource
            # to match the local resource.
            dumped.pop("instanceType", None)

        return dumped

    def create(self, items: Sequence[EdgeRequest]) -> list[EdgeId]:
        created = self.client.instances.create(list(items))
        return [
            EdgeId(space=item.space, external_id=item.external_id) for item in created if item.instance_type == "edge"
        ]

    def retrieve(self, ids: Sequence[EdgeId]) -> list[EdgeResponse]:
        results = self.client.instances.retrieve(list(ids))
        return [r for r in results if isinstance(r, EdgeResponse)]

    def update(self, items: Sequence[EdgeRequest]) -> list[EdgeId]:
        return self.create(items)

    def delete(self, ids: Sequence[EdgeId]) -> list[EdgeId]:
        try:
            deleted = self.client.instances.delete(list(ids))
        except ToolkitAPIError as e:
            if "not exist" in str(e) and "space" in str(e).lower():
                return []
            raise e
        return [
            EdgeId(space=item.space, external_id=item.external_id) for item in deleted if item.instance_type == "edge"
        ]

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[EdgeResponse]:
        filter_ = InstanceFilter(
            instance_type="edge",
            space=[space] if space else None,
        )
        for batch in self.client.instances.iterate(filter=filter_, limit=None):
            for inst in batch:
                if isinstance(inst, EdgeResponse):
                    yield inst

    def count(self, ids: Sequence[EdgeId]) -> int:
        return len(ids)

    def drop_data(self, ids: Sequence[EdgeId]) -> int:
        # Edges will be deleted in .delete call.
        return 0

    def diff_list(
        self, local: list[Any], cdf: list[Any], json_path: tuple[str | int, ...]
    ) -> tuple[dict[int, int], list[int]]:
        if json_path == ("sources",):
            return diff_list_identifiable(local, cdf, get_identifier=lambda x: dm_identifier(x["source"]))
        return super().diff_list(local, cdf, json_path)
