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
from abc import ABC
from collections import defaultdict
from collections.abc import Callable, Hashable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Literal, final

from pydantic import TypeAdapter
from rich import print

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client._resource_base import Identifier
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import (
    ExternalId,
    InternalId,
    InternalUnwrappedId,
    NameId,
    PostgresGatewayUserId,
    RawDatabaseId,
    RawTableId,
)
from cognite_toolkit._cdf_tk.client.resource_classes.data_modeling import SpaceId
from cognite_toolkit._cdf_tk.client.resource_classes.group import (
    AclType,
    AllScope,
    AssetRootIDScope,
    CurrentUserScope,
    DataProductScope,
    DataSetsAcl,
    DataSetScope,
    ExtractionPipelinesAcl,
    ExtractionPipelineScope,
    GroupRequest,
    GroupResponse,
    GroupsAcl,
    IDScope,
    IDScopeLowerCase,
    LocationFiltersAcl,
    RawAcl,
    Scope,
    ScopeDefinition,
    SecurityCategoriesAcl,
    SpaceIDScope,
    TableScope,
    TimeSeriesAcl,
)
from cognite_toolkit._cdf_tk.client.resource_classes.securitycategory import (
    SecurityCategoryRequest,
    SecurityCategoryResponse,
)
from cognite_toolkit._cdf_tk.exceptions import ToolkitMissingResourceError, ToolkitWrongResourceError
from cognite_toolkit._cdf_tk.feature_flags import Flags
from cognite_toolkit._cdf_tk.resource_ios._base_ios import ResourceIO, WarningHandler
from cognite_toolkit._cdf_tk.rule_registry import WarningRule
from cognite_toolkit._cdf_tk.utils import humanize_collection
from cognite_toolkit._cdf_tk.utils.diff_list import diff_list_hashable, diff_list_identifiable, hash_dict
from cognite_toolkit._cdf_tk.yaml_classes import GroupYAML, SecurityCategoriesYAML
from cognite_toolkit._cdf_tk.yaml_classes import capabilities as yaml_cap
from cognite_toolkit._cdf_tk.yaml_classes.capabilities import UnknownCapability
from cognite_toolkit._cdf_tk.yaml_classes.groups import GroupMember, UserMember

_GROUP_MEMBER_ADAPTER: TypeAdapter[GroupMember] = TypeAdapter(GroupMember)


_FAILED_REQUEST = WarningRule(
    code="FAILED-REQUEST",
    resource_types=("Group",),
    context="Deploy",
    reported_when="Creating or deleting a group failed. Delete the remaining groups manually.",
)
_DUPLICATED_NAME = WarningRule(
    code="DUPLICATED-IDENTIFIER",
    resource_types=("Group",),
    context="Deploy",
    reported_when="Several groups in CDF share a name. The Cognite Toolkit deletes all of them.",
)
_UNSUPPORTED_REMOVAL = WarningRule(
    code="UNSUPPORTED-RESOURCE-REMOVAL",
    resource_types=("Group",),
    context="Deploy",
    reported_when="The group is used by the current service account, so the Cognite Toolkit doesn't delete it.",
)


@dataclass
class ReplaceMethod:
    """This is a small helper class used in the
    lookup and replace in the ACL scoped ids"""

    lookup_method: Callable[[str, bool], int | None]
    reverse_lookup_method: Callable[[int], str | None]
    id_name: str


class GroupIO(ResourceIO[NameId, GroupRequest, GroupResponse, GroupYAML], ABC):
    folder_name = "auth"
    kind = "Group"
    resource_cls = GroupResponse
    resource_write_cls = GroupRequest
    yaml_cls = GroupYAML
    resource_scopes: frozenset[type[Scope]] = frozenset(
        {
            IDScope,
            SpaceIDScope,
            DataSetScope,
            TableScope,
            AssetRootIDScope,
            ExtractionPipelineScope,
            IDScopeLowerCase,
            DataProductScope,
        }
    )
    resource_scope_names = frozenset({scope.model_fields["scope_name"].default for scope in resource_scopes})
    _doc_url = "Groups/operation/createGroups"

    def __init__(
        self,
        client: ToolkitClient,
        target_scopes: Literal[
            "all_scoped_only",
            "resource_scoped_only",
        ] = "all_scoped_only",
        on_warning: WarningHandler | None = None,
    ):
        super().__init__(client, on_warning=on_warning)
        self.target_scopes = target_scopes

    @property
    def display_name(self) -> str:
        return f"groups({self.target_scopes.removesuffix('_only')})"

    @classmethod
    def get_minimum_scope(cls, items: Sequence[GroupRequest]) -> ScopeDefinition:
        return CurrentUserScope()

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope | CurrentUserScope):
            acl_actions: list[Literal["CREATE", "DELETE", "READ", "LIST", "UPDATE"]] = []
            if "READ" in actions:
                acl_actions.extend(["LIST", "READ"])
            if "WRITE" in actions:
                acl_actions.extend(["CREATE", "UPDATE", "DELETE"])
            yield GroupsAcl(actions=sorted(acl_actions), scope=scope)

    @classmethod
    def get_id(cls, item: GroupRequest | GroupResponse | NameId | dict) -> NameId:
        if isinstance(item, NameId):
            return item
        if isinstance(item, dict):
            return NameId(name=item["name"])
        return NameId(name=item.name)

    @classmethod
    def dump_id(cls, id: NameId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_dependencies(cls, resource: GroupYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        from ._agent import AgentIO
        from ._app import AppIO
        from ._classic import AssetIO
        from ._data_organization import DataSetsIO
        from ._data_product import DataProductIO
        from ._datamodel import SpaceIO
        from ._extraction_pipeline import ExtractionPipelineIO
        from ._integrations import IntegrationsIO
        from ._location import LocationFilterIO
        from ._postgres_gateway import PostgresGatewayUserIO
        from ._raw import RawDatabaseIO, RawTableIO
        from ._sap_writeback import SAPInstanceIO
        from ._timeseries import TimeSeriesIO

        for capability in resource.capabilities or []:
            if isinstance(capability, UnknownCapability) and isinstance(
                capability.scope, yaml_cap.IDScope | yaml_cap.IDScopeLowerCase
            ):
                # Resource type is implied by the ACL name — skip rather than guess.
                continue
            scope = capability.scope
            if isinstance(scope, yaml_cap.SpaceIDScope):
                for space_id in scope.space_ids:
                    yield SpaceIO, SpaceId(space=space_id)
            elif isinstance(scope, yaml_cap.DataProductScope):
                for data_product_external_id in scope.external_ids:
                    yield DataProductIO, ExternalId(external_id=data_product_external_id)
            elif isinstance(scope, yaml_cap.DataSetScope):
                for data_set_id in scope.ids:
                    yield DataSetsIO, ExternalId(external_id=data_set_id)
            elif isinstance(scope, yaml_cap.TableScope):
                for db_name, tables in scope.dbs_to_tables.items():
                    yield RawDatabaseIO, RawDatabaseId(name=db_name)
                    for table in tables:
                        yield RawTableIO, RawTableId(db_name=db_name, name=table)
            elif isinstance(scope, yaml_cap.ExtractionPipelineScope):
                for extraction_pipeline_id in scope.ids:
                    yield ExtractionPipelineIO, ExternalId(external_id=extraction_pipeline_id)
            elif isinstance(scope, yaml_cap.AssetRootIDScope):
                for asset_root_id in scope.root_ids:
                    yield AssetIO, ExternalId(external_id=asset_root_id)
            elif isinstance(scope, yaml_cap.ExternalIdScope):
                for integration_id in scope.external_ids:
                    yield IntegrationsIO, ExternalId(external_id=integration_id)
            elif isinstance(scope, yaml_cap.InstancesScope):
                for instance_id in scope.instances:
                    yield SAPInstanceIO, ExternalId(external_id=instance_id)
            elif isinstance(scope, yaml_cap.AgentExternalIdScope):
                for agent_id in scope.external_ids:
                    yield AgentIO, ExternalId(external_id=agent_id)
            elif isinstance(scope, yaml_cap.AppExternalIdScope):
                for app_id in scope.external_ids:
                    yield AppIO, ExternalId(external_id=app_id)
            elif isinstance(scope, yaml_cap.PostgresGatewayUsersScope):
                for username in scope.usernames:
                    yield PostgresGatewayUserIO, PostgresGatewayUserId(username=username)
            elif isinstance(scope, yaml_cap.IDScope | yaml_cap.IDScopeLowerCase):
                loader: type[ResourceIO] | None = None
                if isinstance(capability, yaml_cap.DataSetsAcl):
                    loader = DataSetsIO
                elif isinstance(capability, yaml_cap.ExtractionPipelinesAcl):
                    loader = ExtractionPipelineIO
                elif isinstance(capability, yaml_cap.TimeSeriesAcl):
                    loader = TimeSeriesIO
                elif isinstance(capability, yaml_cap.SecurityCategoriesAcl):
                    loader = SecurityCategoryIO
                elif isinstance(capability, yaml_cap.LocationFiltersAcl):
                    loader = LocationFilterIO
                if loader is not None:
                    for id_ in scope.ids:
                        if loader in {TimeSeriesIO, LocationFilterIO, DataSetsIO, ExtractionPipelineIO}:
                            yield loader, ExternalId(external_id=id_)
                        elif loader is SecurityCategoryIO:
                            yield loader, NameId(name=id_)

    def _substitute_scope_ids(self, group: dict[str, Any], is_dry_run: bool, reverse: bool = False) -> dict[str, Any]:
        replace_method_by_acl = self.create_replace_method_by_acl_and_scope()

        for capability in group.get("capabilities", []):
            for acl, values in capability.items():
                scope = values.get("scope", {})
                if len(scope) != 1:
                    # This will raise an error when the group is loaded.
                    continue
                scope_name, _scope_content = next(iter(scope.items()))

                if (acl, scope_name) in replace_method_by_acl:
                    replace_method = replace_method_by_acl[(acl, scope_name)]
                elif scope_name in replace_method_by_acl:
                    replace_method = replace_method_by_acl[scope_name]
                else:
                    continue
                if ids := scope.get(scope_name, {}).get(replace_method.id_name, []):
                    if reverse:
                        cdf_ids = (
                            replace_method.reverse_lookup_method(int_id) if isinstance(int_id, int) else int_id
                            for int_id in ids
                        )
                        values["scope"][scope_name][replace_method.id_name] = [
                            id_ for id_ in cdf_ids if id_ is not None
                        ]
                    else:
                        values["scope"][scope_name][replace_method.id_name] = [
                            replace_method.lookup_method(ext_id, is_dry_run) if isinstance(ext_id, str) else ext_id
                            for ext_id in ids
                        ]
        return group

    def create_replace_method_by_acl_and_scope(self) -> dict[tuple[str, str] | str, ReplaceMethod]:
        source = {
            (DataSetsAcl, IDScope): ReplaceMethod(
                self.client.lookup.data_sets.id,
                self.client.lookup.data_sets.external_id,
                id_name="ids",
            ),
            (ExtractionPipelinesAcl, IDScope): ReplaceMethod(
                self.client.lookup.extraction_pipelines.id,
                self.client.lookup.extraction_pipelines.external_id,
                id_name="ids",
            ),
            # Following the docs, it is 'idscope' for DataSetsAcls and ExtractionPipelinesAcls,
            # but our users have deployed with 'idScope' with those ACLs, so we support both to ensure.
            (DataSetsAcl, IDScopeLowerCase): ReplaceMethod(
                self.client.lookup.data_sets.id,
                self.client.lookup.data_sets.external_id,
                id_name="ids",
            ),
            (ExtractionPipelinesAcl, IDScopeLowerCase): ReplaceMethod(
                self.client.lookup.extraction_pipelines.id,
                self.client.lookup.extraction_pipelines.external_id,
                id_name="ids",
            ),
            (LocationFiltersAcl, IDScope): ReplaceMethod(
                self.client.lookup.location_filters.id,
                self.client.lookup.location_filters.external_id,
                id_name="ids",
            ),
            (SecurityCategoriesAcl, IDScopeLowerCase): ReplaceMethod(
                self.client.lookup.security_categories.id,
                self.client.lookup.security_categories.external_id,
                id_name="ids",
            ),
            (TimeSeriesAcl, IDScopeLowerCase): ReplaceMethod(
                self.client.lookup.time_series.id,
                self.client.lookup.time_series.external_id,
                id_name="ids",
            ),
            DataSetScope: ReplaceMethod(
                self.client.lookup.data_sets.id,
                self.client.lookup.data_sets.external_id,
                id_name="ids",
            ),
            ExtractionPipelineScope: ReplaceMethod(
                self.client.lookup.extraction_pipelines.id,
                self.client.lookup.extraction_pipelines.external_id,
                id_name="ids",
            ),
            AssetRootIDScope: ReplaceMethod(
                self.client.lookup.assets.id,
                self.client.lookup.assets.external_id,
                id_name="rootIds",
            ),
        }
        # Trick to avoid writing _acl_name and _scope_name for each entry.
        return {
            (key[0].model_fields["acl_name"].default, key[1].model_fields["scope_name"].default)
            if isinstance(key, tuple)
            else key.model_fields["scope_name"].default: method  # type: ignore[attr-defined]
            for key, method in source.items()
        }

    def load_resource(self, resource: dict[str, Any], is_dry_run: bool = False) -> GroupRequest:
        is_resource_scoped = any(
            any(scope_name in capability.get(acl, {}).get("scope", {}) for scope_name in self.resource_scope_names)
            for capability in resource.get("capabilities", [])
            for acl in capability
        )

        if self.target_scopes == "all_scoped_only" and is_resource_scoped:
            raise ToolkitWrongResourceError()

        if self.target_scopes == "resource_scoped_only" and not is_resource_scoped:
            raise ToolkitWrongResourceError()

        substituted = self._substitute_scope_ids(resource, is_dry_run)

        members = substituted.get("members")
        if Flags.CDF_GROUP_EMAILS.is_enabled() and isinstance(members, list):
            substituted["members"] = self._lookup_member_ids(members, self.get_id(substituted), is_dry_run)

        return GroupRequest._load(substituted)

    def _lookup_member_ids(self, members: list[Any], group_id: NameId, is_dry_run: bool = False) -> list[str]:
        member_ids: list[str] = []
        missing: list[str] = []
        for raw_member in members:
            member = _GROUP_MEMBER_ADAPTER.validate_python(raw_member)
            if isinstance(member, str):
                member_ids.append(member)
                continue
            if isinstance(member, UserMember):
                principal_id = self.client.lookup.principals.user_id(member.email, warn=False)
                description = f"user with email {member.email!r}"
                placeholder = f"dry-run-user-id-for-{member.email}"
            else:
                principal_id = self.client.lookup.principals.service_account_id(member.external_id, warn=False)
                description = f"service account with external ID {member.external_id!r}"
                placeholder = f"dry-run-service-account-id-for-{member.external_id}"
            if principal_id:
                member_ids.append(principal_id)
            elif is_dry_run:
                member_ids.append(placeholder)
            else:
                missing.append(description)
        if missing:
            raise ToolkitMissingResourceError(
                f"The following members could not be found in CDF: {humanize_collection(missing, sort=False)}."
                f" Please ensure that they exist in CDF before deploying the group {group_id!r}."
            )
        return member_ids

    def dump_resource(self, resource: GroupResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        dumped = resource.as_request_resource().dump()
        local = local or {}
        if not dumped.get("metadata") and "metadata" not in local:
            dumped.pop("metadata", None)
        if not dumped.get("sourceId") and "sourceId" not in local:
            dumped.pop("sourceId", None)
        # RAWAcls are not returned by the API following the spec.
        # If you have a table scoped RAW ACL the spec, and thus user will input
        # tableScope:
        #   dbsToTables
        #    db1:
        #    - tables1
        #    - tables2
        # While the API will return
        # tableScope:
        #   dbsToTables:
        #   db1:
        #     tables: [tables1, tables2]
        # Note the extra keyword 'tables' in the API response.
        for capability in dumped.get("capabilities", []):
            for acl, content in capability.items():
                if acl != RawAcl.model_fields["acl_name"].default:
                    continue
                if scope := content.get("scope", {}):
                    if table_scope := scope.get(TableScope.model_fields["scope_name"].default, {}):
                        db_to_tables = table_scope.get("dbsToTables", {})
                        if not db_to_tables:
                            continue
                        for db_name in list(db_to_tables.keys()):
                            tables = db_to_tables[db_name]
                            if isinstance(tables, dict) and "tables" in tables:
                                db_to_tables[db_name] = tables["tables"]
        # When you dump a CDF Group, all the referenced resources should be available in CDF.
        return self._substitute_scope_ids(dumped, is_dry_run=False, reverse=True)

    def create(self, items: Sequence[GroupRequest]) -> list[GroupResponse]:
        if len(items) == 0:
            return []
        return self._create_with_fallback(items, action="create")

    def update(self, items: Sequence[GroupRequest]) -> list[GroupResponse]:
        # We MUST retrieve all the old groups BEFORE we add the new, if not the new will be deleted
        old_groups = self.client.groups.list(all_groups=True)
        created = self._create_with_fallback(items, action="update")
        created_names = {g.name for g in created}
        to_delete = [group for group in old_groups if group.name in created_names]
        if to_delete:
            self._delete(to_delete, check_own_principal=False)
        return created

    def _create_with_fallback(
        self, items: Sequence[GroupRequest], action: Literal["create", "update"]
    ) -> list[GroupResponse]:
        try:
            return self.client.groups.create(items)
        except ToolkitAPIError as e:
            if not (e.code == 400 and "buffer" in e.message.lower() and len(items) > 1):
                raise e
            # Fallback to create one by one
            created_list: list[GroupResponse] = []
            for item in items:
                try:
                    created = self.client.groups.create([item])
                except ToolkitAPIError as e:
                    self._warn(
                        _FAILED_REQUEST,
                        f"Failed to {action} group {item.name}. Error: {e!s}",
                        source_url=self.client.groups.endpoint_url("create"),
                    )
                else:
                    created_list.extend(created)
            return created_list

    def retrieve(self, ids: Sequence[NameId]) -> list[GroupResponse]:
        names = {id.name for id in ids}
        remote = self.client.groups.list(all_groups=True)
        return [g for g in remote if g.name in names]

    def delete(self, ids: Sequence[NameId]) -> list[NameId]:
        return self._delete(self.retrieve(ids), check_own_principal=True)

    def _delete(self, delete_candidates: list[GroupResponse], check_own_principal: bool = True) -> list[NameId]:
        if check_own_principal:
            print_fun = self.console.print if self.console else print
            try:
                # Let's prevent that we delete groups we belong to
                my_groups = self.client.groups.list()
            except ToolkitAPIError as e:
                print_fun(
                    f"[bold red]ERROR:[/] Failed to retrieve the current service principal's groups. Aborting group deletion.\n{e}"
                )
                return []
            my_source_ids = {g.source_id for g in my_groups if g.source_id}
        else:
            my_source_ids = set()

        to_delete: list[int] = []
        to_delete_groups: list[GroupResponse] = []
        counts_by_name: dict[str, int] = defaultdict(int)
        for group in delete_candidates:
            if group.source_id in my_source_ids:
                self._warn(
                    _UNSUPPORTED_REMOVAL,
                    f"Not deleting group {group.name} with sourceId {group.source_id} as it is used by "
                    "the current service principal. If you want to delete this group, you must do it manually.",
                    source_url=self.client.groups.endpoint_url("delete"),
                )
            else:
                to_delete.append(group.id)
                to_delete_groups.append(group)
                counts_by_name[group.name] += 1
        if duplicates := {name for name, count in counts_by_name.items() if count > 1}:
            self._warn(
                _DUPLICATED_NAME,
                f"The following names are used by multiple groups (all will be deleted): {humanize_collection(duplicates)}",
                source_url=self.client.groups.endpoint_url("delete"),
            )

        failed_deletes = []
        error_str = ""
        try:
            self.client.groups.delete([InternalId(id=id_) for id_ in to_delete])
        except ToolkitAPIError as e:
            if e.missing:
                # Fallback to delete one by one
                for delete_item_id in to_delete:
                    try:
                        self.client.groups.delete([InternalId(id=delete_item_id)])
                    except ToolkitAPIError as inner_e:
                        if inner_e.missing:
                            # If the error is that the group is already deleted, we can ignore it.
                            continue
                        error_str = str(inner_e)
                        failed_deletes.append(delete_item_id)
            else:
                error_str = str(e)
                failed_deletes.extend(to_delete)
        if failed_deletes:
            self._warn(
                _FAILED_REQUEST,
                f"Failed to delete groups: {humanize_collection(to_delete)}. "
                f"These must be deleted manually in the Fusion UI. Error: {error_str}",
                source_url=self.client.groups.endpoint_url("delete"),
            )
        failed = set(failed_deletes)
        return [NameId(name=group.name) for group in to_delete_groups if group.id not in failed]

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[GroupResponse]:
        yield from self.client.groups.list(all_groups=True)

    def diff_list(
        self, local: list[Any], cdf: list[Any], json_path: tuple[str | int, ...]
    ) -> tuple[dict[int, int], list[int]]:
        if json_path == ("capabilities",):
            return diff_list_identifiable(local, cdf, get_identifier=hash_dict)
        elif json_path[0] == "capabilities":
            # All sublist inside capabilities are hashable
            return diff_list_hashable(local, cdf)
        elif json_path == ("members",):
            return diff_list_hashable(local, cdf)
        return super().diff_list(local, cdf, json_path)


@final
class GroupAllScopedIO(GroupIO):
    def __init__(self, client: ToolkitClient, on_warning: WarningHandler | None = None):
        super().__init__(client, "all_scoped_only", on_warning=on_warning)

    @property
    def display_name(self) -> str:
        return "all-scoped groups"


@final
class SecurityCategoryIO(ResourceIO[NameId, SecurityCategoryRequest, SecurityCategoryResponse, SecurityCategoriesYAML]):
    resource_cls = SecurityCategoryResponse
    resource_write_cls = SecurityCategoryRequest
    kind = "SecurityCategory"
    yaml_cls = SecurityCategoriesYAML
    folder_name = "auth"
    dependencies = frozenset()
    _doc_url = "Security-categories/operation/createSecurityCategories"
    support_update = False

    @property
    def display_name(self) -> str:
        return "security categories"

    @classmethod
    def get_id(cls, item: SecurityCategoryRequest | SecurityCategoryResponse | NameId | dict) -> NameId:
        if isinstance(item, NameId):
            return item
        if isinstance(item, dict):
            return NameId(name=item["name"])
        return NameId(name=item.name)

    @classmethod
    def dump_id(cls, id: NameId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_minimum_scope(cls, items: Sequence[SecurityCategoryRequest]) -> ScopeDefinition:
        return AllScope()

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope):
            acl_actions: list[Literal["MEMBEROF", "LIST", "CREATE", "UPDATE", "DELETE"]] = []
            if "READ" in actions:
                acl_actions.extend(["LIST", "MEMBEROF"])
            if "WRITE" in actions:
                acl_actions.extend(["CREATE", "UPDATE", "DELETE"])
            yield SecurityCategoriesAcl(actions=acl_actions, scope=scope)

    @classmethod
    def get_dependencies(cls, resource: SecurityCategoriesYAML) -> "Iterable[tuple[type[ResourceIO], Identifier]]":
        return []

    def create(self, items: Sequence[SecurityCategoryRequest]) -> list[SecurityCategoryResponse]:
        return self.client.security_categories.create(items)

    def retrieve(self, ids: Sequence[NameId]) -> list[SecurityCategoryResponse]:
        names = {id.name for id in ids}
        categories = self.client.security_categories.list(limit=None)
        return [c for c in categories if c.name in names]

    def delete(self, ids: Sequence[NameId]) -> list[NameId]:
        retrieved = self.retrieve(ids)
        if retrieved:
            self.client.security_categories.delete([InternalUnwrappedId(id=cat.id) for cat in retrieved])
        return [NameId(name=cat.name) for cat in retrieved]

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[SecurityCategoryResponse]:
        for items in self.client.security_categories.iterate(limit=None):
            yield from items
