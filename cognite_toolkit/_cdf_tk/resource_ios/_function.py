from collections import defaultdict
from collections.abc import Hashable, Iterable, Sequence
from functools import cached_property
from pathlib import Path
from typing import Any, Literal, cast, final

from cognite.client.data_classes.functions import HANDLER_FILE_NAME

from cognite_toolkit._cdf_tk.cdf_toml import CDFToml
from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client._resource_base import Identifier
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import ExternalId, InternalId, SpaceId
from cognite_toolkit._cdf_tk.client.resource_classes.cognite_file import CogniteFileRequest
from cognite_toolkit._cdf_tk.client.resource_classes.filemetadata import FileMetadataRequest
from cognite_toolkit._cdf_tk.client.resource_classes.function import FunctionRequest, FunctionResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function_app import FunctionAppRequest, FunctionAppResponse
from cognite_toolkit._cdf_tk.client.resource_classes.function_schedule import (
    FunctionScheduleId,
    FunctionScheduleRequest,
    FunctionScheduleResponse,
)
from cognite_toolkit._cdf_tk.client.resource_classes.group import (
    AclType,
    AllScope,
    DataModelInstancesAcl,
    DataSetScope,
    FilesAcl,
    FunctionsAcl,
    ScopeDefinition,
    SessionsAcl,
    SpaceIDScope,
)
from cognite_toolkit._cdf_tk.client.resource_classes.session import ClientCredentialsSessionRequest
from cognite_toolkit._cdf_tk.constants import DRY_RUN_ID
from cognite_toolkit._cdf_tk.exceptions import (
    ResourceCreationError,
    ToolkitRequiredValueError,
    ToolkitValueError,
)
from cognite_toolkit._cdf_tk.resource_ios._base_ios import ReadExtra, ResourceIO, WarningHandler
from cognite_toolkit._cdf_tk.rule_registry import WarningRule
from cognite_toolkit._cdf_tk.utils import (
    calculate_secure_hash,
    humanize_collection,
)
from cognite_toolkit._cdf_tk.utils.cdf import read_auth, try_find_error
from cognite_toolkit._cdf_tk.utils.file import (
    create_temporary_zip,
    sanitize_filename,
)
from cognite_toolkit._cdf_tk.utils.text import suffix_description
from cognite_toolkit._cdf_tk.yaml_classes import FunctionAppYAML, FunctionScheduleYAML, FunctionsYAML
from cognite_toolkit._cdf_tk.yaml_classes.functions import ClassicFunctionsYAML, DMFunctionsYAML

from ._data_organization import DataSetsIO
from ._datamodel import SpaceIO
from ._file import CogniteFileIO, FileMetadataIO
from ._function_code_bundle import FunctionCodeBundle

CDF_TOML: CDFToml = CDFToml.load_module_context()


_FUNCTION_SERVICE_NOT_ACTIVATED = WarningRule(
    code="INVALID-VALUE",
    resource_types=("Function",),
    context="Deploy",
    reported_when="The function service is not activated, or its activation is in progress.",
)
_NOT_CONFIGURABLE = WarningRule(
    code="INVALID-VALUE",
    resource_types=("Function",),
    context="Deploy",
    reported_when="The CPU or memory of a function isn't configurable in the CDF project, so CDF sets it to the default.",
)
_REDUNDANT_FUNCTION_ID = WarningRule(
    code="REDUNDANT-PROPERTY",
    resource_types=("FunctionSchedule",),
    context="Deploy",
    reported_when="A function schedule sets functionId. The Cognite Toolkit ignores it.",
)


def _normalize_dumped_function(client: ToolkitClient, dumped: dict[str, Any], local: dict[str, Any]) -> None:
    """Aligns a dumped function (classic or app) with the local definition to avoid false redeploys."""
    for key in ["cpu", "memory", "runtime"]:
        if key not in local:
            # Server set default values
            dumped.pop(key, None)
        elif isinstance(local.get(key), int | float) and local[key] < dumped.get(key, 0):
            # On Azure and AWS, the server sets the CPU and Memory to the default values if the user
            # pass in lower values. We set this to match the local to avoid triggering a redeploy.
            # Note the user will get a warning about this when the function is created.
            if client.config.cloud_provider in ("azure", "aws"):
                dumped[key] = local[key]
            elif client.config.cloud_provider == "gcp" and key == "cpu" and local[key] < 1.0:
                # GCP does not allow CPU to be set to below 1.0
                dumped[key] = local[key]
            elif client.config.cloud_provider == "gcp" and key == "memory" and local[key] < 1.5:
                # GCP does not allow Memory to be set to below 1.5
                dumped[key] = local[key]

    for key in ["indexUrl", "extraIndexUrls"]:
        # Only in write (request) format of the function
        if key in local:
            dumped[key] = local[key]
    if "secrets" in dumped and "secrets" not in local:
        # Secrets are masked in the response.
        dumped.pop("secrets")
    elif "secrets" in dumped and "secrets" in local:
        # Note this will be misleading as the secrets might not be the same as the ones in the API.
        # It will be caught by the hash comparison, but can cause confusion for the user if they
        # compare the dumped file with the API.
        dumped["secrets"] = local["secrets"]

    if dumped.get("functionPath") == HANDLER_FILE_NAME and "functionPath" not in local:
        # Remove the default value of the functionPath
        dumped.pop("functionPath", None)


@final
class FunctionIO(ResourceIO[ExternalId, FunctionRequest, FunctionResponse, FunctionsYAML]):
    support_drop = True
    folder_name = "functions"
    resource_cls = FunctionResponse
    resource_write_cls = FunctionRequest
    kind = "Function"
    yaml_cls = FunctionsYAML
    dependencies = frozenset({DataSetsIO, SpaceIO})
    _doc_url = "Functions/operation/postFunctions"
    metadata_value_limit = 512
    support_update = False
    extra_kinds = frozenset({FileMetadataIO.kind, CogniteFileIO.kind})

    class _MetadataKey:
        function_hash = "cognite-toolkit-hash"
        secret_hash = "cdf-toolkit-secret-hash"

    def __init__(
        self,
        client: ToolkitClient,
        file_upload_timeout_seconds: float = CDF_TOML.cdf.file_upload_timeout_seconds,
        on_warning: WarningHandler | None = None,
    ):
        super().__init__(client, on_warning=on_warning)
        self.data_set_id_by_external_id: dict[str, int] = {}
        self.space_by_external_id: dict[str, str] = {}
        self.function_dir_by_external_id: dict[str, Path] = {}
        self._code_bundle = FunctionCodeBundle(client)
        self._file_upload_timeout_seconds = file_upload_timeout_seconds

    @property
    def filemetadata_path_by_external_id(self) -> dict[str, Path]:
        return self._code_bundle.filemetadata_path_by_external_id

    @filemetadata_path_by_external_id.setter
    def filemetadata_path_by_external_id(self, value: dict[str, Path]) -> None:
        self._code_bundle.filemetadata_path_by_external_id = value

    @property
    def cognitefile_path_by_external_id(self) -> dict[str, Path]:
        return self._code_bundle.cognitefile_path_by_external_id

    @cognitefile_path_by_external_id.setter
    def cognitefile_path_by_external_id(self, value: dict[str, Path]) -> None:
        self._code_bundle.cognitefile_path_by_external_id = value

    @cached_property
    def project_data_modeling_status(self) -> Literal["HYBRID", "DATA_MODELING_ONLY"]:
        status = self.client.project.status()
        return status.this_project.data_modeling_status

    @property
    def display_name(self) -> str:
        return "functions"

    @classmethod
    def get_minimum_scope(cls, items: Sequence[FunctionRequest | FunctionAppRequest]) -> ScopeDefinition | None:
        scopes = list(cls.get_minimum_scopes(items))
        if len(scopes) == 0:
            return None
        elif len(scopes) == 1:
            return scopes[0]
        raise ToolkitValueError("Toolkit does not support deploying functions with both dataset and space scoping.")

    @classmethod
    def get_minimum_scopes(cls, items: Sequence[FunctionRequest | FunctionAppRequest]) -> Iterable[ScopeDefinition]:
        data_set_ids: set[int] = set()
        spaces: set[str] = set()
        for item in items:
            if item.data_set_id is not None:
                data_set_ids.add(item.data_set_id)
            elif item.space is not None:
                spaces.add(item.space)
            else:
                yield AllScope()
                return
        if spaces:
            # CogniteFiles are always scoped and do not support unscoped
            yield SpaceIDScope(space_ids=sorted(spaces))
        if data_set_ids:
            yield DataSetScope(ids=sorted(data_set_id for data_set_id in data_set_ids if data_set_id != DRY_RUN_ID))

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if isinstance(scope, AllScope | DataSetScope | SpaceIDScope):
            # Functions ACLs do not support dataset/space scoping, so we always create them with AllScope.
            yield FunctionsAcl(actions=sorted(actions), scope=AllScope())
        if isinstance(scope, AllScope | DataSetScope):
            # The files ACL is needed to deploy the function code.
            yield FilesAcl(actions=sorted(actions), scope=scope)
        if isinstance(scope, AllScope | SpaceIDScope):
            yield DataModelInstancesAcl(actions=sorted(actions), scope=scope)

    @classmethod
    def get_id(cls, item: FunctionResponse | FunctionRequest | ExternalId | dict) -> ExternalId:
        if isinstance(item, ExternalId):
            return item
        if isinstance(item, dict):
            return ExternalId(external_id=item["externalId"])
        if item.external_id is None:
            raise ToolkitRequiredValueError("Function must have external_id set.")
        return ExternalId(external_id=item.external_id)

    @classmethod
    def dump_id(cls, id: ExternalId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_dependencies(cls, resource: FunctionsYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        if isinstance(resource, ClassicFunctionsYAML):
            yield DataSetsIO, ExternalId(external_id=resource.data_set_external_id)
        elif isinstance(resource, DMFunctionsYAML):
            yield SpaceIO, SpaceId(space=resource.space)

    def load_resource_file(
        self, filepath: Path, environment_variables: dict[str, str | None] | None = None
    ) -> list[dict[str, Any]]:
        raw_list = super().load_resource_file(filepath, environment_variables)
        filestem = filepath.stem
        if filestem.lower().endswith(self.kind.lower()):
            filestem = filestem[: -len(self.kind)].rstrip(".")

        for item in raw_list:
            if "metadata" not in item:
                item["metadata"] = {}
            if "secrets" in item:
                item["metadata"][self._MetadataKey.secret_hash] = calculate_secure_hash(item["secrets"])
            external_id = self.get_id(item).external_id
            self._code_bundle.map_sidecar_paths(filepath, filestem, [external_id])
        return raw_list

    @classmethod
    def get_function_code_implicitly(cls, filepath: Path, identifier: ExternalId) -> Path:
        return FunctionCodeBundle.get_code_implicitly(filepath, identifier.external_id)

    @classmethod
    def get_extra_files(cls, filepath: Path, identifier: ExternalId, item: dict[str, Any]) -> Iterable[ReadExtra]:
        yield from FunctionCodeBundle.get_extra_files(
            filepath, identifier.external_id, item, cls._MetadataKey.function_hash
        )

    @classmethod
    def _create_hash_values(cls, function_rootdir: Path) -> str:
        return FunctionCodeBundle.create_hash_values(function_rootdir)

    def load_resource(self, resource: dict[str, Any], is_dry_run: bool = False) -> FunctionRequest:
        item_id = self.get_id(resource)
        external_id = item_id.external_id
        if ds_external_id := resource.pop("dataSetExternalId", None):
            if is_dry_run and not hasattr(self.client, "lookup"):
                # Loading without a client, for example, when validating resources offline.
                data_set_id = DRY_RUN_ID
            else:
                data_set_id = self.client.lookup.data_sets.id(ds_external_id, is_dry_run)
            self.data_set_id_by_external_id[external_id] = data_set_id
            # We store the dataSetId to use for ACL check.
            resource["dataSetId"] = data_set_id
        if space := resource.pop("space", None):
            self.space_by_external_id[external_id] = space
        # The fileID is required for the function to be created, but in the `.create` method
        # we first create that file and then set the fileID.
        if "fileId" not in resource or not isinstance(resource.get("fileId"), int):
            resource["fileId"] = -1  # Placeholder, will be set in create()
        return FunctionRequest.model_validate(resource)

    def sensitive_strings(self, item: FunctionRequest) -> Iterable[str]:
        if item.secrets:
            yield from item.secrets.values()

    def dump_resource(self, resource: FunctionResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        if resource.status == "Failed":
            dumped = self.dump_id(ExternalId(external_id=resource.external_id or resource.name))
            dumped["status"] = "Failed"
            return dumped
        dumped = resource.as_request_resource().dump()
        local = local or {}
        _normalize_dumped_function(self.client, dumped, local)
        self._code_bundle.dump_code_location(dumped)

        # The Function API removes none-like values when processing the request.
        # Ref https://github.com/cognitedata/infrastructure/blob/7459a8f6959af89240c3250f9133c079a19d57c5/services/context/context_api/utils/schema_helpers.py#L8
        # This ensures that if the user sets owner or description to None or empty string,
        # it will not cause the comparison with the server side to evaluate as different,
        # even though the function is unchanged.
        for key in ["owner", "description"]:
            if key in local and local[key] in {None, ""} and key not in dumped:
                dumped[key] = local[key]

        return dumped

    def _is_activated(self, action: Literal["create", "retrieve"]) -> bool:
        status = self.client.functions.status()
        if status.status == "activated":
            return True
        source_url = self.client.functions.endpoint_url(action)
        if status.status == "requested":
            self._warn(
                _FUNCTION_SERVICE_NOT_ACTIVATED,
                f"Function service activation is in progress, cannot {action} functions.",
                source_url=source_url,
            )
            return False
        if action != "create":
            self._warn(
                _FUNCTION_SERVICE_NOT_ACTIVATED,
                f"Function service has not been activated, there are no functions to {action}.",
                source_url=source_url,
            )
            return False
        self._warn(
            _FUNCTION_SERVICE_NOT_ACTIVATED,
            "Function service has not been activated, activating now, this may take up to 2 hours...",
            source_url=source_url,
        )
        self.client.functions.activate()
        return False

    def create(self, items: Sequence[FunctionRequest]) -> list[FunctionResponse]:
        if not self._is_activated("create"):
            return []
        return self._create_with_fileio(items)

    def _create_with_fileio(self, items: Sequence[FunctionRequest]) -> list[FunctionResponse]:
        cognite_files, filemetadata_files = self._as_file_by_external_id(items)
        file_id_by_external_id = self._upload_files(cognite_files, filemetadata_files)
        created: list[FunctionResponse] = []
        for item in items:
            external_id = item.as_id().external_id
            file_id = self._code_bundle.await_uploaded(
                file_id_by_external_id, external_id, self._file_upload_timeout_seconds
            )

            # Create a copy with the file_id set
            item_to_create = item.model_copy(update={"fileId": file_id.id})
            result = self.client.functions.create([item_to_create])
            if result:
                created_item = result[0]
                self._warn_if_cpu_or_memory_changed(created_item, item)
                created.append(created_item)
        return created

    def _as_file_by_external_id(self, items: Sequence[FunctionRequest]) -> tuple[dict[Path, str], dict[Path, str]]:
        return self._code_bundle.as_file_by_external_id(
            item.external_id for item in items if item.external_id is not None
        )

    def _upload_files(
        self, cognite_files: dict[Path, str], filemetadata_files: dict[Path, str]
    ) -> dict[str, InternalId]:
        return self._code_bundle.upload_files(cognite_files, filemetadata_files)

    def _upload_function_code(self, external_id: str, item: FunctionRequest) -> InternalId:
        """Uploads the function code to CDF.

        It will either upload the code to a CogniteFile if a space is provided and the feature flag is enabled,
        or to a classic file if not.

        Args:
            external_id (str): The external ID of the function.
            item (FunctionWrite): The function write object.

        Returns:
            int: The ID of the created file metadata object.
        """
        function_rootdir = self.function_dir_by_external_id[external_id]
        data_set_id = self.data_set_id_by_external_id.get(external_id)
        space = self.space_by_external_id.get(external_id)
        if space is None and self.project_data_modeling_status.casefold() == "data_modeling_only":
            raise ResourceCreationError(
                f"Function {external_id!r} must have a space set when the project is in DATA_MODELING_ONLY mode. "
                "This is used to set the NodeId of the CogniteFile created for the function code."
            )

        with create_temporary_zip(function_rootdir, "function.zip") as zip_path:
            if space:
                cognite_file = CogniteFileRequest(
                    space=space,
                    external_id=external_id,
                    name=f"{sanitize_filename(item.name)}.zip",
                    mime_type="application/zip",
                )
                _ = self.client.cognite_files.create([cognite_file], replace=True)
                upload_links = self.client.filemetadata.get_upload_url([cognite_file.as_instance_id()])
                if not upload_links or upload_links[0].upload_url is None:
                    raise ResourceCreationError(
                        f"Failed to get an upload URL for the function code of {external_id!r}."
                    )
                self.client.filemetadata.upload_file(
                    zip_path.read_bytes(), upload_links[0].upload_url, cognite_file.mime_type
                )
                upload_file_id = upload_links[0].id
            else:
                created_files = self.client.filemetadata.create(
                    [
                        FileMetadataRequest(
                            name=f"{sanitize_filename(item.name)}.zip",
                            external_id=external_id,
                            mime_type="application/zip",
                            data_set_id=data_set_id,
                        )
                    ],
                    overwrite=True,
                )
                if not created_files or created_files[0].upload_url is None:
                    raise ResourceCreationError(
                        f"Failed to create file metadata for the function code of {external_id!r}."
                    )
                self.client.filemetadata.upload_file(
                    zip_path.read_bytes(), created_files[0].upload_url, created_files[0].mime_type
                )
                upload_file_id = created_files[0].id
        return InternalId(id=upload_file_id)

    def _warn_if_cpu_or_memory_changed(self, created_item: FunctionResponse, item: FunctionRequest) -> None:
        is_cpu_increased = (
            isinstance(item.cpu, float) and isinstance(created_item.cpu, float) and item.cpu < created_item.cpu
        )
        is_mem_increased = (
            isinstance(item.memory, float)
            and isinstance(created_item.memory, float)
            and item.memory < created_item.memory
        )
        if is_cpu_increased and is_mem_increased:
            prefix = "CPU and Memory"
            suffix = f"CPU {item.cpu} -> {created_item.cpu}, Memory {item.memory} -> {created_item.memory}"
        elif is_cpu_increased:
            prefix = "CPU"
            suffix = f"{item.cpu} -> {created_item.cpu}"
        elif is_mem_increased:
            prefix = "Memory"
            suffix = f"{item.memory} -> {created_item.memory}"
        else:
            return
        # The server sets the CPU and Memory to the default values, if the user pass in a lower value.
        # This happens on Azure and AWS. Warning the user about this.
        self._warn(
            _NOT_CONFIGURABLE,
            f"Function {prefix} is not configurable. Function {item.external_id!r} set {suffix}",
            source_url=self.client.functions.endpoint_url("create"),
        )

    def retrieve(self, ids: Sequence[ExternalId]) -> list[FunctionResponse]:
        if not self._is_activated("retrieve"):
            return []
        return self.client.functions.retrieve(list(ids), ignore_unknown_ids=True)

    def delete(self, ids: Sequence[ExternalId]) -> list[ExternalId]:
        functions = self.retrieve(ids)

        self.client.functions.delete(list(ids), ignore_unknown_ids=True)
        self._code_bundle.delete_code_files({func.file_id for func in functions if func.file_id})
        return list(ids)

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[FunctionResponse]:
        for functions in self.client.functions.iterate(limit=None):
            yield from functions


@final
class FunctionAppIO(ResourceIO[ExternalId, FunctionAppRequest, FunctionAppResponse, FunctionAppYAML]):
    """Function apps are Cognite Functions that serve HTTP endpoints.

    They use the same YAML format and code bundling as classic functions.
    """

    support_drop = True
    folder_name = "functions"
    resource_cls = FunctionAppResponse
    resource_write_cls = FunctionAppRequest
    kind = "FunctionApp"
    yaml_cls = FunctionAppYAML
    dependencies = frozenset({DataSetsIO, SpaceIO})
    _doc_base_url = "https://api-docs.cognite.com/20230101-beta/tag/"
    _doc_url = "Function-Apps"
    support_update = False
    extra_kinds = frozenset({FileMetadataIO.kind, CogniteFileIO.kind})

    def __init__(
        self,
        client: ToolkitClient,
        file_upload_timeout_seconds: float = CDF_TOML.cdf.file_upload_timeout_seconds,
        on_warning: WarningHandler | None = None,
    ):
        super().__init__(client, on_warning=on_warning)
        self._code_bundle = FunctionCodeBundle(client)
        self._file_upload_timeout_seconds = file_upload_timeout_seconds

    @property
    def display_name(self) -> str:
        return "function apps"

    @classmethod
    def get_minimum_scope(cls, items: Sequence[FunctionAppRequest]) -> ScopeDefinition | None:
        return FunctionIO.get_minimum_scope(items)

    @classmethod
    def get_minimum_scopes(cls, items: Sequence[FunctionAppRequest]) -> Iterable[ScopeDefinition]:
        return FunctionIO.get_minimum_scopes(items)

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        return FunctionIO.create_acl(actions, scope)

    @classmethod
    def get_id(cls, item: FunctionAppResponse | FunctionAppRequest | ExternalId | dict) -> ExternalId:
        if isinstance(item, ExternalId):
            return item
        if isinstance(item, dict):
            return ExternalId(external_id=item["externalId"])
        return item.as_id()

    @classmethod
    def dump_id(cls, id: ExternalId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_dependencies(cls, resource: FunctionAppYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        return FunctionIO.get_dependencies(resource)

    def load_resource_file(
        self, filepath: Path, environment_variables: dict[str, str | None] | None = None
    ) -> list[dict[str, Any]]:
        raw_list = super().load_resource_file(filepath, environment_variables)
        filestem = filepath.stem
        if filestem.lower().endswith(self.kind.lower()):
            filestem = filestem[: -len(self.kind)].rstrip(".")
        for item in raw_list:
            if "metadata" not in item:
                item["metadata"] = {}
            if "secrets" in item:
                item["metadata"][FunctionIO._MetadataKey.secret_hash] = calculate_secure_hash(item["secrets"])
            self._code_bundle.map_sidecar_paths(filepath, filestem, [self.get_id(item).external_id])
        return raw_list

    @classmethod
    def get_extra_files(cls, filepath: Path, identifier: ExternalId, item: dict[str, Any]) -> Iterable[ReadExtra]:
        yield from FunctionCodeBundle.get_extra_files(
            filepath, identifier.external_id, item, FunctionIO._MetadataKey.function_hash
        )

    def load_resource(self, resource: dict[str, Any], is_dry_run: bool = False) -> FunctionAppRequest:
        # The function apps API rejects owner, as it is set by the server.
        resource.pop("owner", None)
        if ds_external_id := resource.pop("dataSetExternalId", None):
            if is_dry_run and not hasattr(self.client, "lookup"):
                # Loading without a client, for example, when validating resources offline.
                resource["dataSetId"] = DRY_RUN_ID
            else:
                resource["dataSetId"] = self.client.lookup.data_sets.id(ds_external_id, is_dry_run)
        # The fileId is set in create() after the function code is uploaded.
        if not isinstance(resource.get("fileId"), int):
            resource["fileId"] = -1
        return FunctionAppRequest.model_validate(resource)

    def sensitive_strings(self, item: FunctionAppRequest) -> Iterable[str]:
        if item.secrets:
            yield from item.secrets.values()

    def dump_resource(self, resource: FunctionAppResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        if resource.status == "failed":
            dumped = self.dump_id(resource.as_id())
            dumped["status"] = "failed"
            return dumped
        dumped = resource.as_request_resource().dump()
        local = local or {}
        _normalize_dumped_function(self.client, dumped, local)
        self._code_bundle.dump_code_location(dumped)
        if "owner" in local:
            # Owner is not accepted by the function apps API, so it is never set in CDF.
            dumped["owner"] = local["owner"]
        return dumped

    def create(self, items: Sequence[FunctionAppRequest]) -> list[FunctionAppResponse]:
        cognite_files, filemetadata_files = self._code_bundle.as_file_by_external_id(item.external_id for item in items)
        file_id_by_external_id = self._code_bundle.upload_files(cognite_files, filemetadata_files)
        created: list[FunctionAppResponse] = []
        for item in items:
            file_id = self._code_bundle.await_uploaded(
                file_id_by_external_id, item.external_id, self._file_upload_timeout_seconds
            )
            item_to_create = item.model_copy(update={"file_id": file_id.id})
            created.extend(self.client.functions.apps.create([item_to_create]))
        return created

    def retrieve(self, ids: Sequence[ExternalId]) -> list[FunctionAppResponse]:
        return self.client.functions.apps.retrieve(list(ids), ignore_unknown_ids=True)

    def delete(self, ids: Sequence[ExternalId]) -> list[ExternalId]:
        function_apps = self.retrieve(ids)
        self.client.functions.apps.delete(list(ids), ignore_unknown_ids=True)
        self._code_bundle.delete_code_files({app.file_id for app in function_apps if app.file_id})
        return list(ids)

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[FunctionAppResponse]:
        for function_apps in self.client.functions.apps.iterate(limit=None):
            yield from function_apps


@final
class FunctionScheduleIO(
    ResourceIO[FunctionScheduleId, FunctionScheduleRequest, FunctionScheduleResponse, FunctionScheduleYAML]
):
    folder_name = "functions"
    resource_cls = FunctionScheduleResponse
    resource_write_cls = FunctionScheduleRequest
    kind = "Schedule"
    yaml_cls = FunctionScheduleYAML
    dependencies = frozenset({FunctionIO})
    _doc_url = "Function-schedules/operation/postFunctionSchedules"
    parent_resource = frozenset({FunctionIO})
    support_update = False

    _hash_key = "cdf-auth"
    _description_character_limit = 500

    def __init__(self, client: ToolkitClient, on_warning: WarningHandler | None = None):
        super().__init__(client, on_warning=on_warning)
        self.authentication_by_id: dict[FunctionScheduleId, ClientCredentialsSessionRequest] = {}

    @property
    def display_name(self) -> str:
        return "function schedules"

    @classmethod
    def get_minimum_scope(cls, items: Sequence[FunctionScheduleRequest]) -> ScopeDefinition | None:
        return None

    @classmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        if "WRITE" in actions:
            yield SessionsAcl(actions=["CREATE"], scope=AllScope())

    @classmethod
    def dump_id(cls, id: FunctionScheduleId) -> dict[str, Any]:
        return id.dump()

    @classmethod
    def get_id(
        cls, item: FunctionScheduleRequest | FunctionScheduleResponse | FunctionScheduleId | dict
    ) -> FunctionScheduleId:
        if isinstance(item, FunctionScheduleId):
            return item
        if isinstance(item, dict):
            if missing := tuple(k for k in ("functionExternalId", "name") if k not in item):
                # We need to raise a KeyError with all missing keys to get the correct error message.
                raise KeyError(*missing)
            return FunctionScheduleId(function_external_id=item["functionExternalId"], name=item["name"])

        if item.function_external_id is None or item.name is None:
            raise ToolkitRequiredValueError("FunctionSchedule must have functionExternalId and Name set.")
        return FunctionScheduleId(function_external_id=item.function_external_id, name=item.name)

    @classmethod
    def get_dependencies(cls, resource: FunctionScheduleYAML) -> Iterable[tuple[type[ResourceIO], Identifier]]:
        yield FunctionIO, ExternalId(external_id=resource.function_external_id)

    def load_resource_file(
        self, filepath: Path, environment_variables: dict[str, str | None] | None = None
    ) -> list[dict[str, Any]]:
        resources = super().load_resource_file(filepath, environment_variables)
        # We need to the auth hash calculation here, as the output of the load_resource_file
        # is used to compare with the CDF resource.
        for resource in resources:
            identifier = self.get_id(resource)
            if "functionId" in resource:
                self._warn(
                    _REDUNDANT_FUNCTION_ID,
                    f"FunctionId will be ignored in the schedule {identifier!r}",
                    source_file=filepath,
                )
            credentials = read_auth(
                resource.get("authentication"),
                self.client.config,
                identifier,
                "function schedule",
                console=self.console,
            )
            self.authentication_by_id[identifier] = credentials
            auth_hash = calculate_secure_hash(credentials.dump(camel_case=True), shorten=True)
            extra_str = f"{self._hash_key}: {auth_hash}"
            resource["description"] = suffix_description(
                extra_str,
                resource.get("description"),
                self._description_character_limit,
                self.get_id(resource),
                self.display_name,
                self.console,
            )
        return resources

    def load_resource(self, resource: dict[str, Any], is_dry_run: bool = False) -> FunctionScheduleRequest:
        resource.pop("functionId", None)
        # Remove authentication from resource dict as it contains clientId/clientSecret
        # which are stored separately in _authentication_by_id and converted to nonce at creation time
        resource.pop("authentication", None)
        return FunctionScheduleRequest.model_validate(resource)

    def dump_resource(self, resource: FunctionScheduleResponse, local: dict[str, Any] | None = None) -> dict[str, Any]:
        # Dump the response fields directly since as_request_resource() is not supported
        dumped = resource.as_request_resource().dump()
        # Add functionExternalId to the dumped resource for comparison and retrieval purposes, even though it is not part of the API response.
        dumped["functionExternalId"] = resource.function_external_id
        local = local or {}
        if "functionId" in dumped and "functionId" not in local:
            dumped.pop("functionId")
        if "authentication" in local:
            # The authentication is not returned in the response, so we need to add it back.
            dumped["authentication"] = local["authentication"]
        return dumped

    def retrieve(self, ids: Sequence[FunctionScheduleId]) -> list[FunctionScheduleResponse]:
        names_by_function: dict[str, set[str]] = defaultdict(set)
        for id_ in ids:
            names_by_function[id_.function_external_id].add(id_.name)
        function_external_ids = [ExternalId(external_id=ext_id) for ext_id in names_by_function]
        functions = FunctionIO(self.client).retrieve(function_external_ids)
        schedules: list[FunctionScheduleResponse] = []
        for func in functions:
            func_external_id = cast(str, func.external_id)
            for schedule in self.client.functions.schedules.list(function_id=func.id, limit=None):
                schedule.function_external_id = func_external_id
                if schedule.name in names_by_function[func_external_id]:
                    # Schedule data is not returned in the list call. Instead, we have to use a
                    # separate request to get the data.
                    schedule.data = self.client.functions.schedules.input_data(schedule.id).data
                    schedules.append(schedule)
        return schedules

    def create(self, items: Sequence[FunctionScheduleRequest]) -> list[FunctionScheduleResponse]:
        created_list: list[FunctionScheduleResponse] = []
        function_id_by_external_id = self._get_function_ids_by_external_id(items)

        for item in items:
            id_ = self.get_id(item)
            if id_ not in self.authentication_by_id:
                raise ToolkitRequiredValueError(f"Authentication is missing for schedule {id_!r}")
            credentials = self.authentication_by_id[id_]
            try:
                session = self.client.sessions.create_single(credentials)
            except ToolkitAPIError as e:
                if hint := try_find_error(credentials):
                    raise ResourceCreationError(f"Failed to create Function Schedule {id_}: {hint}") from e
                raise e

            # Create a new request with the function_id and nonce set
            to_create = FunctionScheduleRequest.model_validate(
                {
                    **item.dump(),
                    "functionId": function_id_by_external_id[id_.function_external_id],
                    "nonce": session.nonce,
                }
            )

            result = self.client.functions.schedules.create([to_create])
            if result:
                created = result[0]
                created.function_external_id = id_.function_external_id
                # Data is not returned in the create call. Thus, we need to set it manually from the request.
                created.data = item.data
                created_list.append(created)
        return created_list

    def _get_function_ids_by_external_id(self, items: Sequence[FunctionScheduleRequest]) -> dict[str, int]:
        functions_to_lookup = list({item.function_external_id for item in items if item.function_external_id})
        if not functions_to_lookup:
            return {}
        function_ids = self.client.lookup.functions.id(functions_to_lookup)

        if len(function_ids) == len(functions_to_lookup):
            return dict(zip(functions_to_lookup, function_ids))
        # The lookup API is cached, so it is cheap to do individual lookups to find the missing ones.
        lookup_pair = (
            (function_external_id, self.client.lookup.functions.id(function_external_id))
            for function_external_id in functions_to_lookup
        )
        missing_functions = {func for func, func_id in lookup_pair if func_id is None}
        failed_schedules = [self.get_id(item) for item in items if item.function_external_id in missing_functions]
        plural_schedules = "s" if len(failed_schedules) > 1 else ""
        plural_fun = "s" if len(missing_functions) > 1 else ""
        raise ResourceCreationError(
            f"Failed to create function schedule{plural_schedules} {humanize_collection(failed_schedules)}. "
            f"Could not find function{plural_fun} {humanize_collection(missing_functions)!r}"
        )

    def delete(self, ids: Sequence[FunctionScheduleId]) -> list[FunctionScheduleId]:
        schedules = self.retrieve(ids)
        internal_ids = [InternalId(id=schedule.id) for schedule in schedules if schedule.id]
        self.client.functions.schedules.delete(internal_ids)
        return list(ids)

    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[FunctionScheduleResponse]:
        if parent_ids is None:
            for schedules in self.client.functions.schedules.iterate(limit=None):
                yield from schedules
        else:
            external_ids = [parent_id.external_id for parent_id in parent_ids if isinstance(parent_id, ExternalId)]
            if not external_ids:
                return
            _ = self.client.lookup.functions.id(external_ids)
            for external_id in external_ids:
                function_id = self.client.lookup.functions.id(external_id)
                if function_id is None:
                    continue
                for schedules in self.client.functions.schedules.iterate(function_id=function_id, limit=None):
                    for schedule in schedules:
                        schedule.function_external_id = external_id
                        yield schedule

    def sensitive_strings(self, item: FunctionScheduleRequest) -> Iterable[str]:
        id_ = self.get_id(item)
        if id_ in self.authentication_by_id:
            yield self.authentication_by_id[id_].client_secret
