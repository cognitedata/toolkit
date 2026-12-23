from collections.abc import Iterable
from pathlib import Path
from typing import Any

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client.identifiers import InstanceId, InternalId, NodeId
from cognite_toolkit._cdf_tk.exceptions import ResourceCreationError
from cognite_toolkit._cdf_tk.resource_ios._base_ios import FailedReadExtra, ReadExtra, SuccessExtra
from cognite_toolkit._cdf_tk.rule_registry import ErrorRule
from cognite_toolkit._cdf_tk.utils import calculate_directory_hash, calculate_hash, humanize_collection
from cognite_toolkit._cdf_tk.utils.file import create_zip_in_memory, sanitize_filename, yaml_safe_dump
from cognite_toolkit._cdf_tk.yaml_classes import CogniteFileYAML, FileMetadataYAML

from ._file import CogniteFileIO, FileMetadataIO

_MISSING_DIRECTORY = ErrorRule(
    code="MISSING-REFERENCED-DIRECTORY",
    resource_types=("Function",),
    context="Build",
    reported_when="The function code directory is missing.",
)


class FunctionCodeBundle:
    """Shared handling of function source code bundles and their file resources."""

    metadata_value_limit = 512

    def __init__(self, client: ToolkitClient):
        self.client = client
        self.filemetadata_path_by_external_id: dict[str, Path] = {}
        self.cognitefile_path_by_external_id: dict[str, Path] = {}

    @staticmethod
    def get_code_implicitly(filepath: Path, external_id: str) -> Path:
        return filepath.parent / external_id

    @classmethod
    def create_hash_values(cls, function_rootdir: Path) -> str:
        root_hash = calculate_directory_hash(
            function_rootdir, exclude_prefixes={".DS_Store"}, ignore_files={".pyc"}, shorten=True
        )
        hash_value = f"/={root_hash}"
        to_search = [function_rootdir]
        while to_search:
            search_dir = to_search.pop()
            for file in sorted(search_dir.glob("*"), key=lambda x: x.relative_to(function_rootdir).as_posix()):
                if file.is_dir():
                    to_search.append(file)
                    continue
                elif (file.is_file() and file.suffix == ".pyc") or (file.is_file() and file.name == ".DS_Store"):
                    continue
                file_hash = calculate_hash(file, shorten=True)
                new_entry = f"{file.relative_to(function_rootdir).as_posix()}={file_hash}"
                if len(hash_value) + len(new_entry) > (cls.metadata_value_limit - 1):
                    break
                hash_value += f";{new_entry}"
        return hash_value

    def map_sidecar_paths(self, filepath: Path, filestem: str, external_ids: Iterable[str]) -> None:
        filemetadata = filepath.parent / f"{filestem}.{FileMetadataIO.kind}.yaml"
        cognitefile = filepath.parent / f"{filestem}.{CogniteFileIO.kind}.yaml"
        for external_id in external_ids:
            if filemetadata.exists():
                self.filemetadata_path_by_external_id[external_id] = filemetadata
            elif cognitefile.exists():
                self.cognitefile_path_by_external_id[external_id] = cognitefile

    @classmethod
    def get_extra_files(
        cls, filepath: Path, external_id: str, item: dict[str, Any], function_hash_key: str
    ) -> Iterable[ReadExtra]:
        function_rootdir = cls.get_code_implicitly(filepath, external_id)
        if not function_rootdir.is_dir():
            yield FailedReadExtra(
                rule=_MISSING_DIRECTORY,
                error=f"Cannot find function code for function {external_id!r} in {filepath.as_posix()}. Expected function code directory {function_rootdir.as_posix()} to exist. ",
                source_path=function_rootdir,
            )
            return

        function_hash = cls.create_hash_values(function_rootdir)
        if "metadata" not in item:
            item["metadata"] = {}
        item["metadata"][function_hash_key] = function_hash
        source_hash = calculate_directory_hash(function_rootdir)

        yield SuccessExtra(
            source_path=function_rootdir,
            source_hash=source_hash,
            resource_field=None,
            suffix=".zip",
            content_byte=create_zip_in_memory(function_rootdir),
            description="function code",
            write_to_build=True,
        )
        name = item.get("name")
        if not isinstance(name, str):
            return
        filename = sanitize_filename(name)
        if data_set_external_id := item.get("dataSetExternalId"):
            yield SuccessExtra(
                source_path=function_rootdir,
                source_hash=source_hash,
                suffix=f".{FileMetadataIO.kind}.yaml",
                content=yaml_safe_dump(
                    FileMetadataYAML(
                        name=f"{filename}.zip",
                        external_id=external_id,
                        data_set_external_id=data_set_external_id,
                        mime_type="application/zip",
                    ).model_dump(by_alias=True, exclude_unset=True)
                ),
                description="metadata for function code",
                resource_field=None,
                write_to_build=True,
            )
        elif space := item.get("space"):
            yield SuccessExtra(
                source_path=function_rootdir,
                source_hash=source_hash,
                suffix=f".{CogniteFileIO.kind}.yaml",
                content=yaml_safe_dump(
                    CogniteFileYAML(
                        space=space,
                        external_id=external_id,
                        name=name,
                        mime_type="application/zip",
                    ).model_dump(by_alias=True, exclude_unset=True)
                ),
                description="metadata for function code",
                resource_field=None,
                write_to_build=True,
            )

    def as_file_by_external_id(self, external_ids: Iterable[str]) -> tuple[dict[Path, str], dict[Path, str]]:
        filemetadata_files: dict[Path, str] = {}
        cognite_files: dict[Path, str] = {}
        missing: list[str] = []
        for external_id in external_ids:
            if filemetadata_path := self.filemetadata_path_by_external_id.get(external_id):
                filemetadata_files[filemetadata_path] = external_id
            elif cognitefile_path := self.cognitefile_path_by_external_id.get(external_id):
                cognite_files[cognitefile_path] = external_id
            else:
                missing.append(external_id)
        if missing:
            raise ResourceCreationError(
                f"Failed to create functions. Missing function code files for {humanize_collection(missing)}"
            )
        return cognite_files, filemetadata_files

    def upload_files(
        self, cognite_files: dict[Path, str], filemetadata_files: dict[Path, str]
    ) -> dict[str, InternalId]:
        file_id_by_external_id: dict[str, InternalId] = {}
        if filemetadata_files:
            fileio = FileMetadataIO(self.client)
            file_request = fileio.load_resource_files(list(filemetadata_files))
            created = fileio.create(file_request)
            by_external_id = {response.external_id: response for response in created if response.external_id}
            file_id_by_external_id.update(
                {
                    external_id: InternalId(id=by_external_id[external_id].id)
                    for external_id in filemetadata_files.values()
                }
            )
        if cognite_files:
            cognitefileio = CogniteFileIO(self.client)
            cognitefile_request = cognitefileio.load_resource_files(list(cognite_files))
            created_node_ids = cognitefileio.create(cognitefile_request)
            dm_fileresponse = self.client.filemetadata.retrieve(
                [InstanceId(instance_id=node_id) for node_id in created_node_ids]
            )
            file_id_by_external_id.update(zip(cognite_files.values(), (InternalId(id=f.id) for f in dm_fileresponse)))
        return file_id_by_external_id

    def await_uploaded(
        self, file_id_by_external_id: dict[str, InternalId], external_id: str, timeout_seconds: float
    ) -> InternalId:
        """Returns the ID of the uploaded code file of the function, waiting for the upload to complete."""
        file_id = file_id_by_external_id.get(external_id)
        if file_id is None:
            raise ResourceCreationError(
                f"Failed to find uploaded file for function {external_id}. This is required to create the function. "
                "Wait and try again.\nIf the problem persists, please contact Cognite support."
            )
        failed_upload, elapsed_time = self.client.filemetadata.await_file_uploaded(
            [file_id], timeout_seconds=timeout_seconds
        )
        if file_id in failed_upload:
            raise ResourceCreationError(
                f"Failed to create function {external_id}. CDF API timed out after {elapsed_time:.0f} "
                "seconds while waiting for the function code to be uploaded. Wait and try again.\nIf the"
                " problem persists, please contact Cognite support."
                "You can increase the timeout by setting the 'file_upload_timeout_seconds' parameter in "
                f"the CDF TOML configuration file. Current value: {timeout_seconds} seconds."
            )
        return file_id

    def delete_code_files(self, file_ids: Iterable[int]) -> None:
        """Deletes the code files of functions, both classic files and CogniteFile nodes."""
        files = self.client.filemetadata.retrieve(
            [InternalId(id=file_id) for file_id in file_ids], ignore_unknown_ids=True
        )
        dm_file_nodes: set[NodeId] = set()
        classic_file_ids: set[int] = set()
        for file in files:
            if file.instance_id is not None:
                dm_file_nodes.add(NodeId(space=file.instance_id.space, external_id=file.instance_id.external_id))
            else:
                classic_file_ids.add(file.id)
        if classic_file_ids:
            self.client.filemetadata.delete(
                [InternalId(id=file_id) for file_id in classic_file_ids], ignore_unknown_ids=True
            )
        if dm_file_nodes:
            self.client.instances.delete(list(dm_file_nodes))

    def dump_code_location(self, dumped: dict[str, Any]) -> None:
        """Replaces the fileId in a dumped function with the dataSetExternalId or space of the code file."""
        if not (file_id := dumped.pop("fileId", None)):
            return
        retrieved_files = self.client.filemetadata.retrieve([InternalId(id=file_id)], ignore_unknown_ids=True)
        function_zip_file = retrieved_files[0] if retrieved_files else None
        if function_zip_file and (data_set_id := function_zip_file.data_set_id):
            dumped["dataSetExternalId"] = self.client.lookup.data_sets.external_id(data_set_id)
        if function_zip_file and function_zip_file.instance_id is not None:
            dumped["space"] = function_zip_file.instance_id.space
