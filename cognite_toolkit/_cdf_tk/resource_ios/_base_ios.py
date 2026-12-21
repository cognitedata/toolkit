from abc import ABC, abstractmethod
from collections.abc import Callable, Hashable, Iterable, Sequence
from dataclasses import dataclass
from functools import cache
from pathlib import Path
from types import GenericAlias
from typing import TYPE_CHECKING, Any, ClassVar, Generic, Literal, TypeAlias, TypeVar, cast

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter
from rich.markup import escape
from typing_extensions import TypeForm

from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.client._resource_base import (
    Identifier,
    T_Identifier,
    T_RequestResource,
    T_ResponseResource,
)
from cognite_toolkit._cdf_tk.client.resource_classes.group import ScopeDefinition
from cognite_toolkit._cdf_tk.client.resource_classes.group.acls import AclType
from cognite_toolkit._cdf_tk.constants import BUILD_FOLDER_ENCODING, HINT_LEAD_TEXT, YAML_SUFFIX
from cognite_toolkit._cdf_tk.rule_registry import ErrorRule, InsightCode, WarningRule
from cognite_toolkit._cdf_tk.tk_warnings import EnvironmentVariableMissingWarning
from cognite_toolkit._cdf_tk.utils import load_yaml_inject_variables, safe_read
from cognite_toolkit._cdf_tk.yaml_classes.base import ToolkitResource

if TYPE_CHECKING:
    from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import BuildVariable
    from cognite_toolkit._cdf_tk.data_classes._insights import BuildError, BuildWarning, DeployWarning

T_YamlResource = TypeVar("T_YamlResource")
WarningHandler: TypeAlias = Callable[["DeployWarning"], None]


INVALID_REFERENCED_FILE_CONTENT = ErrorRule(
    code="INVALID-FILE-CONTENT",
    resource_types=("Agent", "App", "Skill", "Streamlit app"),
    context="Build",
    reported_when="A referenced file is invalid, for example, an agent tools file, an app `manifest.json`, or a skill Markdown file.",
)
MISSING_REFERENCED_DEFINITION_FILE = ErrorRule(
    code="MISSING-REFERENCED-FILE",
    resource_types=("Rule set", "Skill"),
    context="Build",
    reported_when="Neither the inline field nor the expected `.ttl` or `.md` file exists.",
)
UNPARSABLE_VALUE = ErrorRule(
    code="INVALID-VALUE",
    resource_types=("Catalog data set", "Data model spreadsheet"),
    context="Build",
    reported_when="The Cognite Toolkit can't convert or parse a value.",
)
REJECTED_VALUE = WarningRule(
    code="INVALID-VALUE",
    resource_types=("Function", "InField location config", "Sequence", "View"),
    context="Deploy",
    reported_when="CDF rejects or adjusts a value during deployment, for example, while Cognite Functions is being activated.",
)
_UNRESOLVED_ENVIRONMENT_VARIABLE = WarningRule(
    code="UNRESOLVED-VARIABLE",
    resource_types=("All",),
    context="Deploy",
    reported_when="A resource file references an environment variable that isn't set.",
)


class ReadExtra(BaseModel):
    source_path: Path


class FailedReadExtra(ReadExtra):
    rule: ErrorRule
    error: str

    @property
    def code(self) -> InsightCode:
        return self.rule.code


class SuccessExtra(ReadExtra):
    model_config = ConfigDict(arbitrary_types_allowed=True)
    is_list: bool = Field(False, description="Whether the extra content is a list of items or a single item.")
    resource_field: str | None = Field(
        description="Name of the resource field where the "
        "extra content should be placed in the resource. For example, in transformations this is 'query'."
        "If None, the extra content needs to be written to a separate file."
    )
    remove_fields: list[str] = Field(
        description="List of fields that should be removed from the resource when writing to the build directory. For example, in transformations the 'queryFile' field should be removed as it not part of the API.",
        default_factory=list,
    )
    source_hash: str
    suffix: str
    content_parsed: dict[str, Any] | list[Any] | None = None
    content: str | None = None
    content_byte: bytes | None = None
    description: str
    write_to_build: bool = Field(
        False, description="Whether the extra content should be written to the build directory."
    )


class ResourceType(BaseModel):
    model_config = ConfigDict(frozen=True)

    resource_folder: str
    kind: str

    @property
    def crud_cls(self) -> "type[ResourceIO]":
        from cognite_toolkit._cdf_tk.resource_ios import RESOURCE_IO_BY_TYPE

        return RESOURCE_IO_BY_TYPE[self]

    def load_identifier(self, data: dict[str, Any]) -> Identifier:
        return self.crud_cls.get_id(data)

    def __str__(self) -> str:
        return f"{self.kind} ({self.resource_folder})"


class BaseResourceIO(ABC, Generic[T_Identifier, T_YamlResource]):
    """This is the base class for all resources that can be built.

    This means it contains the serialization/deserialization of the resources, but not the CRUD interface
    for interacting with the CDF API.

    Class attributes:
        yaml_cls: The File format for this resource. This is used to validate the user input.
        folder_name: The name of the folder in the build directory where the files are located. This should be set in all subclasses.
        kind: The stem of the resource type
        sub_folder_name: The name of the default subfolder name in the resource directory. This is used, for example,
            when dumping data models to put containers and views into subdirectories.
        extra_kinds: These are kinds of extras. For example, in the functions folders, CogniteFile and FileMetadata is allowed
            as these contain function code.
    """

    yaml_cls: TypeForm[T_YamlResource]
    folder_name: str
    kind: str

    sub_folder_name: str | None = None
    extra_kinds: frozenset[str] = frozenset()

    # The methods that must be implemented in the subclass
    @classmethod
    @abstractmethod
    def get_id(cls, item: dict) -> T_Identifier:
        raise NotImplementedError

    @classmethod
    @abstractmethod
    def as_crud_type(cls) -> ResourceType:
        """Returns the ResourceType for this resource that can be written to CDF.

        Note this is not necessarily the same as the ResourceType for the file format. For example,
        a DataCatalog DataSet is a dataset.
        """
        raise NotImplementedError

    @classmethod
    def validate_object(
        cls, resource: dict[str, Any], extra: Literal["allow", "ignore", "forbid"] = "forbid"
    ) -> T_YamlResource:
        """Validates the resource against the yaml_cls. This is used to validate the user input."""
        return cls._get_yaml_cls().validate_python(resource, extra=extra)

    @classmethod
    def validate_list(
        cls, resource: list[dict[str, Any]], extra: Literal["allow", "ignore", "forbid"] = "forbid"
    ) -> list[T_YamlResource]:
        """Validates the resource against the yaml_cls. This is used to validate the user input."""
        return cls._get_list_wrapped_yaml_cls().validate_python(resource, extra=extra)

    @classmethod
    @cache
    def _get_yaml_cls(
        cls,
    ) -> TypeAdapter[T_YamlResource]:
        """Returns a TypeAdapter for the yaml_cls. This is used to validate the user input."""
        return TypeAdapter[T_YamlResource](cls.yaml_cls)

    @classmethod
    @cache
    def _get_list_wrapped_yaml_cls(
        cls,
    ) -> TypeAdapter[list[T_YamlResource]]:
        """Returns a TypeAdapter for a list of yaml_cls. This is used to validate the user input."""
        # yaml_cls is a class attribute, so the list type has to be built at runtime.
        return TypeAdapter[list[T_YamlResource]](GenericAlias(list, (cls.yaml_cls,)))

    @classmethod
    @abstractmethod
    def get_dependencies(cls, resource: T_YamlResource) -> "Iterable[tuple[type[ResourceIO], Identifier]]":
        """Returns dependencies for a given resource.
        This is used to determine the order of deployment and to check for missing dependencies.

        Args:
            resource: The resource to get dependencies for.

        """
        raise NotImplementedError(f"get_dependencies must be implemented for {cls.__name__}.")

    @classmethod
    def safe_read(cls, filepath: Path | str) -> str:
        """Reads the file and returns the content. This is intended to be overwritten in subclasses that require special
        handling of the files content. For example, Data Models need to quote the value on the version key to ensure
        it is parsed as a string."""
        return safe_read(filepath, encoding=BUILD_FOLDER_ENCODING)

    @classmethod
    def as_resource_type(cls) -> ResourceType:
        return ResourceType(kind=cls.kind, resource_folder=cls.folder_name)

    @classmethod
    def get_extra_files(cls, filepath: Path, identifier: T_Identifier, item: dict[str, Any]) -> Iterable[ReadExtra]:
        yield from ()

    @classmethod
    def substitute_variables_content(cls, content: str, variables: "list[BuildVariable]") -> str:
        """Variable substitution in the content of a file. This is used in the build command.

        This is overwritten in the TransformationIO to handle substitution in the query field.
        """
        # To avoid circular import
        from cognite_toolkit._cdf_tk.commands.build_v2.data_classes import BuildVariable

        return BuildVariable.substitute(content, variables, ".yaml")


@dataclass
class CrudResource(Generic[T_Identifier]):
    raw: dict[str, Any]
    identifier: T_Identifier
    type_: ResourceType
    validated: ToolkitResource | None = None


class ResourceFileIO(BaseResourceIO[T_Identifier, T_YamlResource]):
    @classmethod
    @abstractmethod
    def to_crud_types(
        cls, raw: dict[str, Any], source_file: Path, resource: T_YamlResource | None = None
    ) -> "Iterable[CrudResource[Identifier] | BuildError | BuildWarning]":
        raise NotImplementedError(f"to_crud_types must be implemented for {cls.__name__}.")

    @classmethod
    @abstractmethod
    def from_crud_types(cls, resources: Iterable[CrudResource[Identifier]]) -> dict[str, Any]:
        """Converts the CRUD resources to the raw type. This is used to convert the resource from the CRUD format to
        the build format. For example, a DataCatalog DataSet is a dataset and this does the conversion."""
        raise NotImplementedError(f"from_crud_types must be implemented for {cls.__name__}.")


class ResourceIO(
    BaseResourceIO[T_Identifier, T_YamlResource],
    Generic[T_Identifier, T_RequestResource, T_ResponseResource, T_YamlResource],
):
    """This is the base class for all resources input/output to CDF and file.

    A resource IO consists of the following
        - A CRUD (Create, Retrieve, Update, Delete) interface for interacting with the CDF API.
        - Serialization/Deserialization of the resources between YAML and the cognite-sdk data classes used in the
          CRUD interface.

    All resources supported by the cognite_toolkit should implement a CRUD.

    Class attributes:
        resource_write_cls: The API write data class for the resource. Annotated unions are allowed.
        resource_cls: The API read data class for the resource. Annotated unions are allowed.
        yaml_cls: The File format for this resource. This is used to validate the user input.
        folder_name: The name of the folder in the build directory where the files are located. This should be set in all subclasses.
        kind: The stem of the resource type
        sub_folder_name: The name of the default subfolder name in the resource directory. This is used, for example,
            when dumping data models to put containers and views into subdirectories.
        extra_kinds: These are kinds of extras. For example, in the functions folders, CogniteFile and FileMetadata is allowed
            as these contain function code.
        support_drop: Whether the resource supports the drop flag.
        support_update: Whether the resource supports the update operation.
        dependencies: A set of other resource resource_ios that must be loaded before this crud.
        parent_resource: A set of other resource resource_ios that are parent resources to this resource. This is used
            to determine if the iterate method should return any resources when filtering by parent ids.
    """

    # Must be set in the subclass. TypeForm allows Annotated unions, which hosted extractor sources use.
    resource_write_cls: TypeForm[T_RequestResource]
    resource_cls: TypeForm[T_ResponseResource]

    # Optional to set in the subclass
    _doc_base_url: str = "https://api-docs.cognite.com/20230101/tag/"
    _doc_url: str = ""
    support_drop = True
    support_update = True
    drop_confirmation_message: ClassVar[str | None] = None
    dependencies: "frozenset[type[ResourceIO]]" = frozenset()
    # For example, TransformationNotification and Schedule has Transformation as the parent resource
    # This is used in the iterate method to ensure that nothing is returned if
    # the resource type does not have a parent resource.
    parent_resource: "frozenset[type[ResourceIO]]" = frozenset()

    def __init__(self, client: ToolkitClient, on_warning: WarningHandler | None = None) -> None:
        self.client = client
        self.console = client.console
        self.on_warning = on_warning or self._print_warning

    def _print_warning(self, warning: "DeployWarning") -> None:
        self.console.print(f"[bold yellow]WARNING:[/] {escape(warning.message)}")
        if warning.fix:
            self.console.print(f"{HINT_LEAD_TEXT}{escape(warning.fix)}")

    def _warn(
        self,
        rule: WarningRule,
        message: str,
        *,
        source_file: Path | None = None,
        source_url: str | None = None,
        fix: str | None = None,
        context: Any = None,
    ) -> None:
        """Passes a deploy warning to the warning handler. Exactly one of source_file and source_url must be set."""
        self.on_warning(
            rule.create_deploy_warning(
                message=message, source_file=source_file, source_url=source_url, fix=fix, context=context
            )
        )

    def _warn_missing_environment_variables(self, warning: EnvironmentVariableMissingWarning, filepath: Path) -> None:
        self._warn(
            _UNRESOLVED_ENVIRONMENT_VARIABLE, warning.get_message(), source_file=filepath, context=warning.variables
        )

    @classmethod
    def as_crud_type(cls) -> ResourceType:
        return ResourceType(kind=cls.kind, resource_folder=cls.folder_name)

    # The methods that must be implemented in the subclass
    @classmethod
    @abstractmethod
    def get_id(cls, item: T_RequestResource | T_ResponseResource | T_Identifier | dict) -> T_Identifier:
        raise NotImplementedError

    @classmethod
    @abstractmethod
    def dump_id(cls, id: T_Identifier) -> dict[str, Any]:
        raise NotImplementedError()

    @classmethod
    def create_minimum_acl(
        cls, actions: set[Literal["READ", "WRITE"]], items: Sequence[T_RequestResource]
    ) -> Iterable[AclType]:
        if minimum_scope := cls.get_minimum_scope(items):
            yield from cls.create_acl(actions, minimum_scope)

    @classmethod
    @abstractmethod
    def get_minimum_scope(cls, items: Sequence[T_RequestResource]) -> ScopeDefinition | None:
        raise NotImplementedError(f"get_minimum_scope must be implemented for {cls.__name__}.")

    @classmethod
    @abstractmethod
    def create_acl(cls, actions: set[Literal["READ", "WRITE"]], scope: ScopeDefinition) -> Iterable[AclType]:
        raise NotImplementedError(f"create_acl must be implemented for {cls.__name__} ")

    @abstractmethod
    def create(self, items: Sequence[T_RequestResource]) -> Sequence[T_Identifier] | Sequence[T_ResponseResource]:
        raise NotImplementedError

    @abstractmethod
    def retrieve(self, ids: Sequence[T_Identifier]) -> Sequence[T_ResponseResource]:
        raise NotImplementedError

    def update(self, items: Sequence[T_RequestResource]) -> Sequence[T_Identifier] | Sequence[T_ResponseResource]:
        raise NotImplementedError(f"Update is not supported for {type(self).__name__}.")

    @abstractmethod
    def delete(self, ids: Sequence[T_Identifier]) -> Sequence[T_Identifier]:
        raise NotImplementedError

    def iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[T_ResponseResource]:
        if sum([1 for x in [data_set_external_id, space, parent_ids] if x is not None]) > 1:
            raise ValueError("At most one of data_set_external_id, space, or parent_ids must be set.")
        if parent_ids is not None and not self.parent_resource:
            return []
        if space is not None:
            from ._datamodel import SpaceIO

            if SpaceIO not in self.dependencies:
                return []
        if data_set_external_id is not None:
            from ._data_organization import DataSetsIO

            if DataSetsIO not in self.dependencies:
                return []
        return self._iterate(data_set_external_id, space, parent_ids)

    @abstractmethod
    def _iterate(
        self,
        data_set_external_id: str | None = None,
        space: str | None = None,
        parent_ids: Sequence[Hashable] | None = None,
    ) -> Iterable[T_ResponseResource]:
        raise NotImplementedError

    ### These methods can be optionally overwritten in the subclass ###
    def prerequisite_warning(self) -> str | None:
        """ "Returns a warning message if there are any prerequisites that must be met before using this CRUD.

        This is used for special resource CRUDs that for example require data models/views to be deployed in CDF
        to work. For example, the InfieldV1CRUD and the ResourceViewMappingCRUD.
        """
        return None

    def load_resource_file(
        self, filepath: Path, environment_variables: dict[str, str | None] | None = None
    ) -> list[dict[str, Any]]:
        """Loads the resource(s) from a file. Can be overwritten in subclasses.

        Examples, is the TransformationLoader that loads the query from a file. Another example, is the View and
        DataModel loaders that nees special handling of the yaml to ensure version key is parsed as a string.
        """
        raw_yaml, warning = load_yaml_inject_variables(
            self.safe_read(filepath),
            environment_variables or {},
            original_filepath=filepath,
        )
        if warning:
            self._warn_missing_environment_variables(warning, filepath)
        return raw_yaml if isinstance(raw_yaml, list) else [raw_yaml]

    def load_resource(self, resource: dict[str, Any], is_dry_run: bool = False) -> T_RequestResource:
        """Loads the resource from a dictionary. Can be overwritten in subclasses."""
        # Subclasses that store an Annotated union override this and load through a TypeAdapter.
        write_cls = cast(type[T_RequestResource], self.resource_write_cls)
        return write_cls._load(resource)

    def dump_resource(self, resource: T_ResponseResource, local: dict[str, Any] | None = None) -> dict[str, Any]:
        """Dumps the resource to a dictionary that matches the write format.

        This is intended to be overwritten in subclasses that require special dumping logic, for example,
        replacing dataSetId with dataSetExternalId.

        Args:
            resource (T_ResponseResource): The resource to dump (typically comes from CDF).
            local (dict[str, Any] | None): The local resource. When used in a dump/import command, there is no local
                resource.
        """
        return resource.as_write().dump()

    def split_resource(
        self, base_filepath: Path, resource: dict[str, Any]
    ) -> Iterable[tuple[Path, dict[str, Any] | str]]:
        """Splits a resource into multiple files.

        This is used in the dump command. For example, a transformation can be split into the YAML file and
        the SQL file for the query

        Args:
            base_filepath (Path): The base filepath to use when creating the new file.
            resource (dict[str,Any]): The resource to split.

        Returns:
            Iterable[[dict[str,Any], Path]]: An iterable of the new resources and the filepaths where they should be
                saved.
        """
        return [(base_filepath, resource)]

    def diff_list(
        self, local: list[Any], cdf: list[Any], json_path: tuple[str | int, ...]
    ) -> tuple[dict[int, int], list[int]]:
        """Diff two lists and return the indices that needs to be compared and the indices that have been added.
        The lists are subfields of the local and CDF resources.

        This is used by the pull command to determine changes to the local resources compared to the CDF resources. For
        example, a Sequence has a list of columns. This method is used to determine which columns to compare
        and which has been added.

        Args:
            local (list[Any]): The local list.
            cdf (list[Any]): The CDF list.
            json_path (tuple[str | int, ...]): The json path to the list in the resource. For example, 'columns'
                in the case of a sequence.

        Returns:
            tuple[dict[int, int], list[int]]: A dictionary with the indices that needs to be compared and a list of
                indices that have been added. The dictionary has local index as key and CDF index as value. The
                list of indices that have been added are cdf indices.
        """
        raise NotImplementedError(
            f"Missing implementation for {type(self).__name__} for {'.'.join(map(str, json_path))}."
        )

    def sensitive_strings(self, item: T_RequestResource) -> Iterable[str]:
        """Returns a list of strings that should be masked when printing.

        This is used by the loaders with credentials to mask the credentials secrets. For example, the
        WorkflowTriggerLoader uses this to maks the clientSecret.
        """
        return
        yield

    # Helper methods

    @property
    def display_name(self) -> str:
        return self.folder_name

    @classmethod
    def doc_url(cls) -> str:
        return cls._doc_base_url + cls._doc_url

    def find_files(self, dir_or_file: Path) -> list[Path]:
        """Find all files that are supported by this loader in the given directory or file.

        Args:
            dir_or_file (Path): The directory or file to search in. If no path is given,
                the build directory is used.

        Returns:
            list[Path]: A sorted list of all files that are supported by this loader.

        """
        dir_or_file = dir_or_file
        if dir_or_file is None:
            raise ValueError("No 'dir_or_file' or 'build_path' is set.")
        if dir_or_file.is_file():
            if not self.is_supported_file(dir_or_file):
                raise ValueError("Invalid file type")
            return [dir_or_file]
        elif dir_or_file.is_dir():
            return sorted([file for file in dir_or_file.rglob("*") if self.is_supported_file(file)])
        else:
            return []

    @classmethod
    def is_supported_file(cls, file: Path) -> bool:
        """Check if hte file is supported by this loader.

        Args:
            file: The filepath to check.

        Returns:
            bool: True if the file is supported, False otherwise.

        """
        return file.suffix in YAML_SUFFIX and file.stem.casefold().endswith(cls.kind.casefold())

    @classmethod
    def get_ids(
        cls, items: Sequence[T_RequestResource | T_ResponseResource | T_Identifier | dict]
    ) -> list[T_Identifier]:
        return [cls.get_id(item) for item in items]

    def load_resource_files(
        self,
        filepaths: list[Path],
        environment_variables: dict[str, str | None] | None = None,
        is_dry_run: bool = False,
    ) -> list[T_RequestResource]:
        """Loads the resources from the given filepaths.

        This is a convenience method that combines .load_resource_file and load_resource to load all resources
        from the given filepaths.
        """
        request_items: list[T_RequestResource] = []
        for file in filepaths:
            raw = self.load_resource_file(file, environment_variables)
            for item in raw:
                request_items.append(self.load_resource(item, is_dry_run))
        return request_items


class ResourceContainerIO(ResourceIO[T_Identifier, T_RequestResource, T_ResponseResource, T_YamlResource], ABC):
    """This is the base class for all resource CRUD' containers.

    A resource container CRUD is a resource that contains data. For example, Timeseries contains datapoints, and another
    example is spaces and containers in data modeling that contains instances.

    In addition to the methods that are required for a resource CRUD, a resource container CRUD must implement
    the following methods:
        - count: Counts the number of items in the resource container.
        - drop_data: Deletes the data in the resource container.

    class attributes:
        item_name: The name of the item that is stored in the resource container. This should be set in the subclass.
            It is used to display messages when running operations.
    """

    item_name: str

    @abstractmethod
    def count(self, ids: Sequence[T_Identifier]) -> int:
        raise NotImplementedError

    @abstractmethod
    def drop_data(self, ids: Sequence[T_Identifier]) -> int:
        raise NotImplementedError
