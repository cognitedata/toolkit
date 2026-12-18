from typing import Annotated, Any, Literal

from pydantic import AfterValidator, BeforeValidator, Discriminator, Field, Tag

from cognite_toolkit._cdf_tk.client.identifiers import ExternalId
from cognite_toolkit._cdf_tk.constants import SPACE_FORMAT_PATTERN
from cognite_toolkit._cdf_tk.utils import humanize_collection

from .base import ToolkitResource

FORBIDDEN_SECRET_KEYS = frozenset({"token", "indexUrl", "extraIndexUrls"})
SECRET_KEY_PATTERN = r"^[a-z0-9-]+$"


def _validate_secret_key(value: str) -> str:
    if value in FORBIDDEN_SECRET_KEYS:
        raise ValueError(
            f"'{value}' is a reserved secret name. Reserved names are: {humanize_collection(FORBIDDEN_SECRET_KEYS)}."
        )
    return value


SecretKey = Annotated[
    str,
    Field(
        pattern=SECRET_KEY_PATTERN,
        min_length=1,
        max_length=15,
        description="Secret key name (lower case letters, numbers, and hyphens only, 1-15 characters).",
    ),
    AfterValidator(_validate_secret_key),
]

EnvVarKey = Annotated[
    str,
    Field(
        pattern=r"^[a-zA-Z0-9_]+$",
        description="Environment variable key name (letters, numbers, and underscores only).",
    ),
]


class BaseFunctionsYAML(ToolkitResource):
    external_id: str = Field(
        description="The external ID provided by the client.",
        max_length=255,
    )
    name: str = Field(
        description="The name of the function.",
        max_length=140,
    )
    description: str | None = Field(
        default=None,
        description="The description of the function.",
        min_length=1,
        max_length=500,
    )
    owner: str | None = Field(
        default=None,
        description="Owner of the function.",
        max_length=128,
    )
    function_path: str | None = Field(
        default=None,
        description="Relative path from the root folder to the file containing the handle function.",
        max_length=500,
    )
    secrets: dict[SecretKey, str] | None = Field(
        default=None,
        description="Secrets attached to the function.",
        max_length=30,
    )
    env_vars: dict[EnvVarKey, str] | None = Field(
        default=None,
        description="User specified environment variables on the function.",
        max_length=100,
    )
    cpu: float | None = Field(default=None, description="Number of CPU cores per function.")
    memory: float | None = Field(default=None, description="Memory per function measured in GB.")
    runtime: Literal["py311", "py312", "py313", "py314"] | str | None = Field(
        default=None,
        description="Runtime of the function. Defaults to the CDF project's default runtime if not set.",
    )
    metadata: dict[str, str] | None = Field(
        default=None, description="Custom, application-specific metadata.", max_length=16
    )
    index_url: str | None = Field(
        default=None,
        description="Specify a different python package index, allowing for packages published in private repositories.",
    )
    extra_index_urls: list[str] | None = Field(
        default=None,
        description=" Extra package index URLs to use when building the function, allowing for packages published in private repositories.",
    )

    def as_id(self) -> ExternalId:
        return ExternalId(external_id=self.external_id)


class ClassicFunctionsYAML(BaseFunctionsYAML):
    """Function where the code is stored as a classic file in a data set."""

    data_set_external_id: str = Field(
        description="Target dataset external ID for the file where the function code is stored.",
        max_length=255,
    )


class DMFunctionsYAML(BaseFunctionsYAML):
    """Function where the code is stored as a CogniteFile in a space."""

    space: str = Field(
        description="The space for the CogniteFile where the function code is stored.",
        min_length=1,
        max_length=43,
        pattern=SPACE_FORMAT_PATTERN,
    )


def _check_code_storage(data: Any) -> Any:
    if isinstance(data, dict) and data.get("dataSetExternalId") is not None and data.get("space") is not None:
        raise ValueError("Only one of dataSetExternalId or space can be set, to store the function code.")
    return data


def _discriminate_function_type(data: Any) -> str | None:
    """The function type is determined by where the function code is stored: data set (classic) or space (DM)."""
    if isinstance(data, ClassicFunctionsYAML):
        return "classic"
    if isinstance(data, DMFunctionsYAML):
        return "dm"
    if isinstance(data, dict):
        if data.get("dataSetExternalId") is not None:
            return "classic"
        if data.get("space") is not None:
            return "dm"
    return None


FunctionsYAML = Annotated[
    Annotated[ClassicFunctionsYAML, Tag("classic")] | Annotated[DMFunctionsYAML, Tag("dm")],
    Discriminator(
        _discriminate_function_type,
        custom_error_type="missing_code_storage",
        custom_error_message="Either dataSetExternalId or space must be set, to store the function code.",
    ),
    BeforeValidator(_check_code_storage),
]


def _validate_no_owner(data: Any) -> Any:
    """The owner of a function app is set by the server to the deploying identity and cannot be set."""
    if isinstance(data, dict) and data.get("owner") is not None:
        raise ValueError(
            "owner cannot be set for function apps. It is set by CDF to the identity that deploys the app."
        )
    return data


class ClassicFunctionAppYAML(ClassicFunctionsYAML):
    """Function app where the code is stored as a classic file in a data set."""


class DMFunctionAppYAML(DMFunctionsYAML):
    """Function app where the code is stored as a CogniteFile in a space."""


def _discriminate_function_app_type(data: Any) -> str | None:
    if isinstance(data, ClassicFunctionAppYAML):
        return "classic"
    if isinstance(data, DMFunctionAppYAML):
        return "dm"
    return _discriminate_function_type(data)


FunctionAppYAML = Annotated[
    Annotated[ClassicFunctionAppYAML, Tag("classic")] | Annotated[DMFunctionAppYAML, Tag("dm")],
    Discriminator(
        _discriminate_function_app_type,
        custom_error_type="missing_code_storage",
        custom_error_message="Either dataSetExternalId or space must be set, to store the function code.",
    ),
    BeforeValidator(_check_code_storage),
    BeforeValidator(_validate_no_owner),
]
