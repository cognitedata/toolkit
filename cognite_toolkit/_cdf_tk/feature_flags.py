from dataclasses import dataclass
from enum import Enum
from functools import lru_cache

from cognite_toolkit._cdf_tk.cdf_toml import CDFToml
from cognite_toolkit._cdf_tk.constants import clean_name


@dataclass(frozen=True)
class FlagMetadata:
    """Metadata for a feature flag.

    Attributes:
        visible: If True, the flag is shown in 'cdf about' even when disabled,
            allowing users to discover it. If False, the flag is hidden unless
            explicitly enabled in cdf.toml.
        description: Human-readable description of what the flag enables.
    """

    visible: bool
    description: str


class Flags(Enum):
    INTERNAL = FlagMetadata(
        visible=False,
        description="Does nothing",
    )
    ALPHA_RULES = FlagMetadata(
        visible=False,
        description="Enables alpha rules",
    )
    IMPORT_CMD = FlagMetadata(
        visible=True,
        description="Enables the import sub application",
    )
    GRAPHQL = FlagMetadata(
        visible=False,
        description="Enables the support for deploying data models as GraphQL schemas",
    )
    INFIELD = FlagMetadata(
        visible=True,
        description="Enables support for Infield configs",
    )
    MIGRATE = FlagMetadata(
        visible=True,
        description="Enables the migrate command",
    )
    CREATE = FlagMetadata(
        visible=True,
        description="Enables support for the resources create command under dev plugin",
    )
    SCHEMA = FlagMetadata(
        visible=True,
        description="Enables 'cdf dev schema' for printing commented YAML reference templates of resource kinds",
    )
    DATA_PRODUCTS = FlagMetadata(
        visible=True,
        description="Enables support for data product and rule set resources and workflow task lineage annotations",
    )
    MODULES_LIST_JSON = FlagMetadata(
        visible=True,
        description="Enables JSON output format for the modules list command",
    )
    CUSTOM_APPS = FlagMetadata(
        visible=True,
        description="Enables support for custom app resources (App Hosting API deployment)",
    )
    INFIELD_LOCATION_SPLIT = FlagMetadata(
        visible=True,
        description="Enables location-split InField data migration in order to untangle shared legacy instance spaces",
    )
    CATALOG_DATASET = FlagMetadata(
        visible=True,
        description="Enables support for catalog dataset resources",
    )
    API = FlagMetadata(
        visible=True,
        description="Enables the api command family for calling CDF APIs",
    )
    FUNCTION_APPS = FlagMetadata(
        visible=False,
        description="Enables local Function App development commands",
    )
    MULTI_CONFIGS = FlagMetadata(
        visible=True,
        description="Enables support for passing multiple config.<>.yaml files into the build command",
    )
    GIT_DIFF_SELECT = FlagMetadata(
        visible=True,
        description="Enables support for selecting modules in a config.<>.yaml based on git diff.",
    )
    v010 = FlagMetadata(
        visible=True,
        description="Enables all features that are part of the v0.10 release.",
    )
    DEPLOY_PROTECTION = FlagMetadata(
        visible=True,
        description="Enables support for locking modules in cdf deploy/clean commands, preventing "
        "users from accidentally overwriting each other's work.",
    )
    CDF_GROUP_EMAILS = FlagMetadata(
        visible=True,
        description="Enables support for CDF group members given as users by email or service accounts by external ID.",
    )
    NEAT = FlagMetadata(
        visible=True,
        description="Enables support for NEAT format for data models",
    )
    EXTEND_DOWNLOAD = FlagMetadata(
        visible=True,
        description="Enables additional data types in the download command, such as sequences",
    )
    EXTEND_UPLOAD = FlagMetadata(
        visible=True,
        description="Enables the guided upload of CSV and Parquet files to a view with 'cdf data upload instances'",
    )
    POSTGRES_GATEWAY = FlagMetadata(
        visible=False,
        description="Enables support for PostgreSQL Gateway resources",
    )
    CONFIG_INCLUDE = FlagMetadata(
        visible=True,
        description="Enables support for config.<>.yaml files including on other config YAML files through "
        "the 'include' field.",
    )
    CHECK = FlagMetadata(
        visible=True,
        description="Enables the check command plugin for checking CDF resources and configurations",
    )
    BUILD_VALIDATE = FlagMetadata(
        visible=True,
        description="Enables setting validation level for build command",
    )
    AGENT_EVALS = FlagMetadata(
        visible=True,
        description="Enables 'cdf dev run agent-eval' for running eval suites (eval/eval.yaml) against Atlas AI agents",
    )
    AGENT_PROJECT_CONFIG = FlagMetadata(
        visible=True,
        description="Enables support for Atlas AI agent project configuration (default agent and system agent extensions)",
    )
    OUTPUT_FORMAT = FlagMetadata(
        visible=True,
        description="Enables the --output-format/-f option for selecting human-readable or JSON output, "
        "and 'default_output_format' in the 'cdf' section of cdf.toml",
    )
    DATA_AWARE_WORKFLOWS = FlagMetadata(
        visible=True,
        description="Enables support for data-aware workflows (isDataAware, data and validation blocks, "
        "and data-aware task types such as simpleMatching and matchCombiner)",
    )

    def is_enabled(self) -> bool:
        if self == Flags.CDF_GROUP_EMAILS:
            # The CDF_GROUP_EMAILS flag will be released in v0.10.
            return FeatureFlag.is_enabled(Flags.v010) or FeatureFlag.is_enabled(self)
        return FeatureFlag.is_enabled(self)


class FeatureFlag:
    @staticmethod
    @lru_cache(typed=True)
    def is_enabled(flag: Flags) -> bool:
        return CDFToml.load_module_context().alpha_flags.get(clean_name(flag.name), False)

    @staticmethod
    def flush() -> None:
        FeatureFlag.is_enabled.cache_clear()
