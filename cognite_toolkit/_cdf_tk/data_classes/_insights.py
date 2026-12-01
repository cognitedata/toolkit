import csv
import io
import json
from collections import Counter, UserList, defaultdict
from pathlib import Path
from typing import Annotated, Any, ClassVar, Literal, Self, TypeAlias, TypeVar, cast

from pydantic import (
    BaseModel,
    Field,
    TypeAdapter,
    field_serializer,
    field_validator,
    model_validator,
)
from pydantic_core.core_schema import ValidationInfo

from cognite_toolkit._cdf_tk.constants import BUILD_FOLDER_ENCODING
from cognite_toolkit._cdf_tk.data_classes._types import URL, AbsoluteFilePath
from cognite_toolkit._cdf_tk.exceptions import ToolkitValidationError
from cognite_toolkit._cdf_tk.utils.file import format_insight_source_file, relative_to_modules

ERROR_TYPE: Literal["Error"] = "Error"
WARNING_TYPE: Literal["Warning"] = "Warning"
RECOMMENDATION_TYPE: Literal["Recommendation"] = "Recommendation"
T_Insight = TypeVar("T_Insight", bound="InsightDefinition")
PATH_SEP_CSV = " | "  # Separator for multiple source files in CSV output

# See technical_decision_log/TDL-0005-insight-code-naming.md for the code conventions.
InsightCode: TypeAlias = Literal[
    "ANTI-PATTERN",
    "BLOCKED-RESOURCE",
    "DEGRADED-PERFORMANCE",
    "DEPRECATED-FEATURE",
    "DUPLICATED-IDENTIFIER",
    "EXCEEDED-LIMIT",
    "FAILED-REQUEST",
    "FAILING-JOB",
    "INVALID-CREDENTIALS",
    "INVALID-FIELD",
    "INVALID-FILE-CONTENT",
    "INVALID-FILE-SUFFIX",
    "INVALID-REFERENCED-PROPERTY",
    "INVALID-REFERENCED-RESOURCE",
    "INVALID-REQUIREMENTS",
    "INVALID-RESOURCE-CHANGE",
    "INVALID-VALUE",
    "INVALID-VARIABLE-PATH",
    "INVALID-VARIABLE-TYPE",
    "MISSING-CREDENTIALS",
    "MISSING-FILE-SUFFIX",
    "MISSING-READ-ACCESS",
    "MISSING-REFERENCED-DIRECTORY",
    "MISSING-REFERENCED-FILE",
    "MISSING-REFERENCED-PROPERTY",
    "MISSING-REFERENCED-RESOURCE",
    "MISSING-VALUE",
    "NONEMPTY-RESOURCE",
    "REDUNDANT-PROPERTY",
    "UNGOVERNED-RESOURCE",
    "UNREADABLE-FILE",
    "UNRECOGNIZED-FIELD",
    "UNRECOGNIZED-VALUE",
    "UNRESOLVED-VARIABLE",
    "UNSUPPORTED-RESOURCE-CREATION",
    "UNSUPPORTED-RESOURCE-REMOVAL",
    "UNTRIGGERED-RESOURCE",
    "UNUSED-RESOURCE",
    "UNVERIFIED-CREDENTIALS",
    "UNVERIFIED-REFERENCED-PROPERTY",
    "UNVERIFIED-REFERENCED-RESOURCE",
]


class InsightDefinition(BaseModel):
    """Base class for all insights"""

    insight_type: str = "InsightDefinition"
    severity: ClassVar[int] = 999

    code: InsightCode
    message: str
    source_file: AbsoluteFilePath | None = None
    source_url: URL | None = None
    line: int | None = None
    column: int | None = None
    fix: str | None = None
    alpha: bool = False

    @model_validator(mode="after")
    def _exactly_one_source(self) -> Self:
        if (self.source_file is None) == (self.source_url is None):
            raise ValueError("Exactly one of source_file and source_url must be set.")
        return self

    @property
    def display_source(self) -> str:
        """Returns the source file path relative to the current working directory, or the source URL as is."""
        if self.source_file is None:
            return cast(str, self.source_url)
        return format_insight_source_file(self.source_file)

    @property
    def display_location(self) -> str:
        """The source file or URL, with ':line:column' appended when the position is known.

        The 'path:line:column' format is made clickable by terminals such as the one in VS Code.
        """
        location = self.display_source
        if self.line is None:
            return location
        if self.column is None:
            return f"{location}:{self.line}"
        return f"{location}:{self.line}:{self.column}"

    @property
    def display_source_file_modules(self) -> str:
        """Returns the source file path relative to the organization's modules directory, or the source URL as is."""
        if self.source_file is None:
            return cast(str, self.source_url)
        return relative_to_modules(self.source_file)

    @property
    def heading(self) -> str:
        """A short human-readable heading, derived from the code."""
        return self.code.replace("-", " ").replace("_", " ").capitalize()

    @property
    def group_key(self) -> tuple[str, str, str, str | None]:
        """Insights with the same key are displayed together, listing their locations."""
        return self.insight_type, self.code, self.message, self.fix

    @field_validator("source_url", "line", "column", mode="before")
    @classmethod
    def _empty_to_none(cls, value: Any) -> Any:
        """CSV serializes a missing value as an empty cell."""
        return None if value == "" else value

    @field_validator("source_file", mode="before")
    @classmethod
    def _to_absolute_path(cls, value: Any, info: ValidationInfo) -> Path | None:
        """Convert the source file path to an absolute path relative to the organization directory.

        CSV serializes a missing source file as an empty cell.
        """
        if value is None or value == "":
            return None
        if not isinstance(value, str | Path):
            raise ValueError(f"Unexpected type for source_file: {type(value)}")
        if info.context and isinstance(organization_dir := info.context.get("organization_dir", None), Path):
            return (organization_dir / value).resolve()
        return Path(value).resolve()

    @field_serializer("source_file")
    def as_relative_to_modules(self, source_file: AbsoluteFilePath | None) -> str | None:
        """Serialize the source_file field as a path relative to the organization's modules directory."""
        if source_file is None:
            return None
        return relative_to_modules(source_file)

    @field_validator("message", "fix", mode="after")
    @classmethod
    def normalize_line_breaks(cls, value: str | None) -> str | None:
        """Normalize line breaks to LF-only so values round-trip consistently across formats."""
        if value is None:
            return value
        return _normalize_csv_cell(value)


class InternalValidatorException(BaseModel):
    """A validator threw an unexpected exception and could not complete.

    This should never happen in normal operation — it indicates a bug in the validator itself, not
    necessarily an issue with the resource being validated. Treated like a warning: the build can proceed,
    but the affected resource was not fully validated.
    """

    source: str
    message: str
    code: Literal["INTERNAL-VALIDATOR-EXCEPTION"] = "INTERNAL-VALIDATOR-EXCEPTION"
    fix: str | None = (
        "This is an unexpected error in the validator. It does not necessarily indicate an issue with your resource, only that we failed to validate it. Please report this as a bug."
    )

    MAX_MESSAGE_LENGTH: ClassVar[int] = 2000

    @field_validator("message", mode="after")
    @classmethod
    def _truncate_message(cls, message: str) -> str:
        """The wrapped exception's string representation can be arbitrarily long (e.g. a large stack
        dump from a third-party library). Truncate it so a single insight can't blow up the output."""
        if len(message) <= cls.MAX_MESSAGE_LENGTH:
            return message
        return message[: cls.MAX_MESSAGE_LENGTH] + "... (truncated)"


class Recommendation(InsightDefinition):
    """Best practice recommendation."""

    insight_type: Literal["Recommendation"] = RECOMMENDATION_TYPE
    severity = 10


class BuildError(InsightDefinition):
    """A confirmed problem. The resource cannot be built or deployed as configured."""

    insight_type: Literal["Error"] = ERROR_TYPE
    severity = 50


class BuildWarning(InsightDefinition):
    """A potential problem that could not be confirmed, or an issue that does not block the build."""

    insight_type: Literal["Warning"] = WARNING_TYPE
    severity = 20


class DeployWarning(InsightDefinition):
    """A potential problem that could not be confirmed, or an issue that does not block the deployment.

    The context holds unstructured data for the code handling the warning, for example, the names of
    missing environment variables. It is not serialized.
    """

    insight_type: Literal["Warning"] = WARNING_TYPE
    severity = 20
    context: Any = Field(default=None, exclude=True)


Insight = Annotated[
    Recommendation | BuildError | BuildWarning,
    Field(discriminator="insight_type"),
]


InsightListAdapter: TypeAdapter[list[Insight]] = TypeAdapter(list[Insight])

RuleSeverity: TypeAlias = Literal["Error", "Warning", "Recommendation", "Skipped"]
RuleContext: TypeAlias = Literal["Build", "Build with CDF", "Build capacity", "Deploy", "Check"]


class RuleDefinition(BaseModel, frozen=True):
    """A rule as listed in the rules library: a code reported for some resource types, in one context.

    Several rules can share a code, for example, INVALID-RESOURCE-CHANGE for containers and for views.
    The rules library documentation is generated from these definitions.

    Args:
        code: The insight code reported by the rule.
        resource_types: The display names of the resource types the rule applies to, or "All".
        severity: The severity of the insights. "Skipped" rules are reasons for skipping a resource on deploy.
        context: When the rule runs, for example, "Build with CDF" for rules that need CDF credentials.
        reported_when: A one-sentence description of the problem the rule reports.
        alpha: Whether the rule only runs with the alpha-rules flag enabled.
    """

    code: InsightCode
    resource_types: tuple[str, ...]
    severity: RuleSeverity
    context: RuleContext
    reported_when: str
    alpha: bool = False

    def create(
        self,
        message: str,
        fix: str | None = None,
        source_file: Path | None = None,
        source_url: str | None = None,
        deploy_context: Any = None,
    ) -> BuildError | BuildWarning | DeployWarning | Recommendation:
        """Creates an insight reported by this rule.

        Warnings from rules in the "Deploy" context are created as DeployWarning, carrying deploy_context
        as their context. deploy_context is ignored for other rules.
        """
        if self.context == "Deploy" and self.severity == "Warning":
            return DeployWarning(
                code=self.code,
                message=message,
                fix=fix,
                source_file=source_file,
                source_url=source_url,
                alpha=self.alpha,
                context=deploy_context,
            )
        insight_cls: type[BuildError | BuildWarning | Recommendation]
        if self.severity == "Error":
            insight_cls = BuildError
        elif self.severity == "Warning":
            insight_cls = BuildWarning
        elif self.severity == "Recommendation":
            insight_cls = Recommendation
        else:
            raise ValueError(f"Rules with severity {self.severity!r} are not reported as insights.")
        return insight_cls(
            code=self.code,
            message=message,
            fix=fix,
            source_file=source_file,
            source_url=source_url,
            alpha=self.alpha,
        )


def _normalize_csv_cell(text: str) -> str:
    """Normalize line breaks so CSV cells stay readable and consistent across platforms."""
    return text.replace("\r\n", "\n").replace("\r", "\n")


def _split_source_files(raw: str, separator: str) -> list[str]:
    """Split a serialized source-file cell into relative (or absolute) path strings."""
    return [part.strip() for part in raw.split(separator) if part.strip()]


class InsightList(UserList[Insight]):
    """A list of insights that can be sorted by type and message."""

    def by_type(self) -> dict[type[Insight], list[Insight]]:
        """Returns a dictionary of insights sorted by their type."""
        result: dict[type[Insight], list[Insight]] = defaultdict(list)
        for insight in self.data:
            insight_type = type(insight)
            if insight_type not in result:
                result[insight_type] = []
            result[insight_type].append(insight)
        return result

    def by_code(self) -> dict[str, list[Insight]]:
        """Returns a dictionary of insights sorted by their code."""
        result: dict[str, list[Insight]] = defaultdict(list)
        for insight in self.data:
            if insight.code is not None:
                result[insight.code].append(insight)
            else:
                result["UNDEFINED"].append(insight)
        return dict(result)

    @property
    def has_errors(self) -> bool:
        """Returns True if there are any errors in the insights."""
        return any(isinstance(insight, BuildError) for insight in self.data)

    @property
    def summary(self) -> dict[str, int]:
        """Returns a summary dict with breakdown of insights by type.

        Returns:
            Dict with keys: syntax_errors, consistency_errors, recommendations
        """

        return dict(Counter(insight.insight_type for insight in self.data))

    def dump(self) -> list[dict[str, Any]]:
        """Returns a list of insight dicts with keys insight_type, code, source_file, message, fix."""
        return [insight.model_dump() for insight in self.data]

    def to_csv(self) -> str:
        """Returns a CSV formatted string representation of the insights.

        Uses a Unix-style CSV dialect (LF-only record separators, all fields quoted) so
        ``message`` and ``fix`` may contain newlines without corrupting row boundaries.
        Carriage returns inside cells are normalized to LF newlines.

        Returns:
            CSV formatted string with columns: insight_type, code, source_file, message, fix
        """
        field_names = [name for name, field in InsightDefinition.model_fields.items() if not field.exclude]
        with io.StringIO() as output:
            writer = csv.DictWriter(
                output,
                fieldnames=field_names,
                dialect=csv.unix_dialect,
                lineterminator="\n",
                extrasaction="ignore",
            )
            writer.writeheader()
            for insight in self.data:
                row = insight.model_dump()
                writer.writerow(row)
            return output.getvalue()

    def to_json(self) -> str:
        """Returns a JSON array of insight objects with keys insight_type, code, source_file, message, fix."""
        return InsightListAdapter.dump_json(self.data, indent=2, ensure_ascii=False).decode(BUILD_FOLDER_ENCODING)

    @classmethod
    def from_file(cls, path: Path, organization_dir: Path) -> Self:
        """Load insights from a CSV or JSON file written during build."""
        if path.suffix == ".json":
            return cls.from_json(path.read_text(encoding=BUILD_FOLDER_ENCODING), organization_dir)
        elif path.suffix == ".csv":
            return cls.from_csv(path.read_text(encoding=BUILD_FOLDER_ENCODING), organization_dir)
        raise ToolkitValidationError(f"Unsupported insight file format: {path.suffix}")

    @classmethod
    def from_csv(cls, content: str, organization_dir: Path) -> Self:
        """Load insights from a CSV string produced by ``to_csv``."""
        return cls(
            InsightListAdapter.validate_python(
                list(csv.DictReader(io.StringIO(content), dialect=csv.unix_dialect)),
                context={"organization_dir": organization_dir},
            )
        )

    @classmethod
    def from_json(cls, content: str, organization_dir: Path) -> Self:
        """Load insights from a JSON string produced by ``to_json``."""
        return cls(
            InsightListAdapter.validate_python(json.loads(content), context={"organization_dir": organization_dir})
        )
