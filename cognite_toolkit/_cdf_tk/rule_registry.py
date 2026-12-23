"""The rules reported by the Cognite Toolkit.

This module has no Toolkit dependencies at import time, such that rules can be defined as module-level constants
anywhere, including in modules that cannot import the data_classes package because of circular imports.
"""

from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, TypeAlias

from pydantic import BaseModel

if TYPE_CHECKING:
    from cognite_toolkit._cdf_tk.data_classes._insights import BuildError, BuildWarning, DeployWarning, Recommendation

# See technical_decision_log/TDL-0005-insight-code-naming.md for the code conventions.
InsightCode: TypeAlias = Literal[
    "ANTI-PATTERN",
    "BLOCKED-RESOURCE",
    "CONGESTED-SCHEDULE",
    "DEGRADED-PERFORMANCE",
    "DEPRECATED-FEATURE",
    "DUPLICATED-IDENTIFIER",
    "EXCEEDED-LIMIT",
    "EXPIRING-CREDENTIALS",
    "EXPIRING-CREDENTIALS-SOON",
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
RuleSeverity: TypeAlias = Literal["Error", "Warning", "Recommendation", "Skipped"]
RuleContext: TypeAlias = Literal["Build", "Build with CDF", "Build capacity", "Deploy", "Check"]

_RULE_REGISTRY: list["RuleDefinition"] = []


class RuleDefinition(BaseModel, frozen=True):
    """A rule as listed in the rules library: a code reported for some resource types, in one context.

    Several rules can share a code, for example, INVALID-RESOURCE-CHANGE for containers and for views.
    The rules library documentation is generated from these definitions. A rule registers itself when it is
    created, so define rules as module-level constants next to the code reporting them.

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

    def model_post_init(self, context: Any, /) -> None:
        if self not in _RULE_REGISTRY:
            _RULE_REGISTRY.append(self)


class ErrorRule(RuleDefinition, frozen=True):
    """A rule reporting errors."""

    severity: Literal["Error"] = "Error"

    def create(
        self,
        message: str,
        fix: str | None = None,
        source_file: Path | None = None,
        source_url: str | None = None,
        line: int | None = None,
        column: int | None = None,
    ) -> "BuildError":
        """Creates an error reported by this rule."""
        # Imported here, as the data_classes package cannot be imported when the rules are defined.
        from cognite_toolkit._cdf_tk.data_classes._insights import BuildError

        return BuildError(
            code=self.code,
            message=message,
            fix=fix,
            source_file=source_file,
            source_url=source_url,
            line=line,
            column=column,
            alpha=self.alpha,
        )


class WarningRule(RuleDefinition, frozen=True):
    """A rule reporting warnings."""

    severity: Literal["Warning"] = "Warning"

    def create(
        self,
        message: str,
        fix: str | None = None,
        source_file: Path | None = None,
        source_url: str | None = None,
        line: int | None = None,
        column: int | None = None,
    ) -> "BuildWarning":
        """Creates a warning reported by this rule."""
        from cognite_toolkit._cdf_tk.data_classes._insights import BuildWarning

        return BuildWarning(
            code=self.code,
            message=message,
            fix=fix,
            source_file=source_file,
            source_url=source_url,
            line=line,
            column=column,
            alpha=self.alpha,
        )

    def create_deploy_warning(
        self,
        message: str,
        fix: str | None = None,
        source_file: Path | None = None,
        source_url: str | None = None,
        line: int | None = None,
        column: int | None = None,
        context: Any = None,
    ) -> "DeployWarning":
        """Creates a deploy warning reported by this rule. The context is passed on to the warning handler."""
        from cognite_toolkit._cdf_tk.data_classes._insights import DeployWarning

        return DeployWarning(
            code=self.code,
            message=message,
            fix=fix,
            source_file=source_file,
            source_url=source_url,
            line=line,
            column=column,
            context=context,
            alpha=self.alpha,
        )


class RecommendationRule(RuleDefinition, frozen=True):
    """A rule reporting recommendations."""

    severity: Literal["Recommendation"] = "Recommendation"

    def create(
        self,
        message: str,
        fix: str | None = None,
        source_file: Path | None = None,
        source_url: str | None = None,
        line: int | None = None,
        column: int | None = None,
    ) -> "Recommendation":
        """Creates a recommendation reported by this rule."""
        from cognite_toolkit._cdf_tk.data_classes._insights import Recommendation

        return Recommendation(
            code=self.code,
            message=message,
            fix=fix,
            source_file=source_file,
            source_url=source_url,
            line=line,
            column=column,
            alpha=self.alpha,
        )


class SkippedRule(RuleDefinition, frozen=True):
    """A rule giving a reason for skipping a resource on deploy."""

    severity: Literal["Skipped"] = "Skipped"


def get_registered_rules() -> list[RuleDefinition]:
    """The rules created so far. A rule is created when the module defining it is imported."""
    return list(_RULE_REGISTRY)
