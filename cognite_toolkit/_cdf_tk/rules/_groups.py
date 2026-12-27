from collections import Counter
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.client.identifiers import NameId
from cognite_toolkit._cdf_tk.client.resource_classes.group import (
    Acl,
    AnnotationsAcl,
    AssetsAcl,
    DataSetsAcl,
    EventsAcl,
    GeospatialAcl,
    GeospatialCrsAcl,
    GroupRequest,
    LabelsAcl,
    RelationshipsAcl,
    SecurityCategoriesAcl,
    SequencesAcl,
    TemplateGroupsAcl,
    TemplateInstancesAcl,
    VisionModelAcl,
)
from cognite_toolkit._cdf_tk.commands.deploy_v2.command import DeploymentResult
from cognite_toolkit._cdf_tk.data_classes._insights import (
    Insight,
    InternalValidatorException,
)
from cognite_toolkit._cdf_tk.exceptions import ToolkitWrongResourceError
from cognite_toolkit._cdf_tk.feature_flags import Flags
from cognite_toolkit._cdf_tk.resource_ios import GroupAllScopedIO, GroupIO, GroupResourceScopedIO
from cognite_toolkit._cdf_tk.rule_registry import ErrorRule, RecommendationRule, WarningRule
from cognite_toolkit._cdf_tk.rules._base import (
    ResourceRef,
    RuleSetStatus,
    ToolkitRuleSet,
    ValidationInput,
    quote_identifier,
    with_position,
)

DEPRECATED_FEATURES_URL = "https://docs.cognite.com/cdf/deprecated"

_DEPRECATED_ACL_DATA_MODELING_ONLY = WarningRule(
    code="DEPRECATED-FEATURE",
    resource_types=("Group",),
    context="Build with CDF",
    alpha=True,
    reported_when="The group grants an ACL for a deprecated API, and the project is `DATA_MODELING_ONLY`.",
)
_DEPRECATED_ACL_HYBRID = RecommendationRule(
    code="DEPRECATED-FEATURE",
    resource_types=("Group",),
    context="Build with CDF",
    alpha=True,
    reported_when="The group grants an ACL for a deprecated API, and the project is hybrid.",
)
_LEGACY_WRITE_ACCESS = ErrorRule(
    code="UNSUPPORTED-RESOURCE-CREATION",
    resource_types=("Group",),
    context="Build capacity",
    reported_when="A group to be created grants write access to a legacy API, which CDF rejects for new groups.",
)

# The legacy API and the restricted actions of each ACL that CDF rejects when creating a group.
RESTRICTED_LEGACY_WRITE_ACTIONS: dict[type[Acl], tuple[str, frozenset[str]]] = {
    AssetsAcl: ("Assets API", frozenset({"WRITE"})),
    RelationshipsAcl: ("Relationships API", frozenset({"WRITE"})),
    AnnotationsAcl: ("Annotations API", frozenset({"WRITE", "REVIEW", "SUGGEST"})),
}

# The deprecated or retired API each ACL gives access to, see DEPRECATED_FEATURES_URL.
DEPRECATED_API_BY_ACL: dict[type[Acl], str] = {
    AnnotationsAcl: "Annotations API",
    AssetsAcl: "Assets API",
    DataSetsAcl: "Data sets API",
    EventsAcl: "Events API",
    GeospatialAcl: "Geospatial API",
    GeospatialCrsAcl: "Geospatial API",
    LabelsAcl: "Labels API",
    RelationshipsAcl: "Relationships API",
    SecurityCategoriesAcl: "Security categories API",
    SequencesAcl: "Sequences API",
    TemplateGroupsAcl: "Templates API",
    TemplateInstancesAcl: "Templates API",
    VisionModelAcl: "Vision API",
}


@dataclass(frozen=True)
class _DeprecatedAclUsage:
    source: Path
    group_name: str
    acl_name: str
    api: str
    # The 0-based occurrence of the ACL within the group, used to locate it in the source file.
    occurrence: int


class GroupRuleSet(ToolkitRuleSet):
    """Validates the ACLs of groups.

    Groups to be created must not grant write access to the legacy APIs, as CDF rejects them. This requires
    deployment results, as they are the only way to know which groups would be created. Existing groups are
    not checked.

    As an alpha rule, groups must not grant access to deprecated resources. In a DATA_MODELING_ONLY project,
    such ACLs give a warning. In a HYBRID project, they give a recommendation to plan the move away from the
    deprecated resources.
    """

    RESOURCE_TYPES = frozenset({GroupResourceScopedIO.as_resource_type()})
    CONTEXT = frozenset({"local"})
    DISPLAY_NAME = "Groups"

    def get_status(self, data: ValidationInput) -> RuleSetStatus:
        if self.client is None:
            return RuleSetStatus(
                code="skip",
                message="Group validation requires a client. Provide client credentials to check the ACLs of groups.",
            )
        check_legacy = bool(data.results)
        check_deprecated = Flags.ALPHA_RULES.is_enabled()
        if check_legacy and check_deprecated:
            return RuleSetStatus(
                code="ready",
                message=(
                    "Will validate that groups to be created do not grant write access to legacy APIs, "
                    "and that groups do not use ACLs of deprecated resources."
                ),
            )
        if check_legacy:
            return RuleSetStatus(
                code="ready",
                message=(
                    "Will validate that groups to be created do not grant write access to legacy APIs. "
                    "Deprecated ACL validation is an alpha rule. Enable the 'alpha-rules' alpha flag to run it."
                ),
            )
        if check_deprecated:
            return RuleSetStatus(
                code="ready",
                message=(
                    "Will validate that groups do not use ACLs of deprecated resources. Legacy write access "
                    "validation requires deployment results; run as part of a deploy to check it."
                ),
            )
        return RuleSetStatus(
            code="skip",
            message=(
                "Legacy write access validation requires deployment results; run as part of a deploy to check it. "
                "Deprecated ACL validation is an alpha rule. Enable the 'alpha-rules' alpha flag to run it."
            ),
        )

    def validate(self, data: ValidationInput) -> Iterable[Insight | InternalValidatorException]:
        if self.client is None:
            return
        check_deprecated = Flags.ALPHA_RULES.is_enabled()
        if not data.results and not check_deprecated:
            return
        cruds = (GroupResourceScopedIO(self.client), GroupAllScopedIO(self.client))
        created_ids = self._created_group_ids(data.results, {crud.display_name for crud in cruds})
        usages: list[_DeprecatedAclUsage] = []
        for resource in data.resources:
            if resource.type not in self.RESOURCE_TYPES or not resource.has_valid_syntax:
                continue
            if not isinstance(resource.source, Path):
                continue
            is_created = resource.identifier in created_ids
            if not is_created and not check_deprecated:
                continue
            try:
                group = self._load_group(resource, cruds)
            except Exception as error:
                yield InternalValidatorException(
                    message=f"Failed to load group {quote_identifier(resource.identifier)}: {error}",
                    source=str(resource.identifier),
                )
                continue
            occurrences: Counter[str] = Counter()
            for capability in group.capabilities or []:
                acl = capability.acl
                occurrence = occurrences[acl.acl_name]
                occurrences[acl.acl_name] += 1
                if is_created:
                    yield from self._check_legacy_write_access(resource.source, group.name, acl, occurrence)
                if check_deprecated and (api := DEPRECATED_API_BY_ACL.get(type(acl))):
                    usages.append(
                        _DeprecatedAclUsage(
                            source=resource.source,
                            group_name=group.name,
                            acl_name=acl.acl_name,
                            api=api,
                            occurrence=occurrence,
                        )
                    )

        if not usages:
            return
        status: Literal["HYBRID", "DATA_MODELING_ONLY"] = "HYBRID"
        if not self.client.config.is_sandbox:
            try:
                status = self.client.project.status().this_project.data_modeling_status
            except (ToolkitAPIError, ValueError) as error:
                yield InternalValidatorException(
                    message=f"Failed to retrieve the project status: {error}", source="Groups"
                )
                return
        for usage in usages:
            yield self._create_insight(usage, status)

    @staticmethod
    def _created_group_ids(results: Sequence[DeploymentResult], group_resource_names: set[str]) -> set[NameId]:
        return {
            identifier
            for result in results
            if result.resource_name in group_resource_names
            for identifier in result.created_ids
            if isinstance(identifier, NameId)
        }

    @staticmethod
    def _check_legacy_write_access(source: Path, group_name: str, acl: Acl, occurrence: int) -> Iterable[Insight]:
        if (restricted := RESTRICTED_LEGACY_WRITE_ACTIONS.get(type(acl))) is None:
            return
        api, forbidden = restricted
        if not (actions := [action for action in acl.actions if action in forbidden]):
            return
        yield with_position(
            _LEGACY_WRITE_ACCESS.create(
                message=(
                    f"Group '{group_name}' has {acl.acl_name!r} with {', '.join(actions)}, which gives write "
                    f"access to the legacy {api}. CDF rejects new groups with write access to legacy APIs."
                ),
                fix=f"Remove {', '.join(actions)} from {acl.acl_name!r}.",
                source_file=source,
            ),
            keys=[acl.acl_name],
            key_occurrence=occurrence,
        )

    @staticmethod
    def _load_group(resource: ResourceRef, cruds: Sequence[GroupIO]) -> GroupRequest:
        """Each group IO only loads groups with its kind of scopes, so the group is loaded by the one accepting it."""
        for crud in cruds:
            try:
                return resource.as_request(crud, is_dry_run=True).request
            except ToolkitWrongResourceError:
                continue
        raise ToolkitWrongResourceError(f"No group IO accepts the group {quote_identifier(resource.identifier)}.")

    @staticmethod
    def _create_insight(usage: _DeprecatedAclUsage, status: Literal["HYBRID", "DATA_MODELING_ONLY"]) -> Insight:
        message = (
            f"Group '{usage.group_name}' has {usage.acl_name!r}, which gives access to the deprecated {usage.api}."
        )
        if status == "DATA_MODELING_ONLY":
            insight: Insight = _DEPRECATED_ACL_DATA_MODELING_ONLY.create(
                message=f"{message} This project is DATA_MODELING_ONLY, so it should not use deprecated resources.",
                fix=f"Remove {usage.acl_name!r} from the group. See {DEPRECATED_FEATURES_URL} for the replacement.",
                source_file=usage.source,
            )
        else:
            insight = _DEPRECATED_ACL_HYBRID.create(
                message=message,
                fix=(
                    f"Plan to move away from the {usage.api} and remove {usage.acl_name!r} from the group. "
                    f"See {DEPRECATED_FEATURES_URL} for the replacement and retirement date."
                ),
                source_file=usage.source,
            )
        return with_position(insight, keys=[usage.acl_name], key_occurrence=usage.occurrence)
