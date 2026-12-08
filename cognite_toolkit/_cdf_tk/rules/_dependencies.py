from collections import defaultdict
from collections.abc import Iterable
from pathlib import Path

from cognite_toolkit._cdf_tk.client._resource_base import (
    Identifier,
)
from cognite_toolkit._cdf_tk.client.http_client import ToolkitAPIError
from cognite_toolkit._cdf_tk.commands.build_v2.data_classes._build import contains_unresolved_variable
from cognite_toolkit._cdf_tk.data_classes._insights import Insight
from cognite_toolkit._cdf_tk.resource_ios import ResourceIO, ResourceType
from cognite_toolkit._cdf_tk.rule_registry import ErrorRule, WarningRule

from ._base import (
    InternalValidatorException,
    ResourceRef,
    RuleSetStatus,
    ToolkitRuleSet,
    ValidationInput,
    identifier_values,
    quote_identifier,
    with_position,
)

_MISSING_REFERENCED_RESOURCE = ErrorRule(
    code="MISSING-REFERENCED-RESOURCE",
    resource_types=("All",),
    context="Build with CDF",
    reported_when="The referenced resource isn't in the build and doesn't exist in CDF.",
)
_UNVERIFIED_REFERENCED_RESOURCE = WarningRule(
    code="UNVERIFIED-REFERENCED-RESOURCE",
    resource_types=("All",),
    context="Build",
    reported_when="The Cognite Toolkit has no CDF credentials, so it didn't check CDF.",
)


class DependencyRuleSet(ToolkitRuleSet):
    """
    Validates that resources reference each other correctly, and that local state changes
    can actually be applied in CDF.
    """

    RESOURCE_TYPES = frozenset({"ALL"})
    CONTEXT = frozenset({"local"})

    DISPLAY_NAME = "Dependencies"

    @staticmethod
    def _is_unresolved(identifier: Identifier) -> bool:
        """Unresolved variables are reported on their own, and always lead to unknown references."""
        return contains_unresolved_variable(identifier)

    def get_status(self, data: ValidationInput) -> RuleSetStatus:
        if self.client is None:
            return RuleSetStatus(
                code="reduced",
                message="No client provided, will only validate dependencies between resources within the provided modules, but not validate against CDF.",
            )
        else:
            return RuleSetStatus(code="ready", message="Will validate dependencies and state changes against CDF.")

    def validate(self, data: ValidationInput) -> Iterable[Insight | InternalValidatorException]:
        """CDF dependency validations are validations that require checking the existence of resources in CDF."""
        local_resource_ids: set[tuple[ResourceType, Identifier]] = {
            (resource.type, resource.identifier) for resource in data.resources
        }
        missing_locally_by_crud_cls: dict[type[ResourceIO], dict[Identifier, list[tuple[ResourceRef, Path]]]] = (
            defaultdict(lambda: defaultdict(list))
        )
        for resource in data.resources:
            source_path = resource.source
            if not isinstance(source_path, Path):
                continue
            for crud_cls, dependency_id in resource.dependencies:
                if (
                    crud_cls.as_resource_type(),
                    dependency_id,
                ) not in local_resource_ids and not self._is_unresolved(dependency_id):
                    missing_locally_by_crud_cls[crud_cls][dependency_id].append((resource, source_path))

        if self.client:
            for crud_cls, expected_by_identifier in missing_locally_by_crud_cls.items():
                crud = crud_cls(self.client)
                resource_label = crud_cls.kind.lower()
                try:
                    existing_in_cdf = {
                        crud.get_id(cdf_item) for cdf_item in crud.retrieve(list(expected_by_identifier.keys()))
                    }
                except ToolkitAPIError as e:
                    yield InternalValidatorException(
                        message=f"Failed to verify existence of {resource_label} in CDF: {e}",
                        source=crud.kind,
                    )
                    continue
                if missing := set(expected_by_identifier.keys()) - existing_in_cdf:
                    for identifier in missing:
                        for resource, source_path in expected_by_identifier[identifier]:
                            yield with_position(
                                _MISSING_REFERENCED_RESOURCE.create(
                                    message=f"The {resource_label} {quote_identifier(identifier)} does not exist locally or in CDF. "
                                    f"It is referenced by {quote_identifier(resource.identifier)}.",
                                    fix=f"Ensure that the {resource_label} exists or remove the reference to it.",
                                    source_file=source_path,
                                ),
                                values=identifier_values(identifier),
                                variables=resource.variables,
                            )
        else:
            for crud_cls, expected_by_identifier in missing_locally_by_crud_cls.items():
                resource_type_name = f"{crud_cls.kind.lower()} ({crud_cls.folder_name})"
                for identifier, expected_resources in expected_by_identifier.items():
                    for resource, source_path in expected_resources:
                        yield with_position(
                            _UNVERIFIED_REFERENCED_RESOURCE.create(
                                message=f"Missing {resource_type_name} {quote_identifier(identifier)}. "
                                f"It is referenced by {quote_identifier(resource.identifier)}.",
                                fix=f"Provide credentials to enable CDF verification. "
                                f"Or ensure that {resource_type_name} exists or remove the reference to it.",
                                source_file=source_path,
                            ),
                            values=identifier_values(identifier),
                            variables=resource.variables,
                        )
