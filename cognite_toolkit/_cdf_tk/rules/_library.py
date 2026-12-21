import importlib
from typing import get_args

from cognite_toolkit._cdf_tk.rule_registry import RuleContext, RuleDefinition, RuleSeverity, get_registered_rules

# The modules defining rules outside the rule sets. A rule registers itself when its module is imported.
# The rule sets in this package are imported by the package itself.
RULE_MODULES: tuple[str, ...] = (
    "cognite_toolkit._cdf_tk.commands.build_v2._module_parser",
    "cognite_toolkit._cdf_tk.commands.build_v2.build_v2",
    "cognite_toolkit._cdf_tk.commands.build_v2.data_classes._build",
    "cognite_toolkit._cdf_tk.commands.deploy_v2.command",
    "cognite_toolkit._cdf_tk.resource_ios",
    "cognite_toolkit._cdf_tk.validation",
    "cognite_toolkit._cdf_tk.yaml_classes",
)


def get_rules_library() -> list[RuleDefinition]:
    """All rules reported by the Cognite Toolkit, in the order they are listed in the rules library documentation."""
    for module in RULE_MODULES:
        # Imported by name, as these modules import the rules package.
        importlib.import_module(module)
    contexts: tuple[RuleContext, ...] = get_args(RuleContext)
    severities: tuple[RuleSeverity, ...] = get_args(RuleSeverity)
    return sorted(
        get_registered_rules(),
        key=lambda rule: (
            rule.code,
            contexts.index(rule.context),
            severities.index(rule.severity),
            rule.resource_types,
            rule.reported_when,
        ),
    )
