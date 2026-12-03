import ast
from collections import Counter

from cognite_toolkit._cdf_tk.rules import get_rules_library
from cognite_toolkit._cdf_tk.rules._library import RULE_MODULES
from tests.constants import REPO_ROOT

CDF_TK_PATH = REPO_ROOT / "cognite_toolkit" / "_cdf_tk"
_INSIGHT_CLASSES = frozenset({"BuildError", "BuildWarning", "DeployWarning", "Recommendation"})
_RULE_CLASSES = frozenset({"RuleDefinition", "ErrorRule", "WarningRule", "RecommendationRule", "SkippedRule"})

# The rule definitions create the insights.
_RULE_REGISTRY_FILE = "rule_registry.py"
# Known direct constructions, per file relative to cognite_toolkit/_cdf_tk. Only decrease these counts.
# _build.py passes on the codes of failed reads, which are reported by rules defined elsewhere.
_KNOWN_DIRECT_INSIGHTS: dict[str, int] = {
    "commands/build_v2/data_classes/_build.py": 3,
}


def _count_direct_insights() -> Counter[str]:
    counts: Counter[str] = Counter()
    for py_file in CDF_TK_PATH.rglob("*.py"):
        if py_file.relative_to(CDF_TK_PATH).as_posix() == _RULE_REGISTRY_FILE:
            continue
        for node in ast.walk(ast.parse(py_file.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else None
            if name in _INSIGHT_CLASSES:
                counts[py_file.relative_to(CDF_TK_PATH).as_posix()] += 1
    return counts


def test_insights_are_created_through_rule_definitions() -> None:
    # Insights created directly bypass the rule definitions, so the rules library documentation would miss them.
    actual = _count_direct_insights()

    new_violations = {file: n for file, n in actual.items() if n > _KNOWN_DIRECT_INSIGHTS.get(file, 0)}
    assert new_violations == {}, (
        "Create insights with RuleDefinition.create(...) instead of constructing "
        f"{'/'.join(sorted(_INSIGHT_CLASSES))} directly. Files with new direct constructions: {new_violations}"
    )
    stale = {file: actual.get(file, 0) for file, n in _KNOWN_DIRECT_INSIGHTS.items() if actual.get(file, 0) < n}
    assert stale == {}, f"Direct constructions were removed, lower the counts in _KNOWN_DIRECT_INSIGHTS: {stale}"


def _find_rule_defining_modules() -> set[str]:
    modules: set[str] = set()
    for py_file in CDF_TK_PATH.rglob("*.py"):
        for node in ast.parse(py_file.read_text(encoding="utf-8")).body:
            value = node.value if isinstance(node, ast.Assign | ast.AnnAssign) else None
            if isinstance(value, ast.Call) and isinstance(value.func, ast.Name) and value.func.id in _RULE_CLASSES:
                parts = py_file.relative_to(REPO_ROOT).with_suffix("").parts
                if parts[-1] == "__init__":
                    parts = parts[:-1]
                modules.add(".".join(parts))
                break
    return modules


def _is_covered(module: str, entry: str) -> bool:
    return module == entry or module.startswith(f"{entry}.")


def test_rule_modules_are_up_to_date() -> None:
    # Checked statically, as importing any RULE_MODULES entry loads all rule modules through the commands package,
    # which would hide a missing entry at runtime.
    rule_modules = _find_rule_defining_modules()
    assert rule_modules, "Expected to find modules defining rules"

    # The rule sets in the rules package are imported by the package itself.
    entries = (*RULE_MODULES, "cognite_toolkit._cdf_tk.rules")
    missing = sorted(module for module in rule_modules if not any(_is_covered(module, e) for e in entries))
    assert missing == [], f"These modules define rules, add them (or their package) to RULE_MODULES: {missing}"
    stale = sorted(entry for entry in RULE_MODULES if not any(_is_covered(module, entry) for module in rule_modules))
    assert stale == [], f"These RULE_MODULES entries define no rules, remove them: {stale}"


def test_rules_library_has_no_duplicates() -> None:
    rules = get_rules_library()

    assert {rule for rule in rules if rules.count(rule) > 1} == set()
