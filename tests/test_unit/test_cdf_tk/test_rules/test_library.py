import ast
from collections import Counter

from cognite_toolkit._cdf_tk.rules import get_rules_library
from tests.constants import REPO_ROOT

CDF_TK_PATH = REPO_ROOT / "cognite_toolkit" / "_cdf_tk"
_INSIGHT_CLASSES = frozenset({"BuildError", "BuildWarning", "DeployWarning", "Recommendation"})

# The rule definitions create the insights.
_RULE_REGISTRY_FILE = "rule_registry.py"
# Known direct constructions, per file relative to cognite_toolkit/_cdf_tk. Only decrease these counts:
# migrate the call sites to rules from rule_registry.py and lower (or remove) the entry.
_KNOWN_DIRECT_INSIGHTS: dict[str, int] = {
    "commands/build_v2/_module_parser.py": 2,
    "commands/build_v2/build_v2.py": 2,
    "commands/build_v2/data_classes/_build.py": 4,
    "resource_ios/_base_ios.py": 1,
    "resource_ios/_data_organization.py": 1,
    "resource_ios/_neat/_reader.py": 2,
    "rules/_agents.py": 4,
    "rules/_classic.py": 1,
    "rules/_dependencies.py": 2,
    "rules/_duplicates.py": 1,
    "rules/_failing_jobs.py": 1,
    "rules/_functions.py": 6,
    "rules/_groups.py": 2,
    "rules/_infield.py": 3,
    "rules/_streams.py": 1,
    "rules/_unused.py": 1,
    "yaml_classes/containers.py": 4,
    "yaml_classes/groups.py": 2,
    "yaml_classes/sequence.py": 1,
    "yaml_classes/streams.py": 1,
    "yaml_classes/views.py": 2,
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
        "Create insights with the rules in rule_registry.py, for example, ErrorRule(...).create(...), instead of "
        f"constructing {'/'.join(sorted(_INSIGHT_CLASSES))} directly. Files with new direct constructions: "
        f"{new_violations}"
    )
    stale = {file: actual.get(file, 0) for file, n in _KNOWN_DIRECT_INSIGHTS.items() if actual.get(file, 0) < n}
    assert stale == {}, f"Direct constructions were removed, lower the counts in _KNOWN_DIRECT_INSIGHTS: {stale}"


def test_rules_library_has_no_duplicates() -> None:
    rules = get_rules_library()

    assert {rule for rule in rules if rules.count(rule) > 1} == set()
