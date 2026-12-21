import shlex
from collections.abc import Iterator
from dataclasses import fields
from importlib import resources
from pathlib import Path
from typing import Any

import click
import pytest
import typer
import yaml

import cognite_toolkit
from cognite_toolkit._cdf_tk.apps._core_app import CoreApp
from cognite_toolkit._cdf_tk.commands.auth.data_classes import EnvironmentVariables
from cognite_toolkit._cdf_tk.commands.repo import RepoCommand
from cognite_toolkit._cdf_tk.constants import REPO_FILES_DIR


class TestRepoCommand:
    @staticmethod
    def _run_repo_init(tmp_path: Path) -> None:
        RepoCommand(skip_git_verify=True, print_warning=False, skip_tracking=True).init(tmp_path, host="None")

    def test_repo_init_appends_missing_gitignore_entries(self, tmp_path: Path) -> None:
        gitignore_path = tmp_path / ".gitignore"
        gitignore_path.write_text("custom-entry/\n*.orig\n", encoding="utf-8")

        self._run_repo_init(tmp_path)

        content = gitignore_path.read_text(encoding="utf-8")
        assert "custom-entry/" in content
        assert "*.orig" in content
        assert content.count("*.orig") == 1
        assert ".DS_Store" in content
        assert RepoCommand._GITIGNORE_MERGE_HEADER in content

    def test_repo_init_does_not_modify_complete_gitignore(self, tmp_path: Path) -> None:
        cmd = RepoCommand(skip_git_verify=True, print_warning=False, skip_tracking=True)
        template_gitignore = (cmd._repo_files / ".gitignore").read_text(encoding="utf-8")
        gitignore_path = tmp_path / ".gitignore"
        gitignore_path.write_text(template_gitignore, encoding="utf-8")

        self._run_repo_init(tmp_path)

        assert gitignore_path.read_text(encoding="utf-8") == template_gitignore


def _iter_template_jobs() -> Iterator[tuple[str, dict[str, Any]]]:
    """Yields (workflow file name, job) for all GitHub and Azure DevOps template workflows."""
    repo_files = Path(str(resources.files(cognite_toolkit.__name__))) / REPO_FILES_DIR
    for workflow in sorted([*repo_files.rglob("*.yml"), *repo_files.rglob("*.yaml")]):
        jobs = yaml.safe_load(workflow.read_text(encoding="utf-8")).get("jobs", {})
        for job in jobs.values() if isinstance(jobs, dict) else jobs:
            yield workflow.name, job


def _iter_template_cdf_commands() -> Iterator[tuple[str, list[str]]]:
    for workflow, job in _iter_template_jobs():
        for step in job.get("steps", []):
            script = step.get("run") or step.get("script") or ""
            for line in script.splitlines():
                command = line.split("|")[0].strip()
                if command.startswith("cdf "):
                    yield f"{workflow}: {command}", shlex.split(command)[1:]


def _iter_template_env_vars() -> Iterator[tuple[str, str]]:
    for workflow, job in _iter_template_jobs():
        for name in (job.get("container") or {}).get("env", {}):
            yield workflow, name


class TestRepoTemplateWorkflows:
    @pytest.mark.parametrize("args", [pytest.param(args, id=id_) for id_, args in _iter_template_cdf_commands()])
    def test_cdf_command_is_valid_and_not_deprecated(
        self, args: list[str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        # 'cdf deploy' requires ./build and 'cdf build' requires the config YAML to exist.
        monkeypatch.chdir(tmp_path)
        (tmp_path / "build").mkdir()
        (tmp_path / "config.dev.yaml").touch()
        group = typer.main.get_command(CoreApp())
        assert isinstance(group, click.Group)
        command = group.get_command(click.Context(group), args[0])
        assert command is not None, f"Unknown command 'cdf {args[0]}'"
        # Parsing validates options without invoking the command.
        ctx = command.make_context(args[0], args[1:])
        deprecated = [
            param.opts[0]
            for param in command.params
            if isinstance(param, click.Option)
            and ctx.get_parameter_source(param.name) == click.core.ParameterSource.COMMANDLINE
            and "deprecated" in (param.help or "").casefold()
        ]
        assert not deprecated, f"Template uses deprecated option(s): {deprecated}"
        if args[0] == "build":
            # Without an explicit config YAML, cdf build prompts interactively, which hangs in CI.
            assert ctx.get_parameter_source("config_yaml") == click.core.ParameterSource.COMMANDLINE, (
                "cdf build in CI templates must specify --config-yaml"
            )

    @pytest.mark.parametrize("workflow, env_var", list(_iter_template_env_vars()))
    def test_env_var_is_known(self, workflow: str, env_var: str) -> None:
        known = {field_.name for field_ in fields(EnvironmentVariables)}
        assert env_var in known, f"{workflow} sets unknown environment variable {env_var}"
