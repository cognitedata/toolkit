import contextlib
from pathlib import Path
from typing import Annotated, Any

import typer

from cognite_toolkit._cdf_tk.cdf_toml import CDFToml
from cognite_toolkit._cdf_tk.client import ToolkitClient
from cognite_toolkit._cdf_tk.commands import ResourcesCommand
from cognite_toolkit._cdf_tk.commands.auth import EnvironmentVariables
from cognite_toolkit._cdf_tk.feature_flags import FeatureFlag, Flags
from cognite_toolkit._cdf_tk.utils import is_cognite_sandbox

from ._helpers import print_help_if_no_subcommand
from ._run import RunApp

CDF_TOML = CDFToml.load_module_context(Path.cwd())


def _split_kinds(ctx: typer.Context, param: typer.CallbackParam, value: list[str] | None) -> list[str]:
    """Accept kinds both as separate arguments and comma-separated."""
    return [kind.strip() for item in value or [] for kind in item.split(",") if kind.strip()]


class DevApp(typer.Typer):
    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.callback(invoke_without_command=True)(self.main)
        self.add_typer(RunApp(*args, **kwargs), name="run")
        if FeatureFlag.is_enabled(Flags.CREATE):
            self.command("create")(self.create)
        if FeatureFlag.is_enabled(Flags.SCHEMA) or is_cognite_sandbox():
            self.command("schema")(self.schema)

    @staticmethod
    def main(ctx: typer.Context) -> None:
        """Commands to work with development."""
        print_help_if_no_subcommand(ctx)

    def create(
        self,
        kind: Annotated[
            list[str] | None,
            typer.Argument(
                help="The kind of resource to create. eg. Space, Container, or data_modeling.View, functions.Schedule.",
                callback=_split_kinds,
            ),
        ] = None,
        module: Annotated[
            str | None,
            typer.Option(
                "--module",
                "-m",
                help="Name of an existing module or a new module to create the resource in.",
            ),
        ] = None,
        prefix: Annotated[
            str | None,
            typer.Option(
                "--prefix",
                "-p",
                help="The prefix of the resource file to create without suffixes and extensions. "
                "eg. --prefix=my_space. If not provided, a default prefix like 'my_<kind>' will be used.",
            ),
        ] = None,
        verbose: Annotated[
            bool,
            typer.Option(
                "--verbose",
                "-v",
                help="Turn on to get more verbose output when running the command",
            ),
        ] = False,
        organization_dir: Annotated[
            Path,
            typer.Option(
                "--organization-dir",
                "-o",
                help="Path to the organization directory",
            ),
        ] = CDF_TOML.cdf.default_organization_dir,
    ) -> None:
        """create resource YAMLs."""
        client: ToolkitClient | None = None
        with contextlib.redirect_stdout(None), contextlib.suppress(Exception):
            # Try to load client if possible, but ignore errors.
            # This is only used for logging purposes in the command.
            client = EnvironmentVariables.create_from_environment().get_client()

        cmd = ResourcesCommand(client=client)
        cmd.run(
            lambda: cmd.create(
                organization_dir=organization_dir,
                module_name=module,
                kind=kind,
                prefix=prefix,
                verbose=verbose,
            )
        )

    @staticmethod
    def schema(
        kind: Annotated[
            list[str] | None,
            typer.Argument(
                help="The kind(s) to print the commented YAML template for, e.g. View or data_modeling.View. "
                "Lists the available kinds if omitted.",
                callback=_split_kinds,
            ),
        ] = None,
        variant: Annotated[
            list[str] | None,
            typer.Option(
                "--variant",
                help="Select which alternative to show where a field has several, by its type value, e.g. "
                "--variant transformation for a WorkflowVersion task or --variant nodes for a Transformation "
                "destination. Can be repeated. The template comments list the available values.",
            ),
        ] = None,
    ) -> None:
        """Print the full commented YAML template of resource kinds. Never writes files."""
        cmd = ResourcesCommand()
        cmd.run(cmd.schema, kind, variant)
