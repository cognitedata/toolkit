#!/usr/bin/env python
# The Typer parameters get mixed up if we use the __future__ import annotations in the main file.
# ruff: noqa: E402
import re
import sys
import traceback
from pathlib import Path
from typing import Any, NoReturn

import click
import questionary
import typer
from cognite.client.config import global_config
from rich.console import Console
from rich.markup import escape
from rich.panel import Panel

from cognite_toolkit._cdf_tk.hints import Hint

# Do not warn the user about feature previews from the Cognite-SDK we use in Toolkit
global_config.disable_pypi_version_check = True
global_config.silence_feature_preview_warnings = True

from cognite_toolkit._cdf_tk.apps import (
    APIApp,
    AuthApp,
    CoreApp,
    DataApp,
    DevApp,
    DumpApp,
    ImportApp,
    LandingApp,
    MigrateApp,
    ModulesApp,
    RepoApp,
    RunApp,
)
from cognite_toolkit._cdf_tk.cdf_toml import CDFToml
from cognite_toolkit._cdf_tk.commands import (
    AboutCommand,
)
from cognite_toolkit._cdf_tk.constants import HINT_LEAD_TEXT, URL, USE_SENTRY
from cognite_toolkit._cdf_tk.exceptions import (
    ToolkitError,
)
from cognite_toolkit._cdf_tk.feature_flags import Flags
from cognite_toolkit._cdf_tk.plugins import Plugins
from cognite_toolkit._cdf_tk.utils import (
    is_cognite_sandbox,
    sentry_exception_filter,
)
from cognite_toolkit._version import __version__ as current_version

# Errors and diagnostics go to stderr, keeping stdout for regular command output.
err_console = Console(stderr=True)

if USE_SENTRY:
    import sentry_sdk

    sentry_sdk.init(
        dsn="https://20552f92b525fe551e9adc939024d526@o4508040730968064.ingest.de.sentry.io/4508160801374288",
        release=current_version,
        before_send=sentry_exception_filter,
        # Set traces_sample_rate to 1.0 to capture 100%
        # of transactions for performance monitoring.
        traces_sample_rate=1.0,
    )


CDF_TOML = CDFToml.load_module_context(Path.cwd())

default_typer_kws: dict[str, Any] = dict(
    pretty_exceptions_short=False,
    pretty_exceptions_show_locals=False,
    pretty_exceptions_enable=False,
)
try:
    typer.Typer(**default_typer_kws)
except AttributeError as e:
    # From Typer version 0.11 -> 0.12, breaks if you have an existing installation.
    raise ToolkitError(
        "'cognite-toolkit' uses a dependency named 'typer'. From 'typer' version 0.11 -> 0.12 there was a "
        "breaking change if you have an existing installation of 'typer'. The workaround is to uninstall "
        "'typer-slim', and then, reinstall 'typer':\n"
        "pip uninstall typer-slim\n"
        "pip install typer\n\n"
        f"This was triggered by the error: {e!r}"
    )

_app = CoreApp(**default_typer_kws)

landing_app = LandingApp(**default_typer_kws)

_app.add_typer(AuthApp(**default_typer_kws), name="auth")
if not Flags.v010.is_enabled():
    _app.add_typer(RepoApp(**default_typer_kws), name="repo")


if Plugins.run.value.is_enabled():
    _app.add_typer(RunApp(**default_typer_kws), name="run")

if Plugins.dump.value.is_enabled():
    _app.add_typer(DumpApp(**default_typer_kws), name="dump")


if Plugins.dev.value.is_enabled() or is_cognite_sandbox():
    _app.add_typer(DevApp(**default_typer_kws), name="dev")

if Flags.MIGRATE.is_enabled():
    _app.add_typer(MigrateApp(**default_typer_kws), name="migrate")

if Flags.IMPORT_CMD.is_enabled():
    _app.add_typer(ImportApp(**default_typer_kws), name="import")

if Flags.API.is_enabled():
    _app.add_typer(APIApp(**default_typer_kws), name="api")

if Plugins.data.value.is_enabled():
    _app.add_typer(DataApp(**default_typer_kws), name="data")


_app.add_typer(ModulesApp(**default_typer_kws), name="modules")
_app.command("init")(landing_app.main_init)


@_app.command("about")
def about() -> None:
    """Display information about the Toolkit installation and configuration."""
    cmd = AboutCommand()
    cmd.run(lambda: cmd.execute(Path.cwd()))


def _get_subcommand_map() -> dict[str, list[str]]:
    """Build a map from subcommand names to their full command paths.

    Returns a dict where keys are subcommand names and values are lists of
    full command paths (e.g., {"download": ["cdf data download"]}).
    """
    subcommand_map: dict[str, list[str]] = {}

    def _add_commands_from_typer(typer_app: typer.Typer, prefix: str) -> None:
        # Get registered commands
        for command in typer_app.registered_commands:
            cmd_name = command.name or getattr(command.callback, "__name__", None)
            if cmd_name:
                full_path = f"{prefix} {cmd_name}"
                subcommand_map.setdefault(cmd_name, []).append(full_path)

        # Get registered sub-typers (groups)
        for group in typer_app.registered_groups:
            group_name = group.name
            if group_name and group.typer_instance:
                # Add the group name itself as a command path
                full_path = f"{prefix} {group_name}"
                subcommand_map.setdefault(group_name, []).append(full_path)
                # Recursively add commands from the sub-typer
                _add_commands_from_typer(group.typer_instance, full_path)

    _add_commands_from_typer(_app, "cdf")
    return subcommand_map


def _suggest_command(unknown_cmd: str) -> str | None:
    """Check if the unknown command exists as a subcommand and return a suggestion."""
    subcommand_map = _get_subcommand_map()
    if unknown_cmd in subcommand_map:
        paths = subcommand_map[unknown_cmd]
        if len(paths) == 1:
            return f"Did you mean [bold]{paths[0]}[/bold]?"
        return "Did you mean one of: " + ", ".join(f"[bold]{p}[/bold]" for p in paths) + "?"
    return None


def _get_unknown_command(exit_err: SystemExit) -> str | None:
    """Returns the name of the command if the SystemExit was caused by click not finding the command."""
    context = exit_err.__context__
    if isinstance(context, click.exceptions.UsageError):
        # click >= 8.4 raises NoSuchCommand (subclass of UsageError) with the command name as an attribute.
        if isinstance(command_name := getattr(context, "command_name", None), str):
            return command_name
        if result := re.search(r"No such command '([\w-]+)'", context.message):
            return result.group(1)
    # Fallback in case the exception context is not available.
    if result := re.search(r"click\.exceptions\.\w+: No such command '([\w-]+)'", traceback.format_exc()):
        return result.group(1)
    return None


def _handle_disabled_plugin(plugin_name: str) -> None:
    """Informs the user that the plugin is disabled and offers to enable it in the cdf.toml file."""
    plugin_section = r"[plugins]"
    err_console.print(f"{HINT_LEAD_TEXT} The plugin [bold]{plugin_name}[/bold] is not enabled.")
    try:
        enable = questionary.confirm(
            f"Do you want to enable the '{plugin_name}' plugin in {CDFToml.file_name}?", default=True
        ).unsafe_ask()
    except (Exception, KeyboardInterrupt):
        # For example, non-interactive terminal or the user aborted the prompt.
        enable = False

    if enable:
        file_path = CDFToml.set_plugin(plugin_name, enabled=True)
        err_console.print(
            f"The plugin [bold]{plugin_name}[/bold] is now enabled in [bold]{file_path.name}[/bold]. "
            "Rerun your command to use it."
        )
        return
    err_console.print(
        f"Enable it in the [bold]{CDFToml.file_name}[/bold] file by setting '{plugin_name} = true' in the "
        f"[bold]{escape(plugin_section)}[/bold] section."
        f"\nDocs to learn more: {Hint.link(URL.plugins, URL.plugins)}"
    )


def app() -> NoReturn:
    # --- Main entry point ---
    # Strip --traceback from sys.argv before Typer processes it (hidden debug flag)
    show_traceback = "--traceback" in sys.argv
    if show_traceback:
        sys.argv.remove("--traceback")

    # Users run 'app()' directly, but that doesn't allow us to control excepton handling:
    try:
        _app()
    except ToolkitError as err:
        if show_traceback:
            err_console.print(Panel(escape(traceback.format_exc()), title="Traceback", expand=False))

        # Note Toolkit errors include Rich markup, so we do not escape them.
        err_console.print(f"  [bold red]ERROR ([/][red]{type(err).__name__}[/][bold red]):[/] {err!s}")
        raise SystemExit(1)
    except Exception as err:
        # Anything that is not a ToolkitError is a bug in Toolkit. The traceback is always shown,
        # as it is required for a useful bug report. We report to Sentry explicitly, since catching
        # the exception here bypasses Sentry's uncaught-exception hook.
        if USE_SENTRY:
            sentry_sdk.capture_exception(err)
        err_console.print(Panel(escape(traceback.format_exc()), title="Traceback", expand=False, border_style="red"))
        err_console.print(
            f"  [bold red]UNEXPECTED ERROR ([/][red]{escape(type(err).__name__)}[/][bold red]):[/] {escape(str(err))}"
        )
        err_console.print(
            f"{HINT_LEAD_TEXT}This is likely a bug in Toolkit. Please report it, including the traceback above."
        )
        raise SystemExit(1)
    except SystemExit as exit_err:
        if cmd := _get_unknown_command(exit_err):
            if cmd in Plugins.list():
                _handle_disabled_plugin(cmd)
            elif suggestion := _suggest_command(cmd):
                err_console.print(f"{HINT_LEAD_TEXT} {suggestion}")
        raise

    raise SystemExit(0)


if __name__ == "__main__":
    app()
