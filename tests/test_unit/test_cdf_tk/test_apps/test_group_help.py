from pathlib import Path
from unittest.mock import MagicMock

import pytest
from typer.testing import CliRunner

from cognite_toolkit._cdf_tk.apps import AuthApp, CoreApp, DumpApp, ModulesApp


def test_dotenv_override_warning_goes_to_stderr(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text("TOOLKIT_TEST_ENV=from_dotenv\n", encoding="utf-8")
    monkeypatch.setenv("TOOLKIT_TEST_ENV", "from_environment")
    monkeypatch.delenv("PYTHON_DOTENV_DISABLED", raising=False)

    CoreApp().common(MagicMock(invoked_subcommand="modules"), override_env=True, env_path=env_file)

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "Overriding the following environment variables" in captured.err
    assert "TOOLKIT_TEST_ENV" in captured.err


class TestGroupHelp:
    @pytest.mark.parametrize(
        "app_cls, expected_fragment",
        [
            (DumpApp, "datamodel"),
            (AuthApp, "init"),
            (ModulesApp, "init"),
        ],
    )
    def test_group_without_subcommand_prints_help(self, app_cls: type, expected_fragment: str) -> None:
        result = CliRunner().invoke(app_cls(), [])

        assert result.exit_code == 0
        assert expected_fragment in result.output
        assert "for more information" not in result.output

    def test_root_without_subcommand_still_shows_getting_started(self) -> None:
        result = CliRunner().invoke(CoreApp(), [])

        assert result.exit_code == 0
        assert "Getting started" in result.output
