from typer.testing import CliRunner

from cognite_toolkit._cdf_tk.apps._api_app import RawDatabaseApp


class TestRawDatabaseApp:
    def test_limit_before_subcommand_is_rejected(self) -> None:
        result = CliRunner().invoke(RawDatabaseApp(), ["--limit", "1", "list"])

        assert result.exit_code == 2
        assert "--limit must be given after the subcommand" in result.output
