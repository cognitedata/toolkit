import typer
from typer.testing import CliRunner

from cognite_toolkit._cdf_tk.apps._api_app import ExtractorReleasesApp, RawDatabaseApp


class TestExtractorReleasesApp:
    def test_retrieve_odd_number_of_arguments_is_rejected(self) -> None:
        result = CliRunner().invoke(
            ExtractorReleasesApp(), ["retrieve", "ext", "1.0.0", "other"], standalone_mode=False
        )

        assert isinstance(result.exception, typer.BadParameter)
        assert "Expected pairs of external ID and version" in str(result.exception)


class TestRawDatabaseApp:
    def test_limit_before_subcommand_is_rejected(self) -> None:
        # standalone_mode=False surfaces the exception instead of Rich-rendered (wrapped, colored) output.
        result = CliRunner().invoke(RawDatabaseApp(), ["--limit", "1", "list"], standalone_mode=False)

        assert isinstance(result.exception, typer.BadParameter)
        assert "--limit must be given after the subcommand" in str(result.exception)
