"""Naming convention for data files.

A data file is named '<filestem>.<suffix>' or '<filestem>-part-<NNNN>.<suffix>', where the suffix
is the kind, format and compression, for example '.RawRows.ndjson.gz'. With an empty filestem,
the name is 'part-<NNNN>.<suffix>'.
"""

import re
import sys
from pathlib import Path

from cognite_toolkit._cdf_tk.constants import DATA_MANIFEST_SUFFIX

_PART_NUMBER = r"part-(?P<part_no>\d{4,})"
_PART_NUMBER_PATTERN = re.compile(rf"(?:^|-){_PART_NUMBER}\.")


def create_part_filename(filestem: str, part_no: int, suffix: str) -> str:
    """Create the name of a data file part, e.g. 'my_table-part-0000.RawRows.ndjson'."""
    prefix = f"{filestem}-" if filestem else ""
    return f"{prefix}part-{part_no:04}{suffix}"


def parse_part_number(filename: str) -> int | None:
    """Return the part number of a data file name, or None if the file is not a part file."""
    match = _PART_NUMBER_PATTERN.search(filename)
    if match is None:
        return None
    return int(match.group("part_no"))


def part_sort_key(path: Path) -> int:
    """Sort key that orders part files by part number, with non-part files last."""
    part_no = parse_part_number(path.name)
    return sys.maxsize if part_no is None else part_no


def is_data_file(filename: str, filestem: str) -> bool:
    """Check whether the filename is a data file, single or part, for the given filestem."""
    if filename.endswith(DATA_MANIFEST_SUFFIX):
        return False
    if not filestem:
        return re.fullmatch(rf"{_PART_NUMBER}\..+", filename) is not None
    return re.fullmatch(rf"{re.escape(filestem)}(?:-{_PART_NUMBER})?\..+", filename) is not None


def find_data_files(directory: Path, filestem: str) -> list[Path]:
    """Find the data files for the given filestem in the directory, sorted by part number."""
    files = [file for file in directory.glob(f"{filestem}*") if is_data_file(file.name, filestem)]
    return sorted(files, key=part_sort_key)
