from collections.abc import Iterable, Iterator
from pathlib import Path


def read_lines(path: Path) -> Iterator[str]:
    """Stream raw lines from a file without loading the entire file into memory."""
    with path.open("r", encoding="utf-8") as file:
        yield from file


def clean_lines(lines: Iterable[str]) -> Iterator[str]:
    """Strip whitespace and skip empty lines in a streaming manner."""
    for line in lines:
        cleaned = line.strip()
        if cleaned:
            yield cleaned