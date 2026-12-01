from collections.abc import Iterable, Iterator
from itertools import chain
from pathlib import Path
from stream_processor.filters import (
    filter_by_department,
    filter_by_salary,
    validate_employees,
)
from stream_processor.models import EmployeeRecord
from stream_processor.parsers import parse_csv_rows
from stream_processor.readers import clean_lines, read_lines
from stream_processor.transformations import normalize_employees


def build_pipeline(
    path: Path,
    department: str | None = None,
    minimum_salary: float | None = None,
) -> Iterator[EmployeeRecord]:
    """Construct a lazy processing pipeline for a single CSV file."""
    lines = read_lines(path)
    cleaned = clean_lines(lines)
    rows = parse_csv_rows(cleaned)
    valid = validate_employees(rows)
    stream: Iterator[EmployeeRecord] = normalize_employees(valid)

    if department is not None:
        stream = filter_by_department(stream, department)
    if minimum_salary is not None:
        stream = filter_by_salary(stream, minimum_salary)

    return stream


def build_multi_file_pipeline(
    paths: Iterable[Path],
    department: str | None = None,
    minimum_salary: float | None = None,
) -> Iterator[EmployeeRecord]:
    """Chain lazy pipelines across multiple CSV files using itertools.chain."""
    pipelines = (
        build_pipeline(path, department=department, minimum_salary=minimum_salary)
        for path in paths
    )
    return chain.from_iterable(pipelines)


def flatten_batches(batches: Iterable[Iterable[EmployeeRecord]]) -> Iterator[EmployeeRecord]:
    """Flatten nested batches back into a single lazy stream using yield from."""
    for batch in batches:
        yield from batch