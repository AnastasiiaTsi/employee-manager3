from collections.abc import Iterator, Sequence
from stream_processor.models import EmployeeRecord


class EmployeeRangeIterator:
    """One-shot custom iterator over a slice of EmployeeRecord items."""

    def __init__(self, records: Sequence[EmployeeRecord], start: int = 0, stop: int | None = None) -> None:
        self._records = records
        self._current = start
        self._stop = len(records) if stop is None else min(stop, len(records))

    def __iter__(self) -> Iterator[EmployeeRecord]:
        return self

    def __next__(self) -> EmployeeRecord:
        if self._current >= self._stop:
            raise StopIteration
        item = self._records[self._current]
        self._current += 1
        return item


class EmployeeCollection:
    """Reusable iterable container that produces a fresh EmployeeRangeIterator on each iter()."""

    def __init__(self, records: Sequence[EmployeeRecord]) -> None:
        self._records = tuple(records)

    def __iter__(self) -> Iterator[EmployeeRecord]:
        return EmployeeRangeIterator(self._records)

    def __len__(self) -> int:
        return len(self._records)