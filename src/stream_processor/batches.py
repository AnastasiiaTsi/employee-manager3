from collections.abc import Iterable, Iterator
from itertools import islice
from stream_processor.models import EmployeeRecord


def batched_employees(
    employees: Iterable[EmployeeRecord],
    batch_size: int,
) -> Iterator[list[EmployeeRecord]]:
    """Yield fixed-size batches of EmployeeRecord items lazily."""
    if batch_size <= 0:
        raise ValueError("batch_size must be a positive integer")
    iterator = iter(employees)
    while True:
        batch = list(islice(iterator, batch_size))
        if not batch:
            return
        yield batch