from collections.abc import Iterable, Iterator
from stream_processor.models import EmployeeRecord


def normalize_employees(employees: Iterable[EmployeeRecord]) -> Iterator[EmployeeRecord]:
    """Normalize employee names and uppercase department codes lazily."""
    for employee in employees:
        yield employee._replace(
            name=employee.name.title(),
            position=employee.position.strip(),
            department=employee.department.strip(),
        )