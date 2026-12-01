from collections.abc import Iterable, Iterator
from stream_processor.models import EmployeeRecord


def validate_employees(rows: Iterable[dict[str, str]]) -> Iterator[EmployeeRecord]:
    """Validate raw CSV row dicts and yield valid EmployeeRecord objects."""
    for row in rows:
        if not row or None in row:
            continue
        try:
            employee_id = int(row["employee_id"].strip())
            name = row["name"].strip()
            position = row["position"].strip()
            department = row["department"].strip()
            salary = float(row["salary"].strip())
        except (ValueError, TypeError, KeyError, AttributeError):
            continue

        if employee_id <= 0 or not name or not position or not department:
            continue
        if salary < 0:
            continue

        yield EmployeeRecord(
            employee_id=employee_id,
            name=name,
            position=position,
            department=department,
            salary=salary,
        )


def filter_by_department(
    employees: Iterable[EmployeeRecord],
    department: str,
) -> Iterator[EmployeeRecord]:
    """Lazily filter employees belonging to a specific department."""
    target = department.strip().lower()
    for employee in employees:
        if employee.department.lower() == target:
            yield employee


def filter_by_salary(
    employees: Iterable[EmployeeRecord],
    minimum_salary: float,
) -> Iterator[EmployeeRecord]:
    """Lazily filter employees whose salary is >= minimum_salary."""
    for employee in employees:
        if employee.salary >= minimum_salary:
            yield employee