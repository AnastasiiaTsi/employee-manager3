from collections import Counter
from collections.abc import Callable, Iterable, Iterator
from itertools import pairwise
from stream_processor.models import EmployeeRecord


def calculate_statistics(employees: Iterable[EmployeeRecord]) -> dict:
    """Compute streaming aggregations in a single pass without full materialization."""
    count = 0
    total_payroll = 0.0
    max_salary: float | None = None
    best_employee: EmployeeRecord | None = None
    departments: Counter[str] = Counter()

    for employee in employees:
        count += 1
        total_payroll += employee.salary
        departments[employee.department] += 1

        if max_salary is None or employee.salary > max_salary:
            max_salary = employee.salary
            best_employee = employee

    average_salary = total_payroll / count if count > 0 else 0.0

    return {
        "count": count,
        "average": average_salary,
        "total_payroll": total_payroll,
        "max_salary": max_salary,
        "best_employee": best_employee,
        "departments": dict(departments),
    }


def calculate_total_payroll(employees: Iterable[EmployeeRecord]) -> float:
    """Calculate total payroll using a generator expression."""
    return sum(employee.salary for employee in employees)


def salary_differences(employees: Iterable[EmployeeRecord]) -> Iterator[float]:
    """Lazily compute salary differences between consecutive records via itertools.pairwise."""
    salaries = (employee.salary for employee in employees)
    for prev_salary, curr_salary in pairwise(salaries):
        yield curr_salary - prev_salary


def find_first_employee(
    employees: Iterable[EmployeeRecord],
    predicate: Callable[[EmployeeRecord], bool],
) -> EmployeeRecord | None:
    """Support early termination by stopping as soon as predicate matches."""
    for employee in employees:
        if predicate(employee):
            return employee
    return None