from itertools import islice
from pathlib import Path
import pytest

from stream_processor.analytics import (
    calculate_statistics,
    calculate_total_payroll,
    find_first_employee,
    salary_differences,
)
from stream_processor.batches import batched_employees
from stream_processor.benchmark import generate_large_dataset, run_eager, run_lazy
from stream_processor.filters import (
    filter_by_department,
    filter_by_salary,
    validate_employees,
)
from stream_processor.iterators import EmployeeCollection, EmployeeRangeIterator
from stream_processor.models import EmployeeRecord
from stream_processor.pipeline import (
    build_multi_file_pipeline,
    build_pipeline,
    flatten_batches,
)


@pytest.fixture
def sample_csv(tmp_path: Path) -> Path:
    file_path = tmp_path / "employees.csv"
    file_path.write_text(
        "employee_id,name,position,department,salary\n"
        "1,anna koval,Developer,IT,25000\n"
        "2,Oleh Melnyk,QA Engineer,IT,18000\n"
        "\n"
        "3,Iryna Bondar,Manager,Management,30000\n"
        "4,Andrii Shevchenko,Developer,IT,27000\n"
        "5,Invalid Row,Unknown,IT,not_a_number\n"
        "6,Negative Salary,HR,HR,-100\n",
        encoding="utf-8",
    )
    return file_path


def test_custom_iterable_and_iterator():
    records = [
        EmployeeRecord(1, "Anna", "Dev", "IT", 25000.0),
        EmployeeRecord(2, "Oleh", "QA", "IT", 18000.0),
    ]
    collection = EmployeeCollection(records)

    assert len(collection) == 2
    assert list(collection) == records
    # Reusable iterable
    assert list(collection) == records

    one_shot = EmployeeRangeIterator(records)
    assert iter(one_shot) is one_shot
    assert next(one_shot).name == "Anna"
    assert next(one_shot).name == "Oleh"
    with pytest.raises(StopIteration):
        next(one_shot)


def test_validation_and_normalization(sample_csv: Path):
    results = list(build_pipeline(sample_csv))
    assert len(results) == 4
    assert results[0].name == "Anna Koval"
    assert [r.employee_id for r in results] == [1, 2, 3, 4]


def test_filters(sample_csv: Path):
    it_high_paid = list(build_pipeline(sample_csv, department="IT", minimum_salary=25000.0))
    assert len(it_high_paid) == 2
    assert [e.name for e in it_high_paid] == ["Anna Koval", "Andrii Shevchenko"]


def test_batching_and_flatten(sample_csv: Path):
    pipeline = build_pipeline(sample_csv)
    batches = list(batched_employees(pipeline, batch_size=3))
    assert len(batches) == 2
    assert len(batches[0]) == 3
    assert len(batches[1]) == 1

    flattened = list(flatten_batches(batches))
    assert len(flattened) == 4


def test_batching_invalid_size(sample_csv: Path):
    with pytest.raises(ValueError):
        list(batched_employees(build_pipeline(sample_csv), batch_size=0))


def test_statistics_and_payroll(sample_csv: Path):
    stats = calculate_statistics(build_pipeline(sample_csv, department="IT"))
    assert stats["count"] == 3
    assert stats["total_payroll"] == 70000.0
    assert stats["max_salary"] == 27000.0
    assert stats["best_employee"].name == "Andrii Shevchenko"
    assert stats["departments"] == {"IT": 3}
    assert pytest.approx(stats["average"], 0.01) == 23333.33

    payroll = calculate_total_payroll(build_pipeline(sample_csv))
    assert payroll == 100000.0


def test_itertools_features(sample_csv: Path):
    first_two = list(islice(build_pipeline(sample_csv), 2))
    assert len(first_two) == 2

    diffs = list(salary_differences(build_pipeline(sample_csv)))
    assert diffs == [-7000.0, 12000.0, -3000.0]

    chained = list(build_multi_file_pipeline([sample_csv, sample_csv], department="Management"))
    assert len(chained) == 2


def test_early_termination(sample_csv: Path):
    found = find_first_employee(build_pipeline(sample_csv), lambda e: e.salary >= 30000.0)
    assert found is not None
    assert found.name == "Iryna Bondar"

    missing = find_first_employee(build_pipeline(sample_csv), lambda e: e.salary > 1_000_000)
    assert missing is None


def test_eager_vs_lazy_consistency(tmp_path: Path):
    large_csv = tmp_path / "large.csv"
    generate_large_dataset(large_csv, 1000)

    eager_stats = run_eager(large_csv)
    lazy_stats = run_lazy(large_csv)

    assert eager_stats["count"] == lazy_stats["count"] == 1000
    assert pytest.approx(eager_stats["total_payroll"], 0.01) == lazy_stats["total_payroll"]
    assert eager_stats["max_salary"] == lazy_stats["max_salary"]