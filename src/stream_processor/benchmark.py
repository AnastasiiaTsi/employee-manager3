import csv
import random
import time
import tracemalloc
from pathlib import Path
from stream_processor.analytics import calculate_statistics
from stream_processor.filters import validate_employees
from stream_processor.pipeline import build_pipeline
from stream_processor.transformations import normalize_employees


def generate_large_dataset(path: Path, num_records: int) -> None:
    """Generate a synthetic CSV file with num_records employee rows."""
    departments = ("IT", "Finance", "Management", "HR", "Marketing")
    positions = ("Developer", "QA Engineer", "Accountant", "Manager", "Analyst")

    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["employee_id", "name", "position", "department", "salary"])
        for idx in range(1, num_records + 1):
            writer.writerow([
                idx,
                f"Employee {idx}",
                random.choice(positions),
                random.choice(departments),
                round(random.uniform(12000.0, 65000.0), 2),
            ])


def run_eager(path: Path) -> dict:
    """Materialize all records in memory before computing statistics."""
    with path.open("r", encoding="utf-8", newline="") as file:
        rows = list(csv.DictReader(file))
    valid_records = list(validate_employees(rows))
    normalized_records = list(normalize_employees(valid_records))
    return calculate_statistics(normalized_records)


def run_lazy(path: Path) -> dict:
    """Stream records one by one through the lazy pipeline."""
    pipeline = build_pipeline(path)
    return calculate_statistics(pipeline)


def measure_execution(func, path: Path) -> tuple[dict, float, int]:
    """Measure elapsed wall time (seconds) and peak memory (bytes)."""
    tracemalloc.start()
    start_time = time.perf_counter()
    result = func(path)
    elapsed = time.perf_counter() - start_time
    _, peak_memory = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    return result, elapsed, peak_memory