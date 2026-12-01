from itertools import islice
from pathlib import Path
from stream_processor.analytics import (
    calculate_statistics,
    find_first_employee,
    salary_differences,
)
from stream_processor.batches import batched_employees
from stream_processor.benchmark import (
    generate_large_dataset,
    measure_execution,
    run_eager,
    run_lazy,
)
from stream_processor.pipeline import build_pipeline


def main() -> None:
    data_path = Path("data/employees.csv")

    print("1. First 3 employees with salary >= 20000 (islice):")
    pipeline = build_pipeline(data_path, minimum_salary=20000.0)
    for emp in islice(pipeline, 3):
        print(f"   [{emp.employee_id}] {emp.name} ({emp.department}) - {emp.salary:.2f}")

    print("\n2. Streaming statistics for IT department:")
    it_pipeline = build_pipeline(data_path, department="IT")
    stats = calculate_statistics(it_pipeline)
    for key, value in stats.items():
        print(f"   {key}: {value}")

    print("\n3. Batch export (batch_size=3):")
    batch_pipeline = build_pipeline(data_path)
    for idx, batch in enumerate(batched_employees(batch_pipeline, batch_size=3), start=1):
        print(f"   Batch {idx}: {[emp.name for emp in batch]}")

    print("\n4. Early termination search (first salary > 26000):")
    search_pipeline = build_pipeline(data_path)
    found = find_first_employee(search_pipeline, lambda e: e.salary > 26000)
    print(f"   Found: {found}")

    print("\n5. Consecutive salary differences (pairwise):")
    diffs = list(islice(salary_differences(build_pipeline(data_path)), 4))
    print(f"   Differences: {diffs}")

    print("\n6. Benchmark Eager vs Lazy (100,000 records):")
    bench_path = Path("data/benchmark_100k.csv")
    generate_large_dataset(bench_path, 100_000)

    _, eager_time, eager_mem = measure_execution(run_eager, bench_path)
    _, lazy_time, lazy_mem = measure_execution(run_lazy, bench_path)

    print(f"   Eager: time={eager_time:.4f}s, peak_memory={eager_mem / (1024 * 1024):.2f} MB")
    print(f"   Lazy:  time={lazy_time:.4f}s, peak_memory={lazy_mem / (1024 * 1024):.2f} MB")

    if bench_path.exists():
        bench_path.unlink()


if __name__ == "__main__":
    main()