# Stream Processor — Обробка даних працівників (Лабораторна робота №3)

Потоковий конвеєр (lazy pipeline) для обробки великих наборів даних про працівників (Варіант №6) на Python з використанням ітераторів, генераторів (`yield`, `yield from`), generator expressions та модуля `itertools`[cite: 1, 2].

## Структура проєкту

```text
stream_project/
├── .gitignore
├── pyproject.toml
├── README.md
├── data/
│   └── employees.csv
├── src/
│   └── stream_processor/
│       ├── __init__.py
│       ├── analytics.py
│       ├── batches.py
│       ├── benchmark.py
│       ├── filters.py
│       ├── iterators.py
│       ├── main.py
│       ├── models.py
│       ├── parsers.py
│       ├── pipeline.py
│       ├── readers.py
│       └── transformations.py
└── tests/
    └── test_pipeline.py