# data-engineering

Data engineering learning environment — 84 topics, 13 phases.

## Start of Every Session

```
    cd /home/mission-shrestha/Personal-Work/Learnings/data-engineering
    source .venv/bin/activate
    docker compose up -d
```

## Verify Environment

    python verify_spark.py
    python verify_delta.py
    python verify_jdbc.py
    python verify_tpch.py

## Project Layout

| Path                                  | Contents                                      |
| ------------------------------------- | --------------------------------------------- |
| `phase_PRE/` through `phase_P12/` | One file per syllabus topic                   |
| `utils/`                            | SparkSession factory and TPC-H schema helpers |
| `tests/`                            | pytest suite — populated during Phase 9      |
| `data/tpch/`                        | TPC-H benchmark files — generated locally    |
| `jars/`                             | JDBC driver JARs — downloaded on setup       |
