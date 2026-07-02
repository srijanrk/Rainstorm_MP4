# RainStorm Demo Instructions

This document provides the commands to run the demo applications using the RainStorm CLI.

## Prerequisites

Ensure the operators are built and available in `bin/operators/`.
```bash
go build -o bin/operators/pattern_filter ./cmd/operators/examples/pattern_filter.go
go build -o bin/operators/count_by_column ./cmd/operators/examples/count_by_column.go
go build -o bin/operators/field_extractor ./cmd/operators/examples/field_extractor.go
```

## Application 1: Filter & Count

**Goal**: Filter lines containing `PATTERN_A` (case-sensitive) and count occurrences by the `N`-th column.

**Command**:
```bash
./bin/rainstorm submit 2 3 \
    bin/operators/pattern_filter --pattern="PATTERN_A" --case_sensitive=true \
    -- \
    bin/operators/count_by_column --column=N --delimiter="," \
    <hydfs_src> <hydfs_dest> true false 100 80 120
```

**Example (e.g., Pattern="Error", Column=2)**:
```bash
./bin/rainstorm submit 2 3 \
    bin/operators/pattern_filter --pattern="Error" --case_sensitive=true \
    -- \
    bin/operators/count_by_column --column=2 --delimiter="," \
    hydfs/input.csv hydfs/output_app1 true false 100 80 120
```

---

## Application 2: Filter & Transform

**Goal**: Filter lines containing `PATTERN_B` (case-sensitive) and extract the first 3 fields.

**Command**:
```bash
./bin/rainstorm submit 2 3 \
    bin/operators/pattern_filter --pattern="PATTERN_B" --case_sensitive=true \
    -- \
    bin/operators/field_extractor --fields=3 --delimiter="," \
    <hydfs_src> <hydfs_dest> true false 100 80 120
```

**Example (e.g., Pattern="Warning")**:
```bash
./bin/rainstorm submit 2 3 \
    bin/operators/pattern_filter --pattern="Warning" --case_sensitive=true \
    -- \
    bin/operators/field_extractor --fields=3 --delimiter="," \
    hydfs/input.csv hydfs/output_app2 true false 100 80 120
```

## CLI Notes
*   **Delimiters**: The `--` sequence is required to separate the arguments for different operators in multi-stage jobs.
*   **Trailing Arguments**: The last 7 arguments (`src`, `dest`, `exactly_once`, `autoscale`, etc.) are fixed and required for every submission.
