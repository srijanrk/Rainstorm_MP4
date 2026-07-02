# RainStorm Demo Operators

This directory contains demo operators for the RainStorm streaming system, built using the operator framework in `internal/operators/`.

## Available Operators

### 1. Pattern Filter (`pattern_filter`)
Filters input lines based on a case-sensitive pattern match.

**Usage:**
```bash
./bin/operators/pattern_filter -pattern="your_pattern" -case_sensitive=true
```

**Parameters:**
- `-pattern`: The pattern to search for in each line
- `-case_sensitive`: Whether to perform case-sensitive matching (default: false)

**Example:**
```bash
# Filter lines containing "ERROR"
./bin/operators/pattern_filter -pattern="ERROR" -case_sensitive=true
```

### 2. Count By Column (`count_by_column`)
Groups input by a specified column and counts occurrences. Handles missing data and special cases.

**Usage:**
```bash
./bin/operators/count_by_column -column=N -delimiter=","
```

**Parameters:**
- `-column`: Column index to group by (0-indexed, default: 0)
- `-delimiter`: Field delimiter (default: ",")

**Behavior:**
- Missing data (column index out of bounds) is treated as an empty string `""`
- Single space `" "` is treated as a separate key
- Outputs current count for each key as tuples

**Example:**
```bash
# Count by 3rd column (index 2)
./bin/operators/count_by_column -column=2 -delimiter=","
```

### 3. Field Extractor (`field_extractor`)
Extracts the first N fields from comma-delimited input.

**Usage:**
```bash
./bin/operators/field_extractor -fields=N -delimiter=","
```

**Parameters:**
- `-fields`: Number of fields to extract starting from field 1 (default: 3)
- `-delimiter`: Field delimiter (default: ",")

**Example:**
```bash
# Extract first 3 fields
./bin/operators/field_extractor -fields=3 -delimiter=","
```

### 4. Identity (`identity`)
Passes input through unchanged. Useful for testing and debugging.

**Usage:**
```bash
./bin/operators/identity
```

### 5. Word Count (`word_count`)
Counts word occurrences in input text (stateful aggregation).

**Usage:**
```bash
./bin/operators/word_count
```

## Demo Applications

### Application 1: Filter & Count

**Stage 1 (Filter):** Accept lines containing pattern A (case-sensitive)
```bash
./bin/operators/pattern_filter -pattern="pattern_A" -case_sensitive=true
```

**Stage 2 (AggregateByKey):** Group by Nth column and count
```bash
./bin/operators/count_by_column -column=N -delimiter=","
```

### Application 2: Filter & Transform

**Stage 1 (Filter):** Accept lines containing pattern B (case-sensitive)
```bash
./bin/operators/pattern_filter -pattern="pattern_B" -case_sensitive=true
```

**Stage 2 (Transform):** Output first 3 fields
```bash
./bin/operators/field_extractor -fields=3 -delimiter=","
```

## Building Operators

To build all operators:
```bash
make operators
```

To build a specific operator:
```bash
go build -o bin/operators/operator_name cmd/operators/examples/operator_name.go
```

## Framework Architecture

All operators use the `BaseOperator` framework from `internal/operators/base.go`:

- **Input**: Length-prefixed protobuf data from stdin
- **Processing**: Simple `Tuple` interface (Key/Value strings)
- **Output**: Gob-encoded data to stdout
- **Error Handling**: Automatic EOF detection and malformed data handling

### Tuple Interface
```go
type Tuple struct {
    Key   string  // Partition key for routing
    Value string  // Data payload
}
```

### Operator Pattern
```go
func main() {
    processFunc := func(tuple operators.Tuple) []operators.Tuple {
        // Your business logic here
        return results
    }
    operators.Run(processFunc)
}
```

## Testing

Use the existing test framework in `internal/operators/operator_test.go` to verify operator functionality.

## Notes

- All operators are stateless except `word_count` which maintains counts in memory
- The framework handles all serialization/deserialization automatically
- Command-line parameters provide flexibility for different use cases
- Operators can be chained together in pipelines for complex workflows
