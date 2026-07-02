# RainStorm Operator Library

A powerful, extensible operator library for RainStorm that enables users to write custom data processing functions while maintaining compatibility with the existing RainStorm infrastructure.

## Overview

The RainStorm Operator Library transforms RainStorm from a basic stream processor into a powerful, extensible platform by providing:

- **User-Defined Functions**: Users can implement custom Transform, Filter, and AggregateByKey operators
- **Type Safety**: Compile-time validation prevents configuration errors
- **Seamless Integration**: Works with existing RainStorm job submission and worker systems
- **Demo Ready**: Perfectly supports Test 1 & Test 2 scenarios

## Architecture

### Core Components

1. **Operator Library** (`internal/operators/`)
   - Standard interfaces for Transform, Filter, and AggregateByKey operators
   - Helper functions for common operations (field parsing, type conversion, etc.)
   - Framework classes that handle stdin/stdout communication

2. **Example Operators** (`cmd/operators/examples/`)
   - `pattern_filter`: Pattern-based filtering with case sensitivity options
   - `field_extractor`: Extract specific fields from delimited data
   - `count_aggregator`: Group by field and count occurrences
   - `text_replacer`: Pattern-based text replacement

3. **Demo Scenarios** (`examples/`)
   - Complete demo scripts for Test 1 & Test 2 scenarios
   - Test data generation and validation

## Quick Start

### Building Operators

```bash
# Build all operator binaries
go build -o bin/pattern_filter cmd/operators/examples/pattern_filter.go
go build -o bin/field_extractor cmd/operators/examples/field_extractor.go
go build -o bin/count_aggregator cmd/operators/examples/count_aggregator.go
go build -o bin/text_replacer cmd/operators/examples/text_replacer.go
```

### Running Demo Scenarios

```bash
# Test 1: Filter & Count
./examples/demo_test1.sh

# Test 2: Filter & Transform
./examples/demo_test2.sh
```

### Using with RainStorm

```bash
# Test 1: Filter for PATTERN_A and count occurrences
./bin/rainstorm submit 2 3 \
  operators/pattern_filter "pattern=PATTERN_A,case_sensitive=true" \
  operators/count_aggregator "group_by_field=0,delimiter=," \
  /input/file /output/result true false 100 80 120

# Test 2: Filter for PATTERN_B and extract specific fields
./bin/rainstorm submit 2 3 \
  operators/pattern_filter "pattern=PATTERN_B,case_sensitive=true" \
  operators/field_extractor "field_indices=0,1,2,delimiter=," \
  /input/file /output/result false true 150 100 200
```

## Writing Custom Operators

### Transform Operator

Transform operators apply a function to each tuple and can output zero or more tuples:

```go
package main

import (
    "flag"
    "mp4/internal/operators"
)

func main() {
    // Create transform operator
    transformOp := operators.NewTransformOperator()
    
    // Define custom transform function
    transformFunc := func(tuple string) []string {
        // Your custom logic here
        fields := operators.ParseFields(tuple, ",")
        if len(fields) >= 3 && fields[1] == "ERROR" {
            return []string{fields[0] + " - Critical: " + fields[2]}
        }
        return []string{} // Filter out non-error entries
    }
    
    // Execute transform
    transformOp.Transform(transformFunc)
}
```

### Filter Operator

Filter operators determine which tuples pass through based on custom criteria:

```go
package main

import (
    "flag"
    "mp4/internal/operators"
    "strings"
)

func main() {
    // Create filter operator
    filterOp := operators.NewFilterOperator()
    
    // Define custom filter function
    filterFunc := func(tuple string) bool {
        return strings.Contains(strings.ToLower(tuple), "warning")
    }
    
    // Execute filter
    filterOp.Filter(filterFunc)
}
```

### AggregateByKey Operator

AggregateByKey operators maintain state across multiple tuples:

```go
package main

import (
    "flag"
    "mp4/internal/operators"
    "strconv"
)

func main() {
    // Create aggregate operator
    aggOp := operators.NewAggregateOperator()
    
    // Define custom aggregate function
    aggregateFunc := func(key, value string, state interface{}) interface{} {
        current, _ := strconv.Atoi(value)
        if state == nil {
            return current
        }
        return state.(int) + current
    }
    
    // Execute aggregation, grouping by field 2
    aggOp.Aggregate(aggregateFunc, "2")
}
```

## Operator Library API

### Core Types

```go
// Transform function: takes tuple, returns 0 or more tuples
type TransformFunc func(tuple string) []string

// Filter function: takes tuple, returns true/false
type FilterFunc func(tuple string) bool

// Aggregate function: takes key, value, state; returns new state
type AggregateFunc func(key, value string, state interface{}) interface{}
```

### Helper Functions

```go
// Parse fields from delimited tuple
ParseFields(tuple, delimiter string) []string

// Join fields with delimiter
JoinFields(fields []string, delimiter string) string

// Extract specific field
ExtractField(tuple string, index int, delimiter string) string

// Type conversions
ToInt(s string) (int, error)
ToFloat(s string) (float64, error)

// String utilities
Contains(slice []string, value string) bool
MapString(slice []string, fn func(string) string) []string
FilterString(slice []string, predicate func(string) bool) []string
```

### Framework Classes

```go
// Transform operations
NewTransformOperator() *TransformOperator
Transform(transformFunc TransformFunc)

// Filter operations  
NewFilterOperator() *FilterOperator
Filter(filterFunc FilterFunc)

// Aggregate operations
NewAggregateOperator() *AggregateOperator
Aggregate(aggregateFunc AggregateFunc, stateKeyField string)
```

## Testing

Run the operator library tests:

```bash
go test ./internal/operators -v
```

## Benefits

- **Maximum Flexibility**: Users can implement any data processing logic
- **Type Safety**: Compile-time validation prevents runtime errors
- **Performance**: Native Go execution with minimal overhead
- **Extensibility**: Easy to add new operators without modifying core code
- **Demo Ready**: Perfect for Test 1 & Test 2 scenarios
- **Backward Compatible**: Existing grep/sed commands continue to work

## Files Structure

```
├── internal/operators/          # Core operator library
│   ├── types.go                 # Core interfaces and types
│   ├── helpers.go               # Utility functions
│   ├── frameworks.go            # Operator framework classes
│   └── operator_test.go         # Unit tests
├── cmd/operators/examples/      # Example operator implementations
│   ├── pattern_filter.go        # Pattern-based filtering
│   ├── field_extractor.go       # Field extraction
│   ├── count_aggregator.go      # Count aggregation
│   └── text_replacer.go         # Text replacement
├── examples/                    # Demo scenarios
│   ├── demo_test1.sh           # Filter & Count scenario
│   └── demo_test2.sh           # Filter & Transform scenario
└── README.md                   # This documentation
```

The RainStorm Operator Library enables powerful, flexible data processing while maintaining full compatibility with the existing RainStorm infrastructure.
