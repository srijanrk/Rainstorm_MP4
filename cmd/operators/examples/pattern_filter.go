package main

import (
	"flag"
	"strings"

	"mp4/internal/operators"
)

var (
	pattern        = flag.String("pattern", "", "Pattern to filter for")
	caseSensitive  = flag.Bool("case_sensitive", false, "Whether pattern matching is case sensitive")
)

func main() {
	flag.Parse()

	if *pattern == "" {
		panic("pattern flag is required")
	}

	// Define filter function - much simpler than before!
	filterFunc := func(tuple operators.Tuple) []operators.Tuple {
		// User just works with simple string Value
		if *caseSensitive {
			return boolToTuples(strings.Contains(tuple.Value, *pattern), tuple)
		}
		return boolToTuples(strings.Contains(
			strings.ToLower(tuple.Value), 
			strings.ToLower(*pattern),
		), tuple)
	}
	
	// One line to run - BaseOperator handles all the protobuf/gob complexity
	operators.Run(filterFunc)
}

// Helper function to convert boolean result to tuple slice
// This pattern makes filters very clean
func boolToTuples(condition bool, tuple operators.Tuple) []operators.Tuple {
	if condition {
		return []operators.Tuple{tuple}
	}
	return []operators.Tuple{}
}
