// count_by_column.go - Generalized operator to count by a specified column
package main

import (
	"flag"
	"fmt"
	"mp4/internal/operators"
	"strings"
)

var (
	columnIndex = flag.Int("column", 0, "Column index to group by (0-indexed)")
	delimiter   = flag.String("delimiter", ",", "Field delimiter")
)

func main() {
	flag.Parse()

	// State maintained in closure for counting
	counts := make(map[string]int)

	// Aggregate function - groups by specified column and counts
	aggregateFunc := func(tuple operators.Tuple) []operators.Tuple {
		fields := strings.Split(tuple.Value, *delimiter)

		// Handle missing data and column index bounds
		var key string
		if *columnIndex < 0 || *columnIndex >= len(fields) {
			key = "" // Missing data treated as empty string key
		} else {
			key = fields[*columnIndex]
			// Treat single space as separate key
			if key == " " {
				key = " " // Keep as space
			}
		}

		counts[key]++

		// Output current count for this key
		return []operators.Tuple{
			{
				Key:   key,
				Value: fmt.Sprintf("%d", counts[key]),
			},
		}
	}

	operators.Run(aggregateFunc)
}
