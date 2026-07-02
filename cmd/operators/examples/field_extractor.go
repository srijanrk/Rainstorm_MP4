// field_extractor.go - Generalized operator to extract first N fields
package main

import (
	"flag"
	"mp4/internal/operators"
	"strings"
)

var (
	numFields = flag.Int("fields", 3, "Number of fields to extract (starting from field 1)")
	delimiter = flag.String("delimiter", ",", "Field delimiter")
)

func main() {
	flag.Parse()

	// Transform function - extracts first N fields
	transformFunc := func(tuple operators.Tuple) []operators.Tuple {
		fields := strings.Split(tuple.Value, *delimiter)

		// Extract first N fields (or fewer if not available)
		var resultFields []string
		for i := 0; i < *numFields && i < len(fields); i++ {
			resultFields = append(resultFields, fields[i])
		}

		if len(resultFields) > 0 {
			return []operators.Tuple{
				{
					Key:   tuple.Key,
					Value: strings.Join(resultFields, *delimiter),
				},
			}
		}
		return []operators.Tuple{}
	}

	operators.Run(transformFunc)
}
