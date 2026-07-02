package main

import (
	"strings"

	"mp4/internal/operators"
)

// WordCount demonstrates how aggregations work with the new BaseOperator
// This shows stateful processing using closure variables
func main() {
	// State is maintained in closure variables
	// This is much simpler than the old AggregateOperator
	wordCounts := make(map[string]int)

	// Define aggregation function
	aggregateFunc := func(tuple operators.Tuple) []operators.Tuple {
		// Split the input into words
		words := strings.Fields(strings.ToLower(tuple.Value))
		
		// Count each word
		for _, word := range words {
			// Clean up the word (remove punctuation)
			word = strings.TrimFunc(word, func(r rune) bool {
				return !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'))
			})
			
			if word != "" {
				wordCounts[word]++
			}
		}
		
		// Return current state for each word in this tuple
		// In a real aggregation, you might return only when reaching a threshold
		var results []operators.Tuple
		for _, word := range words {
			word = strings.TrimFunc(word, func(r rune) bool {
				return !((r >= 'a' && r <= 'z') || (r >= '0' && r <= '9'))
			})
			
			if word != "" {
				results = append(results, operators.Tuple{
					Key:   word,
					Value: string(rune(wordCounts[word])), // Convert count to string
				})
			}
		}
		
		return results
	}

	// One line to run - BaseOperator handles all the complexity
	operators.Run(aggregateFunc)
}
