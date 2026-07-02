package main

import "mp4/internal/operators"

// Identity operator using the new BaseOperator framework
// This demonstrates how much simpler operator development is now
func main() {
	// Define a simple identity function - just return the input tuple
	identity := func(tuple operators.Tuple) []operators.Tuple {
		// User just works with simple Key/Value strings
		return []operators.Tuple{tuple}
	}
	
	// One line to run the operator - all the heavy lifting is handled by BaseOperator
	operators.Run(identity)
}
