package collectors

import (
	"log"
	"sort"
)

// HashRouter implements hash-based partitioning with sorted task lists
type HashRouter struct{}

// Route implements hash-based partitioning for tuple distribution
// Uses sorted task lists to ensure deterministic partitioning
func (hr *HashRouter) Route(taskID string, tuple string, logicalTasks []string) []string {
	if len(logicalTasks) == 0 {
		return nil
	}

	// Sort task list to ensure deterministic partitioning
	// This ensures the same key always maps to the same task
	sortedTasks := make([]string, len(logicalTasks))
	copy(sortedTasks, logicalTasks)
	sort.Strings(sortedTasks)

	// Extract key for partitioning
	key := extractKeyFromTuple(tuple)
	if key == "" {
		log.Printf("[HashRouter] Invalid tuple format for task %s, using first target", taskID)
		return []string{sortedTasks[0]}
	}

	// Hash-based partitioning: send to specific task based on key hash
	targetIndex := hashStringToIndex(key, len(sortedTasks))

	// Ensure targetIndex is within bounds
	if targetIndex >= len(sortedTasks) {
		targetIndex = 0
	}

	return []string{sortedTasks[targetIndex]}
}

// extractKeyFromTuple extracts the key from a tuple string
func extractKeyFromTuple(tuple string) string {
	if tuple == "" {
		return ""
	}

	// Handle different tuple formats
	if parts := splitByDelimiter(tuple, "\t"); len(parts) > 0 && parts[0] != "" {
		return parts[0]
	}

	if parts := splitByDelimiter(tuple, ","); len(parts) > 0 && parts[0] != "" {
		return parts[0]
	}

	// Fallback: treat entire string as key
	return tuple
}

// splitByDelimiter splits string by delimiter and returns non-empty parts
func splitByDelimiter(s, delimiter string) []string {
	parts := make([]string, 0)
	current := ""

	for i := 0; i < len(s); i++ {
		if i <= len(s)-len(delimiter) && s[i:i+len(delimiter)] == delimiter {
			if current != "" {
				parts = append(parts, current)
			}
			current = ""
			i += len(delimiter) - 1
		} else {
			current += string(s[i])
		}
	}

	if current != "" {
		parts = append(parts, current)
	}

	return parts
}

// hashStringToIndex computes a hash of the string and maps it to an index
func hashStringToIndex(s string, numBuckets int) int {
	if numBuckets <= 0 {
		return 0
	}

	// Simple hash function: sum of ASCII values
	hash := 0
	for _, char := range s {
		hash += int(char)
	}

	// Modulo to get bucket index
	return hash % numBuckets
}

// DefaultRouter returns a default hash-based router
func DefaultRouter() Router {
	return &HashRouter{}
}
