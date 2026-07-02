package types

import (
	"sync"
	"testing"
)

// TestGenerateTupleIDUniqueness tests that generated tuple IDs are unique
func TestGenerateTupleIDUniqueness(t *testing.T) {
	// Generate a large number of tuple IDs and check for duplicates
	idSet := make(map[int64]bool)
	numIDs := 10000

	for i := 0; i < numIDs; i++ {
		id := GenerateTupleID()

		if idSet[id] {
			t.Errorf("Duplicate tuple ID generated: %d", id)
		}

		idSet[id] = true
	}

	// Verify we got the expected number of unique IDs
	if len(idSet) != numIDs {
		t.Errorf("Expected %d unique IDs, got %d", numIDs, len(idSet))
	}
}

// TestGenerateTupleIDConcurrency tests that tuple ID generation is thread-safe
func TestGenerateTupleIDConcurrency(t *testing.T) {
	// Test concurrent generation from multiple goroutines
	idSet := make(map[int64]bool)
	var mu sync.Mutex
	var wg sync.WaitGroup

	numGoroutines := 100
	idsPerGoroutine := 100
	totalIDs := numGoroutines * idsPerGoroutine

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < idsPerGoroutine; j++ {
				id := GenerateTupleID()

				mu.Lock()
				if idSet[id] {
					t.Errorf("Duplicate tuple ID generated in concurrent test: %d", id)
				}
				idSet[id] = true
				mu.Unlock()
			}
		}()
	}

	wg.Wait()

	// Verify we got the expected number of unique IDs
	if len(idSet) != totalIDs {
		t.Errorf("Expected %d unique IDs in concurrent test, got %d", totalIDs, len(idSet))
	}
}

// TestGenerateTupleIDRange tests that tuple IDs are within int64 range
func TestGenerateTupleIDRange(t *testing.T) {
	for i := 0; i < 1000; i++ {
		id := GenerateTupleID()

		// Verify it's a valid int64
		if id != int64(uint64(id)) {
			t.Errorf("Tuple ID %d is not a valid int64", id)
		}
	}
}
