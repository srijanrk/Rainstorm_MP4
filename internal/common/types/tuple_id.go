package types

import (
	"fmt"
	"sync"
	"time"

	"github.com/google/uuid"
)

var (
	tupleIDMutex sync.Mutex
	tupleCounter int64
	sourceID     string
)

func init() {
	// Generate unique source ID for this process
	hostname := "rainstorm" // Use a default since os package isn't available
	sourceID = GenerateSourceID(hostname)
}

// GenerateSourceID creates a unique identifier for this process
func GenerateSourceID(hostname string) string {
	return fmt.Sprintf("%s-%d", hostname, time.Now().UnixNano())
}

// GenerateTupleID generates a globally unique tuple ID using UUID v4
// Compressed to 64 bits using FNV hash for excellent collision resistance
func GenerateTupleID() int64 {
	// Generate UUID v4 (128 bits of randomness)
	u := uuid.New()

	// Compress to 64 bits using FNV-1a hash
	// FNV-1a provides excellent distribution and is fast
	return int64(fnv64a(u[:]))
}

// fnv64a computes FNV-1a hash of the given byte slice
// FNV-1a is faster and has better distribution than FNV-1
func fnv64a(data []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)

	hash := uint64(offset64)
	for _, b := range data {
		hash ^= uint64(b)
		hash *= prime64
	}
	return hash
}

// GenerateGlobalTupleID creates a globally unique tuple ID (deprecated)
// This function is kept for backward compatibility but now uses the same UUID-based approach
func GenerateGlobalTupleID() string {
	return fmt.Sprintf("%s-%d", sourceID, GenerateTupleID())
}

// GenerateTupleIDForSource creates a tuple ID with the given source (deprecated)
// This function is kept for backward compatibility but now uses the same UUID-based approach
func GenerateTupleIDForSource(sourceID string) int64 {
	return GenerateTupleID()
}
