package sources

import (
	"context"
	"sync"

	"mp4/internal/common/types"
)

// SourceDataReader defines the interface for reading data from any source
type SourceDataReader interface {
	// Initialize prepares the reader (open files, connect to services, etc.)
	Initialize(ctx context.Context) error
	
	// ReadNext reads the next chunk of data and returns tuples
	// Should return io.EOF when no more data is available
	ReadNext(ctx context.Context) ([]*types.Tuple, error)
	
	// GetMetadata returns information about the data source
	GetMetadata() types.SourceMetadata
	
	// Close cleans up resources
	Close() error
}

// SourceReaderStats tracks statistics for source readers
type SourceReaderStats struct {
	mu           sync.RWMutex
	TotalRead    uint64
	TotalTuples  uint64
	Errors       uint64
	IsActive     bool
}

// IncrementRead increments the number of read operations
func (srs *SourceReaderStats) IncrementRead() {
	srs.mu.Lock()
	defer srs.mu.Unlock()
	srs.TotalRead++
}

// IncrementTuples increments the number of tuples processed
func (srs *SourceReaderStats) IncrementTuples(count int) {
	srs.mu.Lock()
	defer srs.mu.Unlock()
	srs.TotalTuples += uint64(count)
}

// IncrementErrors increments the error count
func (srs *SourceReaderStats) IncrementErrors() {
	srs.mu.Lock()
	defer srs.mu.Unlock()
	srs.Errors++
}

// SetActive sets the active status
func (srs *SourceReaderStats) SetActive(active bool) {
	srs.mu.Lock()
	defer srs.mu.Unlock()
	srs.IsActive = active
}

// GetStats returns a copy of the current statistics
func (srs *SourceReaderStats) GetStats() SourceReaderStats {
	srs.mu.RLock()
	defer srs.mu.RUnlock()
	return SourceReaderStats{
		TotalRead:   srs.TotalRead,
		TotalTuples: srs.TotalTuples,
		Errors:      srs.Errors,
		IsActive:    srs.IsActive,
	}
}

// SourceReaderConfig provides configuration for source readers
type SourceReaderConfig struct {
	ChunkSize   int
	BufferSize  int
	RetryCount  int
	RetryDelay  int
	InputRate   int // tuples per second (0 = unlimited)
}

// DefaultSourceReaderConfig returns sensible defaults
func DefaultSourceReaderConfig() SourceReaderConfig {
	return SourceReaderConfig{
		ChunkSize:  100,
		BufferSize: 1000,
		RetryCount: 3,
		RetryDelay: 1000, // milliseconds
		InputRate:  0,    // unlimited by default
	}
}
