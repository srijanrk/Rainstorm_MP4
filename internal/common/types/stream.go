package types

// SourceMetadata contains information about the data source
type SourceMetadata struct {
	SourceType    string            // e.g., "hydfs", "local_file", "kafka"
	SourcePath    string            // e.g., "/path/to/file" or "kafka://topic"
	TotalSize     int64             // estimated total size if available
	ChunkSize     int               // preferred chunk size for reading
	Properties    map[string]string // additional properties
}

// Tuple represents a key-value pair in the stream
type Tuple struct {
	Key   string
	Value string
}
