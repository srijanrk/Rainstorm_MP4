package sources

import (
	"bufio"
	"context"
	"fmt"
	"log"
	"os"
	"io"
	
	"mp4/internal/common/types"
)

// FileReader implements SourceDataReader for local files
type FileReader struct {
	*BaseSourceReader
	filePath string
	file     *os.File
	scanner  *bufio.Scanner
}

// NewFileReader creates a new file reader with optional delimiter
func NewFileReader(filePath string, delimiter string) *FileReader {
	return NewFileReaderWithConfig(filePath, delimiter, DefaultSourceReaderConfig())
}

// NewFileReaderWithConfig creates a new file reader with custom configuration
func NewFileReaderWithConfig(filePath string, delimiter string, config SourceReaderConfig) *FileReader {
	if delimiter == "" {
		delimiter = "\n"
	}
	
	reader := &FileReader{
		BaseSourceReader: NewBaseSourceReader(),
		filePath:         filePath,
	}
	reader.SetConfig(config)
	reader.BaseSourceReader.delimiter = delimiter
	return reader
}

// Initialize opens the file for reading
func (f *FileReader) Initialize(ctx context.Context) error {
	f.SetActive(true)
	f.IncrementStats(0, 0) // Just increment read count

	file, err := os.Open(f.filePath)
	if err != nil {
		f.IncrementStats(0, 1)
		return fmt.Errorf("failed to open file %s: %v", f.filePath, err)
	}

	f.file = file
	f.lineNumber = 0

	// Create a persistent bufio.Scanner for line-by-line reading
	f.scanner = bufio.NewScanner(file)

	log.Printf("[FileReader] Successfully opened %s", f.filePath)
	return nil
}

// ReadNext reads the next line of data (line-by-line)
// ReadNext reads the next line of data (line-by-line)
func (f *FileReader) ReadNext(ctx context.Context) ([]*types.Tuple, error) {
	if f.scanner == nil {
		return nil, fmt.Errorf("scanner not initialized")
	}

	if !f.scanner.Scan() {
		if err := f.scanner.Err(); err != nil {
			f.IncrementStats(0, 1)
			return nil, fmt.Errorf("error reading file: %v", err)
		}
		f.IncrementStats(0, 0)
		return nil, io.EOF
	}

	f.lineNumber++
	line := f.scanner.Text()
	key := fmt.Sprintf("%s:%d", f.filePath, f.lineNumber)
	tuple := &types.Tuple{
		Key:   key,
		Value: line,
	}

	f.IncrementStats(1, 0)
	f.ApplyRateLimit()

	return []*types.Tuple{tuple}, nil
}


// GetMetadata returns metadata about the file source
func (f *FileReader) GetMetadata() types.SourceMetadata {
	metadata := CreateDefaultMetadata("local_file", f.filePath)
	metadata.Properties["delimiter"] = f.delimiter
	metadata.Properties["format"] = "text"
	return metadata
}

// Close closes the file
func (f *FileReader) Close() error {
	f.SetActive(false)

	if f.file != nil {
		err := f.file.Close()
		if err != nil {
			f.IncrementStats(0, 1)
			return err
		}
		f.file = nil
		f.scanner = nil
	}

	log.Printf("[FileReader] Closed file %s", f.filePath)
	return nil
}

// GetFilePath returns the file path
func (f *FileReader) GetFilePath() string {
	return f.filePath
}
