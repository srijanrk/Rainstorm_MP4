package sources

// Add missing logging and zap imports
import (
	"bufio"
	"fmt"
	"io"
	"strings"
	"time"

	"go.uber.org/zap"
	"mp4/internal/common/logging"
	"mp4/internal/common/types"
)

// BaseSourceReader provides common functionality for all source readers
type BaseSourceReader struct {
	stats      SourceReaderStats
	config     SourceReaderConfig
	lineNumber int
	delimiter  string
}

// NewBaseSourceReader creates a new base source reader
func NewBaseSourceReader() *BaseSourceReader {
	return &BaseSourceReader{
		delimiter: "\n",
	}
}

// SetConfig updates the reader configuration
func (b *BaseSourceReader) SetConfig(config SourceReaderConfig) {
	b.config = config
}

// GetConfig returns the current configuration
func (b *BaseSourceReader) GetConfig() SourceReaderConfig {
	return b.config
}

// GetStats returns reader statistics
func (b *BaseSourceReader) GetStats() SourceReaderStats {
	return b.stats.GetStats()
}

// IncrementStats updates statistics
func (b *BaseSourceReader) IncrementStats(tuples int, errors int) {
	if tuples > 0 {
		b.stats.IncrementTuples(tuples)
	}
	if errors > 0 {
		b.stats.IncrementErrors()
	}
}

// SetActive sets the active status
func (b *BaseSourceReader) SetActive(active bool) {
	b.stats.SetActive(active)
}

// ApplyRateLimit implements sleep-based rate limiting
func (b *BaseSourceReader) ApplyRateLimit() {
	if b.config.InputRate <= 0 {
		return // No rate limiting
	}

	// Calculate sleep time between tuples: sleep_time = 1.0 / input_rate
	sleepTime := time.Second / time.Duration(b.config.InputRate)
	time.Sleep(sleepTime)
}

// ScanByDelimiter returns a split function for bufio.Scanner
func ScanByDelimiter(delimiter string) func(data []byte, atEOF bool) (advance int, token []byte, err error) {
	return func(data []byte, atEOF bool) (advance int, token []byte, err error) {
		if atEOF && len(data) == 0 {
			return 0, nil, nil
		}

		if i := strings.Index(string(data), delimiter); i >= 0 {
			return i + len(delimiter), data[0:i], nil
		}

		if atEOF {
			return len(data), data, nil
		}

		return 0, nil, nil
	}
}

// ReadLineByLine reads a single line and returns one tuple
// This implementation uses bufio.Reader to avoid Scanner's 64KiB token limit
// ReadLineByLine reads a single line and returns one tuple
// Supports both Unix (\n) and Windows (\r\n) line endings, with detailed logging
func (b *BaseSourceReader) ReadLineByLine(reader *bufio.Reader, sourcePath string) ([]*types.Tuple, error) {
	line, err := reader.ReadString('\n')
	if err != nil {
		if err == io.EOF {
			logging.GetLogger().With(zap.String("component", "source-reader")).Info("EOF reached",
				zap.String("source_path", sourcePath),
				zap.Int("lines_read", b.lineNumber))
			b.stats.IncrementTuples(0)
			return nil, io.EOF
		}
		logging.GetLogger().With(zap.String("component", "source-reader")).Error("Error reading line",
			zap.String("source_path", sourcePath),
			zap.Int("lines_read", b.lineNumber),
			zap.Error(err))
		b.stats.IncrementErrors()
		return nil, fmt.Errorf("error reading file: %v", err)
	}

	// Trim both \r\n and \n endings for cross-platform compatibility
	trimmed := strings.TrimRight(line, "\r\n")

	// logging.GetLogger().With(zap.String("component", "source-reader")).Debug("Read line",
	//     zap.String("source_path", sourcePath),
	//     zap.Int("line_number", b.lineNumber+1),
	//     zap.Int("line_length", len(trimmed)),
	//     zap.String("line_preview", func() string {
	//         if len(trimmed) > 80 {
	//             return trimmed[:80] + "..."
	//         }
	//         return trimmed
	//     }()))

	b.lineNumber++
	key := fmt.Sprintf("%s:%d", sourcePath, b.lineNumber)
	tuple := &types.Tuple{
		Key:   key,
		Value: trimmed,
	}

	b.stats.IncrementTuples(1)

	return []*types.Tuple{tuple}, nil
}

// ReadCustomDelimiter reads using a custom delimiter and returns one tuple
func (b *BaseSourceReader) ReadCustomDelimiter(scanner *bufio.Scanner, sourcePath string) ([]*types.Tuple, error) {
	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			b.stats.IncrementErrors()
			return nil, fmt.Errorf("error reading file: %v", err)
		}
		b.stats.IncrementTuples(0)
		return nil, io.EOF
	}

	b.lineNumber++
	chunk := scanner.Text()

	key := fmt.Sprintf("%s:%d", sourcePath, b.lineNumber)
	tuple := &types.Tuple{
		Key:   key,
		Value: chunk,
	}

	b.stats.IncrementTuples(1)

	return []*types.Tuple{tuple}, nil
}

// CreateDefaultMetadata creates standard metadata for a source
func CreateDefaultMetadata(sourceType, sourcePath string) types.SourceMetadata {
	return types.SourceMetadata{
		SourceType: sourceType,
		SourcePath: sourcePath,
		ChunkSize:  1, // Always 1 for line-by-line
		Properties: map[string]string{
			"delimiter": "\n",
		},
	}
}
