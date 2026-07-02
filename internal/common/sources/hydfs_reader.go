package sources

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"mp4/internal/common/types"
	"mp4/internal/hydfs"
)

// HyDFSSourceReader implements SourceDataReader for HyDFS files
type HyDFSSourceReader struct {
	*BaseSourceReader
	hydfsPath  string
	localPath  string
	fileReader *FileReader
	downloaded bool
}

// NewHyDFSSourceReader creates a new HyDFS source reader
func NewHyDFSSourceReader(hydfsPath string) *HyDFSSourceReader {
	return NewHyDFSSourceReaderWithConfig(hydfsPath, DefaultSourceReaderConfig())
}

// NewHyDFSSourceReaderWithConfig creates a new HyDFS source reader with custom configuration
func NewHyDFSSourceReaderWithConfig(hydfsPath string, config SourceReaderConfig) *HyDFSSourceReader {
	// Extract filename from HyDFS path for local temp file
	fileName := filepath.Base(hydfsPath)
	if fileName == "." || fileName == "/" {
		fileName = "hydfs_file_" + fmt.Sprintf("%d", time.Now().Unix())
	}

	// Create local path in temp directory
	localPath := fmt.Sprintf("/tmp/hydfs_%s_%d", fileName, time.Now().Unix())

	return &HyDFSSourceReader{
		BaseSourceReader: NewBaseSourceReader(),
		hydfsPath:        hydfsPath,
		localPath:        localPath,
		downloaded:       false,
	}
}

// Initialize downloads the file from HyDFS and prepares for reading
func (h *HyDFSSourceReader) Initialize(ctx context.Context) error {
	h.SetActive(true)
	h.IncrementStats(0, 0) // Increment read count

	// Get the HyDFS client
	client := hydfs.GetHyDFSClient()

	// Download the file from HyDFS to local
	log.Printf("[HyDFSSourceReader] Downloading %s from HyDFS to %s", h.hydfsPath, h.localPath)

	if err := client.Get(ctx, h.hydfsPath, h.localPath); err != nil {
		h.IncrementStats(0, 1)
		return fmt.Errorf("failed to download file from HyDFS: %v", err)
	}

	h.downloaded = true
	log.Printf("[HyDFSSourceReader] Successfully downloaded %s to %s", h.hydfsPath, h.localPath)

	// Create a file reader for the downloaded local file
	h.fileReader = NewFileReaderWithConfig(h.localPath, "\n", h.GetConfig())
	if h.fileReader == nil {
		h.IncrementStats(0, 1)
		return fmt.Errorf("failed to create file reader for downloaded file")
	}

	// Initialize the file reader
	if err := h.fileReader.Initialize(ctx); err != nil {
		h.IncrementStats(0, 1)
		return fmt.Errorf("failed to initialize file reader: %v", err)
	}

	return nil
}

// ReadNext reads the next line of data from the downloaded file
func (h *HyDFSSourceReader) ReadNext(ctx context.Context) ([]*types.Tuple, error) {
	if !h.downloaded {
		return nil, fmt.Errorf("file not downloaded yet")
	}

	if h.fileReader == nil {
		return nil, fmt.Errorf("file reader not initialized")
	}

	// Delegate to the file reader
	tuples, err := h.fileReader.ReadNext(ctx)
	if err != nil {
		h.IncrementStats(0, 1)
		return nil, err
	}

	// Update statistics
	if len(tuples) > 0 {
		h.IncrementStats(len(tuples), 0)
	}

	return tuples, nil
}

// GetMetadata returns metadata about the HyDFS source
func (h *HyDFSSourceReader) GetMetadata() types.SourceMetadata {
	metadata := CreateDefaultMetadata("hydfs", h.hydfsPath)
	metadata.Properties["delimiter"] = "\n"
	metadata.Properties["format"] = "text"
	metadata.Properties["local_path"] = h.localPath
	return metadata
}

// Close cleans up resources and removes the temporary file
func (h *HyDFSSourceReader) Close() error {
	h.SetActive(false)

	// Close the file reader if it exists
	if h.fileReader != nil {
		if err := h.fileReader.Close(); err != nil {
			h.IncrementStats(0, 1)
			// Continue with cleanup even if file reader close fails
		}
		h.fileReader = nil
	}

	// Remove the temporary local file if it was downloaded
	if h.downloaded && h.localPath != "" {
		if err := os.Remove(h.localPath); err != nil {
			h.IncrementStats(0, 1)
			log.Printf("[HyDFSSourceReader] Warning: Failed to remove temporary file %s: %v", h.localPath, err)
		} else {
			log.Printf("[HyDFSSourceReader] Cleaned up temporary file %s", h.localPath)
		}
	}

	return nil
}

// GetHyDFSPath returns the HyDFS file path
func (h *HyDFSSourceReader) GetHyDFSPath() string {
	return h.hydfsPath
}

// GetLocalPath returns the local file path (for debugging/testing)
func (h *HyDFSSourceReader) GetLocalPath() string {
	return h.localPath
}
