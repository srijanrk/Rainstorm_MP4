# Mock HyDFS Implementation

This directory contains a mock implementation of HyDFS that uses local files instead of a real HyDFS cluster.

## Overview

The mock HyDFS provides the same API as the real HyDFS but stores files in a local `.mock_hydfs/` directory structure.

## Components

### Mock Executable (`cmd/hydfs-mock/`)
- **`main.go`**: Main executable that supports both `-cmd` flag and direct command formats
- **`commands/commands.go`**: Implements the actual file operations using local filesystem

### Updated Client (`internal/hydfs/client.go`)
- Modified to use `hydfs-mock` instead of `hydfs` executable
- All existing Go client code automatically uses the mock

## Usage

### Direct Command Line Usage
```bash
# Create a file in mock HyDFS
hydfs-mock create /local/file.txt /hydfs/file.txt

# Get a file from mock HyDFS
hydfs-mock get /hydfs/file.txt /local/file.txt

# Append to a file in mock HyDFS
hydfs-mock append /local/more.txt /hydfs/file.txt

# Check if file exists
hydfs-mock exists /hydfs/file.txt

# Alternative format (with -cmd flag)
hydfs-mock -cmd create /local/file.txt /hydfs/file.txt
```

### Go Client Integration
```go
// All existing code automatically uses mock HyDFS
client := hydfs.GetHyDFSClient()
client.Create(ctx, "/local/file.txt", "/hydfs/file.txt")
client.Get(ctx, "/hydfs/file.txt", "/local/output.txt")
client.Append(ctx, "/local/more.txt", "/hydfs/file.txt")
```

### Example Operators
```bash
# Read from mock HyDFS
cd cmd/operators/examples
go run hydfs_reader.go -hydfs_path /test/file.txt

# Write to mock HyDFS
echo "Hello" | ./hydfs_writer -hydfs_path /test/output.txt -mode append
```

## Directory Structure

The mock creates a `.mock_hydfs/` directory in the current working directory with simple flat file storage:

```
.mock_hydfs/
├── data.txt
├── myfile.txt
└── root
```

HyDFS paths use only the filename:
- `/test/file.txt` → `file.txt`
- `/user/data.txt` → `data.txt`
- `/path/to/myfile.txt` → `myfile.txt`
- `/` → `root`

This matches how actual HyDFS works - it's a flat file system with no directory support, and files are stored by their simple names.

## Features

✅ **Same API**: All existing HyDFS client code works without changes  
✅ **Local Storage**: Uses filesystem instead of network calls  
✅ **Fast Performance**: Local file operations are much faster  
✅ **Easy Testing**: Can inspect mock files directly  
✅ **Debugging Friendly**: Full visibility into stored files  
✅ **Backward Compatible**: Supports both old and new command formats  

## Testing

The mock has been tested with:
- ✅ Create, get, append, exists commands
- ✅ Go client integration
- ✅ Example operators (hydfs_reader, hydfs_writer)
- ✅ Directory structure and file management
- ✅ Error handling and edge cases

## Integration

Simply ensure the `hydfs-mock` executable is in your PATH, and all existing HyDFS client code will automatically use the mock implementation.
