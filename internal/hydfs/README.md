# HyDFS Driver

A simple, functional HyDFS client library for the RainStorm stream processing framework.

## Overview

The HyDFS driver provides three main components:

1. **HyDFS Client** - Core file operations (create, get, append, exists)
2. **HyDFS Source Reader** - Stream processing input from HyDFS files
3. **HyDFS Sink** - Stream processing output to HyDFS files

## Architecture

```
┌─────────────────┐    ┌──────────────────┐    ┌─────────────────┐
│   Stream App    │    │   HyDFS Driver   │    │     HyDFS       │
│                 │    │                  │    │  (Executable)   │
│ ┌─────────────┐ │    │ ┌──────────────┐ │    │                 │
│ │Source Reader│ │◄──►│ │HyDFS Client  │ │◄──►│  hydfs create   │
│ └─────────────┘ │    │ └──────────────┘ │    │  hydfs get      │
│                 │    │                  │    │  hydfs append   │
│ ┌─────────────┐ │    │ ┌──────────────┐ │    │                 │
│ │   Sink      │ │◄──►│ │HyDFS Sink    │ │    │                 │
│ └─────────────┘ │    │ └──────────────┘ │    │                 │
└─────────────────┘    └──────────────────┘    └─────────────────┘
```

## Usage

### Basic HyDFS Operations

```go
import "mp4/internal/hydfs"

// Get the singleton client
client := hydfs.GetHyDFSClient()

// Create a new file (fails if exists)
err := client.Create(ctx, "/local/file.txt", "hydfs_file.txt")

// Get a file from HyDFS
err := client.Get(ctx, "hydfs_file.txt", "/local/copy.txt")

// Append to existing file
err := client.Append(ctx, "/local/addition.txt", "hydfs_file.txt")

// Check if file exists
exists, err := client.Exists(ctx, "hydfs_file.txt")
```

### Stream Processing Integration

#### Source Reader (Input)
```go
// Create a source reader for HyDFS files
reader := hydfs.NewHyDFSSourceReader("hydfs_file.txt")
err := reader.Initialize(ctx)

// Read data in streaming fashion
tuples, err := reader.ReadNext(ctx)
for _, tuple := range tuples {
    fmt.Printf("Line %s: %s\n", tuple.Key, tuple.Value)
}
```

#### Sink (Output)
```go
// Create a sink for HyDFS output
sink := hydfs.NewHyDFSSink("output_file.txt")

// Write data immediately (no buffering)
err := sink.WriteTuple(ctx, "some data line")
err := sink.WriteTuple(ctx, "another data line")

// Clean up
sink.Close(ctx)
```

### Worker Integration

The worker automatically handles HyDFS output when it sees endpoints with `hydfs://` prefix:

```go
// In worker code, this is handled automatically:
endpoint := &pb.TaskEndpoint{
    Address: "hydfs://output_file.txt",
}
// The worker will use the HyDFS sink to write tuples
```

### Leader Integration

The leader automatically creates HyDFS source readers for input:

```go
// In leader code, this is handled automatically:
sourcePath := "hydfs://input_file.txt"
// The leader will create a HyDFS source reader
```

## Example Operators

### HyDFS Reader Operator
```bash
# Download and display a file from HyDFS
./hydfs_reader --hydfs_path=myfile.txt --local_path=/tmp/myfile.txt

# Or just download (will use default local path)
./hydfs_reader --hydfs_path=myfile.txt
```

### HyDFS Writer Operator
```bash
# Create a new file in HyDFS from local file
./hydfs_writer --mode=create --hydfs_path=newfile.txt --local_path=/tmp/local.txt

# Append data from stdin to existing file
echo -e "line1\nline2\nline3" | ./hydfs_writer --mode=append --hydfs_path/existing.txt
```

## Configuration

### Default Configuration
- HyDFS executable: `hydfs` (from PATH)
- Timeout: 30 seconds

### Custom Configuration
```go
config := hydfs.Config{
    ExecutablePath: "/usr/local/bin/hydfs",
    Timeout:        60, // seconds
}
hydfs.ConfigureHyDFSClient(config)
```

## Error Handling

The HyDFS driver provides clear error messages for common scenarios:

- **File not found**: When trying to get a non-existent file
- **File exists**: When trying to create a file that already exists
- **Permission denied**: When HyDFS operations fail due to permissions
- **Network timeout**: When HyDFS operations take too long

## Implementation Details

### Singleton Pattern
- One HyDFS client per machine
- Thread-safe lazy initialization
- Easy to test with `SetHyDFSClient()`

### Temporary Files
- Uses `/tmp/` for temporary files during operations
- Automatically cleaned up after operations
- Safe file naming to avoid conflicts

### No Buffering
- Each operation is immediate
- No batching or caching
- Simple and predictable behavior

## Testing

The HyDFS driver is designed for easy testing:

```go
// Mock the client for testing
mockClient := &MockHyDFSClient{}
hydfs.SetHyDFSClient(mockClient)

// Test your code
// ...

// Restore original client
hydfs.SetHyDFSClient(hydfs.GetHyDFSClient())
```

## Future Enhancements

The architecture supports easy migration to other HyDFS implementations:

- **RPC-based HyDFS**: Replace CLI calls with gRPC
- **HTTP API**: Replace CLI calls with HTTP requests
- **Cloud storage**: Replace with S3/GCS operations

Just implement the `HyDFSClient` interface with your preferred backend.
