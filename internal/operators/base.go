package operators

import (
	"encoding/binary"
	"encoding/gob"
	"io"
	"os"
	"google.golang.org/protobuf/proto"
	"mp4/internal/pb"
)

// ProcessFunc defines the interface for user functions
// Takes a simple Tuple and returns zero or more Tuples
type ProcessFunc func(Tuple) []Tuple

// BaseOperator handles all protobuf serialization/deserialization
// It provides the heavy lifting so users can focus on their business logic
type BaseOperator struct {
	processFunc ProcessFunc
}

// NewBaseOperator creates a new base operator
func NewBaseOperator() *BaseOperator {
	return &BaseOperator{}
}

// Run executes the user function with protobuf input and gob output handling
// This method implements the complete data flow:
// 1. Reads length-prefixed protobuf from stdin
// 2. Converts to simple Tuple for user function
// 3. Calls user function with simple Tuple
// 4. Converts results back to protobuf and encodes with gob to stdout
func (op *BaseOperator) Run(processFunc ProcessFunc) {
	op.processFunc = processFunc
	
	// Create gob encoder for stdout (matching current system)
	encoder := gob.NewEncoder(os.Stdout)
	
	for {
		// Read 4-byte length prefix (big-endian)
		lengthBytes := make([]byte, 4)
		_, err := io.ReadFull(os.Stdin, lengthBytes)
		if err != nil {
			if err == io.EOF {
				// End of input - normal termination
				break
			}
			// Error reading length prefix - exit
			return
		}
		
		// Convert to uint32
		length := binary.BigEndian.Uint32(lengthBytes)
		
		// Read the protobuf data
		data := make([]byte, length)
		_, err = io.ReadFull(os.Stdin, data)
		if err != nil {
			// Error reading protobuf data - exit
			return
		}
		
		// Unmarshal the tuple (protobuf input)
		protoTuple := &pb.Tuple{}
		if err := proto.Unmarshal(data, protoTuple); err != nil {
			// Invalid protobuf - skip this tuple
			continue
		}
		
		// Convert to simple Tuple for user function
		simpleTuple := Tuple{
			Key:   protoTuple.Key,
			Value: protoTuple.Value,
		}
		
		// Apply user function
		results := op.processFunc(simpleTuple)
		
		// Convert results back and emit (gob output - matching current system)
		for _, result := range results {
			outputTuple := &pb.Tuple{
				Key:          result.Key,
				Value:        result.Value,
				SourceTaskId: protoTuple.SourceTaskId,
				TupleId:      protoTuple.TupleId, // Preserve original tuple ID
			}
			
			// Use gob encoding for output (matching current system)
			if err := encoder.Encode(outputTuple); err != nil {
				// Failed to encode - skip this result
				continue
			}
		}
	}
}

// Run is a convenience function for simple usage
// This is the main entry point for users
func Run(processFunc ProcessFunc) {
	op := NewBaseOperator()
	op.Run(processFunc)
}
