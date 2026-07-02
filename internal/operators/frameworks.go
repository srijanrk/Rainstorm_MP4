package operators

import (
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"google.golang.org/protobuf/proto"
	"mp4/internal/pb"
	"mp4/internal/common/types"
)

// init registers the pb.Tuple type with gob to avoid duplicate type errors
func init() {
	gob.Register(&pb.Tuple{})
}

// TransformOperator provides framework for transform operations
type TransformOperator struct {
	transformFunc TransformFunc
	config        OperatorConfig
}

// NewTransformOperator creates a new transform operator
func NewTransformOperator() *TransformOperator {
	return &TransformOperator{
		config: OperatorConfig{
			Type:        TYPE_TRANSFORM,
			Name:        "transform",
			Description: "Transform operator framework",
		},
	}
}

// Transform executes the transform function on input from stdin
func (op *TransformOperator) Transform(transformFunc TransformFunc) {
	op.transformFunc = transformFunc
	
	// Create gob encoder for stdout
	encoder := gob.NewEncoder(os.Stdout)
	
	for {
		// Read 4-byte length prefix (big-endian)
		lengthBytes := make([]byte, 4)
		_, err := io.ReadFull(os.Stdin, lengthBytes)
		if err != nil {
			if err == io.EOF {
				// End of input
				break
			}
			fmt.Fprintf(os.Stderr, "Error reading length prefix: %v\n", err)
			break
		}
		
		// Convert to uint32
		length := binary.BigEndian.Uint32(lengthBytes)
		
		// Read the protobuf data
		data := make([]byte, length)
		_, err = io.ReadFull(os.Stdin, data)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error reading protobuf data: %v\n", err)
			break
		}
		
		// Unmarshal the tuple
		tuple := &pb.Tuple{}
		if err := proto.Unmarshal(data, tuple); err != nil {
			fmt.Fprintf(os.Stderr, "Error unmarshaling tuple: %v\n", err)
			continue
		}
		
		// Apply transform function to the tuple value
		output := op.transformFunc(tuple.Value)
		for _, result := range output {
			if result != "" {
				// Create gob-encoded tuple
protoTuple := &pb.Tuple{
Key:          tuple.Key, // Preserve the original key
Value:        result,
SourceTaskId: op.config.Name,
TupleId:      types.GenerateTupleID(),
}
				
				if err := encoder.Encode(protoTuple); err != nil {
					fmt.Fprintf(os.Stderr, "ERROR: Failed to encode tuple: %v\n", err)
					continue
				}
			}
		}
	}
}

// FilterOperator provides framework for filter operations
type FilterOperator struct {
	filterFunc FilterFunc
	config     OperatorConfig
}

// NewFilterOperator creates a new filter operator
func NewFilterOperator() *FilterOperator {
	return &FilterOperator{
		config: OperatorConfig{
			Type:        TYPE_FILTER,
			Name:        "filter",
			Description: "Filter operator framework",
		},
	}
}

// Filter executes the filter function on input from stdin
func (op *FilterOperator) Filter(filterFunc FilterFunc) {
	op.filterFunc = filterFunc
	
	// Create gob encoder for stdout
	encoder := gob.NewEncoder(os.Stdout)
	
	for {
		// Read 4-byte length prefix (big-endian)
		lengthBytes := make([]byte, 4)
		_, err := io.ReadFull(os.Stdin, lengthBytes)
		if err != nil {
			if err == io.EOF {
				// End of input
				break
			}
			fmt.Fprintf(os.Stderr, "Error reading length prefix: %v\n", err)
			break
		}
		
		// Convert to uint32
		length := binary.BigEndian.Uint32(lengthBytes)
		
		// Read the protobuf data
		data := make([]byte, length)
		_, err = io.ReadFull(os.Stdin, data)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error reading protobuf data: %v\n", err)
			break
		}
		
		// Unmarshal the tuple
		tuple := &pb.Tuple{}
		if err := proto.Unmarshal(data, tuple); err != nil {
			fmt.Fprintf(os.Stderr, "Error unmarshaling tuple: %v\n", err)
			continue
		}
		
		// Apply filter function to the tuple value
		if op.filterFunc(tuple.Value) {
			// Create gob-encoded tuple for matching values
			protoTuple := &pb.Tuple{
				Key:          tuple.Key, // Preserve the original key
				Value:        tuple.Value,
				SourceTaskId: op.config.Name,
				TupleId:      tuple.TupleId, // Preserve the original tuple ID
			}
			
			if err := encoder.Encode(protoTuple); err != nil {
				fmt.Fprintf(os.Stderr, "ERROR: Failed to encode tuple: %v\n", err)
				continue
			}
		}
	}
}

// AggregateOperator provides framework for aggregate operations
type AggregateOperator struct {
	aggregateFunc AggregateFunc
	stateKeyField string
	state         map[string]interface{}
	mutex         sync.RWMutex
	config        OperatorConfig
}

// NewAggregateOperator creates a new aggregate operator
func NewAggregateOperator() *AggregateOperator {
	return &AggregateOperator{
		state: make(map[string]interface{}),
		config: OperatorConfig{
			Type:        TYPE_AGGREGATE,
			Name:        "aggregate",
			Description: "Aggregate operator framework",
		},
	}
}

// Aggregate executes the aggregate function on input from stdin
func (op *AggregateOperator) Aggregate(aggregateFunc AggregateFunc, stateKeyField string) {
	op.aggregateFunc = aggregateFunc
	op.stateKeyField = stateKeyField
	
	// Create gob encoder for stdout
	encoder := gob.NewEncoder(os.Stdout)
	
	for {
		// Read 4-byte length prefix (big-endian)
		lengthBytes := make([]byte, 4)
		_, err := io.ReadFull(os.Stdin, lengthBytes)
		if err != nil {
			if err == io.EOF {
				// End of input
				break
			}
			fmt.Fprintf(os.Stderr, "Error reading length prefix: %v\n", err)
			break
		}
		
		// Convert to uint32
		length := binary.BigEndian.Uint32(lengthBytes)
		
		// Read the protobuf data
		data := make([]byte, length)
		_, err = io.ReadFull(os.Stdin, data)
		if err != nil {
			fmt.Fprintf(os.Stderr, "Error reading protobuf data: %v\n", err)
			break
		}
		
		// Unmarshal the tuple
		tuple := &pb.Tuple{}
		if err := proto.Unmarshal(data, tuple); err != nil {
			fmt.Fprintf(os.Stderr, "Error unmarshaling tuple: %v\n", err)
			continue
		}
		
		// Extract key and value based on stateKeyField
		key, processedValue := op.extractKeyValue(tuple.Value)
		if key == "" {
			continue
		}
		
		// Get current state for this key
		op.mutex.RLock()
		currentState := op.state[key]
		op.mutex.RUnlock()
		
		// Apply aggregate function
		newState := op.aggregateFunc(key, processedValue, currentState)
		
		// Update state
		op.mutex.Lock()
		op.state[key] = newState
		op.mutex.Unlock()
		
		// Output the current state for this key
		protoTuple := &pb.Tuple{
			Key:          key,
			Value:        fmt.Sprintf("%v", newState),
			SourceTaskId: op.config.Name,
			TupleId:      tuple.TupleId, // Preserve the original tuple ID
		}
		
		if err := encoder.Encode(protoTuple); err != nil {
			fmt.Fprintf(os.Stderr, "ERROR: Failed to encode tuple: %v\n", err)
			continue
		}
	}
}

// extractKeyValue extracts key and value from tuple based on stateKeyField
func (op *AggregateOperator) extractKeyValue(tuple string) (string, string) {
	if op.stateKeyField == "" {
		return tuple, ""
	}
	
	// Try to parse as integer field index
	if fieldIdx, err := strconv.Atoi(op.stateKeyField); err == nil {
		fields := ParseFields(tuple, ",")
		if fieldIdx >= 0 && fieldIdx < len(fields) {
			key := fields[fieldIdx]
			// Value is everything else
			valueFields := append(fields[:fieldIdx], fields[fieldIdx+1:]...)
			value := JoinFields(valueFields, ",")
			return key, value
		}
		return "", ""
	}
	
	// Use the field as literal key
	return op.stateKeyField, tuple
}

// GetState returns current aggregate state (for testing/debugging)
func (op *AggregateOperator) GetState() map[string]interface{} {
	op.mutex.RLock()
	defer op.mutex.RUnlock()
	
	// Return copy of state
	result := make(map[string]interface{})
	for k, v := range op.state {
		result[k] = v
	}
	return result
}

// ClearState clears the aggregate state
func (op *AggregateOperator) ClearState() {
	op.mutex.Lock()
	defer op.mutex.Unlock()
	op.state = make(map[string]interface{})
}

// CommonTransform provides common transform operations
type CommonTransform struct{}

// NewCommonTransform creates a new common transform
func NewCommonTransform() *CommonTransform {
	return &CommonTransform{}
}

// ReplacePattern creates a transform that replaces pattern with replacement
func (ct *CommonTransform) ReplacePattern(pattern, replacement string) TransformFunc {
	regex := regexp.MustCompile(pattern)
	return func(tuple string) []string {
		result := regex.ReplaceAllString(tuple, replacement)
		return []string{result}
	}
}

// ExtractFields creates a transform that extracts specific fields
func (ct *CommonTransform) ExtractFields(fieldIndices []int, delimiter string) TransformFunc {
	return func(tuple string) []string {
		fields := ParseFields(tuple, delimiter)
		var resultFields []string
		
		for _, idx := range fieldIndices {
			if idx >= 0 && idx < len(fields) {
				resultFields = append(resultFields, fields[idx])
			}
		}
		
		if len(resultFields) > 0 {
			return []string{JoinFields(resultFields, delimiter)}
		}
		return []string{}
	}
}

// CommonFilter provides common filter operations
type CommonFilter struct{}

// NewCommonFilter creates a new common filter
func NewCommonFilter() *CommonFilter {
	return &CommonFilter{}
}

// PatternFilter creates a filter that matches pattern
func (cf *CommonFilter) PatternFilter(pattern string, caseSensitive bool) FilterFunc {
	if caseSensitive {
		return func(tuple string) bool {
			return strings.Contains(tuple, pattern)
		}
	}
	
	lowerPattern := strings.ToLower(pattern)
	return func(tuple string) bool {
		return strings.Contains(strings.ToLower(tuple), lowerPattern)
	}
}

// FieldFilter creates a filter that matches field values
func (cf *CommonFilter) FieldFilter(fieldIndex int, value string, operator string) FilterFunc {
	return func(tuple string) bool {
		fields := ParseFields(tuple, ",")
		if fieldIndex < 0 || fieldIndex >= len(fields) {
			return false
		}
		
		fieldValue := fields[fieldIndex]
		switch operator {
		case "eq":
			return fieldValue == value
		case "ne":
			return fieldValue != value
		case "contains":
			return strings.Contains(fieldValue, value)
		case "gt":
			if val, err := strconv.Atoi(fieldValue); err == nil {
				if comp, err := strconv.Atoi(value); err == nil {
					return val > comp
				}
			}
			return false
		case "lt":
			if val, err := strconv.Atoi(fieldValue); err == nil {
				if comp, err := strconv.Atoi(value); err == nil {
					return val < comp
				}
			}
			return false
		default:
			return false
		}
	}
}
