package operators

// Tuple represents a simple key-value pair for user functions
// This is the interface that users will work with in their operator logic
type Tuple struct {
	Key   string
	Value string
}

// TransformFunc defines the interface for transform operators
// Takes a tuple and returns zero or more tuples
type TransformFunc func(tuple string) []string

// FilterFunc defines the interface for filter operators  
// Takes a tuple and returns true if it should pass, false otherwise
type FilterFunc func(tuple string) bool

// AggregateFunc defines the interface for aggregate operators
// Takes a key, value, and current state, returns new state
type AggregateFunc func(key, value string, state interface{}) interface{}

// OperatorType represents the type of operator
type OperatorType int

const (
	TYPE_TRANSFORM OperatorType = iota
	TYPE_FILTER
	TYPE_AGGREGATE
)

// OperatorConfig contains configuration for an operator
type OperatorConfig struct {
	Type        OperatorType
	Name        string
	Description string
}

// Operator represents a standard operator interface
type Operator interface {
	GetType() OperatorType
	GetConfig() OperatorConfig
}
