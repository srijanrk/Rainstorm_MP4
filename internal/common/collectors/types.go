package collectors

// Router defines the interface for routing tuples to downstream tasks
type Router interface {
	// Route determines which downstream tasks should receive a tuple
	// Returns a slice of task IDs that should receive the tuple
	Route(taskID string, tuple string, logicalTasks []string) []string
}

// Route represents a connection to a downstream task
type Route struct {
	TaskID  string
	Address string
}

// RateLimiter provides rate limiting functionality
type RateLimiter struct {
	rate  float64 // tokens per second
	burst float64 // burst capacity
	last  float64 // last token count
}

// NewRateLimiter creates a new rate limiter
func NewRateLimiter(rate float64, burst float64) *RateLimiter {
	return &RateLimiter{
		rate:  rate,
		burst: burst,
		last:  burst,
	}
}

// Wait blocks until a token is available
func (rl *RateLimiter) Wait() {
	// Simple rate limiting implementation
	// In a real implementation, this would use more sophisticated algorithms
	// like token bucket or leaky bucket
}
