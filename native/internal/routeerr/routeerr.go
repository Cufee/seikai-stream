// Package routeerr hides host and wire details in routine network logs.
package routeerr

type failure struct {
	operation string
	cause     error
}

// Wrap keeps the cause available to errors.Is and errors.As. The operation
// must be a fixed label, free of URLs, addresses and peer-supplied data.
func Wrap(operation string, cause error) error { return failure{operation, cause} }

func (e failure) Error() string    { return e.operation + " failed" }
func (e failure) GoString() string { return e.Error() }
func (e failure) Unwrap() error    { return e.cause }
