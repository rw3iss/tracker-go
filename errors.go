package tracker

import (
	"fmt"
	"runtime"
)

// SerializeError converts a Go error into a SerializedError with type name,
// message, and a goroutine stack trace.
func SerializeError(err error) SerializedError {
	if err == nil {
		return SerializedError{Name: "NilError", Message: "<nil>"}
	}

	buf := make([]byte, 4096)
	n := runtime.Stack(buf, false)

	return SerializedError{
		Name:    fmt.Sprintf("%T", err),
		Message: err.Error(),
		Stack:   string(buf[:n]),
	}
}
