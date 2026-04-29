package tracker

import (
	"errors"
	"fmt"
	"runtime"
)

// Maximum depth of the wrapped-error chain we'll walk via errors.Unwrap.
// Five mirrors the PHP and TS SDKs and protects against pathological
// nesting.
const maxPreviousDepth = 5

// SerializeError converts a Go error into a SerializedError with type
// name, message, and a goroutine stack trace.
//
// File/line are NOT populated by this function — Go errors don't carry
// their birth site, so the meaningful frame is the user's call site
// (where they invoked tracker.Error(err)). The Client.Error method
// captures that via runtime.Caller and calls SerializeErrorAt.
func SerializeError(err error) SerializedError {
	if err == nil {
		return SerializedError{Name: "NilError", Message: "<nil>"}
	}

	buf := make([]byte, 4096)
	n := runtime.Stack(buf, false)

	out := SerializedError{
		Name:    fmt.Sprintf("%T", err),
		Message: err.Error(),
		Stack:   string(buf[:n]),
	}

	if code := extractErrorCode(err); code != nil {
		out.Code = code
	}

	if previous := collectPreviousErrors(err); len(previous) > 0 {
		out.Previous = previous
	}

	return out
}

// SerializeErrorAt is like SerializeError but stamps an explicit file/line
// onto the result — useful for the convenience methods (Client.Error)
// that want to record the user's call site rather than the tracker's
// internal frame.
func SerializeErrorAt(err error, file string, line int) SerializedError {
	out := SerializeError(err)
	if file != "" {
		out.File = file
		out.Line = line
	}
	return out
}

// serializeErrorMinimal returns name/message/stack only — taken when
// ErrorEnrichment is set to "minimal". Motivation is payload size, not
// CPU: runtime.Stack still runs and dominates cost. We just skip the
// unwrap walk and code-interface probes so the JSON body shrinks.
func serializeErrorMinimal(err error) SerializedError {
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

// collectPreviousErrors walks errors.Unwrap up to maxPreviousDepth levels.
// Outermost-first ordering matches the TS and PHP SDKs.
func collectPreviousErrors(err error) []SerializedErrorPrevious {
	var chain []SerializedErrorPrevious
	current := errors.Unwrap(err)
	depth := 0

	for current != nil && depth < maxPreviousDepth {
		entry := SerializedErrorPrevious{
			Name:    fmt.Sprintf("%T", current),
			Message: current.Error(),
		}
		if code := extractErrorCode(current); code != nil {
			entry.Code = code
		}
		chain = append(chain, entry)
		current = errors.Unwrap(current)
		depth++
	}

	return chain
}

// extractErrorCode pulls a code off errors that expose one via a small
// interface. Many Go error packages (gRPC status, custom domain errors)
// expose Code() via methods — we accept any int/string return so the
// payload matches the cross-SDK shape without depending on a specific
// package.
func extractErrorCode(err error) interface{} {
	if c, ok := err.(interface{ Code() int }); ok {
		return c.Code()
	}
	if c, ok := err.(interface{ Code() string }); ok {
		return c.Code()
	}
	if c, ok := err.(interface{ Code() int64 }); ok {
		return c.Code()
	}
	return nil
}
