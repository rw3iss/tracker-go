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

// allFieldsOn is the "full" set used by the public SerializeError /
// SerializeErrorAt entry points. Mirrors the TS/PHP defaults.
var allFieldsOn = ErrorEnrichmentFields{File: true, Line: true, Code: true, Previous: true}

// SerializeError converts a Go error into a SerializedError with the
// full set of optional fields (name, message, stack, plus code +
// previous chain). File/line are not populated by this function — Go
// errors don't carry their birth site, so the meaningful frame is the
// user's call site. Client.Error captures that via runtime.Caller and
// calls serializeErrorWithFlags directly.
func SerializeError(err error) SerializedError {
	return serializeErrorWithFlags(err, allFieldsOn, "", 0)
}

// SerializeErrorAt is like SerializeError but stamps an explicit
// file/line onto the result — useful for callers that want to record
// the user's frame rather than the tracker's internal one.
func SerializeErrorAt(err error, file string, line int) SerializedError {
	return serializeErrorWithFlags(err, allFieldsOn, file, line)
}

// serializeErrorMinimal returns name/message/stack only — taken when
// no optional fields are enabled. Motivation is payload size, not CPU:
// runtime.Stack still runs and dominates cost. We just skip the unwrap
// walk and code-interface probes so the JSON body shrinks.
func serializeErrorMinimal(err error) SerializedError {
	return serializeErrorWithFlags(err, ErrorEnrichmentFields{}, "", 0)
}

// serializeErrorWithFlags is the single implementation; every public
// entry point above is a thin shim over it. `file` / `line` are stamped
// onto the top-level SerializedError when File / Line flags are on and
// the caller provided a frame.
func serializeErrorWithFlags(err error, flags ErrorEnrichmentFields, file string, line int) SerializedError {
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

	if flags.File && file != "" {
		out.File = file
	}
	if flags.Line && file != "" {
		out.Line = line
	}
	if flags.Code {
		if code := extractErrorCode(err); code != nil {
			out.Code = code
		}
	}
	if flags.Previous {
		if previous := collectPreviousErrors(err, flags); len(previous) > 0 {
			out.Previous = previous
		}
	}

	return out
}

// collectPreviousErrors walks errors.Unwrap up to maxPreviousDepth levels.
// Outermost-first ordering matches the TS and PHP SDKs. Per-field flags
// are inherited from the root call so previous entries stay shape-
// consistent with the parent.
func collectPreviousErrors(err error, flags ErrorEnrichmentFields) []SerializedErrorPrevious {
	var chain []SerializedErrorPrevious
	current := errors.Unwrap(err)
	depth := 0

	for current != nil && depth < maxPreviousDepth {
		entry := SerializedErrorPrevious{
			Name:    fmt.Sprintf("%T", current),
			Message: current.Error(),
		}
		if flags.Code {
			if code := extractErrorCode(current); code != nil {
				entry.Code = code
			}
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
