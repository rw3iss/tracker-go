package tracker

// EventType represents the severity/category of a tracked event.
type EventType string

const (
	EventTypeError   EventType = "error"
	EventTypeWarning EventType = "warning"
	EventTypeInfo    EventType = "info"
	EventTypeDebug   EventType = "debug"
	EventTypeEvent   EventType = "event"
)

// eventSeverity returns a numeric severity for level filtering.
// Higher number = higher severity. Event type always passes filters.
func eventSeverity(t EventType) int {
	switch t {
	case EventTypeError:
		return 4
	case EventTypeWarning:
		return 3
	case EventTypeInfo:
		return 2
	case EventTypeDebug:
		return 1
	case EventTypeEvent:
		return -1 // always passes
	default:
		return 0
	}
}

// SerializedError represents a language-native error converted to a
// portable JSON structure matching the tracker API contract. Fields
// beyond Name and Message are best-effort — they're populated when the
// error or runtime exposes the data, and omitted otherwise. The shape
// mirrors the TypeScript and PHP SDKs so dashboards render the same
// fields regardless of which language emitted the event.
type SerializedError struct {
	Name     string                    `json:"name"`
	Message  string                    `json:"message"`
	Stack    string                    `json:"stack,omitempty"`
	File     string                    `json:"file,omitempty"`
	Line     int                       `json:"line,omitempty"`
	Code     interface{}               `json:"code,omitempty"`
	Previous []SerializedErrorPrevious `json:"previous,omitempty"`
}

// SerializedErrorPrevious is one link in the wrapped-error chain produced
// by errors.Unwrap. Stack traces are intentionally omitted from previous
// entries — the root error's stack already covers the throw site.
type SerializedErrorPrevious struct {
	Name    string      `json:"name"`
	Message string      `json:"message"`
	File    string      `json:"file,omitempty"`
	Line    int         `json:"line,omitempty"`
	Code    interface{} `json:"code,omitempty"`
}

// Context is an open map merged into every outgoing event.
type Context map[string]interface{}

// Event is the payload sent to the tracker server.
// Fields match the TrackerEvent schema in the API contract.
type Event struct {
	Type      EventType        `json:"type"`
	Message   string           `json:"message"`
	Timestamp int64            `json:"timestamp"`
	AppID     string           `json:"appId,omitempty"`
	Category  string           `json:"category,omitempty"`
	Payload   map[string]interface{} `json:"payload,omitempty"`
	Tags      []string         `json:"tags,omitempty"`
	Error     *SerializedError `json:"error,omitempty"`
	Context   Context          `json:"context,omitempty"`
	// Dedup is the per-event dedup opt-out. When the pointer is non-nil
	// and dereferences to false, the consumer's deduplicator skips this
	// event entirely (no fingerprint compute, no cache I/O). nil / *true
	// preserve the default dedup pipeline. The SDK stamps this field
	// automatically when ClientOptions.Dedup is configured; per-event
	// stamping via WithDedup also works.
	Dedup *bool `json:"dedup,omitempty"`
}

// Option is a functional option applied to an Event before it is queued.
type Option func(*Event)
