package tracker

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"time"
)

// Config holds all settings for a tracker Client.
type Config struct {
	// Endpoint is the FULL URL events POST to — used as-is, no path
	// appending. When unset / empty, falls back to DefaultEndpoint
	// ("https://tracker.ryanweiss.net/ingest/events") so a fresh
	// tracker.Init(Config{AppID: "foo"}) still works for the common case.
	Endpoint string

	// AppID identifies this application in tracked events.
	AppID string

	// APIKey is sent as X-Tracker-Key header. Optional.
	APIKey string

	// Environment is merged into every event's context (e.g. "production").
	Environment string

	// AppVersion is merged into every event's context.
	AppVersion string

	// BatchSize is the max number of events buffered before an automatic flush.
	// Default: 50.
	BatchSize int

	// FlushIntervalMs is the periodic flush interval in milliseconds.
	// Default: 5000.
	FlushIntervalMs int

	// MaxRetries is the number of retry attempts on 5xx / network errors.
	// Default: 3.
	MaxRetries int

	// MinLevel filters events below this severity. Events of type "event"
	// always pass regardless of this setting.
	// Valid values: "error", "warning", "info", "debug", "" (no filter).
	MinLevel EventType

	// BeforeSend is called before an event is queued. Return nil to drop it.
	BeforeSend func(*Event) *Event

	// Debug enables internal diagnostic logging.
	Debug bool

	// ErrorEnrichment controls how much detail Client.Error extracts from
	// the captured error. See ErrorEnrichmentMode for the value space —
	// the zero value means "full" (the cross-SDK default).
	//
	// Examples:
	//   ErrorEnrichment: tracker.ErrorEnrichmentFull         // every optional field
	//   ErrorEnrichment: tracker.ErrorEnrichmentMinimal      // name/message/stack only
	//   ErrorEnrichment: tracker.ErrorEnrichmentMode{Fields: &tracker.ErrorEnrichmentFields{
	//       File: true, Line: true, // drop code + previous
	//   }}
	//
	// Primarily a payload-size knob. The CPU difference is negligible —
	// runtime.Stack runs in both modes and dominates cost. The real
	// benefit is fewer bytes on the wire at high volume.
	ErrorEnrichment ErrorEnrichmentMode

	// Dedup is the per-emitter dedup policy. When set, the SDK stamps
	// `Event.Dedup = false` on captured events that match — the
	// consumer's deduplicator then skips dedup for those events
	// entirely. Lets each app declare its own "events that legitimately
	// repeat" without coordinating with the tracker server.
	//
	// Either field is optional; both compose with OR. Per-event
	// WithDedup() overrides the policy for a single call.
	Dedup DedupPolicy
}

// DedupPolicy declares which events should bypass server-side dedup.
// Mirrors the TypeScript SDK's `dedup: { bypassMessages, bypassPredicate }`.
type DedupPolicy struct {
	// BypassMessages stamps Dedup=false when Event.Message either equals
	// or starts with any entry in this list. Most callers want the prefix
	// form (`"bid."` matches `"bid.place_committed"`, `"bid.place_started"`, …).
	BypassMessages []string

	// BypassPredicate is an arbitrary predicate. Returning true stamps
	// Dedup=false. Composes with BypassMessages (OR). A panic inside the
	// predicate is recovered and treated as "no opinion" — never blocks
	// capture.
	BypassPredicate func(*Event) bool
}

// matches returns true when the event should be stamped Dedup=false
// per this policy. Cheap allocation-free path for the common cases.
func (p DedupPolicy) matches(e *Event) bool {
	if len(p.BypassMessages) > 0 && e.Message != "" {
		for _, m := range p.BypassMessages {
			if e.Message == m || strings.HasPrefix(e.Message, m) {
				return true
			}
		}
	}
	if p.BypassPredicate != nil {
		matched := false
		func() {
			defer func() { _ = recover() }()
			matched = p.BypassPredicate(e)
		}()
		if matched {
			return true
		}
	}
	return false
}

// ErrorEnrichmentMode is a tagged value: either a named mode ("full" /
// "minimal") or a per-field override struct. Mirrors the cross-SDK
// grammar where TS accepts true | false | 'full' | 'minimal' | object.
//
// Use the package-level helpers (ErrorEnrichmentFull, ErrorEnrichmentMinimal,
// ErrorEnrichmentWithFields) rather than constructing this directly.
type ErrorEnrichmentMode struct {
	// Mode is "full", "minimal", or "" (zero = full). Ignored when
	// Fields is non-nil.
	Mode string
	// Fields, when non-nil, takes precedence over Mode and lets the
	// caller toggle individual SerializedError fields.
	Fields *ErrorEnrichmentFields
}

// ErrorEnrichmentFields is a per-field override struct. Each flag
// controls whether the corresponding SerializedError field is emitted.
// `name`, `message`, `stack` are always emitted regardless.
type ErrorEnrichmentFields struct {
	File     bool
	Line     bool
	Code     bool
	Previous bool
}

// Predefined modes that match the cross-SDK named values.
var (
	ErrorEnrichmentFull    = ErrorEnrichmentMode{Mode: "full"}
	ErrorEnrichmentMinimal = ErrorEnrichmentMode{Mode: "minimal"}
)

// ErrorEnrichmentWithFields builds a per-field override mode. Layered
// on the "full" baseline — fields not set in the struct stay on, so
// pass an explicit `false` to drop them.
//
// Example:
//
//	ErrorEnrichmentWithFields(ErrorEnrichmentFields{File: true, Line: true})
//	// → only emits file + line; drops code + previous.
func ErrorEnrichmentWithFields(f ErrorEnrichmentFields) ErrorEnrichmentMode {
	return ErrorEnrichmentMode{Fields: &f}
}

// resolve returns concrete per-field flags for the runtime check.
// Centralised so Client.Error and the bench code agree.
func (m ErrorEnrichmentMode) resolve() ErrorEnrichmentFields {
	if m.Fields != nil {
		return *m.Fields
	}
	if m.Mode == "minimal" {
		return ErrorEnrichmentFields{} // all false
	}
	// zero / "full" → all on
	return ErrorEnrichmentFields{File: true, Line: true, Code: true, Previous: true}
}

// DefaultEndpoint is the URL events POST to when Config.Endpoint is
// unset / empty. Points at the public rw3iss tracker's ingest URL so
// a fresh tracker.Init(Config{AppID: "foo"}) still works for the common
// case. Operators on a self-hosted cluster override via Endpoint.
const DefaultEndpoint = "https://tracker.ryanweiss.net/ingest/events"

func (c *Config) applyDefaults() {
	if c.BatchSize <= 0 {
		c.BatchSize = 50
	}
	if c.FlushIntervalMs <= 0 {
		c.FlushIntervalMs = 5000
	}
	if c.MaxRetries <= 0 {
		c.MaxRetries = 3
	}
	// Endpoint is the FULL URL — used as-is by Capture/flush, no path
	// appending. Earlier versions of this SDK silently appended
	// "/tracker/events" to the configured value, which double-pathed
	// installations that set Endpoint to the actual ingest URL
	// (resulting in POSTs to ".../ingest/events/tracker/events" → 404).
	// Treating the value as the full URL is the only behaviour that
	// reliably matches operator intent.
	endpoint := strings.TrimSpace(c.Endpoint)
	if endpoint == "" {
		c.Endpoint = DefaultEndpoint
	} else {
		// Trim trailing slashes for symmetry with the PHP SDK.
		c.Endpoint = strings.TrimRight(endpoint, "/")
	}
}

// Client is a thread-safe tracker that queues events and flushes them in
// batches to the tracker server.
type Client struct {
	config  Config
	queue   chan *Event
	ctx     Context
	ctxMu   sync.RWMutex
	http    *http.Client
	done    chan struct{}
	flush   chan chan struct{}
	wg      sync.WaitGroup
}

// singleton
var (
	defaultClient *Client
	defaultMu     sync.RWMutex
)

// Init creates a new Client from config and sets it as the package-level default.
func Init(config Config) *Client {
	c := New(config)
	defaultMu.Lock()
	defaultClient = c
	defaultMu.Unlock()
	return c
}

// Default returns the package-level singleton Client, or nil if Init has not been called.
func Default() *Client {
	defaultMu.RLock()
	defer defaultMu.RUnlock()
	return defaultClient
}

// New creates and starts a Client. The background flush goroutine begins immediately.
func New(config Config) *Client {
	config.applyDefaults()

	c := &Client{
		config: config,
		queue:  make(chan *Event, config.BatchSize*4),
		ctx:    make(Context),
		http:   &http.Client{Timeout: 10 * time.Second},
		done:   make(chan struct{}),
		flush:  make(chan chan struct{}),
	}

	c.wg.Add(1)
	go c.flushLoop()
	return c
}

// --- Convenience methods ---

// Error captures an error-level event from a Go error.
//
// The caller's file/line is stamped onto SerializedError when File/Line
// are enabled (default), so triage can jump to the throw site. The
// wrapped-error chain (errors.Unwrap) is walked up to maxPreviousDepth
// when Previous is enabled — mirroring the TypeScript and PHP SDKs.
//
// Per-field enrichment is controlled via Config.ErrorEnrichment.
func (c *Client) Error(err error, opts ...Option) {
	flags := c.config.ErrorEnrichment.resolve()
	var se SerializedError
	if flags.File || flags.Line || flags.Code || flags.Previous {
		_, file, line, ok := runtime.Caller(1)
		if ok {
			se = serializeErrorWithFlags(err, flags, file, line)
		} else {
			se = serializeErrorWithFlags(err, flags, "", 0)
		}
	} else {
		se = serializeErrorMinimal(err)
	}
	msg := "<nil>"
	if err != nil {
		msg = err.Error()
	}
	ev := c.newEvent(EventTypeError, msg, opts...)
	ev.Error = &se
	c.Capture(*ev)
}

// Warn captures a warning-level event.
func (c *Client) Warn(msg string, opts ...Option) {
	c.Capture(*c.newEvent(EventTypeWarning, msg, opts...))
}

// Info captures an info-level event.
func (c *Client) Info(msg string, opts ...Option) {
	c.Capture(*c.newEvent(EventTypeInfo, msg, opts...))
}

// Debug captures a debug-level event.
func (c *Client) Debug(msg string, opts ...Option) {
	c.Capture(*c.newEvent(EventTypeDebug, msg, opts...))
}

// Event captures a custom analytics event.
func (c *Client) Event(name string, opts ...Option) {
	c.Capture(*c.newEvent(EventTypeEvent, name, opts...))
}

// Track captures a custom event and auto-extracts a category from "prefix:name" format.
func (c *Client) Track(name string, opts ...Option) {
	ev := c.newEvent(EventTypeEvent, name, opts...)
	if ev.Category == "" {
		if idx := strings.Index(name, ":"); idx > 0 {
			ev.Category = name[:idx]
		}
	}
	c.Capture(*ev)
}

// Capture queues a raw event for delivery. This is the low-level entry point.
func (c *Client) Capture(event Event) {
	// min-level filter (event type always passes)
	if c.config.MinLevel != "" && event.Type != EventTypeEvent {
		if eventSeverity(event.Type) < eventSeverity(c.config.MinLevel) {
			return
		}
	}

	// Per-event dedup opt-out: stamp Dedup=false when the policy matches.
	// Skip if the call site already set Dedup explicitly (WithDedup).
	if event.Dedup == nil && c.config.Dedup.matches(&event) {
		f := false
		event.Dedup = &f
	}

	// beforeSend hook
	if c.config.BeforeSend != nil {
		result := c.config.BeforeSend(&event)
		if result == nil {
			return
		}
		event = *result
	}

	select {
	case c.queue <- &event:
	default:
		if c.config.Debug {
			log.Println("[tracker] queue full, dropping event:", event.Message)
		}
	}
}

// --- Context management ---

// SetContext sets a single key-value pair in the persistent context.
func (c *Client) SetContext(key string, value interface{}) {
	c.ctxMu.Lock()
	c.ctx[key] = value
	c.ctxMu.Unlock()
}

// ClearContext removes all persistent context.
func (c *Client) ClearContext() {
	c.ctxMu.Lock()
	c.ctx = make(Context)
	c.ctxMu.Unlock()
}

// GetContext returns a copy of the current persistent context.
func (c *Client) GetContext() map[string]interface{} {
	c.ctxMu.RLock()
	defer c.ctxMu.RUnlock()
	out := make(map[string]interface{}, len(c.ctx))
	for k, v := range c.ctx {
		out[k] = v
	}
	return out
}

// --- Flush / Close ---

// Flush blocks until all currently queued events have been sent.
func (c *Client) Flush() {
	ch := make(chan struct{})
	c.flush <- ch
	<-ch
}

// Close flushes remaining events and stops the background goroutine.
func (c *Client) Close() {
	close(c.done)
	c.wg.Wait()
}

// --- Internal ---

func (c *Client) newEvent(typ EventType, msg string, opts ...Option) *Event {
	ev := &Event{
		Type:      typ,
		Message:   msg,
		Timestamp: time.Now().UnixMilli(),
	}

	if c.config.AppID != "" {
		ev.AppID = c.config.AppID
	}

	// merge persistent context
	c.ctxMu.RLock()
	if len(c.ctx) > 0 || c.config.Environment != "" || c.config.AppVersion != "" {
		ev.Context = make(Context)
		for k, v := range c.ctx {
			ev.Context[k] = v
		}
	}
	c.ctxMu.RUnlock()

	if c.config.Environment != "" {
		if ev.Context == nil {
			ev.Context = make(Context)
		}
		ev.Context["environment"] = c.config.Environment
	}
	if c.config.AppVersion != "" {
		if ev.Context == nil {
			ev.Context = make(Context)
		}
		ev.Context["appVersion"] = c.config.AppVersion
	}

	for _, opt := range opts {
		opt(ev)
	}

	return ev
}

func (c *Client) flushLoop() {
	defer c.wg.Done()

	ticker := time.NewTicker(time.Duration(c.config.FlushIntervalMs) * time.Millisecond)
	defer ticker.Stop()

	var batch []*Event

	sendBatch := func() {
		if len(batch) == 0 {
			return
		}
		toSend := batch
		batch = nil
		c.sendEvents(toSend)
	}

	drainQueue := func() {
		for {
			select {
			case ev := <-c.queue:
				batch = append(batch, ev)
			default:
				return
			}
		}
	}

	for {
		select {
		case ev := <-c.queue:
			batch = append(batch, ev)
			if len(batch) >= c.config.BatchSize {
				sendBatch()
			}

		case <-ticker.C:
			drainQueue()
			sendBatch()

		case ch := <-c.flush:
			drainQueue()
			sendBatch()
			close(ch)

		case <-c.done:
			drainQueue()
			sendBatch()
			return
		}
	}
}

func (c *Client) sendEvents(events []*Event) {
	if len(events) == 0 {
		return
	}

	body, err := json.Marshal(events)
	if err != nil {
		if c.config.Debug {
			log.Println("[tracker] marshal error:", err)
		}
		return
	}

	// Endpoint is the FULL URL — used as-is, no path appending. The
	// constructor already resolved an unset value to the public tracker
	// ingest URL, so this is always a complete URL by the time we get
	// here. (See the comment in New() for the bug history.)
	endpoint := c.config.Endpoint

	for attempt := 0; attempt < c.config.MaxRetries; attempt++ {
		if attempt > 0 {
			delay := time.Duration(1<<(attempt-1)) * time.Second // 1s, 2s, 4s
			time.Sleep(delay)
		}

		req, err := http.NewRequest("POST", endpoint, bytes.NewReader(body))
		if err != nil {
			if c.config.Debug {
				log.Println("[tracker] request creation error:", err)
			}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		if c.config.APIKey != "" {
			req.Header.Set("X-Tracker-Key", c.config.APIKey)
		}

		resp, err := c.http.Do(req)
		if err != nil {
			if c.config.Debug {
				log.Printf("[tracker] network error (attempt %d/%d): %v", attempt+1, c.config.MaxRetries, err)
			}
			continue // retry on network error
		}
		resp.Body.Close()

		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			if c.config.Debug {
				log.Printf("[tracker] sent %d events", len(events))
			}
			return // success
		}

		if resp.StatusCode >= 400 && resp.StatusCode < 500 {
			if c.config.Debug {
				log.Printf("[tracker] client error %d, not retrying", resp.StatusCode)
			}
			return // don't retry 4xx
		}

		// 5xx — retry
		if c.config.Debug {
			log.Printf("[tracker] server error %d (attempt %d/%d)", resp.StatusCode, attempt+1, c.config.MaxRetries)
		}
	}

	if c.config.Debug {
		log.Printf("[tracker] all %d retries exhausted, dropping %d events", c.config.MaxRetries, len(events))
	}
}

// debugf logs only when Debug is enabled.
func (c *Client) debugf(format string, args ...interface{}) {
	if c.config.Debug {
		log.Printf("[tracker] "+format, args...)
	}
}

// String returns a summary of the client configuration.
func (c *Client) String() string {
	return fmt.Sprintf("tracker.Client{endpoint=%s, appId=%s, batchSize=%d}",
		c.config.Endpoint, c.config.AppID, c.config.BatchSize)
}
