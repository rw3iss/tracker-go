package tracker

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestEventsAreQueuedAndFlushed(t *testing.T) {
	var mu sync.Mutex
	var received [][]Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		if err := json.NewDecoder(r.Body).Decode(&events); err != nil {
			t.Errorf("decode error: %v", err)
		}
		mu.Lock()
		received = append(received, events)
		mu.Unlock()
		w.WriteHeader(201)
		w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		AppID:           "test-app",
		BatchSize:       100,
		FlushIntervalMs: 60000, // long interval so only manual flush triggers
	})

	c.Info("hello")
	c.Warn("caution")
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	total := 0
	for _, batch := range received {
		total += len(batch)
	}
	if total != 2 {
		t.Errorf("expected 2 events, got %d", total)
	}
}

func TestBatching(t *testing.T) {
	var mu sync.Mutex
	batchCount := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		batchCount++
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		BatchSize:       5,
		FlushIntervalMs: 60000,
	})

	// Send 12 events — should trigger 2 auto-flushes at 5 and 10
	for i := 0; i < 12; i++ {
		c.Info("batch test")
	}

	// Give the flush goroutine time to process
	time.Sleep(100 * time.Millisecond)
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	if batchCount < 2 {
		t.Errorf("expected at least 2 batch sends, got %d", batchCount)
	}
}

func TestContextMerging(t *testing.T) {
	var mu sync.Mutex
	var received []Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		Environment:     "test",
		AppVersion:      "1.0.0",
		FlushIntervalMs: 60000,
	})

	c.SetContext("userId", "u-42")
	c.Info("with context")
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 event, got %d", len(received))
	}
	ev := received[0]
	if ev.Context["userId"] != "u-42" {
		t.Errorf("expected userId=u-42, got %v", ev.Context["userId"])
	}
	if ev.Context["environment"] != "test" {
		t.Errorf("expected environment=test, got %v", ev.Context["environment"])
	}
	if ev.Context["appVersion"] != "1.0.0" {
		t.Errorf("expected appVersion=1.0.0, got %v", ev.Context["appVersion"])
	}
}

func TestTrackCategoryExtraction(t *testing.T) {
	var mu sync.Mutex
	var received []Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		FlushIntervalMs: 60000,
	})

	c.Track("auction:stale-state")
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 event, got %d", len(received))
	}
	if received[0].Category != "auction" {
		t.Errorf("expected category=auction, got %q", received[0].Category)
	}
	if received[0].Message != "auction:stale-state" {
		t.Errorf("expected message=auction:stale-state, got %q", received[0].Message)
	}
}

func TestTrackCategoryNotOverridden(t *testing.T) {
	var mu sync.Mutex
	var received []Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{Endpoint: srv.URL, FlushIntervalMs: 60000})
	c.Track("auction:stale-state", WithCategory("custom"))
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 event, got %d", len(received))
	}
	if received[0].Category != "custom" {
		t.Errorf("expected category=custom, got %q", received[0].Category)
	}
}

func TestMinLevelFiltering(t *testing.T) {
	var mu sync.Mutex
	var received []Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		MinLevel:        EventTypeWarning,
		FlushIntervalMs: 60000,
	})

	c.Debug("should be dropped")
	c.Info("should be dropped")
	c.Warn("should pass")
	c.Error(errors.New("should pass"))
	c.Event("analytics", WithPayload(map[string]interface{}{"key": "val"})) // event type always passes
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 3 {
		t.Errorf("expected 3 events (warn + error + event), got %d", len(received))
		for _, ev := range received {
			t.Logf("  %s: %s", ev.Type, ev.Message)
		}
	}
}

func TestBeforeSendHook(t *testing.T) {
	var mu sync.Mutex
	var received []Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		FlushIntervalMs: 60000,
		BeforeSend: func(e *Event) *Event {
			if e.Message == "drop me" {
				return nil
			}
			e.Tags = append(e.Tags, "modified")
			return e
		},
	})

	c.Info("drop me")
	c.Info("keep me")
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 event, got %d", len(received))
	}
	if received[0].Message != "keep me" {
		t.Errorf("expected message=keep me, got %q", received[0].Message)
	}
	found := false
	for _, tag := range received[0].Tags {
		if tag == "modified" {
			found = true
		}
	}
	if !found {
		t.Error("expected 'modified' tag from beforeSend hook")
	}
}

func TestRetryOn5xx(t *testing.T) {
	var mu sync.Mutex
	attempts := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts++
		current := attempts
		mu.Unlock()

		if current <= 2 {
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		MaxRetries:      3,
		FlushIntervalMs: 60000,
	})

	c.Info("retry me")
	c.Flush()

	// Allow retries to complete
	time.Sleep(5 * time.Second)

	mu.Lock()
	defer mu.Unlock()
	if attempts != 3 {
		t.Errorf("expected 3 attempts, got %d", attempts)
	}
}

func TestNoRetryOn4xx(t *testing.T) {
	var mu sync.Mutex
	attempts := 0

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts++
		mu.Unlock()
		w.WriteHeader(400)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		MaxRetries:      3,
		FlushIntervalMs: 60000,
	})

	c.Info("bad request")
	c.Flush()
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	if attempts != 1 {
		t.Errorf("expected 1 attempt (no retry on 4xx), got %d", attempts)
	}
}

func TestAPIKeyHeader(t *testing.T) {
	var receivedKey string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedKey = r.Header.Get("X-Tracker-Key")
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		APIKey:          "test-secret-key",
		FlushIntervalMs: 60000,
	})

	c.Info("with key")
	c.Flush()

	if receivedKey != "test-secret-key" {
		t.Errorf("expected X-Tracker-Key=test-secret-key, got %q", receivedKey)
	}
}

func TestCloseFlushesRemaining(t *testing.T) {
	var mu sync.Mutex
	var received []Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		FlushIntervalMs: 60000,
		BatchSize:       100,
	})

	c.Info("event 1")
	c.Info("event 2")
	c.Info("event 3")
	c.Close()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 3 {
		t.Errorf("expected 3 events after Close(), got %d", len(received))
	}
}

func TestGetContextReturnsACopy(t *testing.T) {
	c := New(Config{Endpoint: "http://localhost:9999", FlushIntervalMs: 60000})
	defer c.Close()

	c.SetContext("key", "value")
	ctx := c.GetContext()
	ctx["key"] = "mutated"

	original := c.GetContext()
	if original["key"] != "value" {
		t.Errorf("GetContext should return a copy, but original was mutated")
	}
}

func TestClearContext(t *testing.T) {
	c := New(Config{Endpoint: "http://localhost:9999", FlushIntervalMs: 60000})
	defer c.Close()

	c.SetContext("key", "value")
	c.ClearContext()

	ctx := c.GetContext()
	if len(ctx) != 0 {
		t.Errorf("expected empty context after ClearContext, got %v", ctx)
	}
}

func TestErrorSerialization(t *testing.T) {
	err := errors.New("test error")
	se := SerializeError(err)

	if se.Name != "*errors.errorString" {
		t.Errorf("expected name=*errors.errorString, got %q", se.Name)
	}
	if se.Message != "test error" {
		t.Errorf("expected message=test error, got %q", se.Message)
	}
	if se.Stack == "" {
		t.Error("expected non-empty stack trace")
	}
}

func TestErrorSerializationWalksUnwrapChain(t *testing.T) {
	root := errors.New("root cause")
	wrapped := fmt.Errorf("layer 1: %w", root)
	outer := fmt.Errorf("outer: %w", wrapped)

	se := SerializeError(outer)

	if len(se.Previous) != 2 {
		t.Fatalf("expected 2 previous entries, got %d", len(se.Previous))
	}
	if !strings.Contains(se.Previous[0].Message, "layer 1") {
		t.Errorf("expected previous[0] to mention 'layer 1', got %q", se.Previous[0].Message)
	}
	if se.Previous[1].Message != "root cause" {
		t.Errorf("expected previous[1].message=root cause, got %q", se.Previous[1].Message)
	}
}

func TestErrorSerializationCapsPreviousDepth(t *testing.T) {
	// Wrap an error 10 times — only maxPreviousDepth (5) should survive.
	err := errors.New("base")
	for i := 0; i < 10; i++ {
		err = fmt.Errorf("wrap-%d: %w", i, err)
	}
	se := SerializeError(err)
	if len(se.Previous) != maxPreviousDepth {
		t.Errorf("expected %d previous entries, got %d", maxPreviousDepth, len(se.Previous))
	}
}

// codedError implements both Code() int and the error interface so we
// can exercise the Code-extraction path.
type codedError struct {
	msg  string
	code int
}

func (e *codedError) Error() string { return e.msg }
func (e *codedError) Code() int     { return e.code }

func TestErrorSerializationExtractsCode(t *testing.T) {
	se := SerializeError(&codedError{msg: "bad", code: 404})
	if se.Code != 404 {
		t.Errorf("expected code=404, got %v", se.Code)
	}
}

func TestClientErrorPerFieldEnrichment(t *testing.T) {
	var mu sync.Mutex
	var received []Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		FlushIntervalMs: 60000,
		// Drop the previous chain only — keep file/line/code.
		ErrorEnrichment: ErrorEnrichmentWithFields(ErrorEnrichmentFields{
			File: true, Line: true, Code: true, Previous: false,
		}),
	})

	root := errors.New("root cause")
	c.Error(fmt.Errorf("wrap: %w", root))
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || received[0].Error == nil {
		t.Fatalf("expected 1 error event, got %+v", received)
	}
	se := received[0].Error
	if se.File == "" {
		t.Error("expected File to be set when File flag is on")
	}
	if len(se.Previous) != 0 {
		t.Errorf("expected no Previous when Previous flag is off, got %d", len(se.Previous))
	}
}

func TestClientErrorMinimalEnrichmentSkipsExtras(t *testing.T) {
	var mu sync.Mutex
	var received []Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{
		Endpoint:        srv.URL,
		FlushIntervalMs: 60000,
		ErrorEnrichment: ErrorEnrichmentMinimal,
	})

	root := errors.New("root cause")
	wrapped := fmt.Errorf("wrap: %w", root)
	c.Error(wrapped)
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || received[0].Error == nil {
		t.Fatalf("expected 1 error event, got %+v", received)
	}
	se := received[0].Error
	if se.Stack == "" {
		t.Error("expected stack to still be present in minimal mode")
	}
	if se.File != "" {
		t.Errorf("expected empty File in minimal mode, got %q", se.File)
	}
	if se.Line != 0 {
		t.Errorf("expected zero Line in minimal mode, got %d", se.Line)
	}
	if len(se.Previous) != 0 {
		t.Errorf("expected no Previous in minimal mode, got %d", len(se.Previous))
	}
}

func TestClientErrorStampsCallerFileAndLine(t *testing.T) {
	var mu sync.Mutex
	var received []Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{Endpoint: srv.URL, FlushIntervalMs: 60000})
	c.Error(errors.New("boom"))
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 || received[0].Error == nil {
		t.Fatalf("expected 1 error event with Error set, got %+v", received)
	}
	if !strings.HasSuffix(received[0].Error.File, "tracker_test.go") {
		t.Errorf("expected file to end with tracker_test.go, got %q", received[0].Error.File)
	}
	if received[0].Error.Line == 0 {
		t.Errorf("expected non-zero line, got %d", received[0].Error.Line)
	}
}

func TestNilErrorSerialization(t *testing.T) {
	se := SerializeError(nil)
	if se.Name != "NilError" {
		t.Errorf("expected name=NilError, got %q", se.Name)
	}
}

func TestSingletonInitDefault(t *testing.T) {
	// Reset singleton
	defaultMu.Lock()
	defaultClient = nil
	defaultMu.Unlock()

	if Default() != nil {
		t.Error("expected Default() to be nil before Init")
	}

	c := Init(Config{Endpoint: "http://localhost:9999", FlushIntervalMs: 60000})
	defer c.Close()

	if Default() != c {
		t.Error("expected Default() to return the initialized client")
	}

	// Clean up singleton
	defaultMu.Lock()
	defaultClient = nil
	defaultMu.Unlock()
}

func TestWithOptions(t *testing.T) {
	var mu sync.Mutex
	var received []Event

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
	}))
	defer srv.Close()

	c := New(Config{Endpoint: srv.URL, FlushIntervalMs: 60000})

	c.Info("test",
		WithPayload(map[string]interface{}{"key": "value"}),
		WithTags("tag1", "tag2"),
		WithCategory("test-cat"),
		WithContext(map[string]interface{}{"extra": "data"}),
	)
	c.Flush()

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 1 {
		t.Fatalf("expected 1 event, got %d", len(received))
	}
	ev := received[0]
	if ev.Category != "test-cat" {
		t.Errorf("expected category=test-cat, got %q", ev.Category)
	}
	if len(ev.Tags) != 2 || ev.Tags[0] != "tag1" {
		t.Errorf("expected tags=[tag1,tag2], got %v", ev.Tags)
	}
	if ev.Payload["key"] != "value" {
		t.Errorf("expected payload.key=value, got %v", ev.Payload["key"])
	}
	if ev.Context["extra"] != "data" {
		t.Errorf("expected context.extra=data, got %v", ev.Context["extra"])
	}
}

// --- Endpoint resolution ---
//
// The SDK used to silently append "/tracker/events" to the configured
// endpoint, so an env value of "https://tracker.ryanweiss.net/ingest/events"
// produced POSTs to ".../ingest/events/tracker/events" (404, dropped).
// These tests pin the contract: endpoint is the FULL URL, used as-is,
// and missing/empty falls back to the public tracker default.

func TestEndpointDefaultsToPublicTrackerWhenUnset(t *testing.T) {
	c := New(Config{AppID: "test-app"})
	if c.config.Endpoint != DefaultEndpoint {
		t.Fatalf("expected default endpoint %q, got %q", DefaultEndpoint, c.config.Endpoint)
	}
}

func TestEndpointDefaultsWhenEmptyString(t *testing.T) {
	c := New(Config{Endpoint: "", AppID: "test-app"})
	if c.config.Endpoint != DefaultEndpoint {
		t.Fatalf("expected default endpoint %q, got %q", DefaultEndpoint, c.config.Endpoint)
	}
}

func TestEndpointTrailingSlashIsTrimmed(t *testing.T) {
	c := New(Config{Endpoint: "https://tracker.example.com/ingest/events/", AppID: "test-app"})
	if c.config.Endpoint != "https://tracker.example.com/ingest/events" {
		t.Fatalf("expected trailing slash trimmed, got %q", c.config.Endpoint)
	}
}

func TestEndpointIsUsedAsTheFullUrlWithoutAppendingPath(t *testing.T) {
	var receivedPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		receivedPath = r.URL.Path
		w.WriteHeader(201)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()

	// Endpoint includes a path — the SDK must POST exactly to that path,
	// not srv.URL + "/tracker/events".
	c := New(Config{
		Endpoint:        srv.URL + "/ingest/events",
		AppID:           "test-app",
		BatchSize:       100,
		FlushIntervalMs: 60000,
	})
	c.Info("hello")
	c.Flush()

	if receivedPath != "/ingest/events" {
		t.Fatalf("expected POST to /ingest/events, got %q", receivedPath)
	}
}

// --- Dedup policy tests ---

// dedupReceiveServer returns the first event the server receives. Helper
// used by the tests below to keep the boilerplate down.
func dedupReceiveServer(t *testing.T) (*httptest.Server, func() *Event) {
	t.Helper()
	var mu sync.Mutex
	var received []Event
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var events []Event
		_ = json.NewDecoder(r.Body).Decode(&events)
		mu.Lock()
		received = append(received, events...)
		mu.Unlock()
		w.WriteHeader(201)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	first := func() *Event {
		mu.Lock()
		defer mu.Unlock()
		if len(received) == 0 {
			return nil
		}
		ev := received[0]
		return &ev
	}
	return srv, first
}

func TestDedupBypassMessagesPrefix(t *testing.T) {
	srv, first := dedupReceiveServer(t)
	defer srv.Close()
	c := New(Config{
		Endpoint:        srv.URL,
		AppID:           "test-app",
		BatchSize:       100,
		FlushIntervalMs: 60000,
		Dedup:           DedupPolicy{BypassMessages: []string{"bid."}},
	})
	c.Event("bid.place_committed")
	c.Flush()
	ev := first()
	if ev == nil || ev.Dedup == nil || *ev.Dedup != false {
		t.Fatalf("expected Dedup=false, got %+v", ev)
	}
}

func TestDedupBypassMessagesNoMatchLeavesNil(t *testing.T) {
	srv, first := dedupReceiveServer(t)
	defer srv.Close()
	c := New(Config{
		Endpoint:        srv.URL,
		AppID:           "test-app",
		BatchSize:       100,
		FlushIntervalMs: 60000,
		Dedup:           DedupPolicy{BypassMessages: []string{"bid."}},
	})
	c.Info("unrelated")
	c.Flush()
	ev := first()
	if ev == nil || ev.Dedup != nil {
		t.Fatalf("expected Dedup=nil, got %+v", ev)
	}
}

func TestDedupBypassPredicate(t *testing.T) {
	srv, first := dedupReceiveServer(t)
	defer srv.Close()
	c := New(Config{
		Endpoint:        srv.URL,
		AppID:           "test-app",
		BatchSize:       100,
		FlushIntervalMs: 60000,
		Dedup: DedupPolicy{
			BypassPredicate: func(e *Event) bool { return e.Type == EventTypeEvent },
		},
	})
	c.Event("page_view")
	c.Flush()
	ev := first()
	if ev == nil || ev.Dedup == nil || *ev.Dedup != false {
		t.Fatalf("expected Dedup=false from predicate, got %+v", ev)
	}
}

func TestDedupBypassPredicatePanicDoesNotBlockCapture(t *testing.T) {
	srv, first := dedupReceiveServer(t)
	defer srv.Close()
	c := New(Config{
		Endpoint:        srv.URL,
		AppID:           "test-app",
		BatchSize:       100,
		FlushIntervalMs: 60000,
		Dedup: DedupPolicy{
			BypassPredicate: func(e *Event) bool { panic("boom") },
		},
	})
	c.Info("still works")
	c.Flush()
	ev := first()
	if ev == nil || ev.Message != "still works" {
		t.Fatalf("event was dropped after panic: %+v", ev)
	}
	if ev.Dedup != nil {
		t.Fatalf("expected Dedup=nil after panic, got %v", *ev.Dedup)
	}
}

func TestDedupExplicitWithDedupOverridesPolicy(t *testing.T) {
	srv, first := dedupReceiveServer(t)
	defer srv.Close()
	c := New(Config{
		Endpoint:        srv.URL,
		AppID:           "test-app",
		BatchSize:       100,
		FlushIntervalMs: 60000,
		Dedup:           DedupPolicy{BypassMessages: []string{"bid."}},
	})
	// Even though "bid." matches, the explicit WithDedup(true) wins.
	c.Event("bid.place_committed", WithDedup(true))
	c.Flush()
	ev := first()
	if ev == nil || ev.Dedup == nil || *ev.Dedup != true {
		t.Fatalf("expected Dedup=true (explicit override), got %+v", ev)
	}
}
