# tracker-go

<!-- Static badge: this repo is private, so shields.io's auto-fetch
     endpoint can't read its release list. Update the version segment
     below at each `git tag` + `gh release create`. -->
[![Latest release](https://img.shields.io/badge/release-v0.3.0-blue)](https://github.com/Vendidit/tracker-go/releases)

Go SDK for the Vendidit tracker platform — stdlib-only, zero external
dependencies. Mirrors the surface of the [TypeScript emitter](https://tracker.vendidit.com/docs/sdk/typescript/)
and speaks the same wire format, so events from Go services land in the
same dashboard as everything else.

## Documentation

- 📖 **[tracker.vendidit.com/docs](https://tracker.vendidit.com/docs/)** — full platform docs
- 🚀 **[Go SDK guide](https://tracker.vendidit.com/docs/sdk/go/)** — install, init, capture
- 📜 **[HTTP API contract](https://tracker.vendidit.com/docs/api/contract/)** — wire format

Other SDKs: [TypeScript](https://github.com/Vendidit/tracker) · [PHP](https://github.com/Vendidit/tracker-php)

## Install

```bash
go get github.com/Vendidit/tracker-go
```

## Quickstart

```go
package main

import (
    "errors"
    tracker "github.com/Vendidit/tracker-go"
)

func main() {
    // Initialize the singleton
    t := tracker.Init(tracker.Config{
        Endpoint:    "https://tracker.vendidit.com",
        AppID:       "api-server",
        APIKey:      "your-api-key",
        Environment: "production",
        AppVersion:  "2.1.0",
    })
    defer t.Close()

    // Set persistent context
    t.SetContext("userId", "u-42")

    // Track events
    t.Info("Server started")
    t.Warn("High memory usage", tracker.WithPayload(map[string]interface{}{
        "memoryMB": 950,
    }))
    t.Error(errors.New("database connection failed"))

    // Domain-specific tracking (auto-extracts "auction" as category)
    t.Track("auction:stale-state", tracker.WithPayload(map[string]interface{}{
        "auctionId": 123,
    }))

    // Custom analytics event
    t.Event("page_view", tracker.WithTags("marketing"), tracker.WithPayload(map[string]interface{}{
        "page": "/auctions",
    }))
}
```

## Configuration

| Field | Type | Default | Description |
|---|---|---|---|
| `Endpoint` | `string` | (required) | Tracker server base URL |
| `AppID` | `string` | `""` | Application identifier |
| `APIKey` | `string` | `""` | Sent as `X-Tracker-Key` header |
| `Environment` | `string` | `""` | Merged into event context |
| `AppVersion` | `string` | `""` | Merged into event context |
| `BatchSize` | `int` | `50` | Max events before auto-flush |
| `FlushIntervalMs` | `int` | `5000` | Periodic flush interval (ms) |
| `MaxRetries` | `int` | `3` | Retry attempts on 5xx/network errors |
| `MinLevel` | `EventType` | `""` | Drop events below this severity |
| `BeforeSend` | `func(*Event) *Event` | `nil` | Modify/drop events before queueing |
| `Debug` | `bool` | `false` | Log internal diagnostics |

## Methods

### Convenience methods

```go
client.Error(err error, opts ...Option)     // error level, auto-serializes the error
client.Warn(msg string, opts ...Option)     // warning level
client.Info(msg string, opts ...Option)     // info level
client.Debug(msg string, opts ...Option)    // debug level
client.Event(name string, opts ...Option)   // custom analytics event
client.Track(name string, opts ...Option)   // event with auto-extracted category from "prefix:name"
```

### Low-level

```go
client.Capture(event Event)  // queue a raw Event struct
```

### Context

```go
client.SetContext(key string, value interface{})  // set a persistent context field
client.ClearContext()                              // remove all context
client.GetContext() map[string]interface{}         // get a copy of current context
```

### Lifecycle

```go
client.Flush()  // block until all queued events are sent
client.Close()  // flush + stop background goroutine
```

### Singleton

```go
tracker.Init(config)    // create client and set as default
tracker.Default()       // get the default client
```

## Options

Options modify an event before it is queued:

```go
tracker.WithPayload(map[string]interface{}{"orderId": 42})
tracker.WithTags("critical", "database")
tracker.WithCategory("db")
tracker.WithContext(map[string]interface{}{"requestId": "req-123"})
```

## Error handling

```go
err := someOperation()
if err != nil {
    client.Error(err,
        tracker.WithPayload(map[string]interface{}{
            "operation": "createOrder",
            "orderId":   orderId,
        }),
        tracker.WithTags("orders"),
    )
}
```

Errors are serialized with type name, message, goroutine stack, and a few enrichment fields that match the TypeScript and PHP SDKs:

- **`file` / `line`** — the caller of `Client.Error` (captured via `runtime.Caller`), so the dashboard can link to the throw site.
- **`code`** — pulled off any error that exposes `Code() int`, `Code() int64`, or `Code() string`. Useful for gRPC status, HTTP status, or domain error codes.
- **`previous`** — walks `errors.Unwrap` up to 5 levels, outermost-first. Stack traces are omitted from previous entries because the root error's stack already covers the throw site.

```go
root    := errors.New("connection refused")
wrapped := fmt.Errorf("dial postgres: %w", root)
c.Error(wrapped)
// → error.previous[0] = { name: "*errors.errorString", message: "connection refused" }
```

See the [HTTP API contract](https://tracker.vendidit.com/docs/api/contract/) for the full wire shape.

`Config.ErrorEnrichment` accepts a few shapes:

```go
// All optional fields on (default — same as the zero value).
ErrorEnrichment: tracker.ErrorEnrichmentFull,

// name/message/stack only.
ErrorEnrichment: tracker.ErrorEnrichmentMinimal,

// Per-field overrides — drop the previous chain but keep file/line/code.
ErrorEnrichment: tracker.ErrorEnrichmentWithFields(tracker.ErrorEnrichmentFields{
    File: true, Line: true, Code: true, Previous: false,
}),
```

Primarily a **payload-size knob** — at high volume the per-frame fields and a 5-deep `previous` chain add real bytes on the wire. CPU-wise the savings are negligible: `runtime.Stack` runs in every mode and dominates cost.

## MinLevel filtering

Set `MinLevel` to drop low-severity events. Events of type `"event"` always pass regardless.

```go
c := tracker.New(tracker.Config{
    Endpoint: "https://tracker.vendidit.com",
    MinLevel: tracker.EventTypeWarning, // drops debug and info
})
```

Severity order: `error > warning > info > debug > event` (event always passes).

## BeforeSend hook

Modify or drop events before they enter the queue:

```go
c := tracker.New(tracker.Config{
    Endpoint: "https://tracker.vendidit.com",
    BeforeSend: func(e *tracker.Event) *tracker.Event {
        // Redact sensitive data
        if e.Payload != nil {
            delete(e.Payload, "password")
        }
        // Drop noisy events
        if e.Message == "health check" {
            return nil
        }
        return e
    },
})
```

## Shutdown

Always call `Close()` (or `Flush()`) before process exit to drain queued events:

```go
func main() {
    t := tracker.Init(tracker.Config{Endpoint: "..."})
    defer t.Close()

    // ... application code ...
}
```

## Retry behavior

- Network errors and 5xx responses are retried with exponential backoff (1s, 2s, 4s)
- 4xx responses are not retried (indicates a client-side problem)
- After all retries are exhausted, events are dropped (logged if Debug is enabled)

## Thread safety

All public methods are safe for concurrent use from multiple goroutines. The event queue uses a buffered channel, and context is protected by a read-write mutex.

## Benchmarks

Perf and payload-size measurements live in `errors_bench_test.go`, gated behind the `benchmark` build tag so they stay out of the default `go test` run.

```bash
# testing.B benchmarks
go test -tags=benchmark -bench=BenchmarkSerializeError -benchmem -benchtime=2s .

# Human-readable summary (size + CPU per call, used to write the README)
go test -tags=benchmark -run=TestSerializeErrorReport -v .
```

Latest result on a representative 3-deep cause chain (Linux x86_64, Go 1.x): **`minimal` payload ~44% smaller; CPU saving ~1.1µs/call**. The `runtime.Stack` walk runs in both modes and dominates cost — minimal mode is mostly a payload-size knob, not a CPU one.
