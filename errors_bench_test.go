//go:build benchmark

package tracker

// Benchmarks for SerializeError full vs minimal. Gated behind a
// `benchmark` build tag so they don't run during the regular
// `go test`.
//
// Run benchmarks (testing.B-style):
//   go test -tags=benchmark -bench=BenchmarkSerializeError -benchmem -benchtime=2s .
//
// Run the human-readable size + CPU-per-call summary:
//   go test -tags=benchmark -run=TestSerializeErrorReport -v .

import (
	"encoding/json"
	"fmt"
	"runtime"
	"testing"
	"time"
)

// pgErrorBench mimics a database driver error that exposes Code() — the
// kind of error the "full" enrichment path probes for. Defined in the
// bench file so it doesn't pollute the production package surface.
type pgErrorBench struct{ msg, code string }

func (e *pgErrorBench) Error() string { return e.msg }
func (e *pgErrorBench) Code() string  { return e.code }

func makeRealisticError() error {
	io := &pgErrorBench{msg: "ECONNREFUSED 127.0.0.1:5432 - connect ECONNREFUSED", code: "57P03"}
	db := fmt.Errorf("failed to acquire pool client: %w", io)
	svc := fmt.Errorf("OrderService.Create: persistence failed: %w", db)
	return fmt.Errorf("POST /api/orders failed: %w", svc)
}

func BenchmarkSerializeErrorFull(b *testing.B) {
	err := makeRealisticError()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, file, line, _ := runtime.Caller(0)
		_ = SerializeErrorAt(err, file, line)
	}
}

func BenchmarkSerializeErrorMinimal(b *testing.B) {
	err := makeRealisticError()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = serializeErrorMinimal(err)
	}
}

// TestSerializeErrorReport prints a human-readable size + CPU summary.
// It's a Test rather than a Benchmark so the prints actually surface
// without -bench=. Run with `go test -run TestSerializeErrorReport -v`.
func TestSerializeErrorReport(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping bench in -short mode")
	}

	err := makeRealisticError()
	const iters = 100_000

	full := SerializeErrorAt(err, "/app/cmd/server/handlers/order.go", 142)
	minimal := serializeErrorMinimal(err)
	fullJSON, _ := json.Marshal(full)
	minimalJSON, _ := json.Marshal(minimal)

	for i := 0; i < 1000; i++ { // warmup
		_, file, line, _ := runtime.Caller(0)
		_ = SerializeErrorAt(err, file, line)
		_ = serializeErrorMinimal(err)
	}

	startFull := time.Now()
	for i := 0; i < iters; i++ {
		_, file, line, _ := runtime.Caller(0)
		_ = SerializeErrorAt(err, file, line)
	}
	durFullNs := time.Since(startFull).Nanoseconds()

	startMin := time.Now()
	for i := 0; i < iters; i++ {
		_ = serializeErrorMinimal(err)
	}
	durMinNs := time.Since(startMin).Nanoseconds()

	perFull := durFullNs / iters
	perMin := durMinNs / iters
	deltaBytes := len(fullJSON) - len(minimalJSON)
	deltaPct := float64(deltaBytes) / float64(len(fullJSON)) * 100

	fmt.Printf("\n────── SerializeError benchmark (Go) ──────\n")
	fmt.Printf("Iterations:           %d\n", iters)
	fmt.Printf("Cause-chain depth:    3\n\n")
	fmt.Printf("Payload size (JSON, bytes):\n")
	fmt.Printf("  full:               %d\n", len(fullJSON))
	fmt.Printf("  minimal:            %d\n", len(minimalJSON))
	fmt.Printf("  delta:              %d bytes  (%.1f%% of full)\n\n", deltaBytes, deltaPct)
	fmt.Printf("CPU per call (ns):\n")
	fmt.Printf("  full:               %7d ns  (%d ms total)\n", perFull, durFullNs/1_000_000)
	fmt.Printf("  minimal:            %7d ns  (%d ms total)\n", perMin, durMinNs/1_000_000)
	fmt.Printf("  delta:              %7d ns/call\n\n", perFull-perMin)
	fmt.Printf("At 10K errors/sec sustained:\n")
	fmt.Printf("  bytes saved/sec:    %d bytes  (%.2f MB/s)\n",
		deltaBytes*10000, float64(deltaBytes*10000)/1024/1024)
	fmt.Printf("  cpu saved/sec:      %.2f ms\n", float64(perFull-perMin)*10000/1e6)
	fmt.Printf("───────────────────────────────────────────\n\n")
}

