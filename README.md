# Concurrent Counter

This repository contains the solution for the `Custom String Counter` challenge.

## Requirements

- Go 1.22 or newer

## Run the Test Suite

Run all unit tests:

```bash
go test ./...
```

Run tests with the race detector:

```bash
go test -race ./...
```

Run tests with coverage:

```bash
go test -cover ./...
```

## Run Benchmarks

Run all benchmarks with memory allocation metrics:

```bash
go test -run=^$ -bench=. -benchmem ./...
```

## Validation Results

Latest local validation run:

```text
go test -count=1 ./...
ok  	github.com/felipe-medeiros-alves/concurrent-counter	0.032s

go test -race -count=1 ./...
ok  	github.com/felipe-medeiros-alves/concurrent-counter	1.145s

go test -cover ./...
ok  	github.com/felipe-medeiros-alves/concurrent-counter	0.043s	coverage: 89.6% of statements
```

Latest benchmark run:

```text
goos: linux
goarch: amd64
pkg: github.com/felipe-medeiros-alves/concurrent-counter
cpu: 12th Gen Intel(R) Core(TM) i5-1235U
BenchmarkAnalyseExistingCodes-12             8736506    143.5 ns/op    236.87 MB/s    0 B/op      0 allocs/op
BenchmarkAnalyseExistingCodesParallel-12     6408259    182.9 ns/op    185.85 MB/s    0 B/op      0 allocs/op
BenchmarkAnalyseNewCodes-12                  3228069    354.7 ns/op                  229 B/op      2 allocs/op
PASS
ok  	github.com/felipe-medeiros-alves/concurrent-counter	4.322s
```

## What These Checks Cover

- `go test ./...` verifies parsing, counting, subscribers, shutdown, and validation errors.
- `go test -race ./...` verifies concurrent access under the Go race detector.
- `go test -cover ./...` reports statement coverage.
- `go test -bench=. -benchmem ./...` reports hot-path throughput and allocation behavior.
