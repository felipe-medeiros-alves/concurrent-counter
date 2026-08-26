package counter

import (
	"strconv"
	"testing"
)

func BenchmarkAnalyseExistingCodes(b *testing.B) {
	exporter := New(
		WithShardCount(256),
		WithInitialShardCapacity(16),
	).(*Exporter)
	content := []byte("alpha\nbeta\ngamma\ndelta\nalpha\nbeta\n")

	exporter.Analyse(content)

	b.SetBytes(int64(len(content)))
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		exporter.Analyse(content)
	}
}

func BenchmarkAnalyseExistingCodesParallel(b *testing.B) {
	exporter := New(
		WithShardCount(256),
		WithInitialShardCapacity(16),
	).(*Exporter)
	content := []byte("alpha\nbeta\ngamma\ndelta\nalpha\nbeta\n")

	exporter.Analyse(content)

	b.SetBytes(int64(len(content)))
	b.ReportAllocs()
	b.ResetTimer()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			exporter.Analyse(content)
		}
	})
}

func BenchmarkAnalyseNewCodes(b *testing.B) {
	exporter := New(
		WithShardCount(256),
		WithInitialShardCapacity(16),
	).(*Exporter)

	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		var buf [64]byte
		content := buf[:0]
		content = append(content, "code-"...)
		content = strconv.AppendInt(content, int64(i), 10)
		content = append(content, '\n')
		exporter.Analyse(content)
	}
}
