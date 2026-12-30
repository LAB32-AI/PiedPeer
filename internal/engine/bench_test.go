package engine

import (
	"fmt"
	"testing"
)

// The usage scanner sees every byte of an answer, on the node that serves
// it and again on the node that asked. One line of a streamed answer is
// one token.
//
//	go test ./internal/engine/ -run xxx -bench . -benchmem
func BenchmarkUsageScannerStream(b *testing.B) {
	line := []byte(fmt.Sprintf("data: {\"id\":\"chatcmpl-%d\",\"object\":\"chat.completion.chunk\",\"created\":1766800000,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\" word\"},\"finish_reason\":null}]}\n\n", 123456))
	b.SetBytes(int64(len(line)))
	b.ReportAllocs()
	u := NewUsageScanner("text/event-stream")
	for i := 0; i < b.N; i++ {
		u.Write(line)
	}
}
