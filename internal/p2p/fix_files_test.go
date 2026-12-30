package p2p

import (
	"testing"
	"time"
)

// fixFilesWriter records the time each chunk was given to be written.
type fixFilesWriter struct {
	waits []time.Duration
	sizes []int
}

func (w *fixFilesWriter) SetWriteDeadline(t time.Time) error {
	w.waits = append(w.waits, time.Until(t))
	return nil
}

func (w *fixFilesWriter) Write(p []byte) (int, error) {
	w.sizes = append(w.sizes, len(p))
	return len(p), nil
}

// Finding S16: every 64 kB of a piece gets its own time to be written, and
// under a speed cap that time is longer than the chunk takes at the cap.
func TestUploadWriteDeadlineMovesWithProgress(t *testing.T) {
	u := newUploads(8, 0)
	w := &fixFilesWriter{}
	if n, err := u.write(w, make([]byte, 3*uploadChunk+10)); err != nil || n != 3*uploadChunk+10 {
		t.Fatal(n, err)
	}
	if len(w.waits) != 4 || len(w.sizes) != 4 || w.sizes[3] != 10 {
		t.Fatalf("chunks %v, deadlines %v", w.sizes, w.waits)
	}
	for _, d := range w.waits {
		if d > uploadChunkWait || d < uploadChunkWait-time.Second {
			t.Fatalf("a chunk was given %v, want %v", d, uploadChunkWait)
		}
	}
	for _, kbps := range []int{1, 10, 100, 1000, 100000} {
		u := newUploads(8, kbps)
		atCap := time.Duration(uploadChunk) * time.Second / time.Duration(kbps*1000)
		if got := u.chunkWait(); got < uploadChunkWait+atCap || got < 2*atCap {
			t.Errorf("cap %d kB/s: a chunk takes %v at the cap and is given %v", kbps, atCap, got)
		}
	}
	// The pause for the speed cap is not part of a chunk's time.
	u = newUploads(8, 640) // 64 kB take 0.1 s
	w = &fixFilesWriter{}
	if _, err := u.write(w, make([]byte, 3*uploadChunk)); err != nil {
		t.Fatal(err)
	}
	for _, d := range w.waits {
		if d < u.chunkWait()-time.Second {
			t.Fatalf("under a cap a chunk was given %v of %v", d, u.chunkWait())
		}
	}
}
