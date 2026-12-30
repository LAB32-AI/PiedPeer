package p2p

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"runtime"
	"testing"

	"google.golang.org/protobuf/encoding/protodelim"
	"google.golang.org/protobuf/proto"

	pb "github.com/LAB32-AI/PiedPeer/internal/proto"
)

// readMsg reads what protodelim reads, for messages around every size at
// which it changes its way of reading, and leaves the reader at the next
// message.
func TestReadMsgReadsWhatProtodelimWrites(t *testing.T) {
	for _, size := range []int{0, 1, 100, 4090, 4096, 4097, 8191, 8192, 8193, 12288, 100000, 1 << 20, 1<<20 + 1, 2<<20 - 7} {
		want := &pb.SignedRoster{Roster: bytes.Repeat([]byte{byte(size)}, size)}
		var wire bytes.Buffer
		for i := 0; i < 2; i++ {
			if _, err := protodelim.MarshalTo(&wire, want); err != nil {
				t.Fatal(err)
			}
		}
		// One byte at a time: nothing may depend on how the bytes arrive.
		for _, src := range []io.Reader{bytes.NewReader(wire.Bytes()), iotestOneByte{bytes.NewReader(wire.Bytes())}} {
			r := newReader(src)
			for i := 0; i < 2; i++ {
				var got pb.SignedRoster
				if err := readMsg(r, &got, 4<<20); err != nil {
					t.Fatalf("size %d, message %d: %v", size, i, err)
				}
				if !proto.Equal(&got, want) {
					t.Fatalf("size %d, message %d: read something else", size, i)
				}
			}
			var more pb.SignedRoster
			if err := readMsg(r, &more, 4<<20); err != io.EOF {
				t.Fatalf("size %d: after the last message: %v, want io.EOF", size, err)
			}
		}
	}
}

type iotestOneByte struct{ r io.Reader }

func (o iotestOneByte) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	return o.r.Read(p[:1])
}

// A length above the limit is refused; a message that ends early is an
// unexpected end, never io.EOF (which callers take for "nothing was sent").
func TestReadMsgRefusals(t *testing.T) {
	var m pb.SignedRoster
	over := binary.AppendUvarint(nil, 4097)
	if err := readMsg(newReader(bytes.NewReader(append(over, make([]byte, 4097)...))), &m, 4096); err == nil {
		t.Fatal("a message above the limit was read")
	}
	for _, c := range []struct{ claimed, sent int }{{100, 99}, {5000, 0}, {5000, 4999}, {100000, 50000}} {
		data := append(binary.AppendUvarint(nil, uint64(c.claimed)), make([]byte, c.sent)...)
		if err := readMsg(newReader(bytes.NewReader(data)), &m, 1<<20); err != io.ErrUnexpectedEOF {
			t.Fatalf("%d bytes of %d: %v, want io.ErrUnexpectedEOF", c.sent, c.claimed, err)
		}
	}
	if err := readMsg(newReader(bytes.NewReader([]byte{0x80})), &m, 1<<20); err != io.ErrUnexpectedEOF {
		t.Fatalf("a cut length: %v", err)
	}
}

// S4: the memory taken for a message follows the bytes that arrived, not
// the length the sender stated.
func TestReadMsgAllocatesWhatArrived(t *testing.T) {
	const claimed, sent = 4 << 20, 10000
	pr, pw := io.Pipe()
	defer pw.Close()
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	done := make(chan error, 1)
	r := bufio.NewReaderSize(pr, 4<<10)
	go func() {
		var m pb.SignedRoster
		done <- readMsg(r, &m, claimed)
	}()
	// A pipe hands bytes over directly: Write returns when the reader has
	// taken all of them. After that nothing is sent, and the reader waits.
	if _, err := pw.Write(append(binary.AppendUvarint(nil, claimed), make([]byte, sent)...)); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	got := after.TotalAlloc - before.TotalAlloc
	t.Logf("%d bytes arrived of %d stated: %d bytes allocated", sent, claimed, got)
	if got > 64<<10 {
		t.Fatalf("%d bytes arrived of a message of %d: %d bytes were allocated", sent, claimed, got)
	}
	pw.CloseWithError(io.ErrClosedPipe)
	if err := <-done; err == nil {
		t.Fatal("a message that never arrived was read")
	}
}
