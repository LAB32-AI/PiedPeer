package p2p

import (
	"net"
	"syscall"
	"testing"

	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

// A connection as libp2p hands it to a gater takes the buffer size; a
// thing that is not a TCP connection is left alone.
func TestSetSocketBuffer(t *testing.T) {
	l, err := manet.Listen(ma.StringCast("/ip4/127.0.0.1/tcp/0"))
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	go func() {
		if c, err := l.Accept(); err == nil {
			defer c.Close()
			_, _ = c.Read(make([]byte, 1))
		}
	}()
	c, err := manet.Dial(l.Multiaddr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	size := func(opt int) (n int) {
		sc, ok := c.(syscall.Conn)
		if !ok {
			t.Fatalf("%T gives no access to its socket", c)
		}
		raw, err := sc.SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		if err := raw.Control(func(fd uintptr) { n, _ = syscall.GetsockoptInt(int(fd), syscall.SOL_SOCKET, opt) }); err != nil {
			t.Fatal(err)
		}
		return n
	}
	const want = 32 << 10
	if size(syscall.SO_SNDBUF) == want {
		t.Skip("the system's own buffer already has the size this test sets")
	}
	setSocketBuffer(c, 0) // 0 = the system's own: nothing changes
	if got := size(syscall.SO_SNDBUF); got == want {
		t.Fatalf("size 0 changed the send buffer to %d", got)
	}
	setSocketBuffer(c, want)
	// Linux reports twice what was asked for.
	for name, opt := range map[string]int{"send": syscall.SO_SNDBUF, "receive": syscall.SO_RCVBUF} {
		if got := size(opt); got < want || got > 2*want {
			t.Errorf("%s buffer is %d bytes, want %d (or twice that)", name, got, want)
		}
	}
	setSocketBuffer(struct{ net.Addr }{}, want) // must not panic
}
