package p2p

import (
	ma "github.com/multiformats/go-multiaddr"
	manet "github.com/multiformats/go-multiaddr/net"
)

// PublicAddr reports whether computers on other networks can dial the
// address: the test behind the relay's "no public address found".
func PublicAddr(addr string) (bool, error) {
	a, err := ma.NewMultiaddr(addr)
	if err != nil {
		return false, err
	}
	return manet.IsPublicAddr(a), nil
}
