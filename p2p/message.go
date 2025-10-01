package p2p

import "net"

const (
	IncomingMessage = 0x2
	IncomingStream  = 0x1
)

// RPC represents any arbitrary data that is being sent over
// each transport between two nodes in the network
type RPC struct {
	Payload []byte
	From    net.Addr
	Stream  bool
}
