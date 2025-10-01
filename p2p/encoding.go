package p2p

import (
	"encoding/gob"
	"io"
)

type Decoder interface {
	Decode(io.Reader, *RPC) error
}

type GOBDecoder struct {
}

func (dec GOBDecoder) Decode(r io.Reader, msg *RPC) error {
	return gob.NewDecoder(r).Decode(msg)
}

type DefaultDecoder struct {
}

func (dec DefaultDecoder) Decode(r io.Reader, msg *RPC) error {
	peekBuffer := make([]byte, 1)
	if _, err := r.Read(peekBuffer); err != nil {
		return err

	}
	// In case of a stream we are not decoding what is being sent over the network
	// We are just setting Stream true so we can handle that in our logic
	stream := peekBuffer[0] == IncomingStream
	if stream {
		msg.Stream = true
		return nil
		// no reason to further decode because we are streaming
	}
	buffer := make([]byte, 1028)
	n, err := r.Read(buffer)
	if err != nil {
		return err
	}
	msg.Payload = buffer[:n]
	return nil
}
