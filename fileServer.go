package main

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	"github.com/bmehelal/foreverstore/p2p"
)

type FileServerOpts struct {
	ID                string
	EncKey            []byte
	StorageRoot       string
	PathTransformFunc PathTransformFunc
	Transport         p2p.Transport
	BootStrapNodes    []string
}
type FileServer struct {
	FileServerOpts
	peerLock sync.Mutex
	peers    map[string]p2p.Peer
	store    *Store
	quitch   chan struct{}
}

func NewFileServer(opts FileServerOpts) *FileServer {
	storeOpts := StoreOps{Root: opts.StorageRoot, PathTransformFunc: opts.PathTransformFunc}
	if len(opts.ID) == 0 {
		opts.ID = generateID()
	}
	return &FileServer{store: NewStore(storeOpts), FileServerOpts: opts, quitch: make(chan struct{}), peers: make(map[string]p2p.Peer)}
}

func (s *FileServer) handleMessage(from string, msg *Message) error {
	switch v := msg.Payload.(type) {
	case MessageStoreFile:
		fmt.Println("case1")
		return s.handleMessageStoreFile(from, v)
	case MessageGetFile:
		fmt.Println("i'm in this case2")
		fmt.Printf("Handling GET for key %s. Does this peer have it? %t\n", v.Key, s.store.Has(s.ID, v.Key))
		return s.handleMessageGetFile(from, v)
	}
	return nil

}
func (s *FileServer) handleMessageGetFile(from string, msg MessageGetFile) error {
	if !s.store.Has(s.ID, msg.Key) {
		return fmt.Errorf("[%s] need to server file (%s) but it doesn't exist disk", s.Transport.Addr(), msg.Key)
	}
	fmt.Printf("[%s] serving file (%s) over the network\n", s.Transport.Addr(), msg.Key)
	fileSize, reader, err := s.store.Read(msg.ID, msg.Key)
	if err != nil {
		return err
	}
	if readCloser, ok := reader.(io.ReadCloser); ok {
		fmt.Println("closing readCloser")
		defer readCloser.Close()
	}

	peer, ok := s.peers[from]
	if !ok {
		return fmt.Errorf("peer %s not in map", from)
	}
	// First send the "IncomingStream" byte to the peer and then we can send the file size.
	// the file size as an int64
	peer.Send([]byte{p2p.IncomingStream})

	binary.Write(peer, binary.LittleEndian, fileSize)
	n, err := io.Copy(peer, reader)
	if err != nil {
		return err
	}
	fmt.Printf("[%s] written (%d) btyes over the network to %s\n", s.Transport.Addr(), n, from)
	return nil
}

func (s *FileServer) handleMessageStoreFile(from string, msg MessageStoreFile) error {
	peer, ok := s.peers[from]
	if !ok {
		return fmt.Errorf("peer (%s) could not be found in the peer list", from)
	}
	fmt.Println("writing")
	n, err := s.store.Write(msg.ID, msg.Key, io.LimitReader(peer, msg.Size))
	if err != nil {
		return err
	}
	fmt.Printf("[%s] written %d bytes to disk\n", s.Transport.Addr(), n)
	peer.CloseStream()
	return nil
}
func (s *FileServer) bootstrapNetwork() error {
	for _, addr := range s.BootStrapNodes {
		if len(addr) == 0 {
			continue
		}
		go func(addr string) {
			fmt.Printf("[%s] attemping to connect with remote: %s\n", s.Transport.Addr(), addr)
			if err := s.Transport.Dial(addr); err != nil {
				log.Println("Dial error: ", err)

			}
		}(addr)

	}
	return nil
}
func (s *FileServer) Start() error {
	if err := s.Transport.ListenAndAccept(); err != nil {

		return err
	}
	if len(s.BootStrapNodes) != 0 {
		s.bootstrapNetwork()
	}
	s.loop()
	return nil

}
func (s *FileServer) OnPeer(p p2p.Peer) error {
	s.peerLock.Lock()
	defer s.peerLock.Unlock()
	s.peers[p.RemoteAddr().String()] = p
	log.Printf("Connected with remote %s, total peers: %d", p.RemoteAddr(), len(s.peers))
	return nil
}

type Message struct {
	// From    string
	Payload any
}

type MessageStoreFile struct {
	ID   string
	Key  string
	Size int64
}

type MessageGetFile struct {
	ID  string
	Key string
}

func (s *FileServer) broadcast(msg *Message) error {
	buffer := new(bytes.Buffer)
	if err := gob.NewEncoder(buffer).Encode(&msg); err != nil {
		return err
	}
	for _, peer := range s.peers {
		peer.Send([]byte{p2p.IncomingMessage})
		if err := peer.Send(buffer.Bytes()); err != nil {
			return err
		}
	}
	return nil
}

func (s *FileServer) Get(key string) (io.Reader, error) {
	if s.store.Has(s.ID, key) {
		fmt.Printf("[%s] serving file (%s) from local disk", s.Transport.Addr(), key)
		_, reader, err := s.store.Read(s.ID, key)
		return reader, err
	}
	fmt.Printf("[%s] don't have file (%s) locally\n", s.Transport.Addr(), key)
	msg := Message{
		Payload: MessageGetFile{
			ID:  s.ID,
			Key: hashKey(key),
		},
	}
	if err := s.broadcast(&msg); err != nil {
		return nil, err
	}
	time.Sleep(3 * time.Millisecond)
	// we have to open up a stream here
	for _, peer := range s.peers {
		// First we want to read the read size so we can limit the amount of bytes that we read
		// from the connection, so it will not keep hanging.
		var fileSize int64
		binary.Read(peer, binary.LittleEndian, &fileSize)
		n, err := s.store.WriteDecrypt(s.EncKey, s.ID, key, io.LimitReader(peer, fileSize))
		if err != nil {
			return nil, err
		}

		fmt.Printf("[%s] recieved (%d) bytes over the network from (%s)\n", s.Transport.Addr(), n, peer.RemoteAddr().String())

		peer.CloseStream()
	}
	_, reader, err := s.store.Read(s.ID, key)
	return reader, err
}

func (s *FileServer) Store(key string, reader io.Reader) error {
	var (
		fileBuffer = new(bytes.Buffer)
		tee        = io.TeeReader(reader, fileBuffer)
	)
	size, err := s.store.Write(s.ID, key, tee)
	if err != nil {
		return err
	}
	msg := Message{
		Payload: MessageStoreFile{
			ID:   s.ID,
			Key:  hashKey(key),
			Size: size + 16,
		},
	}
	if err := s.broadcast(&msg); err != nil {
		return err
	}
	time.Sleep(time.Millisecond * 500)
	// TODO: use a a multiwriter here
	peers := []io.Writer{}
	for _, peer := range s.peers {
		peers = append(peers, peer)
	}
	mw := io.MultiWriter(peers...)
	mw.Write([]byte{p2p.IncomingStream})
	n, err := copyEncrypt(s.EncKey, fileBuffer, mw)
	if err != nil {
		return err
	}

	fmt.Printf("[%s]recieved and written bytes (%d) to disk: \n", s.Transport.Addr(), n)
	return nil
	// return s.broadcast(&Message{From: "todo", Payload: p})
}
func (s *FileServer) Stop() {
	close(s.quitch)
}
func (s *FileServer) loop() {
	defer func() {
		log.Println("file server stopped due to user quit action")
		s.Transport.Close()
	}()

	for {
		select {
		case rpc := <-s.Transport.Consume():
			var msg Message

			if err := gob.NewDecoder(bytes.NewReader(rpc.Payload)).Decode(&msg); err != nil {
				log.Println("there is an error the the decoder", err)
			}
			if err := s.handleMessage(rpc.From.String(), &msg); err != nil {
				log.Println("handle message error:", err)

			}
		case <-s.quitch:
			return
		}
	}
}

// func (s *FileServer) Store(key string, reader io.Reader) (int64, error) {
// 	return s.store.writeStream(key, reader)
// }

func init() {
	gob.Register(MessageStoreFile{})
	gob.Register(MessageGetFile{})
}
