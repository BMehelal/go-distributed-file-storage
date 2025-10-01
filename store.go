package main

import (
	// "bytes"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"io"
	//"io/fs"
	"log"
	"os"
	"strings"
)

const defaultRootFolderName = "ggnework"

// filename => clown.jpg
// path => transformFunc(key) => ROOT/id/path
func CASPathTransformFunc(key string) PathKey {
	hash := sha1.Sum([]byte(key))
	hashString := hex.EncodeToString(hash[:])
	blocksize := 5
	sliceLength := len(hashString) / blocksize
	paths := make([]string, sliceLength)
	for i := 0; i < sliceLength; i++ {
		from, to := i*blocksize, (i*blocksize)+blocksize
		paths[i] = hashString[from:to]
	}

	return PathKey{PathName: strings.Join(paths, "/"), FileName: hashString}
}

type PathTransformFunc func(string) PathKey

type PathKey struct {
	PathName string
	FileName string
}

func (p PathKey) FullPath() string {
	return fmt.Sprintf("%s/%s", p.PathName, p.FileName)
}

type StoreOps struct {
	// Root is the folder name of the root
	// containing all the files/folders of the system
	Root string

	PathTransformFunc PathTransformFunc
}

var DefaultPathTransformFunc = func(key string) PathKey {
	return PathKey{PathName: key, FileName: key}
}

type Store struct {
	StoreOps
}

func (s *Store) Has(id string, key string) bool {
	pathKey := s.PathTransformFunc(key)
	fullPathWithRoot := fmt.Sprintf("%s/%s/%s", s.Root, id, pathKey.FullPath())

	// os.Stat returns nil error if the file exists.
	// It returns an error (like fs.ErrNotExist) if it doesn't exist or other issues.
	_, err := os.Stat(fullPathWithRoot)

	// If err is nil, the file exists, so we "have" it. Return true.
	// If err is not nil (including fs.ErrNotExist or other errors), we don't "have" it
	// in an accessible way, so return false.
	return err == nil
}

func (s *Store) Clear() error {
	return os.RemoveAll(s.Root)
}

func (p PathKey) FirstPathName() string {
	paths := strings.Split(p.PathName, "/")
	if len(paths) == 0 {
		return ""
	}
	return paths[0]
}
func (s *Store) Delete(id string, key string) error {
	pathKey := s.PathTransformFunc(key)
	defer func() {
		log.Printf("Deleted [%s] from disk", pathKey.FileName)
	}()
	firstPathNameWithRoot := fmt.Sprintf("%s/%s/%s", s.Root, id, pathKey.FirstPathName())
	return os.RemoveAll(firstPathNameWithRoot)
}

func NewStore(opts StoreOps) *Store {
	if opts.PathTransformFunc == nil {
		opts.PathTransformFunc = DefaultPathTransformFunc
	}
	if len(opts.Root) == 0 {
		opts.Root = defaultRootFolderName
	}

	return &Store{StoreOps: opts}
}

// TODO:Instead of copying directly to a reader we first copy this into a buffer.
// Maybe just return the File from the readStream?
func (s *Store) Read(id string, key string) (int64, io.Reader, error) {
	return s.readStream(id, key)

}
func (s *Store) readStream(id string, key string) (int64, io.ReadCloser, error) {
	pathKey := s.PathTransformFunc(key)
	fullPathWithRoot := fmt.Sprintf("%s/%s/%s", s.Root, id, pathKey.FullPath())

	file, err := os.Open(fullPathWithRoot)
	if err != nil {
		return 0, nil, err
	}
	fi, err := file.Stat()
	if err != nil {
		return 0, nil, err
	}
	return fi.Size(), file, nil
}

func (s *Store) Write(id string, key string, reader io.Reader) (int64, error) {
	return s.writeStream(id, key, reader)
}

func (s *Store) WriteDecrypt(encKey []byte, id string, key string, reader io.Reader) (int64, error) {
	f, err := s.openFileForWriting(id, key)
	if err != nil {
		return 0, err
	}
	n, err := copyDecrypt(encKey, reader, f)

	return int64(n), err
}
func (s *Store) openFileForWriting(id string, key string) (*os.File, error) {
	pathKey := s.PathTransformFunc(key)
	pathNameWithRoot := fmt.Sprintf("%s/%s/%s", s.Root, id, pathKey.PathName)
	if err := os.MkdirAll(pathNameWithRoot, os.ModePerm); err != nil {

		return nil, err
	}

	fullPathWithRoot := fmt.Sprintf("%s/%s/%s", s.Root, id, pathKey.FullPath())
	return os.Create(fullPathWithRoot)

}
func (s *Store) writeStream(id string, key string, reader io.Reader) (int64, error) {
	f, err := s.openFileForWriting(id, key)
	if err != nil {
		return 0, err
	}
	return io.Copy(f, reader)

}
