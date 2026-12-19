package source

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// BlobStore persists fetched source payloads content-addressed under
// <dataDir>/blobs/sha256/<sha256>. Writes are atomic: write temp file in the
// same directory, fsync, rename into place. Directories are 0700 and files
// 0600. The blob store is intentionally not tied to a transaction: callers
// write the blob before applying a source run in the database (blob first,
// then DB transaction).
type BlobStore struct {
	Dir string
}

// BlobRef identifies a stored payload.
type BlobRef struct {
	SHA256 string
	Size   int64
	Path   string
}

// NewBlobStore returns the blob store rooted at <dataDir>/blobs/sha256.
func NewBlobStore(dataDir string) *BlobStore {
	return &BlobStore{Dir: filepath.Join(dataDir, "blobs", "sha256")}
}

func (b *BlobStore) ensureDir() error {
	if err := os.MkdirAll(b.Dir, 0o700); err != nil {
		return fmt.Errorf("blob: create dir: %w", err)
	}
	if err := os.Chmod(b.Dir, 0o700); err != nil {
		return fmt.Errorf("blob: chmod dir: %w", err)
	}
	return nil
}

// Path returns the final path for a hex sha256 digest.
func (b *BlobStore) Path(sha string) string {
	return filepath.Join(b.Dir, sha)
}

// Put stores data and returns its content address. Writing the same content
// again is a no-op. Partial/temp files never become visible under the digest
// name.
func (b *BlobStore) Put(data []byte) (BlobRef, error) {
	if b == nil || b.Dir == "" {
		return BlobRef{}, errors.New("blob: store is not configured")
	}
	if err := b.ensureDir(); err != nil {
		return BlobRef{}, err
	}
	sum := sha256.Sum256(data)
	sha := hex.EncodeToString(sum[:])
	final := b.Path(sha)
	if fi, err := os.Stat(final); err == nil && fi.Size() == int64(len(data)) {
		return BlobRef{SHA256: sha, Size: int64(len(data)), Path: final}, nil
	}
	tmp, err := os.CreateTemp(b.Dir, ".tmp-*")
	if err != nil {
		return BlobRef{}, fmt.Errorf("blob: create temp: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if err := tmp.Chmod(0o600); err != nil {
		cleanup()
		return BlobRef{}, fmt.Errorf("blob: chmod temp: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		cleanup()
		return BlobRef{}, fmt.Errorf("blob: write temp: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return BlobRef{}, fmt.Errorf("blob: sync temp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return BlobRef{}, fmt.Errorf("blob: close temp: %w", err)
	}
	if err := os.Rename(tmpName, final); err != nil {
		_ = os.Remove(tmpName)
		return BlobRef{}, fmt.Errorf("blob: rename temp: %w", err)
	}
	_ = os.Chmod(final, 0o600)
	// Best-effort directory sync so the rename is durable.
	if dir, err := os.Open(b.Dir); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}
	return BlobRef{SHA256: sha, Size: int64(len(data)), Path: final}, nil
}

// Get reads a blob by digest.
func (b *BlobStore) Get(sha string) ([]byte, error) {
	if b == nil || b.Dir == "" {
		return nil, errors.New("blob: store is not configured")
	}
	f, err := os.Open(b.Path(sha))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, os.ErrNotExist
		}
		return nil, fmt.Errorf("blob: open: %w", err)
	}
	defer func() { _ = f.Close() }()
	return io.ReadAll(f)
}
