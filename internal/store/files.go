package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

type FileStore struct {
	root string
}

func NewFileStore(root string) *FileStore { return &FileStore{root: root} }

func (s *FileStore) Save(ctx context.Context, url string, fetchedAt time.Time, body []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	nameHash := sha256.Sum256([]byte(fmt.Sprintf("%s|%d", url, fetchedAt.UnixNano())))
	name := hex.EncodeToString(nameHash[:]) + ".html"
	if err := os.MkdirAll(s.root, 0o755); err != nil {
		return "", fmt.Errorf("create raw directory: %w", err)
	}
	path := filepath.Join(s.root, name)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		return "", fmt.Errorf("write raw page: %w", err)
	}
	return path, nil
}
