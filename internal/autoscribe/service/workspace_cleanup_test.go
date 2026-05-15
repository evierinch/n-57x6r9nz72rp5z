package service

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCleanupOldEntries_RemovesOldDirectories(t *testing.T) {
	root := t.TempDir()
	oldDir := filepath.Join(root, "old")
	newDir := filepath.Join(root, "new")

	if err := os.MkdirAll(filepath.Join(oldDir, "nested"), 0o755); err != nil {
		t.Fatalf("mkdir old: %v", err)
	}
	if err := os.MkdirAll(newDir, 0o755); err != nil {
		t.Fatalf("mkdir new: %v", err)
	}

	now := time.Now().UTC()
	oldTime := now.Add(-48 * time.Hour)
	if err := os.Chtimes(oldDir, oldTime, oldTime); err != nil {
		t.Fatalf("chtimes old: %v", err)
	}
	if err := os.Chtimes(newDir, now, now); err != nil {
		t.Fatalf("chtimes new: %v", err)
	}

	deleted, scanned, err := cleanupOldEntries(root, now.Add(-24*time.Hour), 100)
	if err != nil {
		t.Fatalf("cleanup: %v", err)
	}
	if scanned < 2 {
		t.Fatalf("expected scanned>=2, got %d", scanned)
	}
	if deleted != 1 {
		t.Fatalf("expected deleted=1, got %d", deleted)
	}
	if _, err := os.Stat(oldDir); !os.IsNotExist(err) {
		t.Fatalf("expected old dir removed, stat err=%v", err)
	}
	if _, err := os.Stat(newDir); err != nil {
		t.Fatalf("expected new dir kept, stat err=%v", err)
	}
}

func TestCleanupOldEntries_NonExistentDirOK(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")
	deleted, scanned, err := cleanupOldEntries(root, time.Now().UTC(), 100)
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if deleted != 0 || scanned != 0 {
		t.Fatalf("expected 0/0, got deleted=%d scanned=%d", deleted, scanned)
	}
}
