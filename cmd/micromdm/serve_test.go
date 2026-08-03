package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/boltdb/bolt"
)

func TestBoltBackup(t *testing.T) {
	dir := t.TempDir()
	db, err := bolt.Open(filepath.Join(dir, "micromdm.db"), 0644, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	if err := db.Update(func(tx *bolt.Tx) error {
		b, err := tx.CreateBucket([]byte("devices"))
		if err != nil {
			return err
		}
		return b.Put([]byte("udid"), []byte("serial"))
	}); err != nil {
		t.Fatal(err)
	}

	rr := httptest.NewRecorder()
	boltBackup(db)(rr, httptest.NewRequest("GET", "/boltbackup", nil))

	if rr.Code != http.StatusOK {
		t.Fatalf("got status %d, want 200: %s", rr.Code, rr.Body.String())
	}
	if got := rr.Body.Len(); got == 0 {
		t.Fatal("empty backup body")
	}

	// The snapshot must be a usable BoltDB file with the original contents.
	backupPath := filepath.Join(dir, "backup.db")
	if err := os.WriteFile(backupPath, rr.Body.Bytes(), 0644); err != nil {
		t.Fatal(err)
	}
	restored, err := bolt.Open(backupPath, 0400, &bolt.Options{ReadOnly: true})
	if err != nil {
		t.Fatalf("reopening backup: %v", err)
	}
	defer restored.Close()

	if err := restored.View(func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("devices"))
		if b == nil {
			t.Fatal("devices bucket missing from backup")
		}
		if got := string(b.Get([]byte("udid"))); got != "serial" {
			t.Fatalf("got %q, want %q", got, "serial")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}

	// The temporary snapshot must not be left behind next to the database.
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if filepath.Ext(e.Name()) == ".db" && e.Name() != "micromdm.db" && e.Name() != "backup.db" {
			t.Errorf("leftover temp file %q", e.Name())
		}
	}
}

// TestBoltBackupRejectsConcurrent verifies a second backup is refused while one
// is running, so overlapping read transactions cannot pin the freelist.
func TestBoltBackupRejectsConcurrent(t *testing.T) {
	dir := t.TempDir()
	db, err := bolt.Open(filepath.Join(dir, "micromdm.db"), 0644, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	handler := boltBackup(db)

	released := make(chan struct{})
	inFlight := make(chan struct{})
	go func() {
		// blockingWriter holds the handler inside its response write until the
		// test releases it, simulating a slow client.
		handler(&blockingResponseWriter{
			ResponseWriter: httptest.NewRecorder(),
			started:        inFlight,
			release:        released,
		}, httptest.NewRequest("GET", "/boltbackup", nil))
	}()

	<-inFlight

	rr := httptest.NewRecorder()
	handler(rr, httptest.NewRequest("GET", "/boltbackup", nil))
	if rr.Code != http.StatusConflict {
		t.Fatalf("got status %d, want 409", rr.Code)
	}

	close(released)
}

type blockingResponseWriter struct {
	http.ResponseWriter
	started chan struct{}
	release chan struct{}
	once    bool
}

func (w *blockingResponseWriter) Write(p []byte) (int, error) {
	if !w.once {
		w.once = true
		close(w.started)
		<-w.release
	}
	return w.ResponseWriter.Write(p)
}
