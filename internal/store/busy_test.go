package store

import (
	"errors"
	"fmt"
	"path/filepath"
	"testing"
)

// twoHandles opens one database file twice, as the collector and the notifier
// processes do. The second handle gives up on a held lock after 50 ms.
func twoHandles(t *testing.T) (*Store, *Store) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "t.db")
	var out [2]*Store
	for i := range out {
		s, err := Open(path)
		if err != nil {
			t.Fatalf("Open: %v", err)
		}
		t.Cleanup(func() { s.Close() })
		out[i] = s
	}
	if _, err := out[1].db.Exec("PRAGMA busy_timeout = 50"); err != nil {
		t.Fatal(err)
	}
	return out[0], out[1]
}

func TestIsBusyRecognizesAHeldWriteLock(t *testing.T) {
	holder, waiter := twoHandles(t)
	initNotices(t, waiter, 1)
	if _, err := holder.db.Exec("BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer holder.db.Exec("ROLLBACK")
	_, err := waiter.QueueNotifications(ctx, "mainnet", "-100", 1000)
	if !IsBusy(err) {
		t.Fatalf("want a busy error, got %v", err)
	}
	if !IsBusy(fmt.Errorf("wrapped: %w", err)) {
		t.Fatal("a wrapped busy error must still count as busy")
	}
	if IsBusy(nil) || IsBusy(errors.New("database is locked")) {
		t.Fatal("nil and unrelated errors are not busy")
	}
}

// A transaction that reads first and writes later can not wait for the lock
// when it comes to write: SQLite fails it at once if another connection wrote
// in between. Taking the write lock at BEGIN makes it wait its turn instead.
func TestWriteTransactionsTakeTheLockAtBegin(t *testing.T) {
	holder, waiter := twoHandles(t)
	tx, err := holder.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := waiter.db.Exec("UPDATE cursor SET height = height"); !IsBusy(err) {
		t.Fatalf("an open write transaction must already hold the write lock; the other writer got %v", err)
	}
}
