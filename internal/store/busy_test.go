package store

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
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

// The extended result code of a transaction that read, then found the database
// changed when it came to write, is still "busy".
func TestIsBusyRecognizesAStaleReadSnapshot(t *testing.T) {
	writer, reader := twoHandles(t)
	if _, err := reader.db.Exec("BEGIN DEFERRED"); err != nil {
		t.Fatal(err)
	}
	defer reader.db.Exec("ROLLBACK")
	var height int
	if err := reader.db.QueryRow("SELECT COUNT(*) FROM cursor").Scan(&height); err != nil {
		t.Fatal(err)
	}
	if err := writer.Apply(ctx, 1, []byte{1}, true, nil); err != nil {
		t.Fatal(err)
	}
	_, err := reader.db.Exec("UPDATE cursor SET height = height")
	var e interface{ Code() int }
	if !errors.As(err, &e) || e.Code() == 5 {
		t.Fatalf("want an extended busy code, got %v", err)
	}
	if !IsBusy(err) {
		t.Fatalf("code %d must count as busy", e.Code())
	}
}

// database/sql replaces a connection it considers broken. The lock wait and
// foreign keys are per-connection settings, so the replacement needs them too.
func TestLockSettingsSurviveAReplacedConnection(t *testing.T) {
	s := open(t)
	conn, err := s.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	conn.Raw(func(any) error { return driver.ErrBadConn }) // discards this connection
	conn.Close()
	var timeout, foreignKeys int
	if err := s.db.QueryRow("PRAGMA busy_timeout").Scan(&timeout); err != nil {
		t.Fatal(err)
	}
	if err := s.db.QueryRow("PRAGMA foreign_keys").Scan(&foreignKeys); err != nil {
		t.Fatal(err)
	}
	if timeout != 5000 || foreignKeys != 1 {
		t.Fatalf("replacement connection has busy_timeout=%d foreign_keys=%d", timeout, foreignKeys)
	}
}

func TestOpenRejectsAnEmptyPath(t *testing.T) {
	t.Chdir(t.TempDir())
	if s, err := Open(""); err == nil {
		s.Close()
		t.Fatal("an empty path must be an error")
	}
	if entries, _ := os.ReadDir("."); len(entries) != 0 {
		t.Fatalf("an empty path created %q", entries[0].Name())
	}
}

func TestOpenKeepsItsSettingsWhenThePathHasAQuery(t *testing.T) {
	path := "file:" + filepath.Join(t.TempDir(), "t.db") + "?mode=rwc"
	holder, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer holder.Close()
	waiter, err := Open(path)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer waiter.Close()
	if _, err := waiter.db.Exec("PRAGMA busy_timeout = 50"); err != nil {
		t.Fatal(err)
	}
	tx, err := holder.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := waiter.db.Exec("UPDATE cursor SET height = height"); !IsBusy(err) {
		t.Fatalf("the write lock is not taken at BEGIN for this path: %v", err)
	}
}
