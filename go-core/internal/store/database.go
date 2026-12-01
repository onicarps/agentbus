package store

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"runtime"
	"sync"
)

var ErrStoreClosed = errors.New("store closed")

// Database is the lifetime-managed borrowing API. It deliberately does not
// expose *sql.DB or untracked connections that could outlive restore exclusion.
type Database struct{ store *EventStore }

func (s *EventStore) beginWork(parent context.Context) (context.Context, func(), error) {
	s.closeMu.Lock()
	defer s.closeMu.Unlock()
	if s.closedB {
		return nil, nil, ErrStoreClosed
	}
	ctx, cancel := context.WithCancel(parent)
	s.nextBorrower++
	id := s.nextBorrower
	if s.borrowers == nil {
		s.borrowers = make(map[uint64]context.CancelFunc)
	}
	s.borrowers[id] = cancel
	s.txWg.Add(1)
	var once sync.Once
	return ctx, func() {
		once.Do(func() {
			cancel()
			s.closeMu.Lock()
			delete(s.borrowers, id)
			s.closeMu.Unlock()
			s.txWg.Done()
		})
	}, nil
}

func (db *Database) Exec(query string, args ...any) (sql.Result, error) {
	ctx, finish, err := db.store.beginWork(context.Background())
	if err != nil {
		return nil, err
	}
	defer finish()
	return db.store.db.ExecContext(ctx, query, args...)
}

// Row defers borrowing until Scan, so an ignored QueryRow cannot leak a lease.
type Row struct {
	db    *Database
	query string
	args  []any
	mu    sync.Mutex
	used  bool
}

func (db *Database) QueryRow(query string, args ...any) *Row {
	copied := make([]any, len(args))
	for i, arg := range args {
		if named, ok := arg.(sql.NamedArg); ok {
			named.Value = cloneRowArg(named.Value)
			copied[i] = named
		} else {
			copied[i] = cloneRowArg(arg)
		}
	}
	return &Row{db: db, query: query, args: copied}
}

func cloneRowArg(arg any) any {
	return cloneRowArgDepth(arg, 0)
}

func cloneRowArgDepth(arg any, depth int) any {
	if arg == nil || depth > 16 {
		return arg
	}
	if b, ok := arg.([]byte); ok && b != nil {
		copyOfB := make([]byte, len(b))
		copy(copyOfB, b)
		return copyOfB
	}
	if nullable, ok := arg.(sql.Null[[]byte]); ok {
		nullable.V = cloneRowArgDepth(nullable.V, depth+1).([]byte)
		return nullable
	}
	rv := reflect.ValueOf(arg)
	if rv.Kind() == reflect.Slice && rv.Type().Elem().Kind() == reflect.Uint8 && !rv.IsNil() {
		cloned := reflect.MakeSlice(rv.Type(), rv.Len(), rv.Len())
		reflect.Copy(cloned, rv)
		return cloned.Interface()
	}
	if rv.Kind() != reflect.Pointer {
		return arg
	}
	if rv.IsNil() {
		return arg
	}
	elem := rv.Elem()
	cloned := cloneRowArgDepth(elem.Interface(), depth+1)
	copyPtr := reflect.New(elem.Type())
	if cloned != nil {
		if cv := reflect.ValueOf(cloned); cv.Type().AssignableTo(elem.Type()) {
			copyPtr.Elem().Set(cv)
			return copyPtr.Convert(rv.Type()).Interface()
		}
	}
	copyPtr.Elem().Set(elem)
	return copyPtr.Convert(rv.Type()).Interface()
}

func (r *Row) Scan(dest ...any) error {
	r.mu.Lock()
	if r.used {
		r.mu.Unlock()
		return errors.New("row already scanned")
	}
	r.used = true
	r.mu.Unlock()
	ctx, finish, err := r.db.store.beginWork(context.Background())
	if err != nil {
		return err
	}
	defer finish()
	return r.db.store.db.QueryRowContext(ctx, r.query, r.args...).Scan(dest...)
}

// Transaction is drained on Commit/Rollback and canceled after shutdown grace.
type Transaction struct {
	tx     *sql.Tx
	conn   *sql.Conn
	store  *EventStore
	ctx    context.Context
	ended  *txCompletion
	finish func()
	done   chan struct{}
	once   sync.Once
}

func (db *Database) Begin() (*Transaction, error) {
	return db.BeginTx(context.Background(), nil)
}

func (db *Database) BeginTx(parent context.Context, opts *sql.TxOptions) (*Transaction, error) {
	ctx, finish, err := db.store.beginWork(parent)
	if err != nil {
		return nil, err
	}
	ended := newTxCompletion()
	ctx = context.WithValue(ctx, txCompletionKey{}, ended)
	conn, err := db.store.db.Conn(ctx)
	if err != nil {
		finish()
		return nil, err
	}
	if err := db.store.repairCapture(ctx, conn); err != nil {
		conn.Close()
		finish()
		return nil, err
	}
	tx, err := conn.BeginTx(ctx, opts)
	if err != nil {
		conn.Close()
		finish()
		return nil, err
	}
	if !ended.bound.Load() {
		_ = tx.Rollback()
		conn.Close()
		finish()
		return nil, errors.New("managed transaction did not start on a tracked SQLite connection")
	}
	managed := &Transaction{tx: tx, conn: conn, store: db.store, ctx: ctx, ended: ended, finish: finish, done: make(chan struct{})}
	go func() {
		select {
		case <-ctx.Done():
			_ = managed.Rollback()
		case <-managed.done:
		}
	}()
	return managed, nil
}

func (tx *Transaction) finished() {
	tx.once.Do(func() {
		close(tx.done)
		if tx.ended.bad.Load() {
			// database/sql's closemuRUnlockCondReleaseConn discards the
			// underlying connection after Commit/Rollback returns driver.ErrBadConn.
			// Calling Close here first would mark the *sql.Conn done with err=nil
			// and return the broken connection to the pool.
			for !errors.Is(tx.conn.Raw(func(any) error { return nil }), sql.ErrConnDone) {
				runtime.Gosched()
			}
		} else {
			_ = tx.conn.Close()
		}
		tx.finish()
	})
}

func (tx *Transaction) Commit() error {
	return tx.end(tx.tx.Commit())
}

func (tx *Transaction) Rollback() error {
	return tx.end(tx.tx.Rollback())
}

// end retires the borrower only after the driver transaction has ended.
// database/sql reports ErrTxDone or the context error as soon as its own
// cancellation rollback claims the transaction, which can precede the driver
// rollback itself.
func (tx *Transaction) end(err error) error {
	<-tx.ended.done
	tx.finished()
	return err
}

func (tx *Transaction) Exec(query string, args ...any) (sql.Result, error) {
	return tx.tx.ExecContext(tx.ctx, query, args...)
}

func (tx *Transaction) QueryRow(query string, args ...any) *sql.Row {
	return tx.tx.QueryRowContext(tx.ctx, query, args...)
}

// RequireDurableCapture must follow a writer reservation and precede writes.
func (tx *Transaction) RequireDurableCapture() error {
	var capture int
	if err := tx.QueryRow(`SELECT count(*) FROM sqlite_master WHERE type='table' AND name='inbox_capture_meta'`).Scan(&capture); err != nil {
		return err
	}
	if capture == 0 {
		return nil
	}
	var journal string
	if err := tx.QueryRow(`PRAGMA journal_mode`).Scan(&journal); err != nil {
		return err
	}
	var synchronous int
	if err := tx.QueryRow(`PRAGMA synchronous`).Scan(&synchronous); err != nil {
		return err
	}
	if !captureJournalDurable(journal, synchronous) {
		tx.store.captureRecoveryNeeded.Store(true)
		return errCaptureRequiresDurableJournal
	}
	return nil
}
