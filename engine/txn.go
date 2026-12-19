package engine

// Txn is an optimistic transaction under snapshot isolation. Reads come from
// the snapshot plus the transaction's own writes; Commit returns ErrConflict
// if another transaction changed one of the written keys first. As with any
// snapshot isolation, write skew between disjoint keys is possible. A Txn must
// not be shared between goroutines.
type Txn struct {
	snap  *Snapshot
	batch Batch
	own   map[string]int
	done  bool
}

func (db *DB) Begin() *Txn { return &Txn{snap: db.Snapshot(), own: map[string]int{}} }

func (t *Txn) Get(key []byte) ([]byte, error) {
	if i, ok := t.own[string(key)]; ok {
		o := t.batch.ops[i]
		if o.kind == kindDelete {
			return nil, ErrNotFound
		}
		return append([]byte{}, o.value...), nil
	}
	return t.snap.Get(key)
}

func (t *Txn) Put(key, value []byte) {
	t.batch.Put(key, value)
	t.own[string(key)] = t.batch.Len() - 1
}

func (t *Txn) Delete(key []byte) {
	t.batch.Delete(key)
	t.own[string(key)] = t.batch.Len() - 1
}

func (t *Txn) Commit() error {
	if t.done {
		return ErrClosed
	}
	defer t.Rollback()
	return t.snap.db.submit(&writeRequest{batch: &t.batch, txn: true, snapSeq: t.snap.seq})
}

// Rollback discards the transaction. It is safe to call after Commit.
func (t *Txn) Rollback() {
	if !t.done {
		t.done = true
		t.snap.Release()
	}
}
