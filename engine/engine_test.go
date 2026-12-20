package engine

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
)

// tiny makes flushes and compactions happen constantly.
var tiny = Options{MemtableBytes: 8 << 10, L0Trigger: 2, TableBytes: 4 << 10, BaseLevelBytes: 4 << 10, NoSync: true}

func mustOpen(t testing.TB, dir string, o Options) *DB {
	t.Helper()
	db, err := Open(dir, &o)
	if err != nil {
		t.Fatal(err)
	}
	return db
}

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

type getter interface {
	Get([]byte) ([]byte, error)
	Scan(start, end []byte, fn func(k, v []byte) bool) error
}

func compareModel(t *testing.T, what string, db getter, model map[string]string, keys int) {
	t.Helper()
	for i := range keys {
		k := fmt.Sprintf("k%04d", i)
		want, exists := model[k]
		got, err := db.Get([]byte(k))
		if exists && (err != nil || string(got) != want) || !exists && !errors.Is(err, ErrNotFound) {
			t.Fatalf("%s: Get(%s) = %q, %v; want %q, exists=%v", what, k, got, err, want, exists)
		}
	}
	a, b := rand.IntN(keys), rand.IntN(keys)
	start, end := fmt.Sprintf("k%04d", min(a, b)), fmt.Sprintf("k%04d", max(a, b))
	var want, got []string
	for _, k := range sortedKeys(model) {
		if k >= start && k < end {
			want = append(want, k+"="+model[k])
		}
	}
	check(t, db.Scan([]byte(start), []byte(end), func(k, v []byte) bool {
		got = append(got, string(k)+"="+string(v))
		return true
	}))
	if !slices.Equal(got, want) {
		t.Fatalf("%s: Scan(%s, %s) returned %d entries, want %d", what, start, end, len(got), len(want))
	}
}

// checkLevels verifies what lookups rely on: below L0 the files of a level are
// sorted and disjoint, and going down a level never leads to a newer version.
// It returns the deepest level in use.
func checkLevels(t *testing.T, db *DB) (deepest int) {
	t.Helper()
	s, err := db.acquire()
	check(t, err)
	defer s.version.unref()
	oldest := map[string]uint64{} // per key, among the levels above
	for level, files := range s.version.levels {
		seen := map[string]uint64{}
		var last entry
		for i, table := range files {
			deepest = level
			it := table.iterator()
			for it.first(); it.valid(); it.next() {
				e := it.entry()
				if level > 0 && last.key != nil && compare(last.key, last.seq, e.key, e.seq) >= 0 {
					t.Fatalf("L%d is not sorted at %q", level, e.key)
				}
				last = entry{key: bytes.Clone(e.key), seq: e.seq}
				if above, ok := oldest[string(e.key)]; ok && e.seq > above {
					t.Fatalf("L%d holds a newer version of %q than the levels above", level, e.key)
				}
				if old, ok := seen[string(e.key)]; !ok || e.seq < old {
					seen[string(e.key)] = e.seq
				}
			}
			check(t, it.err())
			if level > 0 && i > 0 && bytes.Compare(files[i-1].largest, table.smallest) >= 0 {
				t.Fatalf("files %d and %d of L%d overlap", i-1, i, level)
			}
		}
		for k, seq := range seen {
			if old, ok := oldest[k]; !ok || seq < old {
				oldest[k] = seq
			}
		}
	}
	return deepest
}

// TestOldVersionsAreReclaimed overwrites and deletes the same keys many times.
// The files may hold some versions nobody needs, but these must not pile up.
func TestOldVersionsAreReclaimed(t *testing.T) {
	t.Parallel()
	db := mustOpen(t, t.TempDir(), tiny)
	defer db.Close()
	const keys, rounds = 2000, 6
	for range rounds {
		for _, i := range rand.Perm(keys) {
			check(t, db.Put(fmt.Appendf(nil, "k%05d", i), make([]byte, 50)))
		}
	}
	if deepest := checkLevels(t, db); deepest < 2 {
		t.Fatalf("only %d levels in use", deepest+1)
	}
	s, err := db.acquire()
	check(t, err)
	size := totalSize(s.version.tables())
	s.version.unref()
	if live := int64(keys * 60); size > 5*live/2 {
		t.Fatalf("%d bytes on disk for %d bytes of live data", size, live)
	}
	for i := range keys {
		check(t, db.Delete(fmt.Appendf(nil, "k%05d", i)))
	}
	check(t, db.Scan(nil, nil, func(k, _ []byte) bool {
		t.Fatalf("deleted key %q is visible", k)
		return false
	}))
	checkLevels(t, db)
}

// TestAgainstModel runs random operations next to a plain map, with snapshots
// held across flushes, compactions and reopens of the database.
func TestAgainstModel(t *testing.T) {
	t.Parallel()
	const keys = 400
	dir := t.TempDir()
	db := mustOpen(t, dir, tiny)
	model := map[string]string{}
	type held struct {
		s     *Snapshot
		model map[string]string
	}
	var snaps []held
	var flushes, compactions int64
	deepest := 0
	for step := range 60000 {
		b := new(Batch)
		for range 1 + rand.IntN(3) {
			k := fmt.Sprintf("k%04d", rand.IntN(keys))
			if rand.IntN(4) == 0 {
				b.Delete([]byte(k))
				delete(model, k)
			} else {
				v := fmt.Sprintf("v%d-%d", step, rand.IntN(1000))
				b.Put([]byte(k), []byte(v))
				model[k] = v
			}
		}
		check(t, db.Write(b))
		if step%700 == 0 {
			snaps = append(snaps, held{db.Snapshot(), maps.Clone(model)})
		}
		if len(snaps) > 5 {
			i := rand.IntN(len(snaps))
			compareModel(t, "snapshot", snaps[i].s, snaps[i].model, keys)
			snaps[i].s.Release()
			snaps = slices.Delete(snaps, i, i+1)
		}
		if step%3000 == 0 {
			compareModel(t, "latest", db, model, keys)
			deepest = max(deepest, checkLevels(t, db))
		}
		if step%9000 == 8999 {
			for _, s := range snaps {
				compareModel(t, "snapshot", s.s, s.model, keys)
			}
			snaps = nil
			flushes += db.stats.Flushes.Load()
			compactions += db.stats.Compactions.Load()
			check(t, db.Close())
			db = mustOpen(t, dir, tiny)
			compareModel(t, "reopened", db, model, keys)
		}
	}
	check(t, db.Close())
	if flushes < 20 || compactions < 10 || deepest < 2 {
		t.Fatalf("too little background work to be a useful test: %d flushes, %d compactions, deepest level %d", flushes, compactions, deepest)
	}
}

// TestTornLog cuts the log at every byte offset. Recovery must return exactly
// the batches whose frames are complete, never part of one.
func TestTornLog(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	db := mustOpen(t, src, Options{})
	const batches = 12
	var ends []int64
	path := logPath(src, db.log.num)
	for i := range batches {
		b := new(Batch)
		for j := range 3 {
			b.Put([]byte(fmt.Sprintf("b%02d-%d", i, j)), []byte("value"))
		}
		check(t, db.Write(b))
		ends = append(ends, db.log.size)
	}
	check(t, db.Close())
	log, err := os.ReadFile(path)
	check(t, err)
	log = log[:ends[batches-1]]
	man, err := os.ReadFile(manifestPath(src))
	check(t, err)

	root := t.TempDir()
	for cut := 0; cut <= len(log); cut++ {
		dir := filepath.Join(root, strconv.Itoa(cut))
		check(t, os.Mkdir(dir, 0o755))
		check(t, os.WriteFile(manifestPath(dir), man, 0o644))
		check(t, os.WriteFile(filepath.Join(dir, filepath.Base(path)), log[:cut], 0o644))
		// As if an earlier recovery had crashed right after creating its log.
		check(t, os.WriteFile(logPath(dir, 99), nil, 0o644))
		complete := 0
		for _, e := range ends {
			if e <= int64(cut) {
				complete++
			}
		}
		db := mustOpen(t, dir, Options{NoSync: true})
		n := 0
		check(t, db.Scan(nil, nil, func(k, v []byte) bool { n++; return true }))
		if n != 3*complete {
			t.Fatalf("cut at %d: recovered %d keys, want %d", cut, n, 3*complete)
		}
		check(t, db.Close())
	}
}

// TestDamageIsDetected flips single bits in a table: a read may fail, but it
// must never return a wrong value.
func TestDamageIsDetected(t *testing.T) {
	t.Parallel()
	src := t.TempDir()
	db := mustOpen(t, src, Options{})
	for i := range 300 {
		check(t, db.Put([]byte(fmt.Sprintf("k%04d", i)), []byte(fmt.Sprintf("value-%d", i))))
	}
	check(t, db.Close())
	check(t, mustOpen(t, src, Options{}).Close()) // replays the log into a table
	tables, err := filepath.Glob(filepath.Join(src, "*.sst"))
	check(t, err)
	if len(tables) != 1 {
		t.Fatalf("expected one table, got %d", len(tables))
	}
	data, err := os.ReadFile(tables[0])
	check(t, err)
	detected := 0
	for range 300 {
		bad := slices.Clone(data)
		bad[rand.IntN(len(bad)-4)] ^= 1 << rand.IntN(8) // the last 4 bytes are padding
		path := filepath.Join(t.TempDir(), "damaged.sst")
		check(t, os.WriteFile(path, bad, 0o644))
		tb, err := openTable(path, 1, &Stats{})
		if err != nil {
			detected++
			continue
		}
		failed := false
		for i := range 300 {
			k := []byte(fmt.Sprintf("k%04d", i))
			e, ok, err := tb.get(k, bloomHash(k), maxSeq)
			if err != nil {
				failed = true
			} else if !ok || string(e.value) != fmt.Sprintf("value-%d", i) {
				t.Fatalf("silent corruption: %s = %q, found=%v", k, e.value, ok)
			}
		}
		tb.file.Close()
		if failed {
			detected++
		}
	}
	if detected != 300 {
		t.Fatalf("detected %d of 300 bit flips", detected)
	}
}

// TestTransfers moves money between accounts from many goroutines while others
// check that every consistent view holds the same total.
func TestTransfers(t *testing.T) {
	t.Parallel()
	const accounts, workers, transfers = 40, 8, 1500
	dir := t.TempDir()
	db := mustOpen(t, dir, tiny)
	key := func(i int) []byte { return []byte(fmt.Sprintf("acct%03d", i)) }
	init := new(Batch)
	for i := range accounts {
		init.Put(key(i), []byte("1000"))
	}
	check(t, db.Write(init))
	total := func(db getter) int {
		sum := 0
		if err := db.Scan([]byte("acct"), []byte("accu"), func(_, v []byte) bool {
			n, _ := strconv.Atoi(string(v))
			sum += n
			return true
		}); err != nil {
			t.Error(err)
		}
		return sum
	}
	var wg, readers sync.WaitGroup
	stop := make(chan struct{})
	for range 3 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if got := total(db); got != accounts*1000 {
						t.Errorf("saw a total of %d", got)
						return
					}
				}
			}
		}()
	}
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for done := 0; done < transfers; {
				from, to := rand.IntN(accounts), rand.IntN(accounts)
				if from == to {
					continue
				}
				tx := db.Begin()
				a, err1 := tx.Get(key(from))
				b, err2 := tx.Get(key(to))
				if err := errors.Join(err1, err2); err != nil {
					t.Error(err)
					return
				}
				x, _ := strconv.Atoi(string(a))
				y, _ := strconv.Atoi(string(b))
				amount := rand.IntN(50)
				tx.Put(key(from), []byte(strconv.Itoa(x-amount)))
				tx.Put(key(to), []byte(strconv.Itoa(y+amount)))
				if err := tx.Commit(); err == nil {
					done++
				} else if !errors.Is(err, ErrConflict) {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	readers.Wait()
	check(t, db.Close())
	db = mustOpen(t, dir, tiny)
	if got := total(db); got != accounts*1000 {
		t.Fatalf("total after reopen is %d", got)
	}
	check(t, db.Close())
}

func TestConflicts(t *testing.T) {
	db := mustOpen(t, t.TempDir(), Options{NoSync: true})
	defer db.Close()
	check(t, db.Put([]byte("x"), []byte("0")))
	a, b := db.Begin(), db.Begin()
	a.Put([]byte("x"), []byte("a"))
	b.Put([]byte("x"), []byte("b"))
	check(t, a.Commit())
	if err := b.Commit(); !errors.Is(err, ErrConflict) {
		t.Fatalf("second writer got %v, want a conflict", err)
	}
	c, d := db.Begin(), db.Begin()
	c.Put([]byte("y"), []byte("c"))
	d.Put([]byte("z"), []byte("d"))
	check(t, c.Commit())
	check(t, d.Commit())
	if v, err := db.Get([]byte("x")); err != nil || string(v) != "a" {
		t.Fatalf("x = %q, %v", v, err)
	}
}

// TestCloseDuringWrites closes the database under load, including while
// writers are stalled on compaction. Every acknowledged write must survive.
func TestCloseDuringWrites(t *testing.T) {
	t.Parallel()
	for range 15 {
		dir := t.TempDir()
		db := mustOpen(t, dir, tiny)
		var mu sync.Mutex
		acked := map[string]bool{}
		closed := make(chan error, 1)
		var wg sync.WaitGroup
		for g := range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; ; i++ {
					k := fmt.Sprintf("g%d-%d", g, i)
					if err := db.Put([]byte(k), make([]byte, 100)); err != nil {
						if !errors.Is(err, ErrClosed) {
							t.Error(err)
						}
						return
					}
					mu.Lock()
					acked[k] = true
					n := len(acked)
					mu.Unlock()
					if n == 2000 {
						go func() { closed <- db.Close() }()
					}
				}
			}()
		}
		wg.Wait()
		check(t, <-closed)
		db = mustOpen(t, dir, tiny)
		for k := range acked {
			if _, err := db.Get([]byte(k)); err != nil {
				t.Fatalf("lost acknowledged write %s: %v", k, err)
			}
		}
		check(t, db.Close())
	}
}

// TestReusedLog checks that recovery ignores the frames a reused log holds from
// its past, even those that line up exactly with the end of the new ones.
func TestReusedLog(t *testing.T) {
	dir := t.TempDir()
	write := func(w *wal, first uint64, n int) {
		for i := range n {
			w.add(first+uint64(i), []op{{kind: kindPut, key: []byte("key"), value: []byte("value")}})
		}
		check(t, w.commit(true))
		check(t, w.close())
	}
	w, err := createWAL(logPath(dir, 7), 7, 1000)
	check(t, err)
	write(w, 1, 20)
	w, err = reuseWAL(logPath(dir, 7), logPath(dir, 9), 9)
	check(t, err)
	write(w, 21, 5)
	var got []uint64
	check(t, replayWAL(logPath(dir, 9), 9, func(first uint64, _ []op) error {
		got = append(got, first)
		return nil
	}))
	if !slices.Equal(got, []uint64{21, 22, 23, 24, 25}) {
		t.Fatalf("recovered %v", got)
	}
}

// TestLostLogIsDetected damages a log that is not the last one. Opening must
// fail, because later writes would otherwise survive without earlier ones.
func TestLostLogIsDetected(t *testing.T) {
	dir := t.TempDir()
	for num := uint64(1); num <= 2; num++ {
		w, err := createWAL(logPath(dir, num), num, 0)
		check(t, err)
		for i := range uint64(3) {
			w.add(3*(num-1)+i+1, []op{{kind: kindPut, key: []byte{byte(num), byte(i)}}})
		}
		check(t, w.commit(true))
		check(t, w.close())
	}
	intact, err := os.ReadFile(logPath(dir, 1))
	check(t, err)
	check(t, os.WriteFile(logPath(dir, 1), intact[:len(intact)-1], 0o644))
	if _, err := Open(dir, nil); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open returned %v", err)
	}
	check(t, os.WriteFile(logPath(dir, 1), intact, 0o644))
	db := mustOpen(t, dir, Options{})
	n := 0
	check(t, db.Scan(nil, nil, func(_, _ []byte) bool { n++; return true }))
	if n != 6 {
		t.Fatalf("recovered %d keys", n)
	}
	check(t, db.Close())
}

func TestBloomFalsePositives(t *testing.T) {
	var hashes []uint64
	for i := range 10000 {
		hashes = append(hashes, bloomHash([]byte(fmt.Sprintf("in%d", i))))
	}
	for _, c := range []struct {
		bits int
		rate float64
	}{{10, 0.015}, {15, 0.002}, {20, 0.0003}} {
		f := buildBloom(hashes, c.bits)
		for _, h := range hashes {
			if !bloomMayContain(f, h) {
				t.Fatal("false negative")
			}
		}
		fp := 0
		for i := range 100000 {
			if bloomMayContain(f, bloomHash([]byte(fmt.Sprintf("out%d", i)))) {
				fp++
			}
		}
		if rate := float64(fp) / 100000; rate > c.rate {
			t.Fatalf("%d bits per key: false-positive rate %.4f", c.bits, rate)
		}
	}
}
