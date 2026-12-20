// Command compare runs the same workloads on this engine, Pebble, Badger and
// bbolt. It is a separate module so that the engine itself has no dependencies.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/mahmoudmaftah/Persistent-KV-Store-Engine-in-Golang/engine"
	bolt "go.etcd.io/bbolt"
)

type store interface {
	put(key, value []byte) error      // durable unless the store was opened with sync off
	load(keys, values [][]byte) error // one atomic batch
	get(key []byte) ([]byte, error)   // a copy of the value, nil if absent
	scan(start []byte, n int, fn func(value []byte)) error
	close() error
}

// This engine.

type ours struct{ db *engine.DB }

func openOurs(dir string, sync bool) (store, error) {
	db, err := engine.Open(dir, &engine.Options{NoSync: !sync})
	return ours{db}, err
}
func (s ours) put(k, v []byte) error { return s.db.Put(k, v) }
func (s ours) load(keys, values [][]byte) error {
	b := new(engine.Batch)
	for i, k := range keys {
		b.Put(k, values[i])
	}
	return s.db.Write(b)
}
func (s ours) get(k []byte) ([]byte, error) {
	v, err := s.db.Get(k)
	if errors.Is(err, engine.ErrNotFound) {
		return nil, nil
	}
	return v, err
}
func (s ours) scan(start []byte, n int, fn func([]byte)) error {
	return s.db.Scan(start, nil, func(_, v []byte) bool {
		fn(v)
		n--
		return n > 0
	})
}
func (s ours) close() error { return s.db.Close() }

// Pebble, with the same Bloom filter size and a cache that holds all the data
// of the read tests.

type pebbleStore struct {
	db *pebble.DB
	wo *pebble.WriteOptions
}

type quiet struct{}

func (quiet) Infof(string, ...any)      {}
func (quiet) Errorf(f string, a ...any) { log.Printf(f, a...) }
func (quiet) Fatalf(f string, a ...any) { log.Fatalf(f, a...) }
func (quiet) Warningf(string, ...any)   {}
func (quiet) Debugf(string, ...any)     {}

func openPebble(dir string, sync bool) (store, error) {
	cache := pebble.NewCache(int64(*cacheMB) << 20)
	defer cache.Unref()
	o := &pebble.Options{Cache: cache, Logger: quiet{}, Levels: make([]pebble.LevelOptions, 7)}
	for i := range o.Levels {
		o.Levels[i].Compression = pebble.NoCompression
		o.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
		o.Levels[i].FilterType = pebble.TableFilter
	}
	db, err := pebble.Open(dir, o)
	return pebbleStore{db, &pebble.WriteOptions{Sync: sync}}, err
}
func (s pebbleStore) put(k, v []byte) error { return s.db.Set(k, v, s.wo) }
func (s pebbleStore) load(keys, values [][]byte) error {
	b := s.db.NewBatch()
	defer b.Close()
	for i, k := range keys {
		if err := b.Set(k, values[i], nil); err != nil {
			return err
		}
	}
	return b.Commit(s.wo)
}
func (s pebbleStore) get(k []byte) ([]byte, error) {
	v, done, err := s.db.Get(k)
	if errors.Is(err, pebble.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	v = bytes.Clone(v)
	return v, done.Close()
}
func (s pebbleStore) scan(start []byte, n int, fn func([]byte)) error {
	it, err := s.db.NewIter(&pebble.IterOptions{LowerBound: start})
	if err != nil {
		return err
	}
	for ok := it.First(); ok && n > 0; ok = it.Next() {
		fn(it.Value())
		n--
	}
	return it.Close()
}
func (s pebbleStore) close() error { return s.db.Close() }

// Badger.

type badgerStore struct{ db *badger.DB }

func openBadger(dir string, sync bool) (store, error) {
	o := badger.DefaultOptions(dir).WithLogger(quiet{}).WithSyncWrites(sync).
		WithCompression(options.None).WithBlockCacheSize(int64(*cacheMB) << 20)
	db, err := badger.Open(o)
	return badgerStore{db}, err
}
func (s badgerStore) put(k, v []byte) error {
	return s.db.Update(func(tx *badger.Txn) error { return tx.Set(k, v) })
}
func (s badgerStore) load(keys, values [][]byte) error {
	return s.db.Update(func(tx *badger.Txn) error {
		for i, k := range keys {
			if err := tx.Set(k, values[i]); err != nil {
				return err
			}
		}
		return nil
	})
}
func (s badgerStore) get(k []byte) (v []byte, err error) {
	err = s.db.View(func(tx *badger.Txn) error {
		item, err := tx.Get(k)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		v, err = item.ValueCopy(nil)
		return err
	})
	return v, err
}
func (s badgerStore) scan(start []byte, n int, fn func([]byte)) error {
	return s.db.View(func(tx *badger.Txn) error {
		o := badger.DefaultIteratorOptions
		o.PrefetchSize = min(n, o.PrefetchSize)
		it := tx.NewIterator(o)
		defer it.Close()
		for it.Seek(start); it.Valid() && n > 0; it.Next() {
			if err := it.Item().Value(func(v []byte) error { fn(v); return nil }); err != nil {
				return err
			}
			n--
		}
		return nil
	})
}
func (s badgerStore) close() error { return s.db.Close() }

// bbolt, a B+ tree. Batch lets parallel writers share a transaction, but makes
// a single writer wait for company, so that one uses Update.

type boltStore struct {
	db      *bolt.DB
	writers *int
}

var bucket = []byte("b")

func openBolt(dir string, sync bool) (store, error) {
	db, err := bolt.Open(dir+"/bolt.db", 0o600, &bolt.Options{NoSync: !sync, FreelistType: bolt.FreelistMapType})
	if err != nil {
		return nil, err
	}
	err = db.Update(func(tx *bolt.Tx) error { _, err := tx.CreateBucketIfNotExists(bucket); return err })
	return boltStore{db, &writers}, err
}
func (s boltStore) put(k, v []byte) error {
	commit := s.db.Batch
	if *s.writers == 1 {
		commit = s.db.Update
	}
	return commit(func(tx *bolt.Tx) error { return tx.Bucket(bucket).Put(k, v) })
}
func (s boltStore) load(keys, values [][]byte) error {
	return s.db.Update(func(tx *bolt.Tx) error {
		for i, k := range keys {
			if err := tx.Bucket(bucket).Put(k, values[i]); err != nil {
				return err
			}
		}
		return nil
	})
}
func (s boltStore) get(k []byte) (v []byte, err error) {
	err = s.db.View(func(tx *bolt.Tx) error {
		v = bytes.Clone(tx.Bucket(bucket).Get(k))
		return nil
	})
	return v, err
}
func (s boltStore) scan(start []byte, n int, fn func([]byte)) error {
	return s.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(bucket).Cursor()
		for k, v := c.Seek(start); k != nil && n > 0; k, v = c.Next() {
			fn(v)
			n--
		}
		return nil
	})
}
func (s boltStore) close() error { return s.db.Close() }

var engines = []struct {
	name string
	open func(dir string, sync bool) (store, error)
}{{"this engine", openOurs}, {"pebble", openPebble}, {"badger", openBadger}, {"bbolt", openBolt}}

const valueSize = 100

var (
	dir     = flag.String("dir", "", "parent directory for the test databases (default: the system temp directory)")
	rounds  = flag.Int("rounds", 9, "rounds per engine and setting")
	keys    = flag.Int("keys", 1_000_000, "keys loaded for the read test and YCSB")
	large   = flag.Int("large", 10_000_000, "keys of the large load, 0 to skip it")
	cacheMB = flag.Int("cache", 512, "block cache of Pebble and Badger in MiB; the others use the cache of the operating system")
	seconds = flag.Int("seconds", 2, "length of a YCSB round")
	tests   = flag.String("tests", "write,load,read,ycsb", "comma-separated tests to run")
	only    = flag.String("engines", "", "comma-separated subset of the engines")
	writers int // clients of the current round
)

func key(i int) []byte { return []byte(fmt.Sprintf("key%012d", i)) }

// valueAt cuts a value out of a pool of random bytes.
func valueAt(pool []byte, i int) []byte {
	at := i * 37 % (len(pool) - valueSize)
	return pool[at : at+valueSize]
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

// run calls client once in each goroutine and repeats the operation it returns.
func run(clients int, d time.Duration, client func(r *rand.Rand) func()) (perSecond float64, p99 time.Duration) {
	writers = clients
	var wg sync.WaitGroup
	var stop atomic.Bool
	lat := make([][]time.Duration, clients)
	start := time.Now()
	for g := range clients {
		wg.Add(1)
		go func() {
			defer wg.Done()
			op := client(rand.New(rand.NewPCG(uint64(g), uint64(start.UnixNano()))))
			for !stop.Load() {
				t := time.Now()
				op()
				lat[g] = append(lat[g], time.Since(t))
			}
		}()
	}
	time.Sleep(d)
	stop.Store(true)
	wg.Wait()
	elapsed := time.Since(start)
	all := slices.Concat(lat...)
	slices.Sort(all)
	return float64(len(all)) / elapsed.Seconds(), all[len(all)*99/100]
}

// compare measures every engine. The speed of the disk drifts, so they take
// turns, and the last column compares each with the first one round by round.
func compare(clients int, d time.Duration, client func(engine int, r *rand.Rand) func()) {
	n := len(engines)
	tput, p99, relative := make([][]float64, n), make([][]time.Duration, n), make([][]float64, n)
	for round := range *rounds {
		for i := range n {
			i = (i + round) % n
			t, l := run(clients, d, func(r *rand.Rand) func() { return client(i, r) })
			tput[i], p99[i] = append(tput[i], t), append(p99[i], l)
		}
		for i := range n {
			relative[i] = append(relative[i], tput[i][round]/tput[0][round])
		}
	}
	for i, e := range engines {
		fmt.Printf("  %-12s %12.0f/s   p99 %-10v %6.2fx\n", e.name, median(tput[i]),
			median(p99[i]).Round(100*time.Nanosecond), median(relative[i]))
	}
}

func median[T float64 | time.Duration](x []T) T {
	slices.Sort(x)
	return x[len(x)/2]
}

// written is the number of bytes this process has sent to the disk (Linux only).
func written() (n int64) {
	b, _ := os.ReadFile("/proc/self/io")
	for _, line := range strings.Split(string(b), "\n") {
		fmt.Sscanf(line, "write_bytes: %d", &n)
	}
	return n
}

func loadAll(s store, n int, pool []byte) {
	perm := rand.New(rand.NewPCG(1, 2)).Perm(n)
	for len(perm) > 0 {
		m := min(1000, len(perm))
		batch, values := make([][]byte, m), make([][]byte, m)
		for i, p := range perm[:m] {
			batch[i], values[i] = key(2*p), valueAt(pool, p)
		}
		check(s.load(batch, values))
		perm = perm[m:]
	}
}

func main() {
	flag.Parse()
	if *only != "" {
		kept := engines[:0]
		for _, e := range engines {
			if slices.Contains(strings.Split(*only, ","), e.name) {
				kept = append(kept, e)
			}
		}
		engines = kept
	}
	pool := make([]byte, 1<<20)
	r := rand.New(rand.NewPCG(3, 4))
	for i := range pool {
		pool[i] = byte(r.Uint32())
	}
	type opened struct {
		name string
		dir  string
		store
	}
	// open creates one empty database per engine.
	open := func(sync bool) (all []opened) {
		for _, e := range engines {
			d, err := os.MkdirTemp(*dir, "compare")
			check(err)
			s, err := e.open(d, sync)
			check(err)
			all = append(all, opened{e.name, d, s})
		}
		return all
	}
	closeAll := func(all []opened) {
		for _, s := range all {
			check(s.close())
			os.RemoveAll(s.dir)
		}
		runtime.GC()
	}
	selected := func(test string) bool { return slices.Contains(strings.Split(*tests, ","), test) }
	for _, clients := range []int{1, 8, 64, 256} {
		if !selected("write") {
			break
		}
		fmt.Printf("\nDurable writes of random keys, %d writers\n", clients)
		all := open(true)
		compare(clients, time.Second, func(i int, r *rand.Rand) func() {
			return func() { check(all[i].put(key(r.IntN(1e9)), valueAt(pool, r.IntN(1<<20)))) }
		})
		closeAll(all)
	}

	load := func(n int) {
		fmt.Printf("\nLoad of %d keys in random order, batches of 1000, no sync\n", n)
		for _, e := range engines {
			d, err := os.MkdirTemp(*dir, "compare")
			check(err)
			s, err := e.open(d, false)
			check(err)
			before, start := written(), time.Now()
			loadAll(s, n, pool)
			elapsed := time.Since(start)
			check(s.close())
			fmt.Printf("  %-12s %12.0f/s   %5.1f bytes written per byte loaded\n", e.name, float64(n)/elapsed.Seconds(),
				float64(written()-before)/float64(n*(valueSize+15)))
			os.RemoveAll(d)
			runtime.GC()
		}
	}
	if selected("load") {
		load(*keys)
		if *large > 0 {
			load(*large)
		}
	}
	if selected("ycsb") {
		for _, sync := range []bool{true, false} {
			all := open(sync)
			stores := make([]store, len(all))
			for i, s := range all {
				stores[i] = s.store
			}
			runYCSB(stores, sync)
			closeAll(all)
		}
	}
	if !selected("read") {
		return
	}

	all := open(true)
	for _, s := range all {
		loadAll(s, *keys, pool)
	}
	time.Sleep(10 * time.Second) // let background work settle
	for _, clients := range []int{1, 8} {
		for offset, name := range []string{"present", "absent"} {
			fmt.Printf("\nPoint reads, %d keys, %s, %d readers\n", *keys, name, clients)
			compare(clients, time.Second, func(i int, r *rand.Rand) func() {
				return func() {
					v, err := all[i].get(key(2*r.IntN(*keys) + offset))
					check(err)
					if (len(v) == valueSize) != (offset == 0) {
						log.Fatal("wrong answer")
					}
				}
			})
		}
	}
	closeAll(all)
}
