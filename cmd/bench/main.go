// Command bench measures durable write throughput with and without group
// commit, and point reads with and without a matching key.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mahmoudmaftah/Persistent-KV-Store-Engine-in-Golang/engine"
)

var (
	dir      = flag.String("dir", "", "parent directory for the test databases (default: the system temp directory)")
	duration = flag.Duration("duration", 5*time.Second, "length of each read measurement")
	rounds   = flag.Int("rounds", 15, "one-second write rounds per setting, 0 to skip the write test")
	keys     = flag.Int("keys", 1_000_000, "keys loaded for the read test")
)

func key(i int) []byte { return []byte(fmt.Sprintf("key%012d", i)) }

func open(opts engine.Options) (*engine.DB, func()) {
	d, err := os.MkdirTemp(*dir, "kvbench")
	if err != nil {
		log.Fatal(err)
	}
	db, err := engine.Open(d, &opts)
	if err != nil {
		log.Fatal(err)
	}
	return db, func() {
		if err := db.Close(); err != nil {
			log.Fatal(err)
		}
		os.RemoveAll(d)
	}
}

// run calls fn from n goroutines for the given time.
func run(n int, d time.Duration, fn func(r *rand.Rand)) (perSecond float64, p50, p99 time.Duration) {
	var wg sync.WaitGroup
	var stop atomic.Bool
	lat := make([][]time.Duration, n)
	start := time.Now()
	for g := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(g), 42))
			for !stop.Load() {
				t := time.Now()
				fn(r)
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
	return float64(len(all)) / elapsed.Seconds(), all[len(all)/2], all[len(all)*99/100]
}

func median(x []float64) float64 {
	slices.Sort(x)
	return x[len(x)/2]
}

func main() {
	flag.Parse()
	value := make([]byte, 100)

	fmt.Println("Durable writes, 100-byte values, medians over rounds")
	fmt.Println("writers   fsync per write   group commit   speedup   writes/fsync")
	for _, writers := range []int{1, 8, 64, 256} {
		if *rounds == 0 {
			break
		}
		single, done1 := open(engine.Options{NoGroupCommit: true})
		group, done2 := open(engine.Options{})
		write := func(db *engine.DB) float64 {
			tput, _, _ := run(writers, time.Second, func(r *rand.Rand) {
				if err := db.Put(key(r.IntN(1e9)), value); err != nil {
					log.Fatal(err)
				}
			})
			return tput
		}
		// The speed of the disk drifts, so the two settings take turns and
		// the speedup compares neighboring rounds.
		var a, b, speedup []float64
		for i := range *rounds {
			var x, y float64
			if i%2 == 0 {
				x, y = write(single), write(group)
			} else {
				y, x = write(group), write(single)
			}
			a, b, speedup = append(a, x), append(b, y), append(speedup, y/x)
		}
		s := group.Stats()
		fmt.Printf("%7d   %13.0f/s   %10.0f/s   %6.1fx   %12.1f\n", writers, median(a), median(b), median(speedup),
			float64(s.Commits.Load())/float64(s.Syncs.Load()))
		done1()
		done2()
	}

	// Even keys exist, odd keys do not but fall inside every file's range.
	db, done := open(engine.Options{NoSync: true})
	defer done()
	perm := rand.New(rand.NewPCG(1, 2)).Perm(*keys)
	for len(perm) > 0 {
		b := new(engine.Batch)
		n := min(1000, len(perm))
		for _, i := range perm[:n] {
			b.Put(key(2*i), value)
		}
		if err := db.Write(b); err != nil {
			log.Fatal(err)
		}
		perm = perm[n:]
	}
	fmt.Printf("\nPoint reads, %d keys, files in the OS page cache\n", *keys)
	fmt.Println("readers  key       reads/s       p50        p99   block reads/lookup")
	for _, readers := range []int{1, 8} {
		for _, present := range []bool{true, false} {
			name, offset := "present", 0
			if !present {
				name, offset = "absent", 1
			}
			before := db.Stats().BlockReads.Load()
			var n atomic.Int64
			tput, p50, p99 := run(readers, *duration, func(r *rand.Rand) {
				n.Add(1)
				_, err := db.Get(key(2*r.IntN(*keys) + offset))
				if present && err != nil || !present && !errors.Is(err, engine.ErrNotFound) {
					log.Fatalf("unexpected result: %v", err)
				}
			})
			fmt.Printf("%7d  %-7s  %9.0f  %8v  %9v  %19.3f\n", readers, name, tput, p50, p99,
				float64(db.Stats().BlockReads.Load()-before)/float64(n.Load()))
		}
	}
}
