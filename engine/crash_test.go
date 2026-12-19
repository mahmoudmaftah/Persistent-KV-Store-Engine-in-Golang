package engine

import (
	"bufio"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const crashWriters = 4

// TestCrashRecovery repeatedly kills a process in the middle of writing,
// flushing and compacting, then reopens the same directory and checks that
// every acknowledged batch is there, whole. KV_CRASHES sets the number of
// kills.
//
// A kill does not lose the operating system's page cache, so this covers
// process crashes; TestTornLog covers logs cut short by a power failure.
func TestCrashRecovery(t *testing.T) {
	if dir := os.Getenv("KV_CRASH_DIR"); dir != "" {
		crashChild(t, dir)
		return
	}
	crashes := 15
	if n, err := strconv.Atoi(os.Getenv("KV_CRASHES")); err == nil {
		crashes = n
	}
	dir := t.TempDir()
	acked := make([]int, crashWriters) // batches acknowledged per writer
	for round := range crashes {
		cmd := exec.Command(os.Args[0], "-test.run=^TestCrashRecovery$")
		cmd.Env = append(os.Environ(), "KV_CRASH_DIR="+dir)
		out, err := cmd.StdoutPipe()
		check(t, err)
		check(t, cmd.Start())
		ready := make(chan struct{})
		done := make(chan struct{})
		var childErr string
		go func() {
			defer close(done)
			var once sync.Once
			sc := bufio.NewScanner(out)
			for sc.Scan() {
				var w, n int
				line := sc.Text()
				if _, err := fmt.Sscanf(line, "ack %d %d.", &w, &n); err == nil && strings.HasSuffix(line, ".") {
					acked[w] = max(acked[w], n)
					once.Do(func() { close(ready) })
				} else if strings.HasPrefix(line, "error") {
					childErr = line
				}
			}
			once.Do(func() { close(ready) })
		}()
		<-ready
		time.Sleep(time.Duration(rand.IntN(120_000)) * time.Microsecond)
		cmd.Process.Kill()
		<-done
		cmd.Wait()
		if childErr != "" {
			t.Fatalf("round %d: %s", round, childErr)
		}

		db := mustOpen(t, dir, tiny)
		for w := range crashWriters {
			n, err := lastBatch(db, w)
			if err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
			if n < acked[w] {
				t.Fatalf("round %d: writer %d had batch %d acknowledged, recovered only %d", round, w, acked[w], n)
			}
			acked[w] = n
		}
		check(t, db.Close())
	}
	total := 0
	for _, n := range acked {
		total += n
	}
	t.Logf("%d kills, %d batches recovered, none lost or torn", crashes, total)
}

// lastBatch returns the number of batches writer w has in the database, after
// checking that batches 1..n are all present and complete.
func lastBatch(db *DB, w int) (int, error) {
	last := 0
	prefix := fmt.Sprintf("w%d-", w)
	parts := 0
	err := db.Scan([]byte(prefix), []byte(prefix+"~"), func(k, _ []byte) bool {
		n, _ := strconv.Atoi(string(k[len(prefix) : len(prefix)+9]))
		if parts%3 == 0 {
			last++
		}
		parts++
		return n == last
	})
	if err != nil {
		return 0, err
	}
	if parts != 3*last {
		return 0, fmt.Errorf("writer %d: torn batch near %d", w, last)
	}
	v, err := db.Get([]byte(fmt.Sprintf("last%d", w)))
	if errors.Is(err, ErrNotFound) && last == 0 {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if n, _ := strconv.Atoi(string(v)); n != last {
		return 0, fmt.Errorf("writer %d: counter says %d, found %d batches", w, n, last)
	}
	return last, nil
}

func crashChild(t *testing.T, dir string) {
	opts := tiny
	opts.NoSync = false
	db, err := Open(dir, &opts)
	if err != nil {
		fmt.Printf("error: %v\n", err)
		return
	}
	var out sync.Mutex
	var wg sync.WaitGroup
	for w := range crashWriters {
		n, err := lastBatch(db, w)
		if err != nil {
			fmt.Printf("error: %v\n", err)
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n++
				b := new(Batch)
				for p := range 3 {
					b.Put([]byte(fmt.Sprintf("w%d-%09d-%d", w, n, p)), make([]byte, 64))
				}
				b.Put([]byte(fmt.Sprintf("last%d", w)), []byte(strconv.Itoa(n)))
				if err := db.Write(b); err != nil {
					fmt.Printf("error: %v\n", err)
					return
				}
				out.Lock()
				fmt.Printf("ack %d %d.\n", w, n)
				out.Unlock()
			}
		}()
	}
	wg.Wait()
}
