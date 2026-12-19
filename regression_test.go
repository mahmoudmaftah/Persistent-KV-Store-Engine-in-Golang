package main

import (
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func newTestStore(t *testing.T) *MyKvStore {
	t.Helper()
	old, err := os.Getwd()
	require.NoError(t, err)
	require.NoError(t, os.Chdir(t.TempDir()))
	t.Cleanup(func() { os.Chdir(old) })
	kv, err := NewKeyValueStore()
	require.NoError(t, err)
	require.NoError(t, kv.Start())
	return kv
}

// An updated key used to return its old value once its two versions were
// compacted together.
func TestCompactionKeepsNewestValue(t *testing.T) {
	kv := newTestStore(t)
	require.NoError(t, kv.Set("x", "old"))
	for i := 0; i < 1000; i++ {
		require.NoError(t, kv.Set(fmt.Sprintf("a%05d", i), "v"))
	}
	require.NoError(t, kv.Set("x", "new"))
	for i := 0; i < 12000; i++ {
		require.NoError(t, kv.Set(fmt.Sprintf("b%05d", i), "v"))
	}
	require.NoError(t, kv.Stop())

	reopened, err := NewKeyValueStore()
	require.NoError(t, err)
	require.NoError(t, reopened.Start())
	defer reopened.memDB.Close()
	got, err := reopened.Get("x")
	require.NoError(t, err)
	require.Equal(t, "new", got)
}

// Parallel writers used to corrupt the memtable.
func TestParallelWriters(t *testing.T) {
	kv := newTestStore(t)
	defer kv.memDB.Close()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				if err := kv.Set(fmt.Sprintf("g%d-%d", g, i), "v"); err != nil {
					t.Error(err)
				}
			}
		}(g)
	}
	wg.Wait()
	for g := 0; g < 8; g++ {
		for i := 0; i < 500; i++ {
			_, err := kv.Get(fmt.Sprintf("g%d-%d", g, i))
			require.NoError(t, err)
		}
	}
}
