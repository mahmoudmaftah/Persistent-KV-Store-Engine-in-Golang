package engine

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync/atomic"
)

// version is an immutable view of the files that make up the tree. Readers
// hold a reference, so compaction can replace files underneath them.
type version struct {
	l0   []*table // newest first, ranges may overlap
	l1   []*table // sorted by key, ranges are disjoint
	refs atomic.Int32
}

func newVersion(l0, l1 []*table) *version {
	v := &version{l0: l0, l1: l1}
	v.refs.Store(1)
	for _, t := range v.tables() {
		t.refs.Add(1)
	}
	return v
}

func (v *version) tables() []*table {
	return append(append(make([]*table, 0, len(v.l0)+len(v.l1)), v.l0...), v.l1...)
}

func (v *version) unref() {
	if v.refs.Add(-1) == 0 {
		for _, t := range v.tables() {
			t.unref()
		}
	}
}

func (v *version) get(key []byte, seq uint64) (entry, bool, error) {
	hash := bloomHash(key)
	for _, t := range v.l0 {
		if e, ok, err := t.get(key, hash, seq); ok || err != nil {
			return e, ok, err
		}
	}
	i := sort.Search(len(v.l1), func(i int) bool { return bytes.Compare(v.l1[i].largest, key) >= 0 })
	if i == len(v.l1) {
		return entry{}, false, nil
	}
	return v.l1[i].get(key, hash, seq)
}

// manifest names the live files. It is replaced atomically, so a crash during
// a flush or a compaction leaves either the old set of files or the new one.
type manifest struct {
	NextFile uint64   `json:"next_file"`
	LastSeq  uint64   `json:"last_seq"`
	LogNum   uint64   `json:"log_num"` // logs below this number are obsolete
	L0       []uint64 `json:"l0"`
	L1       []uint64 `json:"l1"`
}

func tablePath(dir string, n uint64) string { return filepath.Join(dir, fmt.Sprintf("%08d.sst", n)) }
func logPath(dir string, n uint64) string   { return filepath.Join(dir, fmt.Sprintf("%08d.wal", n)) }
func manifestPath(dir string) string        { return filepath.Join(dir, "MANIFEST") }

func readManifest(dir string) (*manifest, error) {
	data, err := os.ReadFile(manifestPath(dir))
	if errors.Is(err, fs.ErrNotExist) {
		return &manifest{NextFile: 1}, nil
	}
	if err != nil {
		return nil, err
	}
	var sum uint32
	head, body, found := bytes.Cut(data, []byte("\n"))
	if _, err := fmt.Sscanf(string(head), "%08x", &sum); err != nil || !found || checksum(body) != sum {
		return nil, fmt.Errorf("%w: manifest checksum mismatch", ErrCorrupt)
	}
	m := new(manifest)
	if err := json.Unmarshal(body, m); err != nil {
		return nil, fmt.Errorf("%w: manifest: %v", ErrCorrupt, err)
	}
	return m, nil
}

func writeManifest(dir string, m *manifest) error {
	body, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := manifestPath(dir) + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err = fmt.Fprintf(f, "%08x\n%s", checksum(body), body); err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmp, manifestPath(dir)); err != nil {
		return err
	}
	return syncDir(dir)
}

// syncDir makes file creations and renames durable. Go cannot sync a directory
// on Windows, so there this guarantee rests on the file system's own journal.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
