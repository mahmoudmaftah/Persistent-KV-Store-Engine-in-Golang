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
	"slices"
	"sort"
	"sync/atomic"
)

const numLevels = 7

// levels lists the live files. Level 0 is ordered newest first and its files
// may overlap. Every other level is sorted by key and its files are disjoint.
// All versions of a key in one level are newer than those in deeper levels.
type levels [numLevels][]*table

// version is an immutable view of the files that make up the tree. Readers
// hold a reference, so compaction can replace files underneath them.
type version struct {
	levels levels
	refs   atomic.Int32
}

func newVersion(l levels) *version {
	v := &version{levels: l}
	v.refs.Store(1)
	for _, t := range v.tables() {
		t.refs.Add(1)
	}
	return v
}

func (v *version) tables() []*table {
	return slices.Concat(v.levels[:]...)
}

// findFile returns the first file of a sorted level that ends at or after key.
func findFile(files []*table, key []byte) int {
	return sort.Search(len(files), func(i int) bool { return bytes.Compare(files[i].largest, key) >= 0 })
}

// overlapping returns the files of a sorted level that intersect [lo, hi].
func overlapping(files []*table, lo, hi []byte) []*table {
	from := findFile(files, lo)
	n := sort.Search(len(files)-from, func(i int) bool { return bytes.Compare(files[from+i].smallest, hi) > 0 })
	return files[from : from+n]
}

func totalSize(files []*table) (n int64) {
	for _, t := range files {
		n += t.size
	}
	return n
}

// levelsBelow counts the non-empty levels deeper than the given one.
func (v *version) levelsBelow(level int) (n int) {
	for _, files := range v.levels[level+1:] {
		if len(files) > 0 {
			n++
		}
	}
	return n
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
	for _, t := range v.levels[0] {
		if e, ok, err := t.get(key, hash, seq); ok || err != nil {
			return e, ok, err
		}
	}
	for _, files := range v.levels[1:] {
		if i := findFile(files, key); i < len(files) {
			if e, ok, err := files[i].get(key, hash, seq); ok || err != nil {
				return e, ok, err
			}
		}
	}
	return entry{}, false, nil
}

// manifest names the live files. It is replaced atomically, so a crash during
// a flush or a compaction leaves either the old set of files or the new one.
type manifest struct {
	Format   int                 `json:"format"`
	NextFile uint64              `json:"next_file"`
	LastSeq  uint64              `json:"last_seq"`
	LogNum   uint64              `json:"log_num"` // logs below this number are obsolete
	Levels   [numLevels][]uint64 `json:"levels"`
}

// manifestFormat changes whenever older files can no longer be read.
const manifestFormat = 2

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
	if m.Format != manifestFormat {
		return nil, fmt.Errorf("engine: the database has format %d, this version reads format %d", m.Format, manifestFormat)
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
