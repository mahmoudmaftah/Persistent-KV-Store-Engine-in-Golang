package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/magiconair/properties"
	"github.com/pingcap/go-ycsb/pkg/measurement"
	"github.com/pingcap/go-ycsb/pkg/util"
	_ "github.com/pingcap/go-ycsb/pkg/workload"
	"github.com/pingcap/go-ycsb/pkg/ycsb"
)

var (
	ycsbOnly    = flag.String("workloads", "ABCFDE", "YCSB workloads to run")
	ycsbClients = flag.Int("clients", 0, "YCSB clients (default: 64 with durable writes, 16 without)")
)

// The core workloads as YCSB defines them. The files shipped with go-ycsb
// differ: they draw keys uniformly and scan a single row.
var ycsbWorkloads = []struct{ name, what, props string }{
	{"A", "50% reads, 50% updates", "readproportion=0.5\nupdateproportion=0.5\nrequestdistribution=zipfian"},
	{"B", "95% reads, 5% updates", "readproportion=0.95\nupdateproportion=0.05\nrequestdistribution=zipfian"},
	{"C", "reads only", "readproportion=1\nupdateproportion=0\nrequestdistribution=zipfian"},
	{"F", "50% reads, 50% read-modify-write", "readproportion=0.5\nupdateproportion=0\nreadmodifywriteproportion=0.5\nrequestdistribution=zipfian"},
	{"D", "95% reads of recent rows, 5% inserts", "readproportion=0.95\nupdateproportion=0\ninsertproportion=0.05\nrequestdistribution=latest"},
	{"E", "95% scans of up to 100 rows, 5% inserts", "readproportion=0\nupdateproportion=0\nscanproportion=0.95\ninsertproportion=0.05\nrequestdistribution=zipfian\nmaxscanlength=100\nscanlengthdistribution=uniform"},
}

// ycsbDB stores a row of ten 100-byte fields under one key. An update changes
// one field, so it reads the row first, in every engine.
type ycsbDB struct {
	store
	codec    *util.RowCodec
	batch    *ycsbBatch    // collects inserts while loading
	inserted *atomic.Int64 // rows added after loading
}

func (d ycsbDB) Close() error                                             { return nil }
func (d ycsbDB) InitThread(ctx context.Context, _, _ int) context.Context { return ctx }
func (d ycsbDB) CleanupThread(context.Context)                            {}
func (d ycsbDB) Delete(context.Context, string, string) error             { return errors.ErrUnsupported }

func (d ycsbDB) Read(_ context.Context, _, key string, fields []string) (map[string][]byte, error) {
	row, err := d.get([]byte(key))
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, fmt.Errorf("row %s is missing", key)
	}
	return d.codec.Decode(row, fields)
}

func (d ycsbDB) Scan(_ context.Context, _, start string, n int, fields []string) (rows []map[string][]byte, err error) {
	serr := d.scan([]byte(start), n, func(v []byte) {
		row, derr := d.codec.Decode(append([]byte(nil), v...), fields)
		err = errors.Join(err, derr)
		rows = append(rows, row)
	})
	return rows, errors.Join(err, serr)
}

func (d ycsbDB) Update(ctx context.Context, table, key string, values map[string][]byte) error {
	row, err := d.Read(ctx, table, key, nil)
	if err != nil {
		return err
	}
	for field, v := range values {
		row[field] = v
	}
	return d.write(key, row)
}

func (d ycsbDB) Insert(_ context.Context, _, key string, values map[string][]byte) error {
	if d.inserted != nil {
		d.inserted.Add(1)
	}
	return d.write(key, values)
}

func (d ycsbDB) write(key string, values map[string][]byte) error {
	row, err := d.codec.Encode(nil, values)
	if err != nil {
		return err
	}
	if d.batch != nil {
		d.batch.keys = append(d.batch.keys, []byte(key))
		d.batch.values = append(d.batch.values, row)
		return nil
	}
	return d.put([]byte(key), row)
}

type ycsbBatch struct{ keys, values [][]byte }

func runYCSB(stores []store, sync bool) {
	clients, mode := 64, "every write durable"
	if !sync {
		clients, mode = 16, "no sync"
	}
	if *ycsbClients > 0 {
		clients = *ycsbClients
	}
	// go-ycsb's Zipfian generator can ask for row number recordcount, one past
	// the end, so one more row than that is loaded. Workload D adds rows, and
	// the next workload must know about them.
	inserted := make([]atomic.Int64, len(stores))
	workload := func(i int, props string) (ycsb.Workload, ycsbDB) {
		p := properties.MustLoadString(fmt.Sprintf("recordcount=%d\noperationcount=1\n%s", *keys+max(0, int(inserted[i].Load())-1), props))
		measurement.InitMeasure(p)
		stdout := os.Stdout
		os.Stdout, _ = os.Open(os.DevNull) // Create prints its settings
		w, err := ycsb.GetWorkloadCreator("core").Create(p)
		os.Stdout.Close()
		os.Stdout = stdout
		check(err)
		return w, ycsbDB{store: stores[i], codec: util.NewRowCodec(p)}
	}

	fmt.Println()
	for i, s := range stores {
		w, db := workload(i, ycsbWorkloads[0].props)
		ctx := w.InitThread(context.Background(), 0, 1)
		start := time.Now()
		for left := *keys + 1; left > 0; {
			db.batch = new(ycsbBatch)
			for range min(left, 500) {
				check(w.DoInsert(ctx, db))
			}
			left -= len(db.batch.keys)
			check(s.load(db.batch.keys, db.batch.values))
		}
		fmt.Printf("loaded %d rows into %s in %.0f s\n", *keys, engines[i].name, time.Since(start).Seconds())
	}
	time.Sleep(10 * time.Second) // let background work settle

	for _, wl := range ycsbWorkloads {
		if !strings.Contains(*ycsbOnly, wl.name) {
			continue
		}
		fmt.Printf("\nYCSB %s (%s), %d rows of 1 KB, %d clients, %s\n", wl.name, wl.what, *keys, clients, mode)
		ws, dbs := make([]ycsb.Workload, len(stores)), make([]ycsbDB, len(stores))
		for i := range stores {
			ws[i], dbs[i] = workload(i, wl.props)
			dbs[i].inserted = &inserted[i]
		}
		compare(clients, time.Duration(*seconds)*time.Second, func(i int, _ *rand.Rand) func() {
			ctx := ws[i].InitThread(context.Background(), 0, 1)
			return func() { check(ws[i].DoTransaction(ctx, dbs[i])) }
		})
	}
}
