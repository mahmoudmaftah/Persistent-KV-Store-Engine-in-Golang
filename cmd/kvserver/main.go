// Command kvserver exposes the engine over HTTP.
package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/mahmoudmaftah/Persistent-KV-Store-Engine-in-Golang/engine"
)

const maxBody = 16 << 20

func handler(db *engine.DB) http.Handler {
	fail := func(w http.ResponseWriter, err error) {
		switch {
		case errors.Is(err, engine.ErrNotFound):
			http.Error(w, "key not found", http.StatusNotFound)
		case errors.Is(err, engine.ErrTooLarge):
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		default:
			log.Print(err)
			http.Error(w, "internal error", http.StatusInternalServerError)
		}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, err := db.Get([]byte(r.PathValue("key")))
		if err != nil {
			fail(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Write(v)
	})
	mux.HandleFunc("PUT /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		v, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				http.Error(w, "value too large", http.StatusRequestEntityTooLarge)
			} else {
				http.Error(w, "could not read the body", http.StatusBadRequest)
			}
			return
		}
		if err := db.Put([]byte(r.PathValue("key")), v); err != nil {
			fail(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /kv/{key}", func(w http.ResponseWriter, r *http.Request) {
		if err := db.Delete([]byte(r.PathValue("key"))); err != nil {
			fail(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	return mux
}

func main() {
	addr := flag.String("addr", "localhost:8080", "address to listen on")
	dir := flag.String("dir", "data", "database directory")
	flag.Parse()

	db, err := engine.Open(*dir, nil)
	if err != nil {
		log.Fatal(err)
	}
	srv := &http.Server{Addr: *addr, Handler: handler(db), ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		<-ctx.Done()
		grace, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		srv.Shutdown(grace)
	}()
	log.Printf("serving %s on http://%s", *dir, *addr)
	err = srv.ListenAndServe()
	if errors.Is(err, http.ErrServerClosed) {
		<-stopped
		err = nil
	}
	if err := errors.Join(err, db.Close()); err != nil {
		log.Fatal(err)
	}
}
