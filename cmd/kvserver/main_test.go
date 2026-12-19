package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mahmoudmaftah/Persistent-KV-Store-Engine-in-Golang/engine"
)

func TestHTTP(t *testing.T) {
	db, err := engine.Open(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	srv := httptest.NewServer(handler(db))
	defer srv.Close()

	for _, c := range []struct {
		method, body string
		status       int
		want         string
	}{
		{"GET", "", 404, "key not found\n"},
		{"PUT", "maftah", 204, ""},
		{"GET", "", 200, "maftah"},
		{"DELETE", "", 204, ""},
		{"GET", "", 404, "key not found\n"},
	} {
		req, _ := http.NewRequest(c.method, srv.URL+"/kv/name", strings.NewReader(c.body))
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(res.Body)
		res.Body.Close()
		if res.StatusCode != c.status || string(body) != c.want {
			t.Fatalf("%s: got %d %q, want %d %q", c.method, res.StatusCode, body, c.status, c.want)
		}
	}
}
