package kube

import (
	"context"
	"encoding/pem"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serve answers successive requests from answers, as the API server's list and
// watch would, and records what was asked.
func serve(t *testing.T, answers ...func(w http.ResponseWriter)) (*Informer, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var asked []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer a-token", r.Header.Get("Authorization"))
		mu.Lock()
		q := r.URL.Query()
		asked = append(asked, fmt.Sprintf("watch=%s rv=%s continue=%s", q.Get("watch"), q.Get("resourceVersion"), q.Get("continue")))
		var answer func(http.ResponseWriter)
		if len(answers) > 0 {
			answer, answers = answers[0], answers[1:]
		}
		mu.Unlock()
		if answer == nil {
			<-r.Context().Done()
			return
		}
		answer(w)
	}))
	t.Cleanup(srv.Close)
	dir := t.TempDir()
	ca, token := filepath.Join(dir, "ca"), filepath.Join(dir, "token")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))
	require.NoError(t, os.WriteFile(token, []byte("a-token\n"), 0o600))
	client, err := New(Config{Server: srv.URL, TokenFile: token, CAFile: ca})
	require.NoError(t, err)
	return &Informer{Client: client, Path: "/api/v1/things", Logger: slog.New(slog.DiscardHandler)},
		func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(asked) }
}

func body(s string) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) { _, _ = fmt.Fprint(w, s) }
}

func object(name, version string) string {
	return `{"metadata":{"name":"` + name + `","resourceVersion":"` + version + `"}}`
}

func event(kind, name, version string) string {
	return `{"type":"` + kind + `","object":` + object(name, version) + "}\n"
}

// collect runs the informer and returns the names of each collection it reported.
func collect(t *testing.T, i *Informer, n int) [][]string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	seen := make(chan []string, 100)
	done := make(chan struct{})
	go func() {
		defer close(done)
		i.Run(ctx, func(o Objects) { seen <- slices.Sorted(maps.Keys(o)) })
	}()
	var out [][]string
	for len(out) < n {
		select {
		case names := <-seen:
			out = append(out, names)
		case <-ctx.Done():
			t.Fatalf("only %v", out)
		}
	}
	cancel()
	<-done
	return out
}

// A list in pages, a watch that resumes from a bookmark after the server closes
// it, and a fresh list when the version has expired, which is how a deletion
// missed meanwhile is noticed.
func TestTheInformerListsWatchesResumesAndRelists(t *testing.T) {
	i, asked := serve(t,
		body(`{"metadata":{"continue":"page2"},"items":[`+object("a", "1")+`]}`),
		body(`{"metadata":{"resourceVersion":"10"},"items":[`+object("b", "2")+`]}`),
		body(event("ADDED", "c", "11")+event("BOOKMARK", "", "20")),
		body(event("DELETED", "a", "21")+`{"type":"ERROR","object":{"code":410,"message":"too old"}}`),
		body(`{"metadata":{"resourceVersion":"30"},"items":[`+object("c", "11")+`]}`),
	)

	got := collect(t, i, 4)

	assert.Equal(t, [][]string{{"a", "b"}, {"a", "b", "c"}, {"b", "c"}, {"c"}}, got)
	assert.Equal(t, []string{
		"watch= rv= continue=",
		"watch= rv= continue=page2",
		"watch=true rv=10 continue=",
		"watch=true rv=20 continue=",
		"watch= rv= continue=",
	}, asked()[:5])
}

// A refused or broken request leaves the last collection alone and is tried again.
func TestTheInformerKeepsItsStateThroughFailures(t *testing.T) {
	i, _ := serve(t,
		func(w http.ResponseWriter) { http.Error(w, `{"message":"no"}`, http.StatusForbidden) },
		body(`{"metadata":{"resourceVersion":"1"},"items":[`+object("a", "1")+`]}`),
		body(`{"type":"ADDED","object":`),
		body(event("ADDED", "b", "2")),
	)

	assert.Equal(t, [][]string{{"a"}, {"a", "b"}}, collect(t, i, 2))
}
