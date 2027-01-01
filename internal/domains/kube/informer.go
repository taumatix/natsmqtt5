package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

const (
	pageSize = 500
	// watchSeconds is how long the server is asked to keep one watch open; the
	// client gives up a little later, which is what catches a dead connection.
	watchSeconds = 300
	maxBackoff   = 30 * time.Second
)

// Objects is a collection by object name, each as the server sent it.
type Objects map[string]json.RawMessage

// Informer keeps one namespaced collection current.
type Informer struct {
	Client *Client
	// Path is the collection's, such as /api/v1/namespaces/default/secrets.
	Path string
	// LabelSelector narrows the collection.
	LabelSelector string
	Logger        *slog.Logger
}

// Run calls changed with the whole collection after the first list and after
// every change, until ctx ends. While the server cannot be reached the last
// collection stays as it was. changed must not keep the map.
func (i *Informer) Run(ctx context.Context, changed func(Objects)) {
	backoff := time.Second
	for ctx.Err() == nil {
		objects, version, err := i.list(ctx)
		if err == nil {
			changed(maps.Clone(objects))
			backoff = time.Second
			err = i.watch(ctx, objects, version, changed)
		}
		if ctx.Err() != nil {
			return
		}
		if err != nil && !errors.Is(err, errExpired) {
			i.Logger.Warn("watching Kubernetes failed; the last state stays in force", "path", i.Path, "error", err)
		}
		// Also after a plain expiry, so a server that keeps expiring is not listed in a loop.
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, maxBackoff)
	}
}

type meta struct {
	Metadata struct {
		Name            string `json:"name"`
		ResourceVersion string `json:"resourceVersion"`
		Continue        string `json:"continue"`
	} `json:"metadata"`
}

func (i *Informer) query() url.Values {
	q := url.Values{}
	if i.LabelSelector != "" {
		q.Set("labelSelector", i.LabelSelector)
	}
	return q
}

func (i *Informer) list(ctx context.Context) (Objects, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	objects := Objects{}
	q := i.query()
	q.Set("limit", strconv.Itoa(pageSize))
	for {
		var page struct {
			meta
			Items []json.RawMessage `json:"items"`
		}
		res, err := i.Client.do(ctx, http.MethodGet, i.Path, q, "", nil)
		if err != nil {
			return nil, "", err
		}
		err = json.NewDecoder(res.Body).Decode(&page)
		_ = res.Body.Close()
		if err != nil {
			return nil, "", fmt.Errorf("reading the list: %w", err)
		}
		for _, item := range page.Items {
			var m meta
			if err := json.Unmarshal(item, &m); err != nil {
				return nil, "", fmt.Errorf("reading a listed object: %w", err)
			}
			objects[m.Metadata.Name] = item
		}
		if page.Metadata.Continue == "" {
			return objects, page.Metadata.ResourceVersion, nil
		}
		q.Set("continue", page.Metadata.Continue)
	}
}

// errExpired means the resource version is too old to watch from: list again.
var errExpired = errors.New("the watch expired")

// watch applies events to objects until the version expires or a request fails.
func (i *Informer) watch(ctx context.Context, objects Objects, version string, changed func(Objects)) error {
	for ctx.Err() == nil {
		started := time.Now()
		next, err := i.stream(ctx, objects, version, changed)
		if err != nil {
			return err
		}
		version = next
		// A server that ends every watch at once is not watched in a loop.
		if time.Since(started) < time.Second {
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
	return nil
}

// stream reads one watch request and returns the version to resume from.
func (i *Informer) stream(ctx context.Context, objects Objects, version string, changed func(Objects)) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, (watchSeconds+30)*time.Second)
	defer cancel()
	q := i.query()
	q.Set("watch", "true")
	q.Set("resourceVersion", version)
	q.Set("allowWatchBookmarks", "true")
	q.Set("timeoutSeconds", strconv.Itoa(watchSeconds))
	res, err := i.Client.do(ctx, http.MethodGet, i.Path, q, "", nil)
	var status *StatusError
	if errors.As(err, &status) && status.Code == http.StatusGone {
		return "", errExpired
	}
	if err != nil {
		return "", err
	}
	defer func() { _ = res.Body.Close() }()

	events := json.NewDecoder(res.Body)
	for {
		var e struct {
			Type   string          `json:"type"`
			Object json.RawMessage `json:"object"`
		}
		if err := events.Decode(&e); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return version, nil // the server closed the watch: resume it
			}
			return "", err
		}
		var m struct {
			meta
			Code    int    `json:"code"`
			Message string `json:"message"`
		}
		if err := json.Unmarshal(e.Object, &m); err != nil {
			return "", fmt.Errorf("reading a watch event: %w", err)
		}
		switch e.Type {
		case "ADDED", "MODIFIED":
			objects[m.Metadata.Name] = e.Object
		case "DELETED":
			delete(objects, m.Metadata.Name)
		case "BOOKMARK":
			version = m.Metadata.ResourceVersion
			continue
		case "ERROR":
			if m.Code == http.StatusGone {
				return "", errExpired
			}
			return "", &StatusError{Code: m.Code, Message: m.Message}
		default:
			continue
		}
		version = m.Metadata.ResourceVersion
		changed(maps.Clone(objects))
	}
}
