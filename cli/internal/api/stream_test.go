package api

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

// A streamed body may take longer than any deadline while bytes keep
// arriving; it ends when nothing arrives for the idle timeout.
func TestAStreamHasAnIdleTimeoutAndNoTotalDeadline(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Next-Cursor", "next")
		flusher := w.(http.Flusher)
		for range 8 {
			w.Write([]byte("x"))
			flusher.Flush()
			select {
			case <-time.After(40 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
		if r.URL.Query().Get("stall") != "" {
			<-r.Context().Done()
		}
	}))
	defer server.Close()
	client := clientFor(t, server.URL, Options{})

	// 8 × 40 ms is longer than the idle timeout of 150 ms, but never quiet
	// for that long.
	stream, err := client.Stream(context.Background(), Request{Method: "GET", Path: "/api/export"}, 150*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(stream)
	stream.Close()
	if err != nil || string(data) != "xxxxxxxx" || stream.Header.Get("X-Next-Cursor") != "next" {
		t.Fatalf("%q %v", data, err)
	}

	stream, err = client.Stream(context.Background(), Request{Method: "GET", Path: "/api/export", Query: url.Values{"stall": {"1"}}}, 150*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	_, err = io.ReadAll(stream)
	if failure := coded(t, err); failure.Code != exit.Unreachable || !failure.Away || !strings.Contains(failure.Message, "sent nothing for 150ms") {
		t.Errorf("a stream that went quiet: %+v", failure)
	}
}

func TestAStreamThatIsNotAnsweredWith2xxIsTheServersError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/api/busy":
			w.WriteHeader(503)
			w.Write([]byte(`{"detail":"The audit store is configured but could not be read. Try again later."}`))
		case "/api/quiet":
			// No headers at all for longer than the idle timeout.
			<-r.Context().Done()
		default:
			w.WriteHeader(404)
			w.Write([]byte(`{"detail":"Job 'x' not found"}`))
		}
	}))
	defer server.Close()
	client := clientFor(t, server.URL, Options{})
	_, err := client.Stream(context.Background(), Request{Method: "GET", Path: "/api/missing"}, time.Second)
	if failure := coded(t, err); failure.Code != exit.NotFound || failure.Message != "Job 'x' not found" || failure.Away {
		t.Errorf("404: %+v", failure)
	}
	// The API's own 503 passes by itself.
	_, err = client.Stream(context.Background(), Request{Method: "GET", Path: "/api/busy"}, time.Second)
	if failure := coded(t, err); failure.Status != 503 || !failure.Away || !strings.Contains(failure.Message, "audit store") {
		t.Errorf("503: %+v", failure)
	}
	_, err = client.Stream(context.Background(), Request{Method: "GET", Path: "/api/quiet"}, 100*time.Millisecond)
	if failure := coded(t, err); !failure.Away || !strings.Contains(failure.Message, "sent nothing") {
		t.Errorf("no headers: %+v", failure)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(50 * time.Millisecond)
		cancel()
	}()
	if _, err := client.Stream(ctx, Request{Method: "GET", Path: "/api/quiet"}, time.Minute); !errors.Is(err, context.Canceled) {
		t.Errorf("interrupted: %v", err)
	}
	if _, err := client.Stream(context.Background(), Request{Method: "POST", Path: "/api/x"}, time.Second); err == nil {
		t.Error("a mutation was streamed")
	}
}

func TestAStreamThatBreaksOffIsAway(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(`{"line":1}` + "\n"))
		w.(http.Flusher).Flush()
		panic(http.ErrAbortHandler)
	}))
	defer server.Close()
	stream, err := clientFor(t, server.URL, Options{}).Stream(context.Background(), Request{Method: "GET", Path: "/api/export"}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	data, err := io.ReadAll(stream)
	if failure := coded(t, err); !failure.Away || !strings.Contains(failure.Message, "broke off") || string(data) != `{"line":1}`+"\n" {
		t.Errorf("%q %+v", data, failure)
	}
}
