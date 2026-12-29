package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
	"github.com/superhuman-remote-worker/srw/cli/internal/remote"
)

const token = "ak_secret_token"

func clientFor(t *testing.T, server string, options Options) *Client {
	t.Helper()
	base, err := url.Parse(server)
	if err != nil {
		t.Fatal(err)
	}
	if options.Pauses == nil {
		options.Pauses = []time.Duration{0, 0}
	}
	client, err := New(&remote.Target{Server: base, Token: token}, "1.2.3", options)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func coded(t *testing.T, err error) *exit.Error {
	t.Helper()
	var failure *exit.Error
	if !errors.As(err, &failure) {
		t.Fatalf("not an exit error: %v", err)
	}
	return failure
}

func TestARequestCarriesTheTokenAndSaysWhoSendsIt(t *testing.T) {
	var seen *http.Request
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.Clone(context.Background())
		w.Write([]byte(`{"ok": true}`))
	}))
	defer server.Close()
	var out struct{ OK bool }
	err := clientFor(t, server.URL+"/base/", Options{}).JSON(context.Background(),
		Request{Method: "GET", Path: "/api/jobs", Query: url.Values{"status": {"failed"}}}, &out)
	if err != nil || !out.OK {
		t.Fatal(err)
	}
	if seen.Header.Get("Authorization") != "Bearer "+token || seen.Header.Get("User-Agent") != "srw/1.2.3" {
		t.Errorf("headers: %v", seen.Header)
	}
	if seen.URL.Path != "/base/api/jobs" || seen.URL.RawQuery != "status=failed" {
		t.Errorf("url: %s", seen.URL)
	}
}

func TestOnlyAPathOnTheConfiguredServerIsAccepted(t *testing.T) {
	client := clientFor(t, "https://api.example.com", Options{})
	for _, path := range []string{"https://evil.example.com/api/jobs", "api/jobs", "//evil.example.com/x://y"} {
		if _, err := client.Do(context.Background(), Request{Method: "GET", Path: path}); err == nil || coded(t, err).Code != exit.Usage {
			t.Errorf("%q: %v", path, err)
		}
	}
}

// flaky fails the first calls with a connection error, as a dropped
// connection does, then hands over to the real transport.
type flaky struct {
	failures int32
	calls    atomic.Int32
	next     http.RoundTripper
}

func (f *flaky) RoundTrip(request *http.Request) (*http.Response, error) {
	if f.calls.Add(1) <= f.failures {
		return nil, &net.OpError{Op: "read", Net: "tcp", Err: errors.New("connection reset by peer")}
	}
	return f.next.RoundTrip(request)
}

func TestAGetIsTriedThreeTimesOnAConnectionErrorAndOnNothingElse(t *testing.T) {
	var served atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served.Add(1)
		if r.URL.Path == "/broken" {
			w.WriteHeader(500)
		}
	}))
	defer server.Close()

	recovering := &flaky{failures: 2, next: http.DefaultTransport}
	if _, err := clientFor(t, server.URL, Options{Transport: recovering}).Do(context.Background(), Request{Method: "GET", Path: "/ok"}); err != nil {
		t.Fatalf("the third try must succeed: %v", err)
	}
	if recovering.calls.Load() != 3 {
		t.Errorf("tries: %d", recovering.calls.Load())
	}

	dead := &flaky{failures: 99, next: http.DefaultTransport}
	_, err := clientFor(t, server.URL, Options{Transport: dead}).Do(context.Background(), Request{Method: "GET", Path: "/ok"})
	if coded(t, err).Code != exit.Unreachable || dead.calls.Load() != 3 {
		t.Errorf("after three tries: %v, tries %d", err, dead.calls.Load())
	}

	// A server error is an answer, not a connection error: one try.
	served.Store(0)
	response, err := clientFor(t, server.URL, Options{}).Do(context.Background(), Request{Method: "GET", Path: "/broken"})
	if err != nil || response.Status != 500 || served.Load() != 1 {
		t.Errorf("a 500: %v %v, served %d", response, err, served.Load())
	}
}

func TestAMutationIsNeverRepeated(t *testing.T) {
	for _, method := range []string{"POST", "PUT", "DELETE", "PATCH"} {
		transport := &flaky{failures: 99, next: http.DefaultTransport}
		_, err := clientFor(t, "https://api.example.com", Options{Transport: transport}).Do(context.Background(), Request{Method: method, Path: "/api/jobs"})
		if err == nil || transport.calls.Load() != 1 {
			t.Errorf("%s: tries %d, %v", method, transport.calls.Load(), err)
		}
	}
}

func TestALostResponseToAMutationIsOutcomeUnknown(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The request arrived; the connection dies before any answer.
		connection, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			connection.Close()
		}
	}))
	defer server.Close()
	client := clientFor(t, server.URL, Options{})
	_, err := client.Do(context.Background(), Request{Method: "POST", Path: "/api/jobs", Body: map[string]string{"description": "x"}})
	if failure := coded(t, err); failure.Code != exit.Unknown || !strings.Contains(failure.Hint, "check before sending it again") {
		t.Errorf("%+v", failure)
	}
	// The same loss on a read is only "not reachable": nothing can have changed.
	_, err = client.Do(context.Background(), Request{Method: "GET", Path: "/api/jobs"})
	if coded(t, err).Code != exit.Unreachable {
		t.Errorf("a lost read: %v", err)
	}
}

// A POST that only reads (validate, preview, export) is a read: a lost answer
// is asked for again, and when it stays lost nothing can have changed.
func TestAPostThatReadsIsTreatedAsARead(t *testing.T) {
	var mu sync.Mutex
	var bodies []string
	lost := 2
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		bodies = append(bodies, string(body))
		if len(bodies) <= lost {
			if connection, _, err := w.(http.Hijacker).Hijack(); err == nil {
				connection.Close()
			}
			return
		}
		w.Write([]byte(`{}`))
	}))
	defer server.Close()
	client := clientFor(t, server.URL, Options{})
	request := Request{Method: "POST", Path: "/api/manifests/validate", Body: map[string]string{"source": "x"}, Reads: true}
	if _, err := client.Do(context.Background(), request); err != nil {
		t.Fatalf("the third try must succeed: %v", err)
	}
	mu.Lock()
	if len(bodies) != 3 || bodies[2] != `{"source":"x"}` {
		t.Errorf("every try carries the body: %q", bodies)
	}
	bodies, lost = nil, 99
	mu.Unlock()

	_, err := client.Do(context.Background(), request)
	mu.Lock()
	defer mu.Unlock()
	if failure := coded(t, err); failure.Code != exit.Unreachable || !failure.Away || len(bodies) != 3 {
		t.Errorf("a lost read: %+v, tries %d", failure, len(bodies))
	}

	for _, status := range []int{502, 504, 524} {
		failure := coded(t, client.StatusError(request, &Response{Status: status, Body: []byte("<html></html>")}))
		if failure.Code != exit.Unreachable || !failure.Away {
			t.Errorf("a proxy's %d to a read: %+v", status, failure)
		}
	}
	if client.timeout(request) != ReadTimeout {
		t.Errorf("a POST that reads gets the deadline of a read")
	}
}

func TestARequestThatNeverLeftIsNotOutcomeUnknown(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	_, err = clientFor(t, "http://"+address, Options{}).Do(context.Background(), Request{Method: "POST", Path: "/api/jobs"})
	if coded(t, err).Code != exit.Unreachable {
		t.Errorf("a refused connection: %v", err)
	}
}

// Away marks what passes by itself, so that wait and logs -f ask again. It
// must not mark what asking again cannot cure.
func TestOnlyAServerThatIsAwayIsMarkedAsPassing(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	listener.Close()
	_, err = clientFor(t, "http://"+address, Options{}).Do(context.Background(), Request{Method: "GET", Path: "/api/jobs"})
	if failure := coded(t, err); failure.Code != exit.Unreachable || !failure.Away {
		t.Errorf("a refused connection passes: %+v", failure)
	}
	untrusted := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer untrusted.Close()
	_, err = clientFor(t, untrusted.URL, Options{}).Do(context.Background(), Request{Method: "GET", Path: "/api/jobs"})
	if failure := coded(t, err); failure.Code != exit.Unreachable || failure.Away {
		t.Errorf("an untrusted certificate does not pass: %+v", failure)
	}
	dropping := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if connection, _, err := w.(http.Hijacker).Hijack(); err == nil {
			connection.Close()
		}
	}))
	defer dropping.Close()
	_, err = clientFor(t, dropping.URL, Options{}).Do(context.Background(), Request{Method: "POST", Path: "/api/jobs"})
	if failure := coded(t, err); failure.Code != exit.Unknown || failure.Away {
		t.Errorf("a lost mutation is outcome unknown, not an outage: %+v", failure)
	}
	// A web server in front of the API answers a page for any path.
	page := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte("<!doctype html><title>Cockpit</title>"))
	}))
	defer page.Close()
	var out map[string]any
	err = clientFor(t, page.URL, Options{}).JSON(context.Background(), Request{Method: "GET", Path: "/api/jobs"}, &out)
	if failure := coded(t, err); failure.Code != exit.Failed || !failure.Away || !strings.Contains(failure.Message, "the API address?") {
		t.Errorf("a page instead of JSON: %+v", failure)
	}
}

func TestARedirectIsReportedAndNotFollowed(t *testing.T) {
	var followed atomic.Bool
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed.Store(true) }))
	defer elsewhere.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, elsewhere.URL+"/login?next="+token, http.StatusFound)
	}))
	defer server.Close()
	client := clientFor(t, server.URL, Options{})
	_, err := client.Send(context.Background(), Request{Method: "GET", Path: "/api/jobs"})
	failure := coded(t, err)
	if failure.Code != exit.Usage || followed.Load() {
		t.Errorf("%+v, followed %v", failure, followed.Load())
	}
	if strings.Contains(failure.Message, token) {
		t.Errorf("the token is in the message: %q", failure.Message)
	}
}

func TestAnUntrustedCertificateIsUnreachableWithAHint(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer server.Close()
	_, err := clientFor(t, server.URL, Options{}).Do(context.Background(), Request{Method: "POST", Path: "/api/jobs"})
	if failure := coded(t, err); failure.Code != exit.Unreachable || !strings.Contains(failure.Hint, "--ca-file") {
		t.Errorf("%+v", failure)
	}
}

func TestACAFileReplacesTheSystemRootsAndMustHoldACertificate(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("{}")) }))
	defer server.Close()
	directory := t.TempDir()
	good := filepath.Join(directory, "ca.pem")
	if err := os.WriteFile(good, pemOf(server.Certificate().Raw), 0o600); err != nil {
		t.Fatal(err)
	}
	base, _ := url.Parse(server.URL)
	client, err := New(&remote.Target{Server: base, Token: token, CAFile: good}, "1.2.3", Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Send(context.Background(), Request{Method: "GET", Path: "/api/health"}); err != nil {
		t.Errorf("the server's own certificate in --ca-file must be trusted: %v", err)
	}
	empty := filepath.Join(directory, "empty.pem")
	os.WriteFile(empty, []byte("not a certificate\n"), 0o600)
	if _, err := New(&remote.Target{Server: base, CAFile: empty}, "1.2.3", Options{}); err == nil || coded(t, err).Code != exit.Usage {
		t.Errorf("a CA file without a certificate: %v", err)
	}
}

func TestTheProxyFunctionCanBeReplaced(t *testing.T) {
	var viaProxy atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		viaProxy.Store(true)
		w.Write([]byte("{}"))
	}))
	defer proxy.Close()
	proxyURL, _ := url.Parse(proxy.URL)
	client := clientFor(t, "http://api.internal.example", Options{Proxy: http.ProxyURL(proxyURL)})
	if _, err := client.Send(context.Background(), Request{Method: "GET", Path: "/api/health"}); err != nil || !viaProxy.Load() {
		t.Errorf("the request did not go through the proxy: %v", err)
	}
}

func TestStatusErrors(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		body    string
		code    int
		message string
		hint    string
		// away: the answer passes by itself (exit.Error.Away).
		away bool
	}{
		{"unknown token", 401, `{"detail":"Invalid token"}`, exit.Auth, "the token is unknown, revoked or expired", "run `srw login` or set SRW_TOKEN", false},
		{"a missing scope names it", 403, `{"detail":"Insufficient token scope: requires jobs:write, projects:write"}`, exit.Auth,
			"Insufficient token scope: requires jobs:write, projects:write", "also has `jobs:write` and `projects:write`", false},
		{"a route no token may use", 403, `{"detail":"Insufficient token scope: personal access tokens cannot use this endpoint"}`, exit.Auth, "this route is not available to tokens", "", false},
		{"another refusal is the server's line", 403, `{"detail":"Access denied by MCP token scope"}`, exit.Auth, "Access denied by MCP token scope", "", false},
		{"a route the server does not have", 404, `{"detail":"Not Found"}`, exit.NotFound, "this server does not have GET /api/x", "", false},
		{"an object that is not there", 404, `{"detail":"Job 'abc' not found"}`, exit.NotFound, "Job 'abc' not found", "", false},
		// The API answers every 404 with a JSON object, with or without
		// "detail".
		{"the API's 404 in another shape", 404, `{"error":"no_such_workspace"}`, exit.NotFound, "GET /api/x answered 404 Not Found", "", false},
		{"conflict", 409, `{"detail":"Resource version changed; read the current resource and retry."}`, exit.Conflict, "Resource version changed; read the current resource and retry.", "", false},
		// Something in front of the API answered: that says nothing about
		// the object, so it is "not reached", never "not found".
		{"a proxy's 404", 404, "404 page not found\n", exit.Unreachable,
			"the API at https://api.example.com is not answering: GET /api/x got 404 Not Found from something in front of it", "may be restarting", true},
		{"a proxy's 404 without a body", 404, "", exit.Unreachable,
			"the API at https://api.example.com is not answering: GET /api/x got 404 Not Found from something in front of it", "check the server URL", true},
		{"a gateway status", 502, `<html>bad gateway</html>`, exit.Unreachable,
			"the API at https://api.example.com is not answering: GET /api/x got 502 Bad Gateway from something in front of it", "may be restarting", true},
		{"a JSON value that is no object is not the API's", 504, `"timeout"`, exit.Unreachable,
			"the API at https://api.example.com is not answering: GET /api/x got 504 Gateway Timeout from something in front of it", "", true},
		// Cloudflare's own answers: a 52x in any shape, and its JSON errors,
		// which carry a "detail" like the API's.
		{"Cloudflare's 502 in JSON", 502, cloudflareError(502, "Error 502: Bad gateway"), exit.Unreachable,
			"the API at https://api.example.com is not answering: GET /api/x got 502 (Error 502: Bad gateway) from Cloudflare in front of it", "may be restarting", true},
		{"Cloudflare's 522 as text", 522, "error code: 522", exit.Unreachable,
			"the API at https://api.example.com is not answering: GET /api/x got 522 from Cloudflare in front of it", "", true},
		{"Cloudflare's 524 in JSON", 524, cloudflareError(524, "Error 524: A timeout occurred"), exit.Unreachable,
			"the API at https://api.example.com is not answering: GET /api/x got 524 (Error 524: A timeout occurred) from Cloudflare in front of it", "", true},
		// The API's own 503 keeps its message and its code; it passes too.
		{"the API's own 503", 503, `{"detail":"Database unavailable"}`, exit.Failed, "Database unavailable", "", true},
		{"a server error is not an outage", 500, `{"detail":"Internal server error"}`, exit.Failed, "Internal server error", "", false},
		{"a validation list never echoes the input", 422,
			`{"detail":[{"type":"missing","loc":["body","source"],"msg":"Field required","input":{"sourec":"ak_secret_token PRIVATE"}}]}`,
			exit.Failed, "the request was not accepted: source: Field required", "", false},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client := clientFor(t, "https://api.example.com", Options{})
			request := Request{Method: "GET", Path: "/api/x"}
			failure := coded(t, client.StatusError(request, &Response{Status: test.status, Body: []byte(test.body)}))
			if failure.Code != test.code || failure.Message != test.message || failure.Status != test.status || failure.Away != test.away {
				t.Errorf("%+v", failure)
			}
			if test.hint != "" && !strings.Contains(failure.Hint, test.hint) {
				t.Errorf("hint: %q", failure.Hint)
			}
			if strings.Contains(failure.Message+failure.Hint, "PRIVATE") {
				t.Errorf("the request body is in the error: %+v", failure)
			}
		})
	}
	client := clientFor(t, "https://api.example.com", Options{})
	if err := client.StatusError(Request{}, &Response{Status: 204}); err != nil {
		t.Errorf("a 204 is a success: %v", err)
	}
}

// cloudflareError is the body Cloudflare sends for one of its own errors to a
// client that asks for JSON, as its error-responses reference documents it
// (RFC 9457 members plus Cloudflare's extensions).
func cloudflareError(status int, title string) string {
	body, _ := json.Marshal(map[string]any{
		"type": "https://developers.cloudflare.com/support/troubleshooting/http-status-codes/cloudflare-5xx-errors/", "title": title,
		"status": status, "detail": "The origin web server returned an invalid or incomplete response to Cloudflare.",
		"instance": "9f140b785e57c458", "error_code": status, "error_category": "origin", "ray_id": "9f140b785e57c458",
		"cloudflare_error": true, "retryable": true, "retry_after": 60,
	})
	return string(body)
}

// A proxy's answer to a change: the change may have happened when the proxy
// gave up after passing it on, and certainly did not when it had nowhere to
// pass it.
func TestAProxysAnswerToAChange(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		code   int
		text   string
	}{
		{"a gateway's 502", 502, "<html>Bad Gateway</html>", exit.Unknown, "POST /api/jobs got 502 Bad Gateway from something in front of it; the request may have reached the API before that"},
		{"a gateway's timeout", 504, "", exit.Unknown, "got 504 Gateway Timeout from something in front of it"},
		{"Cloudflare's 502 in JSON", 502, cloudflareError(502, "Error 502: Bad gateway"), exit.Unknown, "got 502 (Error 502: Bad gateway) from Cloudflare in front of it"},
		{"Cloudflare's timeout", 524, cloudflareError(524, "Error 524: A timeout occurred"), exit.Unknown, "got 524 (Error 524: A timeout occurred)"},
		{"a proxy with no server behind it", 503, "no available server", exit.Unreachable, "is not answering: POST /api/jobs got 503 Service Unavailable"},
		{"an ingress without a backend", 404, "404 page not found", exit.Unreachable, "is not answering"},
		{"Cloudflare could not connect", 521, "error code: 521", exit.Unreachable, "got 521 from Cloudflare in front of it"},
		{"Cloudflare's connect timeout in JSON", 522, cloudflareError(522, "Error 522: Connection timed out"), exit.Unreachable, "got 522 (Error 522: Connection timed out)"},
		{"the API's own 503 is the API's answer", 503, `{"detail":"Workspace authority retirement is incomplete"}`, exit.Failed, "Workspace authority retirement is incomplete"},
		{"the API's own 502 is the API's answer", 502, `{"detail":"Upstream refused"}`, exit.Failed, "Upstream refused"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client := clientFor(t, "https://api.example.com", Options{})
			request := Request{Method: "POST", Path: "/api/jobs"}
			failure := coded(t, client.StatusError(request, &Response{Status: test.status, Body: []byte(test.body)}))
			if failure.Code != test.code || !strings.Contains(failure.Message, test.text) || failure.Status != test.status {
				t.Errorf("%+v", failure)
			}
			if test.code == exit.Unknown && (failure.Away || !strings.Contains(failure.Hint, "check before sending it again")) {
				t.Errorf("an unknown outcome is not an outage and says what to do: %+v", failure)
			}
		})
	}
}

func TestAMissingRouteOfSrwsOwnSaysTheServerMayBeOlder(t *testing.T) {
	client := clientFor(t, "https://api.example.com", Options{})
	request := Request{Method: "GET", Path: "/api/version", Known: true}
	failure := coded(t, client.StatusError(request, &Response{Status: 404, Body: []byte(`{"detail":"Not Found"}`)}))
	if failure.Message != "this server does not have GET /api/version; it may be older than this srw" {
		t.Errorf("%q", failure.Message)
	}
}

func TestAManifestErrorKeepsItsLocation(t *testing.T) {
	client := clientFor(t, "https://api.example.com", Options{})
	body := `{"detail":{"code":"DuplicateKey","message":"Duplicate object key.","document":2,"path":"/spec","source":"experts/b.yaml"}}`
	failure := coded(t, client.StatusError(Request{Method: "POST", Path: "/api/manifests/validate"}, &Response{Status: 422, Body: []byte(body)}))
	if failure.ErrCode != "DuplicateKey" || failure.Message != "Duplicate object key." || failure.Document != 2 ||
		failure.Path != "/spec" || failure.File != "experts/b.yaml" || failure.Code != exit.Failed {
		t.Errorf("%+v", failure)
	}
}

func TestTheTokenIsRemovedFromEverythingPrinted(t *testing.T) {
	client := clientFor(t, "https://api.example.com", Options{})
	if got := client.Redact("dial failed for Bearer " + token); strings.Contains(got, token) || !strings.Contains(got, "<token>") {
		t.Errorf("%q", got)
	}
	failure := coded(t, client.StatusError(Request{}, &Response{Status: 400, Body: []byte(`{"detail":"bad header ` + token + `"}`)}))
	if strings.Contains(failure.Message, token) {
		t.Errorf("%q", failure.Message)
	}
}

func TestDeadlines(t *testing.T) {
	client := clientFor(t, "https://api.example.com", Options{})
	if client.timeout(Request{Method: "GET"}) != 30*time.Second || client.timeout(Request{Method: "PUT"}) != 60*time.Second {
		t.Errorf("reads get 30 s and mutations 60 s")
	}
	if TeardownTimeout <= MutationTimeout {
		t.Errorf("cancelling and deleting a job get longer than other mutations")
	}
	// A request can carry its own deadline.
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(300 * time.Millisecond):
		case <-r.Context().Done():
		}
		w.Write([]byte("{}"))
	}))
	defer slow.Close()
	client = clientFor(t, slow.URL, Options{})
	_, err := client.Do(context.Background(), Request{Method: "DELETE", Path: "/api/jobs/x", Timeout: 20 * time.Millisecond})
	if failure := coded(t, err); failure.Code != exit.Unknown {
		t.Errorf("a deadline of its own: %+v", failure)
	}
	if _, err := client.Do(context.Background(), Request{Method: "DELETE", Path: "/api/jobs/x"}); err != nil {
		t.Errorf("the method's deadline: %v", err)
	}
}
