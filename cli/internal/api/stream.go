package api

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/superhuman-remote-worker/srw/cli/internal/exit"
)

// IdleTimeout is how long a streamed answer may send nothing before srw
// gives up on it. The server builds a run record before it sends it, which
// reads the audit store, so a quiet minute is not yet a failure.
const IdleTimeout = 2 * time.Minute

// errIdle is the cause of a stream's end when nothing arrived for its idle
// timeout.
var errIdle = errors.New("nothing arrived")

// Stream is an answer whose body is read while it arrives.
type Stream struct {
	Status int
	Header http.Header

	client  *Client
	request Request
	body    io.ReadCloser
	ctx     context.Context
	cancel  context.CancelCauseFunc
	timer   *time.Timer
	idle    time.Duration
}

// Stream sends a GET and returns once the headers of the answer arrived,
// with its body unread. Unlike Do it has no total deadline and no size cap:
// a body may take as long as it needs while bytes keep arriving, and the
// request ends when nothing arrived for idle, the wait for the headers
// included. It is tried once; the caller knows what to ask again. An answer
// that is not 2xx is read and returned as the error StatusError makes of it.
//
// Every error that can pass by itself (no connection, a gateway status, the
// API's own 503, an answer that broke off or went quiet) has Away set.
func (c *Client) Stream(ctx context.Context, request Request, idle time.Duration) (*Stream, error) {
	if request.Method != http.MethodGet {
		return nil, fmt.Errorf("only a GET is streamed, not %s", request.Method)
	}
	if err := checkPath(request.Path); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(idle, func() { cancel(errIdle) })
	stop := func() {
		timer.Stop()
		cancel(nil)
	}
	outgoing, _, err := c.outgoing(ctx, request, nil, "")
	if err != nil {
		stop()
		return nil, err
	}
	incoming, err := c.http.Do(outgoing)
	if err != nil {
		cause := context.Cause(ctx)
		stop()
		switch {
		case errors.Is(cause, errIdle):
			return nil, c.quiet(idle)
		case cause != nil:
			// Interrupted by the caller.
			return nil, cause
		}
		return nil, c.transportError(request.Method, false, err)
	}
	timer.Reset(idle)
	stream := &Stream{
		Status: incoming.StatusCode, Header: incoming.Header,
		client: c, request: request, body: incoming.Body,
		ctx: ctx, cancel: cancel, timer: timer, idle: idle,
	}
	if incoming.StatusCode >= 200 && incoming.StatusCode < 300 {
		return stream, nil
	}
	defer stream.Close()
	data, err := io.ReadAll(io.LimitReader(stream, maxBody))
	if err != nil {
		return nil, err
	}
	return nil, c.StatusError(request, &Response{Status: incoming.StatusCode, Header: incoming.Header, Body: data})
}

// Read reads the body. Every byte that arrives starts the idle timeout
// again.
func (s *Stream) Read(p []byte) (int, error) {
	n, err := s.body.Read(p)
	if n > 0 {
		s.timer.Reset(s.idle)
	}
	if err == nil || errors.Is(err, io.EOF) {
		return n, err
	}
	switch cause := context.Cause(s.ctx); {
	case errors.Is(cause, errIdle):
		return n, s.client.quiet(s.idle)
	case cause != nil:
		// Interrupted by the caller.
		return n, cause
	}
	failure := exit.New(exit.Unreachable, "the answer to %s %s broke off: %s",
		s.request.Method, s.request.Path, s.client.Redact(err.Error()))
	failure.Away = true
	return n, failure
}

// Close ends the request.
func (s *Stream) Close() error {
	s.timer.Stop()
	err := s.body.Close()
	s.cancel(nil)
	return err
}

func (c *Client) quiet(idle time.Duration) error {
	failure := exit.New(exit.Unreachable, "%s sent nothing for %s", c.base.Host, idle)
	failure.Away = true
	return failure
}
