package mcp

import (
	"context"

	"github.com/mark3labs/mcp-go/client/transport"
	"github.com/mark3labs/mcp-go/mcp"
)

// drainingSSETransport closes the SDK transport only after its event reader
// stops dispatching responses. In mcp-go v0.48.0 the reader can hold a channel
// that SSE.Close is about to close.
type drainingSSETransport struct {
	*transport.SSE
	streamCtx context.Context
	cancel    context.CancelFunc
	readDone  <-chan struct{}
}

func (s *drainingSSETransport) Start(ctx context.Context) error {
	done := make(chan struct{})
	s.SetConnectionLostHandler(func(error) {
		s.cancel()
		close(done)
	})
	if err := s.SSE.Start(ctx); err != nil {
		// No protocol calls can run before a successful start.
		return err
	}
	s.readDone = done
	return nil
}

func (s *drainingSSETransport) Close() error {
	s.cancel()
	if s.readDone != nil {
		<-s.readDone
	}
	return s.SSE.Close()
}

func (s *drainingSSETransport) SendRequest(ctx context.Context, request transport.JSONRPCRequest) (*transport.JSONRPCResponse, error) {
	ctx, cancel := s.withStreamLifetime(ctx)
	defer cancel()
	return s.SSE.SendRequest(ctx, request)
}

func (s *drainingSSETransport) SendNotification(ctx context.Context, notification mcp.JSONRPCNotification) error {
	ctx, cancel := s.withStreamLifetime(ctx)
	defer cancel()
	return s.SSE.SendNotification(ctx, notification)
}

func (s *drainingSSETransport) withStreamLifetime(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.streamCtx, cancel)
	if s.streamCtx.Err() != nil {
		cancel()
	}
	return ctx, func() {
		stop()
		cancel()
	}
}
