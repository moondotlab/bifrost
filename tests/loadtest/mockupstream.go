package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

var (
	streamMarkerCompact = []byte(`"stream":true`)
	streamMarkerSpaced  = []byte(`"stream": true`)
)

// MockUpstreamConfig configures the built-in high-throughput OpenAI-compatible mock upstream.
type MockUpstreamConfig struct {
	ListenAddr       string
	SSEChunks        int
	ChunkInterval    time.Duration
	PromptTokens     int
	CompletionTokens int
	UnaryDelay       time.Duration
}

// MockUpstream serves deterministic unary and SSE chat completion responses for load testing.
type MockUpstream struct {
	Addr   string
	server *http.Server
}

// StartMockUpstream binds and starts the mock OpenAI upstream server.
func StartMockUpstream(cfg MockUpstreamConfig) (*MockUpstream, error) {
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	if cfg.SSEChunks <= 0 {
		cfg.SSEChunks = 20
	}
	if cfg.PromptTokens <= 0 {
		cfg.PromptTokens = 128
	}
	if cfg.CompletionTokens <= 0 {
		cfg.CompletionTokens = 64
	}
	totalTokens := cfg.PromptTokens + cfg.CompletionTokens

	unaryBody := []byte(fmt.Sprintf(
		`{"id":"chatcmpl-mock","object":"chat.completion","created":1700000000,"model":"gpt-4o-mini","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}}`,
		cfg.PromptTokens, cfg.CompletionTokens, totalTokens,
	))
	sseDelta := []byte(`data: {"id":"chatcmpl-mock","object":"chat.completion.chunk","created":1700000000,"model":"gpt-4o-mini","choices":[{"index":0,"delta":{"content":"ok "},"finish_reason":null}]}` + "\n\n")
	sseFinal := []byte(fmt.Sprintf(
		`data: {"id":"chatcmpl-mock","object":"chat.completion.chunk","created":1700000000,"model":"gpt-4o-mini","choices":[{"index":0,"delta":{},"finish_reason":"stop"}],"usage":{"prompt_tokens":%d,"completion_tokens":%d,"total_tokens":%d}}`+"\n\n"+"data: [DONE]\n\n",
		cfg.PromptTokens, cfg.CompletionTokens, totalTokens,
	))

	mux := http.NewServeMux()
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	chatHandler := func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, "bad body", http.StatusBadRequest)
			return
		}
		isStream := bytes.Contains(body, streamMarkerCompact) || bytes.Contains(body, streamMarkerSpaced)
		if !isStream {
			if cfg.UnaryDelay > 0 && !sleepCtx(r.Context(), cfg.UnaryDelay) {
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(unaryBody)
			return
		}

		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.WriteHeader(http.StatusOK)

		var timer *time.Timer
		if cfg.ChunkInterval > 0 && cfg.SSEChunks > 1 {
			timer = time.NewTimer(cfg.ChunkInterval)
			defer timer.Stop()
		}
		for i := range cfg.SSEChunks {
			if i > 0 && timer != nil {
				if i > 1 {
					timer.Reset(cfg.ChunkInterval)
				}
				select {
				case <-timer.C:
				case <-r.Context().Done():
					return
				}
			}
			if _, err := w.Write(sseDelta); err != nil {
				return
			}
			flusher.Flush()
		}
		_, _ = w.Write(sseFinal)
		flusher.Flush()
	}
	mux.HandleFunc("/v1/chat/completions", chatHandler)
	mux.HandleFunc("/chat/completions", chatHandler)

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	return &MockUpstream{
		Addr:   "http://" + ln.Addr().String(),
		server: srv,
	}, nil
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Close shuts down the mock upstream cleanly.
func (m *MockUpstream) Close(ctx context.Context) error {
	if m == nil || m.server == nil {
		return nil
	}
	return m.server.Shutdown(ctx)
}
