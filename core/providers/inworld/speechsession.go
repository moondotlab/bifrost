package inworld

import (
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"unicode/utf16"

	"github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
)

var _ schemas.SpeechSessionProvider = (*InworldProvider)(nil)

func (p *InworldProvider) OpenSpeechSession(ctx *schemas.BifrostContext, key schemas.Key, r *schemas.BifrostSpeechRequest, dial schemas.SpeechSessionDialer) (schemas.SpeechSession, *schemas.BifrostError) {
	if r == nil || r.Model == "" || r.Params == nil || r.Params.ResponseFormat != "pcm" {
		return nil, utils.NewBifrostBadRequestError("Inworld sessions require a model and pcm format")
	}
	cfg, err := speechConfig(r, "")
	if err != nil {
		return nil, utils.NewBifrostBadRequestError(err.Error())
	}
	headers, _ := p.RealtimeHeaders(ctx, key)
	conn, failure := dial(ctx, p.wsBase()+"/tts/v1/voice:streamBidirectional", headers)
	if failure != nil {
		return nil, failure
	}
	s := &synthesis{conn: conn, config: cfg, events: make(chan *schemas.BifrostSpeechSessionEvent, 16), stop: make(chan struct{}), drop: make(chan struct{}), segment: 1, pending: 1, context: 1}
	if err := s.write("create", cfg); err != nil {
		s.Close()
		return nil, utils.NewBifrostUpstreamConnectionError("cannot start Inworld synthesis", err)
	}
	go s.read()
	return s, nil
}

// The reader and sender serialize segment transitions. Close never takes the
// mutex: it must unblock a stalled socket or a full downstream queue.
type synthesis struct {
	conn                      schemas.RealtimeUpstream
	config                    *InworldSpeechRequest
	events                    chan *schemas.BifrostSpeechSessionEvent
	stop, drop                chan struct{}
	once                      sync.Once
	mu                        sync.Mutex
	failure                   *schemas.BifrostError
	context, segment, pending int
	dirty, ended              bool
}

func (s *synthesis) AudioFormat() (string, int)                        { return "pcm", 24000 }
func (s *synthesis) Events() <-chan *schemas.BifrostSpeechSessionEvent { return s.events }
func (s *synthesis) Err() *schemas.BifrostError                        { s.mu.Lock(); defer s.mu.Unlock(); return s.failure }
func (s *synthesis) Close() (err error) {
	s.once.Do(func() { close(s.stop); err = s.conn.Close() })
	return
}
func (s *synthesis) write(op string, value any) error {
	if s.ended {
		return errors.New("speech session ended")
	}
	data, err := json.Marshal(fields{"contextId": strconv.Itoa(s.context), op: value})
	if err != nil || s.conn.WriteMessage(1, data) != nil {
		return errors.New("Inworld speech write failed")
	}
	return nil
}
func (s *synthesis) SendText(text string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range text {
		n += utf16.RuneLen(c)
	}
	if n == 0 || n > 2000 {
		return errors.New("expected 1 to 2000 UTF-16 code units")
	}
	if err := s.write("send_text", fields{"text": text}); err != nil {
		return err
	}
	s.dirty = true
	return nil
}
func (s *synthesis) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dirty {
		return nil
	}
	if err := s.write("flush_context", fields{}); err != nil {
		return err
	}
	s.pending++
	s.dirty = false
	return nil
}
func (s *synthesis) End() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.write("close_context", fields{}); err != nil {
		return err
	}
	s.ended = true
	return nil
}
func (s *synthesis) Cancel() error {
	// The text methods have one caller. Unblock a reader stalled on a full
	// buffer before taking its lock, then discard queued audio from that context.
	close(s.drop)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.drop = make(chan struct{})
	if err := s.write("cancel_context", fields{}); err != nil {
		return err
	}
	for len(s.events) > 0 {
		select {
		case <-s.events:
		default:
		}
	}
	s.emit(schemas.SpeechSessionEventCancelled, s.pending, "")
	s.pending++
	s.segment = s.pending
	s.context++
	s.dirty = false
	return s.write("create", s.config)
}
func (s *synthesis) emit(kind schemas.SpeechSessionEventType, segment int, audio string) {
	select {
	case s.events <- &schemas.BifrostSpeechSessionEvent{Type: kind, Segment: segment, Audio: audio}:
	case <-s.drop:
	case <-s.stop:
	}
}
func (s *synthesis) read() {
	defer s.Close()
	defer func() { s.mu.Lock(); s.ended = true; close(s.events); s.mu.Unlock() }()
	for {
		_, data, err := s.conn.ReadMessage()
		if err == nil {
			done, ok := s.receive(data)
			if done {
				return
			}
			if ok {
				continue
			}
		}
		select {
		case <-s.stop:
			return
		default:
		}
		s.mu.Lock()
		s.failure = utils.NewProviderAPIError("Inworld synthesis interrupted", nil, 502, nil, nil)
		s.mu.Unlock()
		return
	}
}
func (s *synthesis) receive(data []byte) (done, ok bool) {
	var msg struct {
		Error  json.RawMessage
		Result struct {
			ContextID                     string
			Status                        struct{ Code int }
			AudioChunk                    struct{ AudioContent string }
			FlushCompleted, ContextClosed *struct{}
		}
	}
	if json.Unmarshal(data, &msg) != nil || len(msg.Error) > 0 {
		return false, false
	}
	r := msg.Result
	s.mu.Lock()
	defer s.mu.Unlock()
	if r.ContextID != "" && r.ContextID != strconv.Itoa(s.context) {
		return false, true
	}
	if r.Status.Code != 0 {
		return false, false
	}
	if audio := r.AudioChunk.AudioContent; audio != "" {
		s.emit(schemas.SpeechSessionEventAudioDelta, s.segment, audio)
	}
	if r.FlushCompleted != nil {
		s.emit(schemas.SpeechSessionEventSegmentDone, s.segment, "")
		s.segment++
		if s.segment > s.pending {
			s.pending = s.segment
			s.dirty = false
		}
	}
	if r.ContextClosed != nil {
		if !s.ended {
			return false, false
		}
		if s.dirty {
			s.emit(schemas.SpeechSessionEventSegmentDone, s.segment, "")
		}
		s.emit(schemas.SpeechSessionEventAudioDone, 0, "")
		return true, true
	}
	return false, true
}
