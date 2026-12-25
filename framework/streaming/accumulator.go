// Package streaming provides functionality for accumulating streaming chunks and other chunk-related workflows
package streaming

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	schemas "github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/modelcatalog"
)

const (
	defaultAccumulatorTTLMinutes = 10
	defaultMaxBytesPerStream     = int64(16 * 1024 * 1024) // 16 MiB
	defaultMaxActiveStreams      = int64(50000)
)

// getAccumulatorID extracts the ID for accumulator lookup from context.
// Returns the value of BifrostContextKeyAccumulatorID.
func getAccumulatorID(ctx *schemas.BifrostContext) (string, bool) {
	if id, ok := ctx.Value(schemas.BifrostContextKeyAccumulatorID).(string); ok && id != "" {
		return id, true
	}
	return "", false
}

// Accumulator manages accumulation of streaming chunks
type Accumulator struct {
	logger schemas.Logger

	streamAccumulators sync.Map // Track accumulators by request ID (atomic)

	chatStreamChunkPool          sync.Pool // Pool for reusing StreamChunk structs
	responsesStreamChunkPool     sync.Pool // Pool for reusing ResponsesStreamChunk structs
	audioStreamChunkPool         sync.Pool // Pool for reusing AudioStreamChunk structs
	transcriptionStreamChunkPool sync.Pool // Pool for reusing TranscriptionStreamChunk structs
	imageStreamChunkPool         sync.Pool // Pool for reusing ImageStreamChunk structs

	pricingManager *modelcatalog.ModelCatalog

	stopCleanup       chan struct{}
	cleanupWg         sync.WaitGroup
	cleanupOnce       sync.Once
	ttl               time.Duration
	cleanupTicker     *time.Ticker
	maxActiveStreams  int64
	activeStreams     atomic.Int64
	maxBytesPerStream int64
}

// getChatStreamChunk gets a chat stream chunk from the pool
func (a *Accumulator) getChatStreamChunk() *ChatStreamChunk {
	return a.chatStreamChunkPool.Get().(*ChatStreamChunk)
}

// putChatStreamChunk returns a chat stream chunk to the pool
func (a *Accumulator) putChatStreamChunk(chunk *ChatStreamChunk) {
	chunk.Timestamp = time.Time{}
	chunk.ChunkIndex = 0
	chunk.Delta = nil
	chunk.Cost = nil
	chunk.SemanticCacheDebug = nil
	chunk.GuardrailDebug = nil
	chunk.ErrorDetails = nil
	chunk.FinishReason = nil
	chunk.TokenUsage = nil
	chunk.ServiceTier = nil
	chunk.LogProbs = nil
	chunk.RawResponse = nil
	chunk.RawResponseFormat = ""
	a.chatStreamChunkPool.Put(chunk)
}

// GetAudioStreamChunk gets an audio stream chunk from the pool
func (a *Accumulator) getAudioStreamChunk() *AudioStreamChunk {
	return a.audioStreamChunkPool.Get().(*AudioStreamChunk)
}

// PutAudioStreamChunk returns an audio stream chunk to the pool
func (a *Accumulator) putAudioStreamChunk(chunk *AudioStreamChunk) {
	chunk.Timestamp = time.Time{}
	chunk.Delta = nil
	chunk.Cost = nil
	chunk.SemanticCacheDebug = nil
	chunk.ErrorDetails = nil
	chunk.FinishReason = nil
	chunk.TokenUsage = nil
	chunk.RawResponse = nil
	a.audioStreamChunkPool.Put(chunk)
}

// getTranscriptionStreamChunk gets a transcription stream chunk from the pool
func (a *Accumulator) getTranscriptionStreamChunk() *TranscriptionStreamChunk {
	return a.transcriptionStreamChunkPool.Get().(*TranscriptionStreamChunk)
}

// putTranscriptionStreamChunk returns a transcription stream chunk to the pool
func (a *Accumulator) putTranscriptionStreamChunk(chunk *TranscriptionStreamChunk) {
	chunk.Timestamp = time.Time{}
	chunk.ChunkIndex = 0
	chunk.Delta = nil
	chunk.Cost = nil
	chunk.SemanticCacheDebug = nil
	chunk.ErrorDetails = nil
	chunk.FinishReason = nil
	chunk.TokenUsage = nil
	chunk.RawResponse = nil
	a.transcriptionStreamChunkPool.Put(chunk)
}

// getResponsesStreamChunk gets a responses stream chunk from the pool
func (a *Accumulator) getResponsesStreamChunk() *ResponsesStreamChunk {
	return a.responsesStreamChunkPool.Get().(*ResponsesStreamChunk)
}

// putResponsesStreamChunk returns a responses stream chunk to the pool
func (a *Accumulator) putResponsesStreamChunk(chunk *ResponsesStreamChunk) {
	chunk.Timestamp = time.Time{}
	chunk.ChunkIndex = 0
	chunk.StreamResponse = nil
	chunk.Cost = nil
	chunk.SemanticCacheDebug = nil
	chunk.GuardrailDebug = nil
	chunk.ErrorDetails = nil
	chunk.FinishReason = nil
	chunk.TokenUsage = nil
	chunk.ServiceTier = nil
	chunk.RawResponse = nil
	chunk.RawResponseFormat = ""
	a.responsesStreamChunkPool.Put(chunk)
}

// getImageStreamChunk gets an image stream chunk from the pool
func (a *Accumulator) getImageStreamChunk() *ImageStreamChunk {
	return a.imageStreamChunkPool.Get().(*ImageStreamChunk)
}

// putImageStreamChunk returns an image stream chunk to the pool
func (a *Accumulator) putImageStreamChunk(chunk *ImageStreamChunk) {
	chunk.Timestamp = time.Time{}
	chunk.Delta = nil
	chunk.FinishReason = nil
	chunk.ErrorDetails = nil
	chunk.ChunkIndex = 0
	chunk.ImageIndex = 0
	chunk.Cost = nil
	chunk.SemanticCacheDebug = nil
	chunk.TokenUsage = nil
	chunk.RawResponse = nil
	a.imageStreamChunkPool.Put(chunk)
}

// createStreamAccumulator creates a new stream accumulator for a request
// StartTimestamp is set to current time if not provided via CreateStreamAccumulator
func (a *Accumulator) createStreamAccumulator(requestID string) *StreamAccumulator {
	now := time.Now()
	sc := &StreamAccumulator{
		RequestID:                  requestID,
		ChatStreamChunks:           make([]*ChatStreamChunk, 0),
		ResponsesStreamChunks:      make([]*ResponsesStreamChunk, 0),
		ImageStreamChunks:          make([]*ImageStreamChunk, 0),
		TranscriptionStreamChunks:  make([]*TranscriptionStreamChunk, 0),
		AudioStreamChunks:          make([]*AudioStreamChunk, 0),
		ChatChunksSeen:             make(map[int]struct{}),
		ResponsesChunksSeen:        make(map[int]struct{}),
		TranscriptionChunksSeen:    make(map[int]struct{}),
		AudioChunksSeen:            make(map[int]struct{}),
		ImageChunksSeen:            make(map[string]struct{}),
		MaxChatChunkIndex:          -1,
		MaxResponsesChunkIndex:     -1,
		MaxTranscriptionChunkIndex: -1,
		MaxAudioChunkIndex:         -1,
		TerminalErrorChunkIndex:    -1,
		TerminalResponseChunkIndex: -1,
		IsComplete:                 false,
		mu:                         sync.Mutex{},
		Timestamp:                  now,
		StartTimestamp:             now, // Set default StartTimestamp for proper TTFT/latency calculation
		gateState:                  StreamStateActive,
		gatePausedAt:               -1,
		parent:                     a,
	}
	sc.gateCond = sync.NewCond(&sc.mu)
	a.evictStreamIfFull(requestID)
	if _, loaded := a.streamAccumulators.Swap(requestID, sc); !loaded {
		a.activeStreams.Add(1)
	}
	return sc
}

// getOrCreateStreamAccumulator gets or creates a stream accumulator for a request
func (a *Accumulator) getOrCreateStreamAccumulator(requestID string) *StreamAccumulator {
	// Fast path: check if already exists (no allocation)
	if acc, exists := a.streamAccumulators.Load(requestID); exists {
		return acc.(*StreamAccumulator)
	}

	// Slow path: create new accumulator
	now := time.Now()
	newAcc := &StreamAccumulator{
		RequestID:                  requestID,
		ChatStreamChunks:           make([]*ChatStreamChunk, 0),
		ResponsesStreamChunks:      make([]*ResponsesStreamChunk, 0),
		ImageStreamChunks:          make([]*ImageStreamChunk, 0),
		TranscriptionStreamChunks:  make([]*TranscriptionStreamChunk, 0),
		AudioStreamChunks:          make([]*AudioStreamChunk, 0),
		ChatChunksSeen:             make(map[int]struct{}),
		ResponsesChunksSeen:        make(map[int]struct{}),
		TranscriptionChunksSeen:    make(map[int]struct{}),
		AudioChunksSeen:            make(map[int]struct{}),
		ImageChunksSeen:            make(map[string]struct{}),
		MaxChatChunkIndex:          -1,
		MaxResponsesChunkIndex:     -1,
		MaxTranscriptionChunkIndex: -1,
		MaxAudioChunkIndex:         -1,
		TerminalErrorChunkIndex:    -1,
		TerminalResponseChunkIndex: -1,
		IsComplete:                 false,
		mu:                         sync.Mutex{},
		Timestamp:                  now,
		StartTimestamp:             now,
		gateState:                  StreamStateActive,
		gatePausedAt:               -1,
		parent:                     a,
	}
	newAcc.gateCond = sync.NewCond(&newAcc.mu)

	// Enforce maxActiveStreams before inserting a new entry so floods cannot grow
	// the sync.Map without bound.
	a.evictStreamIfFull(requestID)
	// LoadOrStore atomically: if key exists, return existing; else store new
	actual, loaded := a.streamAccumulators.LoadOrStore(requestID, newAcc)
	if !loaded {
		a.activeStreams.Add(1)
	}
	return actual.(*StreamAccumulator)
}

// evictStreamIfFull frees a slot when activeStreams reaches maxActiveStreams,
// preferring expired entries before evicting an arbitrary entry.
func (a *Accumulator) evictStreamIfFull(incomingID string) {
	if a.maxActiveStreams <= 0 || a.activeStreams.Load() < a.maxActiveStreams {
		return
	}
	cutoff := time.Now().Add(-a.ttl)
	var fallbackID string
	evicted := false
	a.streamAccumulators.Range(func(key, value any) bool {
		id, ok := key.(string)
		if !ok || id == incomingID {
			return true
		}
		if fallbackID == "" {
			fallbackID = id
		}
		acc := value.(*StreamAccumulator)
		acc.mu.Lock()
		if acc.Timestamp.Before(cutoff) {
			a.cleanupStreamAccumulator(id, true)
			evicted = true
		}
		acc.mu.Unlock()
		return !evicted
	})
	if !evicted && fallbackID != "" {
		a.ForceCleanupStreamAccumulator(fallbackID)
	}
}

// ActiveStreams returns the current number of live stream accumulator entries.
func (a *Accumulator) ActiveStreams() int64 {
	return a.activeStreams.Load()
}

// recordChunkBytes tracks approximate payload bytes on acc and returns true if
// the per-stream cap has been reached (caller should strip bulky payload fields
// while keeping terminal billing/usage metadata). Caller must hold acc.mu.
func (a *Accumulator) recordChunkBytes(acc *StreamAccumulator, n int64) bool {
	if a.maxBytesPerStream <= 0 {
		return false
	}
	if acc.contentTruncated {
		return true
	}
	if acc.approxBytes+n > a.maxBytesPerStream {
		acc.contentTruncated = true
		return true
	}
	acc.approxBytes += n
	return false
}

func estimateChatChunkBytes(chunk *ChatStreamChunk) int64 {
	if chunk == nil {
		return 0
	}
	var n int64 = 64
	if chunk.RawResponse != nil {
		n += int64(len(*chunk.RawResponse))
	}
	if chunk.Delta != nil {
		if chunk.Delta.Content != nil {
			n += int64(len(*chunk.Delta.Content))
		}
		if chunk.Delta.Reasoning != nil {
			n += int64(len(*chunk.Delta.Reasoning))
		}
		if chunk.Delta.Refusal != nil {
			n += int64(len(*chunk.Delta.Refusal))
		}
		if chunk.Delta.Audio != nil {
			n += int64(len(chunk.Delta.Audio.Data))
		}
		for _, img := range chunk.Delta.Images {
			n += int64(len(img.ImageURL.URL))
		}
		for _, tc := range chunk.Delta.ToolCalls {
			n += int64(len(tc.Function.Arguments))
			if tc.ID != nil {
				n += int64(len(*tc.ID))
			}
			if tc.Function.Name != nil {
				n += int64(len(*tc.Function.Name))
			}
			if tc.Custom != nil {
				n += int64(len(tc.Custom.Input))
			}
		}
		for _, rd := range chunk.Delta.ReasoningDetails {
			if rd.Text != nil {
				n += int64(len(*rd.Text))
			}
			if rd.Signature != nil {
				n += int64(len(*rd.Signature))
			}
			if rd.Data != nil {
				n += int64(len(*rd.Data))
			}
		}
	}
	return n
}

func estimateResponsesChunkBytes(chunk *ResponsesStreamChunk) int64 {
	if chunk == nil {
		return 0
	}
	var n int64 = 64
	if chunk.RawResponse != nil {
		n += int64(len(*chunk.RawResponse))
	}
	if sr := chunk.StreamResponse; sr != nil {
		if sr.Delta != nil {
			n += int64(len(*sr.Delta))
		}
		if sr.Text != nil {
			n += int64(len(*sr.Text))
		}
		if sr.Arguments != nil {
			n += int64(len(*sr.Arguments))
		}
		if sr.Refusal != nil {
			n += int64(len(*sr.Refusal))
		}
		if sr.PartialImageB64 != nil {
			n += int64(len(*sr.PartialImageB64))
		}
		if sr.Signature != nil {
			n += int64(len(*sr.Signature))
		}
		if sr.Diff != nil {
			n += int64(len(*sr.Diff))
		}
		if sr.ShellOutputDelta != nil {
			if sr.ShellOutputDelta.Stdout != nil {
				n += int64(len(*sr.ShellOutputDelta.Stdout))
			}
			if sr.ShellOutputDelta.Stderr != nil {
				n += int64(len(*sr.ShellOutputDelta.Stderr))
			}
		}
	}
	return n
}

func estimateImageChunkBytes(chunk *ImageStreamChunk) int64 {
	if chunk == nil {
		return 0
	}
	var n int64 = 64
	if chunk.RawResponse != nil {
		n += int64(len(*chunk.RawResponse))
	}
	if chunk.Delta != nil {
		n += int64(len(chunk.Delta.B64JSON)) + int64(len(chunk.Delta.URL)) + int64(len(chunk.Delta.RevisedPrompt))
	}
	return n
}

func estimateAudioChunkBytes(chunk *AudioStreamChunk) int64 {
	if chunk == nil {
		return 0
	}
	var n int64 = 64
	if chunk.RawResponse != nil {
		n += int64(len(*chunk.RawResponse))
	}
	if chunk.Delta != nil {
		n += int64(len(chunk.Delta.Audio))
	}
	return n
}

func estimateTranscriptionChunkBytes(chunk *TranscriptionStreamChunk) int64 {
	if chunk == nil {
		return 0
	}
	var n int64 = 64
	if chunk.RawResponse != nil {
		n += int64(len(*chunk.RawResponse))
	}
	if chunk.Delta != nil {
		n += int64(len(chunk.Delta.Text))
		if chunk.Delta.Delta != nil {
			n += int64(len(*chunk.Delta.Delta))
		}
	}
	return n
}

// addChatStreamChunk adds a chat or text-completion chunk to the stream accumulator.
// Both stream kinds share ChatStreamChunks, so the stream type is retained separately
// to build the correct response shape for on-demand snapshots.
func (a *Accumulator) addChatStreamChunk(requestID string, streamType StreamType, chunk *ChatStreamChunk, isFinalChunk bool) error {
	if streamType != StreamTypeChat && streamType != StreamTypeText {
		return fmt.Errorf("invalid chat stream type %q", streamType)
	}

	accumulator := a.getOrCreateStreamAccumulator(requestID)
	// Lock the accumulator
	accumulator.mu.Lock()
	defer accumulator.mu.Unlock()
	if accumulator.chatStreamType == "" {
		accumulator.chatStreamType = streamType
	} else if accumulator.chatStreamType != streamType {
		return fmt.Errorf("inconsistent chat stream type for request %s: got %q after %q", requestID, streamType, accumulator.chatStreamType)
	}
	if accumulator.StartTimestamp.IsZero() {
		accumulator.StartTimestamp = chunk.Timestamp
	}
	// Track first chunk timestamp for TTFT calculation
	if accumulator.FirstChunkTimestamp.IsZero() {
		accumulator.FirstChunkTimestamp = chunk.Timestamp
	}
	// De-dup check - only add if not seen (handles out-of-order arrival and multiple plugins)
	hasMeta := isFinalChunk || chunk.TokenUsage != nil || chunk.FinishReason != nil || chunk.Cost != nil || chunk.ErrorDetails != nil || chunk.SemanticCacheDebug != nil || chunk.ServiceTier != nil || chunk.GuardrailDebug != nil || chunk.LogProbs != nil
	if accumulator.contentTruncated && !hasMeta {
		a.putChatStreamChunk(chunk)
		return nil
	}
	if _, seen := accumulator.ChatChunksSeen[chunk.ChunkIndex]; !seen {
		if a.recordChunkBytes(accumulator, estimateChatChunkBytes(chunk)) {
			// Drop bulky payload fields while keeping usage/cost/finish metadata.
			chunk.Delta = nil
			chunk.RawResponse = nil
			if !hasMeta {
				a.putChatStreamChunk(chunk)
				return nil
			}
		}
		accumulator.ChatChunksSeen[chunk.ChunkIndex] = struct{}{}
		accumulator.ChatStreamChunks = append(accumulator.ChatStreamChunks, chunk)
		// Track max index for metadata extraction
		if chunk.ChunkIndex > accumulator.MaxChatChunkIndex {
			accumulator.MaxChatChunkIndex = chunk.ChunkIndex
		}
	}
	// Check if this is the final chunk
	// Set FinalTimestamp when either FinishReason is present or token usage exists
	// This handles both normal completion chunks and usage-only last chunks
	if isFinalChunk {
		accumulator.FinalTimestamp = chunk.Timestamp
	}
	return nil
}

// AddTranscriptionStreamChunk adds a transcription stream chunk to the stream accumulator
func (a *Accumulator) addTranscriptionStreamChunk(requestID string, chunk *TranscriptionStreamChunk, isFinalChunk bool) error {
	accumulator := a.getOrCreateStreamAccumulator(requestID)
	// Lock the accumulator
	accumulator.mu.Lock()
	defer accumulator.mu.Unlock()
	if accumulator.StartTimestamp.IsZero() {
		accumulator.StartTimestamp = chunk.Timestamp
	}
	// Track first chunk timestamp for TTFT calculation
	if accumulator.FirstChunkTimestamp.IsZero() {
		accumulator.FirstChunkTimestamp = chunk.Timestamp
	}
	hasMeta := isFinalChunk || chunk.TokenUsage != nil || chunk.FinishReason != nil || chunk.Cost != nil || chunk.ErrorDetails != nil || chunk.SemanticCacheDebug != nil
	if accumulator.contentTruncated && !hasMeta {
		a.putTranscriptionStreamChunk(chunk)
		return nil
	}
	if _, seen := accumulator.TranscriptionChunksSeen[chunk.ChunkIndex]; !seen {
		if a.recordChunkBytes(accumulator, estimateTranscriptionChunkBytes(chunk)) {
			chunk.Delta = nil
			chunk.RawResponse = nil
			if !hasMeta {
				a.putTranscriptionStreamChunk(chunk)
				return nil
			}
		}
		accumulator.TranscriptionChunksSeen[chunk.ChunkIndex] = struct{}{}
		accumulator.TranscriptionStreamChunks = append(accumulator.TranscriptionStreamChunks, chunk)
		// Track max index for metadata extraction
		if chunk.ChunkIndex > accumulator.MaxTranscriptionChunkIndex {
			accumulator.MaxTranscriptionChunkIndex = chunk.ChunkIndex
		}
	}
	// Check if this is the final chunk
	// Set FinalTimestamp when either FinishReason is present or token usage exists
	// This handles both normal completion chunks and usage-only last chunks
	if isFinalChunk {
		accumulator.FinalTimestamp = chunk.Timestamp
	}
	return nil
}

// addAudioStreamChunk adds an audio stream chunk to the stream accumulator
func (a *Accumulator) addAudioStreamChunk(requestID string, chunk *AudioStreamChunk, isFinalChunk bool) error {
	accumulator := a.getOrCreateStreamAccumulator(requestID)
	// Lock the accumulator
	accumulator.mu.Lock()
	defer accumulator.mu.Unlock()
	if accumulator.StartTimestamp.IsZero() {
		accumulator.StartTimestamp = chunk.Timestamp
	}
	// Track first chunk timestamp for TTFT calculation
	if accumulator.FirstChunkTimestamp.IsZero() {
		accumulator.FirstChunkTimestamp = chunk.Timestamp
	}
	hasMeta := isFinalChunk || chunk.TokenUsage != nil || chunk.FinishReason != nil || chunk.Cost != nil || chunk.ErrorDetails != nil || chunk.SemanticCacheDebug != nil
	if accumulator.contentTruncated && !hasMeta {
		a.putAudioStreamChunk(chunk)
		return nil
	}
	if _, seen := accumulator.AudioChunksSeen[chunk.ChunkIndex]; !seen {
		if a.recordChunkBytes(accumulator, estimateAudioChunkBytes(chunk)) {
			chunk.Delta = nil
			chunk.RawResponse = nil
			if !hasMeta {
				a.putAudioStreamChunk(chunk)
				return nil
			}
		}
		accumulator.AudioChunksSeen[chunk.ChunkIndex] = struct{}{}
		accumulator.AudioStreamChunks = append(accumulator.AudioStreamChunks, chunk)
		// Track max index for metadata extraction
		if chunk.ChunkIndex > accumulator.MaxAudioChunkIndex {
			accumulator.MaxAudioChunkIndex = chunk.ChunkIndex
		}
	}
	// Check if this is the final chunk
	// Set FinalTimestamp when either FinishReason is present or token usage exists
	// This handles both normal completion chunks and usage-only last chunks
	if isFinalChunk {
		accumulator.FinalTimestamp = chunk.Timestamp
	}
	return nil
}

// reserveTerminalChunkIndex returns the stable chunk index reserved for a terminal
// chunk, seeding the reservation on first call: an index that is already unique
// (greater than the current max) is reserved as-is, while a reused/lower one gets a
// fresh trailing index. Duplicate plugin deliveries of the same terminal chunk then
// remap to the reservation and are dropped by the seen-index dedup. Keep separate
// reservation fields per terminal kind (error vs response) — merging them would
// change dedup behavior if a stream ever produced both. Caller must hold mu.
func (sa *StreamAccumulator) reserveTerminalChunkIndex(field *int, chunkIndex int) int {
	if *field >= 0 {
		return *field
	}
	if chunkIndex <= sa.MaxResponsesChunkIndex {
		sa.MaxResponsesChunkIndex++
		chunkIndex = sa.MaxResponsesChunkIndex
	}
	*field = chunkIndex
	return chunkIndex
}

// addResponsesStreamChunk adds a responses stream chunk to the stream accumulator
func (a *Accumulator) addResponsesStreamChunk(requestID string, chunk *ResponsesStreamChunk, isFinalChunk bool) error {
	accumulator := a.getOrCreateStreamAccumulator(requestID)
	// Lock the accumulator
	accumulator.mu.Lock()
	defer accumulator.mu.Unlock()
	if accumulator.StartTimestamp.IsZero() {
		accumulator.StartTimestamp = chunk.Timestamp
	}
	// Track first chunk timestamp for TTFT calculation
	if accumulator.FirstChunkTimestamp.IsZero() {
		accumulator.FirstChunkTimestamp = chunk.Timestamp
	}
	if isFinalChunk && chunk.StreamResponse != nil {
		chunk.ChunkIndex = accumulator.reserveTerminalChunkIndex(&accumulator.TerminalResponseChunkIndex, chunk.ChunkIndex)
	}
	hasMeta := isFinalChunk || chunk.TokenUsage != nil || chunk.FinishReason != nil || chunk.Cost != nil || chunk.ErrorDetails != nil || chunk.SemanticCacheDebug != nil || chunk.ServiceTier != nil || chunk.GuardrailDebug != nil
	if accumulator.contentTruncated && !hasMeta {
		a.putResponsesStreamChunk(chunk)
		return nil
	}
	if _, seen := accumulator.ResponsesChunksSeen[chunk.ChunkIndex]; !seen {
		if a.recordChunkBytes(accumulator, estimateResponsesChunkBytes(chunk)) {
			chunk.RawResponse = nil
			if !isFinalChunk && chunk.StreamResponse != nil {
				chunk.StreamResponse.Delta = nil
				chunk.StreamResponse.Text = nil
				chunk.StreamResponse.Arguments = nil
				chunk.StreamResponse.Refusal = nil
				chunk.StreamResponse.PartialImageB64 = nil
				chunk.StreamResponse.Signature = nil
				chunk.StreamResponse.Diff = nil
				chunk.StreamResponse.ShellOutputDelta = nil
			}
			if !hasMeta {
				a.putResponsesStreamChunk(chunk)
				return nil
			}
		}
		accumulator.ResponsesChunksSeen[chunk.ChunkIndex] = struct{}{}
		accumulator.ResponsesStreamChunks = append(accumulator.ResponsesStreamChunks, chunk)
		// Track max index for metadata extraction
		if chunk.ChunkIndex > accumulator.MaxResponsesChunkIndex {
			accumulator.MaxResponsesChunkIndex = chunk.ChunkIndex
		}
	}
	// Check if this is the final chunk
	// Set FinalTimestamp when either FinishReason is present or token usage exists
	// This handles both normal completion chunks and usage-only last chunks
	if isFinalChunk {
		accumulator.FinalTimestamp = chunk.Timestamp
	}
	return nil
}

// imageChunkKey creates a composite key for image chunk de-duplication
func imageChunkKey(imageIndex, chunkIndex int) string {
	return fmt.Sprintf("%d:%d", imageIndex, chunkIndex)
}

// addImageStreamChunk adds an image stream chunk to the stream accumulator
func (a *Accumulator) addImageStreamChunk(requestID string, chunk *ImageStreamChunk, isFinalChunk bool) error {
	acc := a.getOrCreateStreamAccumulator(requestID)
	acc.mu.Lock()
	defer acc.mu.Unlock()

	if acc.StartTimestamp.IsZero() {
		acc.StartTimestamp = chunk.Timestamp
	}
	if acc.FirstChunkTimestamp.IsZero() {
		acc.FirstChunkTimestamp = chunk.Timestamp
	}

	// De-dup check - only add if not seen (handles out-of-order arrival and multiple plugins)
	hasMeta := isFinalChunk || chunk.TokenUsage != nil || chunk.FinishReason != nil || chunk.Cost != nil || chunk.ErrorDetails != nil || chunk.SemanticCacheDebug != nil
	if acc.contentTruncated && !hasMeta {
		a.putImageStreamChunk(chunk)
		return nil
	}
	chunkKey := imageChunkKey(chunk.ImageIndex, chunk.ChunkIndex)
	if _, seen := acc.ImageChunksSeen[chunkKey]; !seen {
		if a.recordChunkBytes(acc, estimateImageChunkBytes(chunk)) {
			chunk.RawResponse = nil
			if isFinalChunk && chunk.Delta != nil {
				// Strip bulky base64/URL payloads while preserving Usage and ExtraFields.Latency.
				chunk.Delta.B64JSON = ""
				chunk.Delta.URL = ""
				chunk.Delta.RevisedPrompt = ""
			} else {
				chunk.Delta = nil
			}
			if !hasMeta {
				a.putImageStreamChunk(chunk)
				return nil
			}
		}
		acc.ImageChunksSeen[chunkKey] = struct{}{}
		acc.ImageStreamChunks = append(acc.ImageStreamChunks, chunk)
	}
	// Check if this is the final chunk
	// Set FinalTimestamp when this is the final chunk, regardless of de-dup status
	// This handles cases where final chunk arrives after duplicates or is itself duplicated
	if isFinalChunk {
		acc.FinalTimestamp = chunk.Timestamp
	}
	return nil
}

// cleanupStreamAccumulator removes the stream accumulator for a request.
// IMPORTANT: Caller must hold accumulator.mu lock before calling this function
// to prevent races when returning chunks to pools.
//
// forceEndGate=true is for orphan/TTL cleanup paths where the flusher may be
// stuck in cond.Wait and must be woken by force-ending. forceEndGate=false is
// for natural-completion cleanup (refcount-driven from plugins): if the gate
// is still busy (flusher running OR Paused), teardown is deferred — the
// gatePendingCleanup flag is set, and the flusher's exit defer re-runs this
// cleanup once it's safe.
func (a *Accumulator) cleanupStreamAccumulator(requestID string, forceEndGate bool) {
	accumulator, exists := a.streamAccumulators.Load(requestID)
	if !exists {
		return
	}
	acc := accumulator.(*StreamAccumulator)

	// Defer teardown if the gate is still working and the caller didn't ask
	// for a forcible reap. The flusher's exit will pick this up.
	if !forceEndGate && (acc.gateFlusherOn || acc.gateState == StreamStatePaused) {
		acc.gatePendingCleanup = true
		return
	}

	// Orphan path: force the gate to terminate so any blocked flusher wakes
	// up and exits. Drops buffered chunks — acceptable because the consumer
	// of an orphaned stream is gone by definition.
	if forceEndGate && acc.gateState != StreamStateEnded {
		acc.gateState = StreamStateEnded
		// Force-end is drop-only: clear any staged terminal-error delivery so
		// a flusher woken by the broadcast below cannot reach the
		// sendOrCancel(errChunk) path on an abandoned consumer channel.
		acc.gatePendingTerminal = false
		acc.gateEndError = nil
		// Orphan cleanup drops the replay buffer, so discard its interval too.
		acc.gateReplayEventInterval = 0
		if acc.gateCond != nil {
			acc.gateCond.Broadcast()
		}
		acc.gateReplayBuf = nil
		acc.gateReplayBufBytes = 0
		acc.gateTransformStart = 0
		acc.gateApprovedPrefix = 0
	}

	// Return all chunks to the pool before deleting
	for _, chunk := range acc.ChatStreamChunks {
		a.putChatStreamChunk(chunk)
	}
	for _, chunk := range acc.ResponsesStreamChunks {
		a.putResponsesStreamChunk(chunk)
	}
	for _, chunk := range acc.AudioStreamChunks {
		a.putAudioStreamChunk(chunk)
	}
	for _, chunk := range acc.TranscriptionStreamChunks {
		a.putTranscriptionStreamChunk(chunk)
	}
	for _, chunk := range acc.ImageStreamChunks {
		a.putImageStreamChunk(chunk)
	}
	if _, deleted := a.streamAccumulators.LoadAndDelete(requestID); deleted {
		a.activeStreams.Add(-1)
	}
}

// ProcessStreamingResponse processes a streaming response
// It handles chat, audio, and responses streaming responses
func (a *Accumulator) ProcessStreamingResponse(ctx *schemas.BifrostContext, result *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) (*ProcessedStreamResponse, error) {
	// Check if at least one of result or error is provided
	if result == nil && bifrostErr == nil {
		return nil, fmt.Errorf("result and error are nil")
	}

	var requestType schemas.RequestType
	if result != nil {
		requestType = result.GetExtraFields().RequestType
	} else if bifrostErr != nil {
		requestType = bifrostErr.ExtraFields.RequestType
	}

	isAudioStreaming := requestType == schemas.SpeechStreamRequest || requestType == schemas.TranscriptionStreamRequest
	isChatStreaming := requestType == schemas.ChatCompletionStreamRequest || requestType == schemas.TextCompletionStreamRequest
	isResponsesStreaming := requestType == schemas.ResponsesStreamRequest || requestType == schemas.ResponsesRetrieveStreamRequest || requestType == schemas.WebSocketResponsesRequest
	// Edit images/ Image variation requests will be added here
	isImageStreaming := requestType == schemas.ImageGenerationStreamRequest || requestType == schemas.ImageEditStreamRequest
	isPassthroughStreaming := requestType == schemas.PassthroughStreamRequest

	if isChatStreaming {
		// Handle text-based streaming with ordered accumulation
		return a.processChatStreamingResponse(ctx, result, bifrostErr)
	} else if isAudioStreaming {
		// Handle speech/transcription streaming with original flow
		if requestType == schemas.TranscriptionStreamRequest {
			return a.processTranscriptionStreamingResponse(ctx, result, bifrostErr)
		}
		if requestType == schemas.SpeechStreamRequest {
			return a.processAudioStreamingResponse(ctx, result, bifrostErr)
		}
	} else if isResponsesStreaming {
		// Handle responses streaming with responses accumulation
		return a.processResponsesStreamingResponse(ctx, result, bifrostErr)
	} else if isImageStreaming {
		// Handle image streaming
		return a.processImageStreamingResponse(ctx, result, bifrostErr)
	} else if isPassthroughStreaming {
		// Handle passthrough streaming with raw body accumulation
		return a.processPassthroughStreamingResponse(ctx, result, bifrostErr)
	}
	return nil, fmt.Errorf("request type missing/invalid for accumulator: %s", requestType)
}

// Cleanup cleans up the accumulator
func (a *Accumulator) Cleanup() {
	a.streamAccumulators.Range(func(key, value interface{}) bool {
		accumulator := value.(*StreamAccumulator)
		accumulator.mu.Lock()
		a.cleanupStreamAccumulator(key.(string), true)
		accumulator.mu.Unlock()
		return true
	})
	a.cleanupOnce.Do(func() {
		close(a.stopCleanup)
	})
	a.cleanupTicker.Stop()
	a.cleanupWg.Wait()
}

// CreateStreamAccumulator creates a new stream accumulator for a request
// It increments the reference counter atomically for concurrent access tracking
func (a *Accumulator) CreateStreamAccumulator(requestID string, startTimestamp time.Time) *StreamAccumulator {
	sc := a.getOrCreateStreamAccumulator(requestID)
	// Atomically increment reference counter
	sc.refCount.Add(1)
	// Lock before writing to StartTimestamp
	sc.mu.Lock()
	sc.StartTimestamp = startTimestamp
	sc.mu.Unlock()
	return sc
}

// CleanupStreamAccumulator decrements the reference counter for a stream accumulator.
// The accumulator is only cleaned up when the reference counter reaches 0.
// This function is idempotent - calling it after cleanup has already happened is safe.
func (a *Accumulator) CleanupStreamAccumulator(requestID string) error {
	acc, exists := a.streamAccumulators.Load(requestID)
	if !exists {
		// Accumulator already cleaned up - this is expected when multiple callers
		// (e.g., completeDeferredSpan and HTTP middleware) both call cleanup
		return nil
	}
	if accumulator, ok := acc.(*StreamAccumulator); ok {
		// Atomically decrement reference counter
		newCount := accumulator.refCount.Add(-1)
		// Only cleanup when reference counter reaches 0
		if newCount <= 0 {
			accumulator.mu.Lock()
			defer accumulator.mu.Unlock()
			a.cleanupStreamAccumulator(requestID, false) // natural completion — defer if gate is still busy
		}
	}
	return nil
}

// ResetStreamAccumulator drops the chunks accumulated so far, keeping the
// reference count, start time and pause/resume gate, so a retried attempt starts clean.
func (a *Accumulator) ResetStreamAccumulator(requestID string) {
	acc, exists := a.streamAccumulators.Load(requestID)
	if !exists {
		return
	}
	accumulator, ok := acc.(*StreamAccumulator)
	if !ok {
		return
	}
	accumulator.mu.Lock()
	defer accumulator.mu.Unlock()
	for _, chunk := range accumulator.ChatStreamChunks {
		a.putChatStreamChunk(chunk)
	}
	for _, chunk := range accumulator.ResponsesStreamChunks {
		a.putResponsesStreamChunk(chunk)
	}
	for _, chunk := range accumulator.AudioStreamChunks {
		a.putAudioStreamChunk(chunk)
	}
	for _, chunk := range accumulator.TranscriptionStreamChunks {
		a.putTranscriptionStreamChunk(chunk)
	}
	for _, chunk := range accumulator.ImageStreamChunks {
		a.putImageStreamChunk(chunk)
	}
	accumulator.ChatStreamChunks = nil
	accumulator.ResponsesStreamChunks = nil
	accumulator.AudioStreamChunks = nil
	accumulator.TranscriptionStreamChunks = nil
	accumulator.ImageStreamChunks = nil
	clear(accumulator.ChatChunksSeen)
	clear(accumulator.ResponsesChunksSeen)
	clear(accumulator.TranscriptionChunksSeen)
	clear(accumulator.AudioChunksSeen)
	clear(accumulator.ImageChunksSeen)
	accumulator.chatStreamType = ""
	accumulator.MaxChatChunkIndex = -1
	accumulator.MaxResponsesChunkIndex = -1
	accumulator.MaxTranscriptionChunkIndex = -1
	accumulator.MaxAudioChunkIndex = -1
	accumulator.TerminalErrorChunkIndex = -1
	accumulator.TerminalResponseChunkIndex = -1
	accumulator.PassthroughChunks = nil
	accumulator.PassthroughStatusCode = 0
	accumulator.PassthroughHeaders = nil
	accumulator.PassthroughPath = ""
	accumulator.FirstChunkTimestamp = time.Time{}
	accumulator.FinalTimestamp = time.Time{}
	accumulator.IsComplete = false
	accumulator.approxBytes = 0
	accumulator.contentTruncated = false
}

// ForceCleanupStreamAccumulator reaps a stream accumulator regardless of its
// reference counter. It is the guaranteed end-of-stream backstop: callers invoke
// it from the stream's terminal lifecycle hook (the provider goroutine's
// finalizer), at which point the stream has stopped delivering chunks and the
// per-plugin refcount handshake may be incomplete (e.g. a client abort that
// never produced a terminal chunk, or multiple plugins that each Create but not
// all Cleanup). Force-reaping here mirrors the TTL sweep (cleanupOldAccumulators),
// which already deletes with forceEndGate=true. Idempotent and safe to call after
// CleanupStreamAccumulator has already freed the entry.
func (a *Accumulator) ForceCleanupStreamAccumulator(requestID string) {
	acc, exists := a.streamAccumulators.Load(requestID)
	if !exists {
		return
	}
	accumulator, ok := acc.(*StreamAccumulator)
	if !ok {
		return
	}
	accumulator.mu.Lock()
	defer accumulator.mu.Unlock()
	a.cleanupStreamAccumulator(requestID, true) // stream is over — force-end the gate and reap
}

// cleanupOldAccumulators removes old accumulators
func (a *Accumulator) cleanupOldAccumulators() {
	count := 0
	a.streamAccumulators.Range(func(key, value interface{}) bool {
		accumulator := value.(*StreamAccumulator)
		accumulator.mu.Lock()
		defer accumulator.mu.Unlock()
		if accumulator.Timestamp.Before(time.Now().Add(-a.ttl)) {
			a.cleanupStreamAccumulator(key.(string), true) // orphan TTL reap — force-end gate
		}
		count++
		return true
	})

	a.logger.Debug("[streaming] cleanup old accumulators done. current size: %d entries", count)
}

// startCleanup runs in a background goroutine to periodically remove expired entries
func (a *Accumulator) startAccumulatorMapCleanup() {
	defer a.cleanupWg.Done()

	for {
		select {
		case <-a.cleanupTicker.C:
			a.cleanupOldAccumulators()
		case <-a.stopCleanup:
			return
		}
	}
}

// NewAccumulator creates a new accumulator
func NewAccumulator(pricingManager *modelcatalog.ModelCatalog, logger schemas.Logger) *Accumulator {
	a := &Accumulator{
		streamAccumulators: sync.Map{},
		chatStreamChunkPool: sync.Pool{
			New: func() any {
				return &ChatStreamChunk{}
			},
		},
		responsesStreamChunkPool: sync.Pool{
			New: func() any {
				return &ResponsesStreamChunk{}
			},
		},
		audioStreamChunkPool: sync.Pool{
			New: func() any {
				return &AudioStreamChunk{}
			},
		},
		transcriptionStreamChunkPool: sync.Pool{
			New: func() any {
				return &TranscriptionStreamChunk{}
			},
		},
		imageStreamChunkPool: sync.Pool{
			New: func() any {
				return &ImageStreamChunk{}
			},
		},
		pricingManager:    pricingManager,
		logger:            logger,
		ttl:               envMinutesDuration("BIFROST_STREAM_ACCUMULATOR_TTL_MINUTES", defaultAccumulatorTTLMinutes*time.Minute),
		maxActiveStreams:  envPositiveInt64("BIFROST_STREAM_ACCUMULATOR_MAX_STREAMS", defaultMaxActiveStreams),
		maxBytesPerStream: envPositiveInt64("BIFROST_STREAM_ACCUMULATOR_MAX_BYTES_PER_STREAM", defaultMaxBytesPerStream),
		cleanupTicker:     time.NewTicker(1 * time.Minute),
		cleanupWg:         sync.WaitGroup{},
		stopCleanup:       make(chan struct{}),
	}
	a.cleanupWg.Add(1)
	// Prewarm the pools for better performance at startup
	for range 1000 {
		a.chatStreamChunkPool.Put(&ChatStreamChunk{})
		a.responsesStreamChunkPool.Put(&ResponsesStreamChunk{})
		a.audioStreamChunkPool.Put(&AudioStreamChunk{})
		a.transcriptionStreamChunkPool.Put(&TranscriptionStreamChunk{})
		a.imageStreamChunkPool.Put(&ImageStreamChunk{})
	}
	go a.startAccumulatorMapCleanup()
	return a
}

func envMinutesDuration(key string, fallback time.Duration) time.Duration {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if mins, err := strconv.Atoi(raw); err == nil && mins > 0 {
			return time.Duration(mins) * time.Minute
		}
	}
	return fallback
}

func envPositiveInt64(key string, fallback int64) int64 {
	if raw := strings.TrimSpace(os.Getenv(key)); raw != "" {
		if v, err := strconv.ParseInt(raw, 10, 64); err == nil && v > 0 {
			return v
		}
	}
	return fallback
}
