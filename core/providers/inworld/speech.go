package inworld

import (
	"errors"
	"strings"
	"unicode/utf16"

	"github.com/maximhq/bifrost/core/schemas"
)

func ToInworldSpeechRequest(r *schemas.BifrostSpeechRequest) (*InworldSpeechRequest, error) {
	if r == nil || r.Input == nil || r.Input.Input == "" || r.Model == "" {
		return nil, errors.New("model and input are required")
	}
	return speechConfig(r, r.Input.Input)
}

func speechConfig(r *schemas.BifrostSpeechRequest, text string) (*InworldSpeechRequest, error) {
	p := r.Params
	if p == nil || p.VoiceConfig == nil || p.VoiceConfig.Voice == nil || strings.TrimSpace(*p.VoiceConfig.Voice) == "" || len(p.VoiceConfig.MultiVoiceConfig) > 0 {
		return nil, errors.New("inworld requires a single voice ID")
	}
	if p.Speed != nil && (*p.Speed < 0.5 || *p.Speed > 1.5) {
		return nil, errors.New("inworld speed must be between 0.5 and 1.5")
	}
	cfg := InworldAudioConfig{SpeakingRate: p.Speed}
	switch strings.ToLower(p.ResponseFormat) {
	case "", "mp3":
		cfg.Encoding = "MP3"
		cfg.BitRate = 64000
	case "opus":
		cfg.Encoding = "OGG_OPUS"
	case "wav":
		cfg.Encoding = "WAV"
	case "pcm":
		cfg.Encoding = "PCM"
		cfg.SampleRate = 24000
	case "flac":
		cfg.Encoding = "FLAC"
	default:
		return nil, errors.New("unsupported inworld response format")
	}
	return &InworldSpeechRequest{ModelID: r.Model, Language: p.LanguageCode, VoiceID: *p.VoiceConfig.Voice, Text: text, AudioConfig: cfg}, nil
}

// Inworld meters UTF-16 code units, including surrogate pairs.
func (r *InworldSpeechResponse) ToBifrostSpeechResponse(input string) *schemas.BifrostSpeechResponse {
	chars := r.Usage.Characters
	if chars <= 0 {
		chars = 0
		for _, c := range input {
			chars += utf16.RuneLen(c)
		}
	}
	return &schemas.BifrostSpeechResponse{Audio: r.Audio, Usage: &schemas.SpeechUsage{InputChars: chars}}
}
