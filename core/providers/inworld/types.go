package inworld

// InworldSpeechRequest is a single utterance for /tts/v1/voice.
type InworldSpeechRequest struct {
	ModelID     string             `json:"modelId"`
	Language    *string            `json:"language,omitempty"`
	VoiceID     string             `json:"voiceId"`
	Text        string             `json:"text,omitempty"`
	AudioConfig InworldAudioConfig `json:"audioConfig"`
}

type InworldAudioConfig struct {
	Encoding     string   `json:"audioEncoding"`
	SpeakingRate *float64 `json:"speakingRate,omitempty"`
	SampleRate   int      `json:"sampleRateHertz,omitempty"`
	BitRate      int      `json:"bitRate,omitempty"`
}

type InworldSpeechResponse struct {
	Audio []byte `json:"audioContent"`
	Usage struct {
		Characters int `json:"processedCharactersCount"`
	} `json:"usage"`
}

type InworldTranscriptionRequest struct {
	Config    InworldTranscribeConfig `json:"transcribeConfig"`
	AudioData struct {
		Content []byte `json:"content"`
	} `json:"audioData"`
}

type InworldTranscribeConfig struct {
	ModelID    string  `json:"modelId"`
	Encoding   string  `json:"audioEncoding"`
	Language   *string `json:"language,omitempty"`
	SampleRate int     `json:"sampleRateHertz,omitempty"`
	Channels   int     `json:"numberOfChannels,omitempty"`
}

type InworldTranscriptionResponse struct {
	Transcription *struct {
		Transcript *string `json:"transcript"`
	} `json:"transcription"`
	Usage struct {
		Milliseconds *float64 `json:"transcribedAudioMs"`
	} `json:"usage"`
}

type InworldError struct {
	Message string `json:"message"`
}
