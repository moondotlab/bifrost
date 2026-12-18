// Package deepinfra implements DeepInfra's OpenAI-compatible audio endpoints.
package deepinfra

import (
	"net/http"
	"slices"
	"strings"

	"github.com/maximhq/bifrost/core/providers/openai"
	"github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/valyala/fasthttp"
)

type DeepInfraProvider struct {
	utils.UnaryAudioProvider
	logger schemas.Logger
}

func NewDeepInfraProvider(config *schemas.ProviderConfig, logger schemas.Logger) *DeepInfraProvider {
	return &DeepInfraProvider{
		UnaryAudioProvider: utils.NewUnaryAudioProvider(schemas.DeepInfra, "https://api.deepinfra.com/v1/openai", config, logger),
		logger:             logger,
	}
}

func (p *DeepInfraProvider) ListModels(ctx *schemas.BifrostContext, keys []schemas.Key, r *schemas.BifrostListModelsRequest) (*schemas.BifrostListModelsResponse, *schemas.BifrostError) {
	return utils.HandleMultipleListModelsRequests(ctx, keys, r, p.listByKey)
}

func (p *DeepInfraProvider) listByKey(ctx *schemas.BifrostContext, key schemas.Key, r *schemas.BifrostListModelsRequest) (*schemas.BifrostListModelsResponse, *schemas.BifrostError) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	utils.SetExtraHeaders(ctx, req, p.Network.ExtraHeaders, nil)
	req.SetRequestURI(p.Network.BaseURL + "/models")
	req.Header.SetMethod(http.MethodGet)
	req.Header.Set("Authorization", "Bearer "+key.Value.GetValue())
	latency, bifrostErr, wait := utils.MakeRequestWithContext(ctx, p.Client, req, resp)
	defer wait()
	if bifrostErr != nil {
		return nil, bifrostErr
	}
	headers := utils.ExtractProviderResponseHeaders(resp)
	ctx.SetValue(schemas.BifrostContextKeyProviderResponseHeaders, headers)
	if resp.StatusCode() != http.StatusOK {
		return nil, utils.SetErrorLatency(openai.ParseOpenAIError(resp), latency)
	}
	body, err := utils.CheckAndDecodeBody(resp)
	if err != nil {
		return nil, utils.SetErrorLatency(utils.NewBifrostOperationError(schemas.ErrProviderResponseDecode, err), latency)
	}
	var listing DeepInfraListModelsResponse
	_, raw, bifrostErr := utils.HandleProviderResponseCtx(ctx, body, &listing, nil, false, utils.ShouldSendBackRawResponse(ctx, p.RawResponse))
	if bifrostErr != nil {
		return nil, utils.SetErrorLatency(bifrostErr, latency)
	}
	var models openai.OpenAIListModelsResponse
	for _, m := range listing.Data {
		switch {
		case slices.Contains(m.Metadata.Tags, "tts"):
			m.Mode = "audio_speech"
		case slices.Contains(m.Metadata.Tags, "stt"):
			m.Mode = "audio_transcription"
		default:
			continue
		}
		models.Data = append(models.Data, m.OpenAIModel)
	}
	out := models.ToBifrostListModelsResponse(schemas.DeepInfra, key.Models, key.BlacklistedModels, key.Aliases, r.Unfiltered)
	out.ExtraFields = schemas.BifrostResponseExtraFields{Latency: latency.Milliseconds(), ProviderResponseHeaders: headers, RawResponse: raw}
	return out, nil
}

func (p *DeepInfraProvider) Speech(ctx *schemas.BifrostContext, key schemas.Key, r *schemas.BifrostSpeechRequest) (*schemas.BifrostSpeechResponse, *schemas.BifrostError) {
	if r == nil || r.Input == nil || r.Model == "" || strings.TrimSpace(r.Input.Input) == "" {
		return nil, utils.NewBifrostBadRequestError("model and speech input are required")
	}
	out, bifrostErr := openai.HandleOpenAISpeechRequest(
		ctx, p.Client, p.Network.BaseURL+"/audio/speech", r, key, p.Network.ExtraHeaders, nil, schemas.DeepInfra,
		utils.ShouldSendBackRawRequest(ctx, p.RawRequest), utils.ShouldSendBackRawResponse(ctx, p.RawResponse), nil, p.logger,
	)
	if bifrostErr != nil {
		return nil, bifrostErr
	}
	if len(out.Audio) == 0 && ctx.Value(schemas.BifrostContextKeyLargeResponseReader) == nil {
		return nil, utils.NewProviderAPIError("missing deepinfra audio", nil, http.StatusBadGateway, nil, nil)
	}
	return out, nil
}

func (p *DeepInfraProvider) Transcription(ctx *schemas.BifrostContext, key schemas.Key, r *schemas.BifrostTranscriptionRequest) (*schemas.BifrostTranscriptionResponse, *schemas.BifrostError) {
	if r == nil || r.Input == nil || r.Model == "" || len(r.Input.File) == 0 {
		return nil, utils.NewBifrostBadRequestError("model and audio file are required")
	}
	// Whisper exposes duration in verbose JSON. Request it for simple transcripts
	// and retain the requested response shape, including plain text, for callers.
	req := *r
	var params schemas.TranscriptionParameters
	if r.Params != nil {
		params = *r.Params
	}
	simple := params.ResponseFormat == nil || *params.ResponseFormat == "" || *params.ResponseFormat == "json" || *params.ResponseFormat == "text"
	requestDuration := simple && strings.HasPrefix(r.Model, "openai/whisper-")
	if requestDuration {
		params.ResponseFormat = new("verbose_json")
		req.Params = &params
	}
	out, bifrostErr := openai.HandleOpenAITranscriptionRequest(
		ctx, p.Client, p.Network.BaseURL+"/audio/transcriptions", &req, key, p.Network.ExtraHeaders, nil, schemas.DeepInfra,
		utils.ShouldSendBackRawResponse(ctx, p.RawResponse), nil, p.logger,
	)
	if bifrostErr != nil {
		return nil, bifrostErr
	}
	if out.Duration != nil && *out.Duration > 0 && (out.Usage == nil || out.Usage.Seconds == nil) {
		if out.Usage == nil {
			out.Usage = &schemas.TranscriptionUsage{Type: "duration"}
		}
		out.Usage.Seconds = out.Duration
	}
	if requestDuration {
		out = &schemas.BifrostTranscriptionResponse{Text: out.Text, Usage: out.Usage, ExtraFields: out.ExtraFields}
		out.BackfillParams(r)
	}
	return out, nil
}
