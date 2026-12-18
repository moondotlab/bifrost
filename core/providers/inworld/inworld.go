// Package inworld implements Inworld's synchronous speech APIs.
package inworld

import (
	"net/http"
	"strings"

	"github.com/maximhq/bifrost/core/providers/openai"
	"github.com/maximhq/bifrost/core/providers/utils"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/valyala/fasthttp"
)

type InworldProvider struct{ utils.UnaryAudioProvider }

func NewInworldProvider(config *schemas.ProviderConfig, logger schemas.Logger) *InworldProvider {
	return &InworldProvider{utils.NewUnaryAudioProvider(schemas.Inworld, "https://api.inworld.ai", config, logger)}
}

// Inworld's model directory lists inference models only. Check the key against
// the workspace before advertising speech models, without generating audio.
func (p *InworldProvider) ListModels(ctx *schemas.BifrostContext, keys []schemas.Key, r *schemas.BifrostListModelsRequest) (*schemas.BifrostListModelsResponse, *schemas.BifrostError) {
	return utils.HandleMultipleListModelsRequests(ctx, keys, r, p.listByKey)
}

func (p *InworldProvider) listByKey(ctx *schemas.BifrostContext, key schemas.Key, r *schemas.BifrostListModelsRequest) (*schemas.BifrostListModelsResponse, *schemas.BifrostError) {
	var probe struct{}
	fields, bifrostErr := call(p, ctx, key, "/voices/v1/voices?pageSize=1", nil, &probe)
	if bifrostErr != nil {
		return nil, bifrostErr
	}
	models := openai.OpenAIListModelsResponse{Data: []openai.OpenAIModel{
		{ID: "inworld-stt-1", Mode: "audio_transcription"},
		{ID: "inworld-stt-1.5", Mode: "audio_transcription"},
		{ID: "inworld-tts-2", Mode: "audio_speech"},
		{ID: "inworld-tts-2-flash", Mode: "audio_speech"},
	}}
	out := models.ToBifrostListModelsResponse(schemas.Inworld, key.Models, key.BlacklistedModels, key.Aliases, r.Unfiltered)
	out.ExtraFields = fields
	return out, nil
}

func (p *InworldProvider) Speech(ctx *schemas.BifrostContext, key schemas.Key, r *schemas.BifrostSpeechRequest) (*schemas.BifrostSpeechResponse, *schemas.BifrostError) {
	in, err := ToInworldSpeechRequest(r)
	if err != nil {
		return nil, utils.NewBifrostBadRequestError(err.Error())
	}
	var resp InworldSpeechResponse
	fields, bifrostErr := call(p, ctx, key, "/tts/v1/voice", in, &resp)
	if bifrostErr != nil {
		return nil, bifrostErr
	}
	if len(resp.Audio) == 0 {
		return nil, utils.NewProviderAPIError("missing inworld audio", nil, http.StatusBadGateway, nil, nil)
	}
	out := resp.ToBifrostSpeechResponse(in.Text)
	out.ExtraFields = fields
	return out, nil
}

func (p *InworldProvider) Transcription(ctx *schemas.BifrostContext, key schemas.Key, r *schemas.BifrostTranscriptionRequest) (*schemas.BifrostTranscriptionResponse, *schemas.BifrostError) {
	in, err := ToInworldTranscriptionRequest(r)
	if err != nil {
		return nil, utils.NewBifrostBadRequestError(err.Error())
	}
	var resp InworldTranscriptionResponse
	fields, bifrostErr := call(p, ctx, key, "/stt/v1/transcribe", in, &resp)
	if bifrostErr != nil {
		return nil, bifrostErr
	}
	out := resp.ToBifrostTranscriptionResponse()
	if out == nil {
		return nil, utils.NewProviderAPIError("missing inworld transcript", nil, http.StatusBadGateway, nil, nil)
	}
	out.ExtraFields = fields
	return out, nil
}

func call[T any](p *InworldProvider, ctx *schemas.BifrostContext, key schemas.Key, path string, input any, output *T) (fields schemas.BifrostResponseExtraFields, failure *schemas.BifrostError) {
	req := fasthttp.AcquireRequest()
	resp := fasthttp.AcquireResponse()
	defer fasthttp.ReleaseRequest(req)
	defer fasthttp.ReleaseResponse(resp)
	utils.SetExtraHeaders(ctx, req, p.Network.ExtraHeaders, nil)
	req.SetRequestURI(p.Network.BaseURL + path)
	req.Header.Set("Authorization", "Basic "+strings.TrimPrefix(strings.TrimSpace(key.Value.GetValue()), "Basic "))
	req.Header.SetMethod(http.MethodGet)
	var data []byte
	if input != nil {
		var err error
		data, err = utils.MarshalProviderRequest(input)
		if err != nil {
			return fields, utils.NewBifrostOperationError(schemas.ErrProviderRequestMarshal, err)
		}
		req.Header.SetMethod(http.MethodPost)
		req.Header.SetContentType("application/json")
		req.SetBodyRaw(data)
	}
	latency, bifrostErr, wait := utils.MakeRequestWithContext(ctx, p.Client, req, resp)
	defer wait()
	if bifrostErr != nil {
		return fields, bifrostErr
	}
	fields.Latency = latency.Milliseconds()
	fields.ProviderResponseHeaders = utils.ExtractProviderResponseHeaders(resp)
	ctx.SetValue(schemas.BifrostContextKeyProviderResponseHeaders, fields.ProviderResponseHeaders)
	rawReq := input != nil && utils.ShouldSendBackRawRequest(ctx, p.RawRequest)
	rawResp := input != nil && utils.ShouldSendBackRawResponse(ctx, p.RawResponse)
	if resp.StatusCode() != http.StatusOK {
		var detail InworldError
		failure = utils.HandleProviderAPIError(resp, &detail)
		if detail.Message != "" && failure.Error != nil {
			failure.Error.Message = detail.Message
		}
		return fields, utils.EnrichError(ctx, failure, data, nil, rawReq, rawResp, latency)
	}
	body, err := utils.CheckAndDecodeBody(resp)
	if err != nil {
		return fields, utils.SetErrorLatency(utils.NewProviderAPIError("invalid inworld response encoding", err, http.StatusBadGateway, nil, nil), latency)
	}
	fields.RawRequest, fields.RawResponse, failure = utils.HandleProviderResponseCtx(ctx, body, output, data, rawReq, rawResp)
	if failure != nil {
		return fields, utils.SetErrorLatency(utils.NewProviderAPIError("invalid inworld response", nil, http.StatusBadGateway, nil, nil), latency)
	}
	return fields, nil
}
