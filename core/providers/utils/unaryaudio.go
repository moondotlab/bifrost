package utils

import (
	"context"
	"strings"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/valyala/fasthttp"
)

// UnaryAudioProvider rejects every operation except ListModels, Speech and
// Transcription. Each concrete audio provider implements those three methods.
type UnaryAudioProvider struct {
	provider                schemas.ModelProvider
	Client                  *fasthttp.Client
	StreamingClient         *fasthttp.Client
	Network                 schemas.NetworkConfig
	RawRequest, RawResponse bool
}

func NewUnaryAudioProvider(provider schemas.ModelProvider, baseURL string, config *schemas.ProviderConfig, logger schemas.Logger) UnaryAudioProvider {
	config.CheckAndSetDefaults()

	requestTimeout := time.Second * time.Duration(config.NetworkConfig.DefaultRequestTimeoutInSeconds)
	client := &fasthttp.Client{
		ReadTimeout:         requestTimeout,
		WriteTimeout:        requestTimeout,
		MaxConnsPerHost:     config.NetworkConfig.MaxConnsPerHost,
		MaxIdleConnDuration: time.Second * time.Duration(config.NetworkConfig.KeepAliveTimeoutInSeconds),
		MaxConnWaitTimeout:  requestTimeout,
		MaxConnDuration:     time.Second * time.Duration(schemas.DefaultMaxConnDurationInSeconds),
		ConnPoolStrategy:    fasthttp.FIFO,
	}

	// Configure proxy and retry policy
	client = ConfigureProxy(client, config.ProxyConfig, logger)
	client = ConfigureDialer(client, config.NetworkConfig.AllowPrivateNetwork)
	client = ConfigureTLS(client, config.NetworkConfig, logger)
	streamingClient := BuildStreamingClient(client)

	if config.NetworkConfig.BaseURL == "" {
		config.NetworkConfig.BaseURL = baseURL
	}
	config.NetworkConfig.BaseURL = strings.TrimRight(config.NetworkConfig.BaseURL, "/")
	return UnaryAudioProvider{
		provider:        provider,
		Client:          client,
		StreamingClient: streamingClient,
		Network:         config.NetworkConfig,
		RawRequest:      config.SendBackRawRequest,
		RawResponse:     config.SendBackRawResponse,
	}
}

func (p *UnaryAudioProvider) GetProviderKey() schemas.ModelProvider { return p.provider }

func (p *UnaryAudioProvider) TextCompletion(*schemas.BifrostContext, schemas.Key, *schemas.BifrostTextCompletionRequest) (*schemas.BifrostTextCompletionResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.TextCompletionRequest, p.provider)
}

func (p *UnaryAudioProvider) TextCompletionStream(*schemas.BifrostContext, schemas.PostHookRunner, func(context.Context), schemas.Key, *schemas.BifrostTextCompletionRequest) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.TextCompletionStreamRequest, p.provider)
}

func (p *UnaryAudioProvider) ChatCompletion(*schemas.BifrostContext, schemas.Key, *schemas.BifrostChatRequest) (*schemas.BifrostChatResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ChatCompletionRequest, p.provider)
}

func (p *UnaryAudioProvider) ChatCompletionStream(*schemas.BifrostContext, schemas.PostHookRunner, func(context.Context), schemas.Key, *schemas.BifrostChatRequest) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ChatCompletionStreamRequest, p.provider)
}

func (p *UnaryAudioProvider) Responses(*schemas.BifrostContext, schemas.Key, *schemas.BifrostResponsesRequest) (*schemas.BifrostResponsesResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ResponsesRequest, p.provider)
}

func (p *UnaryAudioProvider) ResponsesStream(*schemas.BifrostContext, schemas.PostHookRunner, func(context.Context), schemas.Key, *schemas.BifrostResponsesRequest) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ResponsesStreamRequest, p.provider)
}

func (p *UnaryAudioProvider) Embedding(*schemas.BifrostContext, schemas.Key, *schemas.BifrostEmbeddingRequest) (*schemas.BifrostEmbeddingResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.EmbeddingRequest, p.provider)
}

func (p *UnaryAudioProvider) Rerank(*schemas.BifrostContext, schemas.Key, *schemas.BifrostRerankRequest) (*schemas.BifrostRerankResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.RerankRequest, p.provider)
}

func (p *UnaryAudioProvider) Decision(*schemas.BifrostContext, schemas.Key, *schemas.BifrostDecisionRequest) (*schemas.BifrostDecisionResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.DecisionRequest, p.provider)
}

func (p *UnaryAudioProvider) OCR(*schemas.BifrostContext, schemas.Key, *schemas.BifrostOCRRequest) (*schemas.BifrostOCRResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.OCRRequest, p.provider)
}

func (p *UnaryAudioProvider) TranscriptionStream(*schemas.BifrostContext, schemas.PostHookRunner, func(context.Context), schemas.Key, *schemas.BifrostTranscriptionRequest) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.TranscriptionStreamRequest, p.provider)
}

func (p *UnaryAudioProvider) ImageGeneration(*schemas.BifrostContext, schemas.Key, *schemas.BifrostImageGenerationRequest) (*schemas.BifrostImageGenerationResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ImageGenerationRequest, p.provider)
}

func (p *UnaryAudioProvider) ImageGenerationStream(*schemas.BifrostContext, schemas.PostHookRunner, func(context.Context), schemas.Key, *schemas.BifrostImageGenerationRequest) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ImageGenerationStreamRequest, p.provider)
}

func (p *UnaryAudioProvider) ImageEdit(*schemas.BifrostContext, schemas.Key, *schemas.BifrostImageEditRequest) (*schemas.BifrostImageGenerationResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ImageEditRequest, p.provider)
}

func (p *UnaryAudioProvider) ImageEditStream(*schemas.BifrostContext, schemas.PostHookRunner, func(context.Context), schemas.Key, *schemas.BifrostImageEditRequest) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ImageEditStreamRequest, p.provider)
}

func (p *UnaryAudioProvider) ImageVariation(*schemas.BifrostContext, schemas.Key, *schemas.BifrostImageVariationRequest) (*schemas.BifrostImageGenerationResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ImageVariationRequest, p.provider)
}

func (p *UnaryAudioProvider) VideoGeneration(*schemas.BifrostContext, schemas.Key, *schemas.BifrostVideoGenerationRequest) (*schemas.BifrostVideoGenerationResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.VideoGenerationRequest, p.provider)
}

func (p *UnaryAudioProvider) VideoRetrieve(*schemas.BifrostContext, schemas.Key, *schemas.BifrostVideoRetrieveRequest) (*schemas.BifrostVideoGenerationResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.VideoRetrieveRequest, p.provider)
}

func (p *UnaryAudioProvider) VideoDownload(*schemas.BifrostContext, schemas.Key, *schemas.BifrostVideoDownloadRequest) (*schemas.BifrostVideoDownloadResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.VideoDownloadRequest, p.provider)
}

func (p *UnaryAudioProvider) VideoDelete(*schemas.BifrostContext, schemas.Key, *schemas.BifrostVideoDeleteRequest) (*schemas.BifrostVideoDeleteResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.VideoDeleteRequest, p.provider)
}

func (p *UnaryAudioProvider) VideoList(*schemas.BifrostContext, schemas.Key, *schemas.BifrostVideoListRequest) (*schemas.BifrostVideoListResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.VideoListRequest, p.provider)
}

func (p *UnaryAudioProvider) VideoEdit(*schemas.BifrostContext, schemas.Key, *schemas.BifrostVideoEditRequest) (*schemas.BifrostVideoEditResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.VideoEditRequest, p.provider)
}

func (p *UnaryAudioProvider) VideoRemix(*schemas.BifrostContext, schemas.Key, *schemas.BifrostVideoRemixRequest) (*schemas.BifrostVideoGenerationResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.VideoRemixRequest, p.provider)
}

func (p *UnaryAudioProvider) BatchCreate(*schemas.BifrostContext, schemas.Key, *schemas.BifrostBatchCreateRequest) (*schemas.BifrostBatchCreateResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.BatchCreateRequest, p.provider)
}

func (p *UnaryAudioProvider) BatchList(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostBatchListRequest) (*schemas.BifrostBatchListResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.BatchListRequest, p.provider)
}

func (p *UnaryAudioProvider) BatchRetrieve(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostBatchRetrieveRequest) (*schemas.BifrostBatchRetrieveResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.BatchRetrieveRequest, p.provider)
}

func (p *UnaryAudioProvider) BatchCancel(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostBatchCancelRequest) (*schemas.BifrostBatchCancelResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.BatchCancelRequest, p.provider)
}

func (p *UnaryAudioProvider) BatchDelete(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostBatchDeleteRequest) (*schemas.BifrostBatchDeleteResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.BatchDeleteRequest, p.provider)
}

func (p *UnaryAudioProvider) BatchResults(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostBatchResultsRequest) (*schemas.BifrostBatchResultsResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.BatchResultsRequest, p.provider)
}

func (p *UnaryAudioProvider) FileUpload(*schemas.BifrostContext, schemas.Key, *schemas.BifrostFileUploadRequest) (*schemas.BifrostFileUploadResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.FileUploadRequest, p.provider)
}

func (p *UnaryAudioProvider) FileList(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostFileListRequest) (*schemas.BifrostFileListResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.FileListRequest, p.provider)
}

func (p *UnaryAudioProvider) FileRetrieve(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostFileRetrieveRequest) (*schemas.BifrostFileRetrieveResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.FileRetrieveRequest, p.provider)
}

func (p *UnaryAudioProvider) FileDelete(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostFileDeleteRequest) (*schemas.BifrostFileDeleteResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.FileDeleteRequest, p.provider)
}

func (p *UnaryAudioProvider) FileContent(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostFileContentRequest) (*schemas.BifrostFileContentResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.FileContentRequest, p.provider)
}

func (p *UnaryAudioProvider) CountTokens(*schemas.BifrostContext, schemas.Key, *schemas.BifrostResponsesRequest) (*schemas.BifrostCountTokensResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.CountTokensRequest, p.provider)
}

func (p *UnaryAudioProvider) ModelRetrieve(*schemas.BifrostContext, schemas.Key, *schemas.BifrostModelRetrieveRequest) (*schemas.BifrostModelRetrieveResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ModelRetrieveRequest, p.provider)
}

func (p *UnaryAudioProvider) Compaction(*schemas.BifrostContext, schemas.Key, *schemas.BifrostCompactionRequest) (*schemas.BifrostCompactionResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.CompactionRequest, p.provider)
}

func (p *UnaryAudioProvider) ContainerCreate(*schemas.BifrostContext, schemas.Key, *schemas.BifrostContainerCreateRequest) (*schemas.BifrostContainerCreateResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ContainerCreateRequest, p.provider)
}

func (p *UnaryAudioProvider) ContainerList(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostContainerListRequest) (*schemas.BifrostContainerListResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ContainerListRequest, p.provider)
}

func (p *UnaryAudioProvider) ContainerRetrieve(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostContainerRetrieveRequest) (*schemas.BifrostContainerRetrieveResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ContainerRetrieveRequest, p.provider)
}

func (p *UnaryAudioProvider) ContainerDelete(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostContainerDeleteRequest) (*schemas.BifrostContainerDeleteResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ContainerDeleteRequest, p.provider)
}

func (p *UnaryAudioProvider) ContainerFileCreate(*schemas.BifrostContext, schemas.Key, *schemas.BifrostContainerFileCreateRequest) (*schemas.BifrostContainerFileCreateResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ContainerFileCreateRequest, p.provider)
}

func (p *UnaryAudioProvider) ContainerFileList(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostContainerFileListRequest) (*schemas.BifrostContainerFileListResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ContainerFileListRequest, p.provider)
}

func (p *UnaryAudioProvider) ContainerFileRetrieve(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostContainerFileRetrieveRequest) (*schemas.BifrostContainerFileRetrieveResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ContainerFileRetrieveRequest, p.provider)
}

func (p *UnaryAudioProvider) ContainerFileContent(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostContainerFileContentRequest) (*schemas.BifrostContainerFileContentResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ContainerFileContentRequest, p.provider)
}

func (p *UnaryAudioProvider) ContainerFileDelete(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostContainerFileDeleteRequest) (*schemas.BifrostContainerFileDeleteResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.ContainerFileDeleteRequest, p.provider)
}

func (p *UnaryAudioProvider) Passthrough(*schemas.BifrostContext, schemas.Key, *schemas.BifrostPassthroughRequest) (*schemas.BifrostPassthroughResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.PassthroughRequest, p.provider)
}

func (p *UnaryAudioProvider) PassthroughStream(*schemas.BifrostContext, schemas.PostHookRunner, func(context.Context), schemas.Key, *schemas.BifrostPassthroughRequest) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.PassthroughStreamRequest, p.provider)
}

func (p *UnaryAudioProvider) CachedContentCreate(*schemas.BifrostContext, schemas.Key, *schemas.BifrostCachedContentCreateRequest) (*schemas.BifrostCachedContentCreateResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.CachedContentCreateRequest, p.provider)
}

func (p *UnaryAudioProvider) CachedContentList(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostCachedContentListRequest) (*schemas.BifrostCachedContentListResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.CachedContentListRequest, p.provider)
}

func (p *UnaryAudioProvider) CachedContentRetrieve(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostCachedContentRetrieveRequest) (*schemas.BifrostCachedContentRetrieveResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.CachedContentRetrieveRequest, p.provider)
}

func (p *UnaryAudioProvider) CachedContentUpdate(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostCachedContentUpdateRequest) (*schemas.BifrostCachedContentUpdateResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.CachedContentUpdateRequest, p.provider)
}

func (p *UnaryAudioProvider) CachedContentDelete(*schemas.BifrostContext, []schemas.Key, *schemas.BifrostCachedContentDeleteRequest) (*schemas.BifrostCachedContentDeleteResponse, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.CachedContentDeleteRequest, p.provider)
}

func (p *UnaryAudioProvider) SpeechStream(*schemas.BifrostContext, schemas.PostHookRunner, func(context.Context), schemas.Key, *schemas.BifrostSpeechRequest) (chan *schemas.BifrostStreamChunk, *schemas.BifrostError) {
	return nil, NewUnsupportedOperationError(schemas.SpeechStreamRequest, p.provider)
}
