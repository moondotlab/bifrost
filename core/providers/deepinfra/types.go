package deepinfra

import "github.com/maximhq/bifrost/core/providers/openai"

// DeepInfraListModelsResponse adds modality tags to the OpenAI catalog.
type DeepInfraListModelsResponse struct {
	Data []struct {
		openai.OpenAIModel
		Metadata struct {
			Tags []string `json:"tags"`
		} `json:"metadata"`
	} `json:"data"`
}
