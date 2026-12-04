package connectors

import (
	"context"

	"github.com/outflareai/outflare/engine/internal/llm"
)

// ChatModelProvider lists and calls models on the connected account.
// The host supplies a workspace's own credentials and books usage.
type ChatModelProvider interface {
	ListChatModels(context.Context, *Client, Creds) ([]llm.ModelInfo, error)
	ChatModel(context.Context, *Client, Creds, string, llm.Request, func(string)) (llm.Response, error)
}
