// Package openai speaks the Chat Completions and Responses protocols (builtin.llm-openai).
package openai

import (
	"net/http"

	"vantaloom.dev/plugins/models/openai/service"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	"vantaloom.dev/sdk/go/plugin"
	"vantaloom.dev/sdk/go/transport"
)

// Mount starts builtin.llm-openai.
func Mount(_ plugin.RuntimeEnv, scope *plugin.Scope, mux *http.ServeMux) error {
	svc := service.NewHandler(nil)
	scope.OnDispose(func() {
		svc.Close()
	})
	path, h := model_gatewayv1connect.NewLlmDialectServiceHandler(svc, transport.DefaultHandlerOptions()...)
	mux.Handle(path, h)
	return nil
}
