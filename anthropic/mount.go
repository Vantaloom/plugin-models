// Package anthropic speaks the Messages protocol (builtin.llm-anthropic).
package anthropic

import (
	"net/http"

	"vantaloom.dev/plugins/models/anthropic/service"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	"vantaloom.dev/sdk/go/plugin"
	"vantaloom.dev/sdk/go/transport"
)

// Mount starts builtin.llm-anthropic.
func Mount(_ plugin.RuntimeEnv, _ *plugin.Scope, mux *http.ServeMux) error {
	svc := service.NewHandler(nil)
	path, h := model_gatewayv1connect.NewLlmDialectServiceHandler(svc, transport.DefaultHandlerOptions()...)
	mux.Handle(path, h)
	return nil
}
