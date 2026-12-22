// Package gateway is the routing gateway (core.model-gateway): it finds the llm.dialect.* protocol plugins that are
// installed and streams every request through the channel it belongs to.
package gateway

import (
	"net/http"

	"vantaloom.dev/plugins/models/gateway/service"
	"vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1/model_gatewayv1connect"
	"vantaloom.dev/sdk/go/plugin"
	"vantaloom.dev/sdk/go/transport"
)

// Mount starts core.model-gateway.
func Mount(env plugin.RuntimeEnv, scope *plugin.Scope, mux *http.ServeMux) error {
	svc, err := service.NewHandler(env.DataDir, service.Options{
		Env:           env,
		KernelURL:     env.KernelURL,
		InternalToken: env.InternalToken,
	})
	if err != nil {
		return err
	}
	scope.OnDispose(func() {
		_ = svc.Close()
	})
	svc.StartReactiveWatcher(scope)

	path, h := model_gatewayv1connect.NewModelGatewayServiceHandler(svc, transport.DefaultHandlerOptions()...)
	mux.Handle(path, h)
	mux.HandleFunc("/v3/llm-proxy/", svc.ServeLLMProxyHTTP)
	return nil
}
