// Models: the routing gateway and the two protocols most channels speak share this program.
package main

import (
	"vantaloom.dev/plugins/models/anthropic"
	"vantaloom.dev/plugins/models/gateway"
	"vantaloom.dev/plugins/models/openai"
	"vantaloom.dev/sdk/go/plugin"
)

func main() {
	plugin.RunSuite(map[string]plugin.MountFunc{
		"core.model-gateway":    gateway.Mount,
		"builtin.llm-openai":    openai.Mount,
		"builtin.llm-anthropic": anthropic.Mount,
	})
}
