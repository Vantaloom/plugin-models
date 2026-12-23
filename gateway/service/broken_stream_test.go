package service

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"vantaloom.dev/sdk/go/llmwire"
)

// A stream that failed after it began says so in the client's protocol. A Chat client may pass over that, so there the
// connection breaks as well when trying again may help.
func TestAStreamThatFailedLooksFailedToEveryClient(t *testing.T) {
	for name, tc := range map[string]struct {
		dialect string
		class   llmwire.FailureClass
		breaks  bool
	}{
		"chat, broken off":        {"openai-chat", llmwire.FailureServer, true},
		"chat, does not fit":      {"openai-chat", llmwire.FailureContextOverflow, false},
		"responses, broken off":   {"openai-responses", llmwire.FailureServer, false},
		"anthropic, broken off":   {"anthropic-v1", llmwire.FailureServer, false},
		"chat, rate limited late": {"openai-chat", llmwire.FailureRateLimit, true},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				flusher, _ := w.(http.Flusher)
				_, _ = w.Write([]byte("data: half an answer\n\n"))
				writeInboundSSEErrorFrame(w, flusher, tc.dialect, tc.class, "the upstream went away", "")
			}))
			defer srv.Close()
			res, err := http.Get(srv.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if !strings.Contains(string(body), "the upstream went away") {
				t.Fatalf("the reason is missing: %s", body)
			}
			if (err != nil) != tc.breaks {
				t.Fatalf("connection: %v", err)
			}
		})
	}
}
