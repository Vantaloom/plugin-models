package service

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
	"vantaloom.dev/sdk/go/llmwire"
)

// inboundInfo is where a request came in (/v3/llm-proxy dialect and body size), carried in the context so a failure
// summary can say it without keeping the request.
type inboundInfo struct {
	dialect   string
	bodyBytes int
}

type inboundInfoKey struct{}

func withInboundInfo(ctx context.Context, dialect string, bodyBytes int) context.Context {
	return context.WithValue(ctx, inboundInfoKey{}, inboundInfo{dialect: dialect, bodyBytes: bodyBytes})
}

func inboundInfoFrom(ctx context.Context) inboundInfo {
	if v, ok := ctx.Value(inboundInfoKey{}).(inboundInfo); ok {
		return v
	}
	return inboundInfo{dialect: "rpc"}
}

const maxFailureSummaryMessage = 300

// failureSummary is the target's "last failure" line (TargetHealth.last_error): when, which inbound protocol, how big
// the request was, how many tools, the error class, whether the upstream put the error in a 200 body, and the upstream's
// words (cut short). No request content.
func failureSummary(ctx context.Context, canon *mgv1.CanonicalGenerateRequest, f llmwire.UpstreamFailure, reason string, now time.Time) string {
	in := inboundInfoFrom(ctx)
	size := in.bodyBytes
	if size == 0 && canon != nil {
		size = proto.Size(canon)
	}
	parts := []string{
		now.Format("01-02 15:04:05"),
		"入口 / inbound " + in.dialect,
		fmt.Sprintf("请求 / request %s", humanBytes(size)),
		fmt.Sprintf("工具 / tools %d", len(canon.GetTools())),
		string(llmwire.ClassifyUpstreamFailure(f)),
	}
	if f.InBody {
		parts = append(parts, "正文里报的错 / error in a 200 body")
	}
	msg := strings.TrimSpace(reason)
	if utf8.RuneCountInString(msg) > maxFailureSummaryMessage {
		msg = string([]rune(msg)[:maxFailureSummaryMessage]) + "…"
	}
	return strings.Join(parts, " · ") + " · " + msg
}

func humanBytes(n int) string {
	switch {
	case n >= 1<<20:
		return fmt.Sprintf("%.1f MB", float64(n)/(1<<20))
	case n >= 1<<10:
		return fmt.Sprintf("%d KB", n>>10)
	default:
		return fmt.Sprintf("%d B", n)
	}
}
