package service

import (
	"google.golang.org/protobuf/proto"
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// Defaults are scoped to a channel model. A caller may request additional
// features; failover must not mutate the next candidate's request.
type decisionOptions struct {
	LongContext     bool `json:"longContext,omitempty"`
	AllowImages     bool `json:"allowImages,omitempty"`
	PreferMultipart bool `json:"preferMultipart,omitempty"`
	CompressZstd    bool `json:"compressZstd,omitempty"`
}

func decisionSettings(m *mgv1.ChannelUsableModel) decisionOptions {
	return decisionOptions{m.GetJevLongContext(), m.GetJevAllowImages(), m.GetJevPreferMultipart(), m.GetJevCompressZstd()}
}
func (d decisionOptions) apply(p *mgv1.SystemOneEvalPayload) *mgv1.SystemOneEvalPayload {
	if d == (decisionOptions{}) {
		return p
	}
	cp := proto.Clone(p).(*mgv1.SystemOneEvalPayload)
	cp.LongContext = cp.LongContext || d.LongContext
	cp.AllowImages = cp.AllowImages || d.AllowImages
	cp.PreferMultipart = cp.PreferMultipart || d.PreferMultipart
	cp.CompressZstd = cp.CompressZstd || d.CompressZstd
	return cp
}
