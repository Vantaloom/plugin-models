package service

import (
	"testing"
	mg "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

func TestDecisionModelFlagsAreAppliedPerRequest(t *testing.T) {
	d := decisionSettings(&mg.ChannelUsableModel{JevLongContext: true, JevPreferMultipart: true, JevCompressZstd: true})
	orig := &mg.SystemOneEvalPayload{AllowImages: true}
	got := d.apply(orig)
	if !got.LongContext || !got.PreferMultipart || !got.CompressZstd || !got.AllowImages || orig.CompressZstd {
		t.Fatal(got, orig)
	}
	if (decisionOptions{}).apply(orig).LongContext {
		t.Fatal("channel state leaked")
	}
}
