package service

import (
	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

// streamSplice sits between the routing core and the client's emit function for one request. It remembers whether a
// tool call already reached the client, and — when the retry policy retries after output started (L79
// retry_after_stream_started) — joins the next attempt onto what was sent: the client already got a message start,
// so the next attempt's MESSAGE_START is dropped and its output follows the partial one.
type streamSplice struct {
	emit func(chunk *mgv1.CanonicalStreamChunk, meta generateExecutionMeta) error
	// A tool call started on the client side (a half call cannot be taken back, so no retry follows it).
	sawToolCall bool
	// The next MESSAGE_START belongs to a retry joined onto an already started response.
	resuming bool
}

func (s *streamSplice) emitChunk(ch *mgv1.CanonicalStreamChunk, meta generateExecutionMeta) error {
	switch ch.GetKind() {
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_MESSAGE_START:
		if s.resuming {
			s.resuming = false
			return nil
		}
	case mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_START, mgv1.StreamChunkKind_STREAM_CHUNK_KIND_TOOL_CALL_ARGS_DELTA:
		s.sawToolCall = true
	}
	return s.emit(ch, meta)
}

// resume marks that the next attempt continues a response the client already started.
func (s *streamSplice) resume() { s.resuming = true }
