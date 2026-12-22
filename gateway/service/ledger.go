package service

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	mgv1 "vantaloom.dev/proto/gen/vantaloom/plugins/model_gateway/v1"
)

type atomicUsageBucket struct {
	routeID   string
	targetID  string
	dialectID string
	model     string

	requests        atomic.Uint64
	succeeded       atomic.Uint64
	failed          atomic.Uint64
	failovers       atomic.Uint64
	retries         atomic.Uint64
	inputTokens     atomic.Uint64
	outputTokens    atomic.Uint64
	cacheReadTokens atomic.Uint64
	cacheWriteToks  atomic.Uint64
	reasoningTokens atomic.Uint64
	costMicroUSD    atomic.Int64
	ttftSumUs       atomic.Uint64
	ttftSamples     atomic.Uint64
}

func (b *atomicUsageBucket) toProto() *mgv1.UsageBucket {
	samples := b.ttftSamples.Load()
	avgMs := 0.0
	if samples > 0 {
		avgMs = float64(b.ttftSumUs.Load()) / float64(samples) / 1000.0
	}
	return &mgv1.UsageBucket{
		RouteId:          b.routeID,
		TargetId:         b.targetID,
		DialectId:        b.dialectID,
		Model:            b.model,
		Requests:         b.requests.Load(),
		Succeeded:        b.succeeded.Load(),
		Failed:           b.failed.Load(),
		Failovers:        b.failovers.Load(),
		Retries:          b.retries.Load(),
		InputTokens:      b.inputTokens.Load(),
		OutputTokens:     b.outputTokens.Load(),
		CacheReadTokens:  b.cacheReadTokens.Load(),
		CacheWriteTokens: b.cacheWriteToks.Load(),
		ReasoningTokens:  b.reasoningTokens.Load(),
		CostMicroUsd:     b.costMicroUSD.Load(),
		AvgTtftMs:        avgMs,
	}
}

type usageEventRecord struct {
	TsUnixMs  int64  `json:"ts"`
	RouteID   string `json:"routeId"`
	TargetID  string `json:"targetId"`
	DialectID string `json:"dialectId"`
	Model     string `json:"model"`
	Succeeded bool   `json:"ok"`
	Failovers uint32 `json:"failovers,omitempty"`
	// The attempt was a same-target retry after a failure (L79).
	Retry      bool   `json:"retry,omitempty"`
	TtftUs     uint64 `json:"ttftUs,omitempty"`
	InputTok   uint64 `json:"inTok,omitempty"`
	OutputTok  uint64 `json:"outTok,omitempty"`
	CacheRead  uint64 `json:"cacheRead,omitempty"`
	CacheWrite uint64 `json:"cacheWrite,omitempty"`
	ReasonTok  uint64 `json:"reasonTok,omitempty"`
	CostMicro  int64  `json:"costMicro,omitempty"`
}

// UsageLedger provides lock-free nanosecond in-memory atomic billing/token aggregation
// paired with an asynchronous Group-Commit NDJSON ledger on disk.
type UsageLedger struct {
	filePath string
	totals   atomicUsageBucket
	buckets  sync.Map // key string -> *atomicUsageBucket

	writeCh  chan usageEventRecord
	stopCh   chan struct{}
	doneCh   chan struct{}
	closeOne sync.Once
	resetMu  sync.Mutex
}

func OpenUsageLedger(dir string) (*UsageLedger, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	fp := filepath.Join(dir, "usage.ndjson")
	l := &UsageLedger{
		filePath: fp,
		writeCh:  make(chan usageEventRecord, 16384),
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
	}
	l.replayExisting()
	go l.writerLoop()
	return l, nil
}

func bucketKey(routeID, targetID, dialectID, model string) string {
	return routeID + "\x00" + targetID + "\x00" + dialectID + "\x00" + model
}

func (l *UsageLedger) getOrCreateBucket(routeID, targetID, dialectID, model string) *atomicUsageBucket {
	k := bucketKey(routeID, targetID, dialectID, model)
	if v, ok := l.buckets.Load(k); ok {
		return v.(*atomicUsageBucket)
	}
	nb := &atomicUsageBucket{
		routeID:   routeID,
		targetID:  targetID,
		dialectID: dialectID,
		model:     model,
	}
	actual, _ := l.buckets.LoadOrStore(k, nb)
	return actual.(*atomicUsageBucket)
}

func (l *UsageLedger) applyInMemory(rec usageEventRecord) {
	applyTo := func(b *atomicUsageBucket) {
		b.requests.Add(1)
		if rec.Succeeded {
			b.succeeded.Add(1)
		} else {
			b.failed.Add(1)
		}
		if rec.Failovers > 0 {
			b.failovers.Add(uint64(rec.Failovers))
		}
		if rec.Retry {
			b.retries.Add(1)
		}
		if rec.InputTok > 0 {
			b.inputTokens.Add(rec.InputTok)
		}
		if rec.OutputTok > 0 {
			b.outputTokens.Add(rec.OutputTok)
		}
		if rec.CacheRead > 0 {
			b.cacheReadTokens.Add(rec.CacheRead)
		}
		if rec.CacheWrite > 0 {
			b.cacheWriteToks.Add(rec.CacheWrite)
		}
		if rec.ReasonTok > 0 {
			b.reasoningTokens.Add(rec.ReasonTok)
		}
		if rec.CostMicro != 0 {
			b.costMicroUSD.Add(rec.CostMicro)
		}
		if rec.TtftUs > 0 {
			b.ttftSumUs.Add(rec.TtftUs)
			b.ttftSamples.Add(1)
		}
	}
	applyTo(&l.totals)
	applyTo(l.getOrCreateBucket(rec.RouteID, rec.TargetID, rec.DialectID, rec.Model))
}

// Record atomically updates totals & per-target rollup in ~40ns and enqueues async disk group-commit.
func (l *UsageLedger) Record(rec usageEventRecord, persist bool) {
	if rec.TsUnixMs == 0 {
		rec.TsUnixMs = time.Now().UnixMilli()
	}
	l.applyInMemory(rec)
	if persist {
		select {
		case l.writeCh <- rec:
		default:
			// Never stall hot LLM streaming path if disk queue is saturated under million-RPS synthetic burst
		}
	}
}

func (l *UsageLedger) Snapshot() (*mgv1.UsageBucket, []*mgv1.UsageBucket) {
	totals := l.totals.toProto()
	var list []*mgv1.UsageBucket
	l.buckets.Range(func(_, value any) bool {
		list = append(list, value.(*atomicUsageBucket).toProto())
		return true
	})
	sort.Slice(list, func(i, j int) bool {
		if list[i].RouteId != list[j].RouteId {
			return list[i].RouteId < list[j].RouteId
		}
		if list[i].TargetId != list[j].TargetId {
			return list[i].TargetId < list[j].TargetId
		}
		return list[i].Model < list[j].Model
	})
	return totals, list
}

func (l *UsageLedger) Reset() {
	l.resetMu.Lock()
	defer l.resetMu.Unlock()
	l.totals = atomicUsageBucket{}
	l.buckets.Range(func(key, _ any) bool {
		l.buckets.Delete(key)
		return true
	})
	_ = os.Remove(l.filePath)
}

func (l *UsageLedger) replayExisting() {
	f, err := os.Open(l.filePath)
	if err != nil {
		return
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 2<<20)
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		var rec usageEventRecord
		if json.Unmarshal(line, &rec) == nil {
			l.applyInMemory(rec)
		}
	}
}

func (l *UsageLedger) writerLoop() {
	defer close(l.doneCh)
	ticker := time.NewTicker(60 * time.Millisecond)
	defer ticker.Stop()

	batch := make([]usageEventRecord, 0, 256)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		l.resetMu.Lock()
		f, err := os.OpenFile(l.filePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err == nil {
			bw := bufio.NewWriterSize(f, 64*1024)
			enc := json.NewEncoder(bw)
			for _, item := range batch {
				_ = enc.Encode(item)
			}
			_ = bw.Flush()
			_ = f.Close()
		}
		l.resetMu.Unlock()
		batch = batch[:0]
	}

	for {
		select {
		case <-l.stopCh:
			for {
				select {
				case rec := <-l.writeCh:
					batch = append(batch, rec)
				default:
					flush()
					return
				}
			}
		case rec := <-l.writeCh:
			batch = append(batch, rec)
			if len(batch) >= 256 {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (l *UsageLedger) Close() error {
	l.closeOne.Do(func() {
		close(l.stopCh)
		<-l.doneCh
	})
	return nil
}
