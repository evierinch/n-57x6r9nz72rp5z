package service

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/collector"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/queue"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/instanceid"
)

const collectorsBatchTypeV1 = "collectors_batch_v1"

type collectorsBatchV1 struct {
	Version     int    `json:"version"`
	GeneratedAt string `json:"generated_at"`
	WorkerID    string `json:"worker_id,omitempty"`

	Results []collectorResultV1 `json:"results"`
}

type collectorResultV1 struct {
	Name       string `json:"name"`
	OK         bool   `json:"ok"`
	ErrorType  string `json:"error_type,omitempty"`
	DurationMS int64  `json:"duration_ms"`

	Observations []observationV1 `json:"observations,omitempty"`
}

type observationV1 struct {
	Severity string          `json:"severity"`
	Source   string          `json:"source"`
	Summary  string          `json:"summary"`
	Details  json.RawMessage `json:"details,omitempty"`

	ObjectType *string  `json:"object_type,omitempty"`
	ObjectID   *string  `json:"object_id,omitempty"`
	Tags       []string `json:"tags,omitempty"`
}

func (s *Service) enqueueCollectorsBatch(ctx context.Context, now time.Time, results []collector.Result) (bool, error) {
	if s == nil || s.queue == nil {
		return false, errors.New("queue_not_configured")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	} else {
		now = now.UTC()
	}

	intervalSec := envIntClamp("AUTO_SCRIBE_COLLECT_INTERVAL_SECONDS", 300, 30, 24*3600)
	bucket := (now.Unix() / int64(intervalSec)) * int64(intervalSec)
	id := "collectors:v1:" + strconvI64(bucket)

	wire := collectorsBatchV1{
		Version:     1,
		GeneratedAt: now.Format(time.RFC3339),
		WorkerID:    strings.TrimSpace(s.workerID()),
		Results:     make([]collectorResultV1, 0, len(results)),
	}

	for _, r := range results {
		wr := collectorResultV1{
			Name:         strings.TrimSpace(r.Name),
			OK:           r.OK,
			ErrorType:    strings.TrimSpace(r.ErrorType),
			DurationMS:   r.Duration.Milliseconds(),
			Observations: make([]observationV1, 0, len(r.Observations)),
		}
		for _, o := range r.Observations {
			wr.Observations = append(wr.Observations, observationV1{
				Severity:   strings.TrimSpace(o.Severity),
				Source:     strings.TrimSpace(o.Source),
				Summary:    strings.TrimSpace(o.Summary),
				Details:    json.RawMessage(o.Details),
				ObjectType: o.ObjectType,
				ObjectID:   o.ObjectID,
				Tags:       append([]string(nil), o.Tags...),
			})
		}
		wire.Results = append(wire.Results, wr)
	}

	payload, _ := json.Marshal(wire)
	return s.queue.Enqueue(ctx, queue.Task{
		ID:        id,
		Type:      collectorsBatchTypeV1,
		CreatedAt: now.Format(time.RFC3339),
		Payload:   payload,
	})
}

func (s *Service) ingestLoop(ctx context.Context) {
	if s == nil || s.store == nil || s.queue == nil {
		return
	}
	if !envBool("AUTO_SCRIBE_QUEUE_INGEST_ENABLED", true) {
		return
	}

	intervalMS := envIntClamp("AUTO_SCRIBE_QUEUE_INGEST_INTERVAL_MS", 500, 100, 30_000)
	maxPerTick := envIntClamp("AUTO_SCRIBE_QUEUE_INGEST_MAX_PER_TICK", 50, 1, 5000)

	t := time.NewTicker(time.Duration(intervalMS) * time.Millisecond)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			processed := 0
			failed := 0
			errType := ""
			for i := 0; i < maxPerTick; i++ {
				task, ok, err := s.queue.Dequeue(ctx)
				if err != nil {
					s.logger.Warn("queue dequeue failed", "err", err)
					failed++
					if errType == "" {
						errType = collector.ClassifyError(err)
					}
					break
				}
				if !ok || task == nil {
					break
				}
				processed++
				if err := s.ingestTask(ctx, *task); err != nil {
					s.logger.Warn("ingest task failed", "type", task.Type, "err", err)
					failed++
					if errType == "" {
						errType = strings.TrimSpace(err.Error())
					}
				}
			}
			s.mu.Lock()
			s.lastIngestAt = time.Now().UTC()
			s.lastIngestProcessed = processed
			s.lastIngestFailed = failed
			s.lastIngestErrorType = errType
			s.mu.Unlock()
		}
	}
}

func (s *Service) kafkaObservationFrontLoop(ctx context.Context) {
	if s == nil || s.store == nil || s.kafkaMirror == nil {
		return
	}
	if snap := s.kafkaMirror.Snapshot(); snap.Mode != "front_prefer" {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}
		env, ok, err := s.kafkaMirror.ReadObservation(ctx)
		if err != nil {
			s.logger.Warn("kafka front read failed", "err", err)
			time.Sleep(2 * time.Second)
			continue
		}
		if !ok || env == nil {
			time.Sleep(500 * time.Millisecond)
			continue
		}
		ictx := pgstore.WithSkipObservationFront(withSkipKafkaMirror(ctx))
		if err := s.store.InsertObservation(ictx, env.Observation); err != nil {
			s.logger.Warn("kafka front pg insert failed", "err", err)
			time.Sleep(2 * time.Second)
			continue
		}
		if err := s.kafkaMirror.CommitObservation(ctx, env); err != nil {
			s.logger.Warn("kafka front commit failed", "err", err)
			time.Sleep(2 * time.Second)
			continue
		}
	}
}

func (s *Service) ingestTask(ctx context.Context, t queue.Task) error {
	if s == nil || s.store == nil {
		return errors.New("store_not_configured")
	}
	typ := strings.TrimSpace(t.Type)
	switch typ {
	case collectorsBatchTypeV1:
		return s.ingestCollectorsBatchV1(ctx, t)
	default:
		return nil
	}
}

func (s *Service) ingestCollectorsBatchV1(ctx context.Context, t queue.Task) error {
	if s == nil || s.store == nil {
		return errors.New("store_not_configured")
	}
	var batch collectorsBatchV1
	if err := json.Unmarshal(t.Payload, &batch); err != nil {
		return errors.New("invalid_payload")
	}
	at := time.Now().UTC()
	if strings.TrimSpace(batch.GeneratedAt) != "" {
		if tt, err := time.Parse(time.RFC3339, strings.TrimSpace(batch.GeneratedAt)); err == nil {
			at = tt.UTC()
		}
	}

	fail := 0
	totalObs := 0
	for _, r := range batch.Results {
		if !r.OK {
			fail++
		}
		totalObs += len(r.Observations)
	}

	meta, _ := json.Marshal(map[string]any{
		"queue_task_id": t.ID,
		"version":       batch.Version,
		"worker_id":     strings.TrimSpace(batch.WorkerID),
		"results":       len(batch.Results),
		"fail":          fail,
		"observations":  totalObs,
		"target_redact": true,
	})

	// Summary observation so the batch is always discoverable.
	sev := "info"
	sum := "distributed collectors batch ingested"
	tags := []string{"distributed"}
	if fail > 0 {
		sev = "warning"
		tags = append(tags, "alert")
	}
	_ = s.store.InsertObservation(ctx, pgstore.Observation{
		ObservedAt: at,
		Severity:   sev,
		Source:     "collectors/ingest",
		Summary:    sum,
		Details:    meta,
		Tags:       tags,
	})

	for _, r := range batch.Results {
		for _, o := range r.Observations {
			po := pgstore.Observation{
				ObservedAt: at,
				Severity:   strings.TrimSpace(o.Severity),
				Source:     strings.TrimSpace(o.Source),
				Summary:    strings.TrimSpace(o.Summary),
				Details:    []byte(o.Details),
				ObjectType: o.ObjectType,
				ObjectID:   o.ObjectID,
				Tags:       append([]string(nil), o.Tags...),
			}
			if po.Source == "" {
				po.Source = "collectors/distributed"
			}
			if po.Summary == "" {
				po.Summary = "collector observation"
			}
			_ = s.store.InsertObservation(ctx, po)
		}
	}
	return nil
}

func (s *Service) workerID() string {
	if s == nil {
		return ""
	}
	v := strings.TrimSpace(getenv("AUTO_SCRIBE_WORKER_ID"))
	if v != "" {
		return v
	}
	// Stable enough for leases / audit; avoids exposing hostnames to customers (internal only).
	return "as-" + instanceid.Get()
}

func getenv(key string) string {
	return strings.TrimSpace(os.Getenv(key))
}

func strconvI64(v int64) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [32]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
