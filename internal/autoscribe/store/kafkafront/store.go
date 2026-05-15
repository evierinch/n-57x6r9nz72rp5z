package kafkafront

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	kafka "github.com/segmentio/kafka-go"
)

const (
	defaultTopic       = "autoscribe_observations_v1"
	initTimeout        = 15 * time.Second
	writeTimeout       = 5 * time.Second
	defaultPartitions  = 1
	defaultReplicaFact = 1
)

type Snapshot struct {
	Enabled            bool       `json:"enabled"`
	Mode               string     `json:"mode,omitempty"`
	Topic              string     `json:"topic,omitempty"`
	TotalWrites        int64      `json:"total_writes"`
	TotalWriteFailures int64      `json:"total_write_failures"`
	LastWriteAt        *time.Time `json:"last_write_at,omitempty"`
	LastErrorType      string     `json:"last_error_type,omitempty"`
}

type Store struct {
	writer *kafka.Writer
	reader *kafka.Reader
	topic  string
	mode   string

	mu                 sync.RWMutex
	totalWrites        int64
	totalWriteFailures int64
	lastWriteAt        time.Time
	lastErrorType      string
}

type ObservationEnvelope struct {
	Observation pgstore.Observation
	msg         kafka.Message
}

func NewFromEnv(ctx context.Context) (*Store, error) {
	mode := writeMode()
	if mode == "off" {
		return nil, nil
	}
	brokers := parseBootstrap(os.Getenv("AUTO_SCRIBE_KAFKA_BOOTSTRAP"))
	if len(brokers) == 0 {
		return nil, errors.New("kafka_bootstrap_missing")
	}
	tlsConfig, err := buildTLSConfig()
	if err != nil {
		return nil, err
	}
	topic := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_KAFKA_TOPIC"))
	if topic == "" {
		topic = defaultTopic
	}
	if envBool("AUTO_SCRIBE_KAFKA_ENSURE_TOPIC", false) {
		if err := ensureTopic(ctx, brokers, tlsConfig, topic); err != nil {
			return nil, err
		}
	}
	writer := &kafka.Writer{
		Addr:         kafka.TCP(brokers...),
		Topic:        topic,
		RequiredAcks: kafka.RequireOne,
		Balancer:     &kafka.Hash{},
		Transport:    &kafka.Transport{TLS: tlsConfig},
	}
	var reader *kafka.Reader
	if mode == "front_prefer" {
		groupID := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_KAFKA_CONSUMER_GROUP"))
		if groupID == "" {
			groupID = "autoscribe_observations_v1_consumer"
		}
		reader = kafka.NewReader(kafka.ReaderConfig{
			Brokers:  brokers,
			GroupID:  groupID,
			Topic:    topic,
			MinBytes: 1,
			MaxBytes: 10e6,
			MaxWait:  2 * time.Second,
			Dialer:   &kafka.Dialer{Timeout: initTimeout, DualStack: true, TLS: tlsConfig},
		})
	}
	return &Store{writer: writer, reader: reader, topic: topic, mode: mode}, nil
}

func (s *Store) Close() error {
	if s == nil || s.writer == nil {
		return nil
	}
	errW := s.writer.Close()
	if s.reader != nil {
		if errR := s.reader.Close(); errW == nil {
			errW = errR
		}
	}
	return errW
}

func (s *Store) Snapshot() Snapshot {
	out := Snapshot{}
	if s == nil || s.writer == nil {
		return out
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	out.Enabled = true
	out.Mode = s.mode
	out.Topic = s.topic
	out.TotalWrites = s.totalWrites
	out.TotalWriteFailures = s.totalWriteFailures
	out.LastErrorType = strings.TrimSpace(s.lastErrorType)
	if !s.lastWriteAt.IsZero() {
		at := s.lastWriteAt.UTC()
		out.LastWriteAt = &at
	}
	return out
}

func (s *Store) MirrorObservation(ctx context.Context, o pgstore.Observation) error {
	return s.EnqueueObservation(ctx, o)
}

func (s *Store) EnqueueObservation(ctx context.Context, o pgstore.Observation) error {
	if s == nil || s.writer == nil {
		return errors.New("kafka_front_not_configured")
	}
	if o.ObservedAt.IsZero() {
		o.ObservedAt = time.Now().UTC()
	}
	wire := map[string]any{
		"observed_at": o.ObservedAt.UTC().Format(time.RFC3339Nano),
		"severity":    strings.TrimSpace(o.Severity),
		"source":      strings.TrimSpace(o.Source),
		"summary":     strings.TrimSpace(o.Summary),
		"details":     rawJSON(o.Details),
		"object_type": derefTrim(o.ObjectType),
		"object_id":   derefTrim(o.ObjectID),
		"tags":        append([]string(nil), o.Tags...),
	}
	body, _ := json.Marshal(wire)
	actx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	err := s.writer.WriteMessages(actx, kafka.Message{
		Key:   []byte(observationKey(o)),
		Value: body,
		Time:  o.ObservedAt.UTC(),
	})
	if err != nil {
		s.recordFailure(classifyKafkaError(err))
		return err
	}
	s.recordSuccess()
	return nil
}

func (s *Store) MirrorReport(context.Context, int64, *int64, string, *string, []byte) error {
	return nil
}

func (s *Store) MirrorCheckRunStart(context.Context, pgstore.CheckRun, []byte) error {
	return nil
}

func (s *Store) MirrorCheckRunFinish(context.Context, int64, *bool, string, *string) error {
	return nil
}

func (s *Store) MirrorActionRunCreate(context.Context, int64, *string, *string, string, []byte) error {
	return nil
}

func (s *Store) MirrorActionRunUpdate(context.Context, int64, pgstore.ActionRunUpdate) error {
	return nil
}

func (s *Store) MirrorPRRunCreate(context.Context, int64, pgstore.CreatePRRunParams) error {
	return nil
}

func (s *Store) MirrorPRRunUpdate(context.Context, pgstore.UpdatePRRunResultParams) error {
	return nil
}

func writeMode() string {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_KAFKA_WRITE_MODE")))
	switch raw {
	case "front", "front_prefer", "prefer":
		return "front_prefer"
	case "mirror", "mirror_only":
		return "mirror_only"
	default:
		return "off"
	}
}

func parseBootstrap(raw string) []string {
	out := []string{}
	seen := map[string]struct{}{}
	for _, item := range strings.Split(strings.TrimSpace(raw), ",") {
		host := strings.TrimSpace(item)
		if host == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(host); err != nil {
			continue
		}
		if _, ok := seen[host]; ok {
			continue
		}
		seen[host] = struct{}{}
		out = append(out, host)
	}
	return out
}

func buildTLSConfig() (*tls.Config, error) {
	caPEM := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_KAFKA_CA_PEM"))
	certPEM := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_KAFKA_CLIENT_CERT_PEM"))
	keyPEM := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_KAFKA_CLIENT_KEY_PEM"))
	if caPEM == "" || certPEM == "" || keyPEM == "" {
		return nil, errors.New("kafka_tls_material_missing")
	}
	pair, err := tls.X509KeyPair([]byte(certPEM), []byte(keyPEM))
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(caPEM)) {
		return nil, errors.New("kafka_ca_invalid")
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		RootCAs:      pool,
		Certificates: []tls.Certificate{pair},
	}, nil
}

func envBool(name string, fallback bool) bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	if raw == "" {
		return fallback
	}
	switch raw {
	case "1", "true", "yes", "y", "on":
		return true
	case "0", "false", "no", "n", "off":
		return false
	default:
		return fallback
	}
}

func ensureTopic(ctx context.Context, brokers []string, tlsConfig *tls.Config, topic string) error {
	if len(brokers) == 0 || strings.TrimSpace(topic) == "" {
		return errors.New("kafka_topic_not_configured")
	}
	actx, cancel := context.WithTimeout(ctx, initTimeout)
	defer cancel()
	dialer := &kafka.Dialer{Timeout: initTimeout, DualStack: true, TLS: tlsConfig}
	conn, err := dialer.DialContext(actx, "tcp", brokers[0])
	if err != nil {
		return err
	}
	defer conn.Close()
	controller, err := conn.Controller()
	if err != nil {
		return err
	}
	controllerAddr := net.JoinHostPort(controller.Host, strconv.Itoa(controller.Port))
	ctrlConn, err := dialer.DialContext(actx, "tcp", controllerAddr)
	if err != nil {
		return err
	}
	defer ctrlConn.Close()
	err = ctrlConn.CreateTopics(kafka.TopicConfig{
		Topic:             topic,
		NumPartitions:     defaultPartitions,
		ReplicationFactor: defaultReplicaFact,
	})
	if err != nil {
		lower := strings.ToLower(strings.TrimSpace(err.Error()))
		if strings.Contains(lower, "already exists") {
			return nil
		}
		return err
	}
	return nil
}

func (s *Store) ReadObservation(ctx context.Context) (*ObservationEnvelope, bool, error) {
	if s == nil || s.reader == nil {
		return nil, false, errors.New("kafka_front_reader_not_configured")
	}
	msg, err := s.reader.FetchMessage(ctx)
	if err != nil {
		return nil, false, err
	}
	var wire struct {
		ObservedAt string          `json:"observed_at"`
		Severity   string          `json:"severity"`
		Source     string          `json:"source"`
		Summary    string          `json:"summary"`
		Details    json.RawMessage `json:"details,omitempty"`
		ObjectType string          `json:"object_type,omitempty"`
		ObjectID   string          `json:"object_id,omitempty"`
		Tags       []string        `json:"tags,omitempty"`
	}
	if err := json.Unmarshal(msg.Value, &wire); err != nil {
		return nil, false, err
	}
	at := time.Now().UTC()
	if strings.TrimSpace(wire.ObservedAt) != "" {
		if parsed, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(wire.ObservedAt)); err == nil {
			at = parsed.UTC()
		}
	}
	o := pgstore.Observation{
		ObservedAt: at,
		Severity:   strings.TrimSpace(wire.Severity),
		Source:     strings.TrimSpace(wire.Source),
		Summary:    strings.TrimSpace(wire.Summary),
		Details:    append([]byte(nil), wire.Details...),
		Tags:       append([]string(nil), wire.Tags...),
	}
	if v := strings.TrimSpace(wire.ObjectType); v != "" {
		o.ObjectType = &v
	}
	if v := strings.TrimSpace(wire.ObjectID); v != "" {
		o.ObjectID = &v
	}
	return &ObservationEnvelope{Observation: o, msg: msg}, true, nil
}

func (s *Store) CommitObservation(ctx context.Context, env *ObservationEnvelope) error {
	if s == nil || s.reader == nil {
		return errors.New("kafka_front_reader_not_configured")
	}
	if env == nil {
		return errors.New("kafka_front_message_missing")
	}
	return s.reader.CommitMessages(ctx, env.msg)
}

func (s *Store) recordSuccess() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.totalWrites++
	s.lastWriteAt = time.Now().UTC()
	s.lastErrorType = ""
}

func (s *Store) recordFailure(errType string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.totalWriteFailures++
	s.lastErrorType = strings.TrimSpace(errType)
}

func classifyKafkaError(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.ToLower(strings.TrimSpace(err.Error()))
	switch {
	case strings.Contains(msg, "tls"):
		return "tls_failed"
	case strings.Contains(msg, "timeout"), strings.Contains(msg, "deadline exceeded"), strings.Contains(msg, "i/o timeout"):
		return "timeout"
	case strings.Contains(msg, "unknown topic"), strings.Contains(msg, "unknown_topic_or_partition"):
		return "unknown_topic"
	default:
		return "kafka_write_failed"
	}
}

func observationKey(o pgstore.Observation) string {
	observedAt := time.Time{}
	if !o.ObservedAt.IsZero() {
		observedAt = o.ObservedAt.UTC()
	}
	sum := strings.Join([]string{
		observedAt.Format(time.RFC3339Nano),
		strings.TrimSpace(o.Severity),
		strings.TrimSpace(o.Source),
		strings.TrimSpace(o.Summary),
		string(o.Details),
		derefTrim(o.ObjectType),
		derefTrim(o.ObjectID),
		strings.Join(o.Tags, "\x1f"),
	}, "\x1e")
	hash := sha256.Sum256([]byte(sum))
	return hex.EncodeToString(hash[:])
}

func derefTrim(v *string) string {
	if v == nil {
		return ""
	}
	return strings.TrimSpace(*v)
}

func rawJSON(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return json.RawMessage(b)
}
