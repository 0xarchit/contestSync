package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"strings"
	stdSync "sync"
	"time"

	"github.com/0xarchit/contestsync/config"
	"github.com/0xarchit/contestsync/internal/extractor"
	"github.com/0xarchit/contestsync/internal/observability"
	"github.com/0xarchit/contestsync/internal/sync"
	"github.com/0xarchit/contestsync/models"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const (
	QueueExtraction    = "extraction-tasks"
	QueueSync          = "sync-tasks"
	QueueExtractionDLQ = "extraction-tasks-dlq"
	QueueSyncDLQ       = "sync-tasks-dlq"

	maxDeliveryRetries = 2
	extractionLockTTL  = 15 * time.Minute
	settleGracePeriod  = 30 * time.Second
)

// errPlatformBusy signals that another process already owns the extraction for
// this platform. It is not retryable: the work is already being done.
var errPlatformBusy = errors.New("extraction already running for platform")

// releaseLockScript deletes a lock only when the caller still owns it, so an
// expired lock re-acquired by another worker is never released by mistake.
var releaseLockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)

type ExtractionTask struct {
	Platform   string `json:"platform"`
	RetryCount int    `json:"retry_count,omitempty"`
}

type SyncTask struct {
	UserID     int `json:"user_id"`
	RetryCount int `json:"retry_count,omitempty"`
}

type Queue struct {
	cfg             *config.Config
	AMQPConn        *amqp.Connection
	AMQPChannel     *amqp.Channel
	DB              *pgxpool.Pool
	Syncer          *sync.Syncer
	OTel            *observability.OTelMetrics
	useInMemory     bool
	amqpConfigured  bool
	isClosed        bool
	extractionCh    chan string
	syncCh          chan int
	wg              stdSync.WaitGroup
	mu              stdSync.RWMutex
	connMu          stdSync.Mutex
	publishMu       stdSync.Mutex
	drainMu         stdSync.Mutex
	draining        bool
	extracting      stdSync.Map
	OnTelegramEvent func(event, details string)
}

func New(cfg *config.Config, db *pgxpool.Pool, syncer *sync.Syncer) (*Queue, error) {
	q := &Queue{
		cfg:          cfg,
		DB:           db,
		Syncer:       syncer,
		extractionCh: make(chan string, 100),
		syncCh:       make(chan int, 1000),
	}

	if cfg.AMQPURL == "" {
		slog.Info("AMQP URL not configured; running in-memory queue")
		q.useInMemory = true
		q.amqpConfigured = false
		return q, nil
	}

	q.amqpConfigured = true
	if err := q.connectAMQP(); err != nil {
		slog.Error("failed initial connection to AMQP broker, falling back to in-memory queue while retrying in background", "error", err)
		q.useInMemory = true
		return q, nil
	}

	return q, nil
}

func (q *Queue) connectAMQP() error {
	q.connMu.Lock()
	defer q.connMu.Unlock()

	q.mu.RLock()
	if q.isClosed {
		q.mu.RUnlock()
		return fmt.Errorf("queue is closed")
	}
	if q.AMQPConn != nil && !q.AMQPConn.IsClosed() && q.AMQPChannel != nil && !q.AMQPChannel.IsClosed() {
		q.mu.RUnlock()
		return nil
	}
	q.mu.RUnlock()

	amqpCfg := amqp.Config{
		Heartbeat: 10 * time.Second,
		Locale:    "en_US",
	}

	conn, err := amqp.DialConfig(q.cfg.AMQPURL, amqpCfg)
	if err != nil {
		return fmt.Errorf("failed to dial AMQP broker: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return fmt.Errorf("failed to open AMQP channel: %w", err)
	}

	for _, queueName := range []string{QueueExtraction, QueueSync, QueueExtractionDLQ, QueueSyncDLQ} {
		if _, err := ch.QueueDeclare(queueName, true, false, false, false, nil); err != nil {
			_ = ch.Close()
			_ = conn.Close()
			return fmt.Errorf("failed to declare queue %s: %w", queueName, err)
		}
	}

	// Publisher confirms: without them a broker restart can silently drop a
	// "persistent" message even though the publish call returned nil.
	if err := ch.Confirm(false); err != nil {
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("failed to enable publisher confirms: %w", err)
	}

	q.mu.Lock()
	if q.isClosed {
		q.mu.Unlock()
		_ = ch.Close()
		_ = conn.Close()
		return fmt.Errorf("queue was closed during connection setup")
	}

	oldCh := q.AMQPChannel
	oldConn := q.AMQPConn
	q.AMQPConn = conn
	q.AMQPChannel = ch
	q.useInMemory = false
	q.mu.Unlock()

	// Serialize with publishers before tearing down the old channel.
	q.publishMu.Lock()
	if oldCh != nil {
		_ = oldCh.Close()
	}
	q.publishMu.Unlock()
	if oldConn != nil {
		_ = oldConn.Close()
	}

	slog.Info("successfully connected to AMQP broker")
	return nil
}

func (q *Queue) Health(ctx context.Context) error {
	if !q.amqpConfigured {
		return nil
	}
	q.mu.RLock()
	defer q.mu.RUnlock()
	if q.useInMemory || q.AMQPConn == nil || q.AMQPConn.IsClosed() || q.AMQPChannel == nil || q.AMQPChannel.IsClosed() {
		return fmt.Errorf("AMQP broker is disconnected or degraded")
	}
	return nil
}

func (q *Queue) useInMemoryQueue() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.useInMemory || q.AMQPChannel == nil || q.AMQPConn == nil || q.AMQPConn.IsClosed()
}

func (q *Queue) isClosedQueue() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.isClosed
}

// publish sends a persistent message on the shared publish channel and waits
// for the broker confirm. The channel is shared, so publishing is serialized.
func (q *Queue) publish(ctx context.Context, queueName string, body []byte) error {
	q.publishMu.Lock()
	defer q.publishMu.Unlock()

	q.mu.RLock()
	ch := q.AMQPChannel
	q.mu.RUnlock()
	if ch == nil || ch.IsClosed() {
		return fmt.Errorf("AMQP channel is unavailable")
	}

	dc, err := ch.PublishWithDeferredConfirmWithContext(ctx, "", queueName, false, false, amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		Body:         body,
	})
	if err != nil {
		return err
	}
	if dc == nil {
		return nil
	}

	waitCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	acked, err := dc.WaitContext(waitCtx)
	if err != nil {
		return fmt.Errorf("waiting for publisher confirm: %w", err)
	}
	if !acked {
		return fmt.Errorf("broker rejected published message")
	}
	return nil
}

func pushExtraction(ch chan string, platform string, ctx context.Context) error {
	select {
	case ch <- platform:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return fmt.Errorf("in-memory extraction queue is full")
	}
}

func pushSync(ch chan int, userID int, ctx context.Context) error {
	select {
	case ch <- userID:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return fmt.Errorf("in-memory sync queue is full")
	}
}

func (q *Queue) PublishExtractionTask(ctx context.Context, platform string) error {
	if q.isClosedQueue() {
		return fmt.Errorf("queue is closed")
	}
	if q.useInMemoryQueue() {
		return pushExtraction(q.extractionCh, platform, ctx)
	}

	task := ExtractionTask{Platform: platform}
	val, err := json.Marshal(task)
	if err != nil {
		return err
	}
	if err := q.publish(ctx, QueueExtraction, val); err != nil {
		// Degraded broker: keep the task in-process instead of losing it. The
		// in-memory consumers are always running.
		slog.Warn("failed to publish extraction task to AMQP; buffering in-process", "platform", platform, "error", err)
		return pushExtraction(q.extractionCh, platform, ctx)
	}
	return nil
}

func (q *Queue) PublishSyncTask(ctx context.Context, userID int) error {
	if q.isClosedQueue() {
		return fmt.Errorf("queue is closed")
	}
	if q.useInMemoryQueue() {
		return pushSync(q.syncCh, userID, ctx)
	}

	task := SyncTask{UserID: userID}
	val, err := json.Marshal(task)
	if err != nil {
		return err
	}
	if err := q.publish(ctx, QueueSync, val); err != nil {
		slog.Warn("failed to publish sync task to AMQP; buffering in-process", "user_id", userID, "error", err)
		return pushSync(q.syncCh, userID, ctx)
	}
	return nil
}

func (q *Queue) InvalidateContestsCache(ctx context.Context, platform string) error {
	if q.Syncer != nil && q.Syncer.Valkey != nil {
		cacheKey := models.ContestsCacheKey(platform)
		return q.Syncer.Valkey.Del(ctx, cacheKey).Err()
	}
	return nil
}

func (q *Queue) StartConsumers(ctx context.Context, cfg *config.Config) {
	// The process-local fallback channels must always be drained: publishes
	// land there whenever AMQP is unconfigured or temporarily disconnected,
	// and without consumers those tasks would be stranded forever.
	go q.consumeExtractionInMemory(ctx)
	go q.consumeSyncInMemory(ctx)

	if q.amqpConfigured {
		go q.runSelfHealingExtractionConsumer(ctx)
		go q.runSelfHealingSyncConsumer(ctx)
	}
}

func (q *Queue) runSelfHealingExtractionConsumer(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		q.mu.RLock()
		conn := q.AMQPConn
		closed := q.isClosed
		q.mu.RUnlock()

		if closed {
			return
		}

		if conn == nil || conn.IsClosed() {
			slog.Warn("AMQP connection closed, attempting reconnect before extraction consumer restart...")
			if err := q.reconnectWithBackoff(ctx); err != nil {
				return
			}
			q.mu.RLock()
			conn = q.AMQPConn
			q.mu.RUnlock()
		}

		if conn == nil || conn.IsClosed() {
			time.Sleep(2 * time.Second)
			continue
		}

		ch, err := conn.Channel()
		if err != nil {
			slog.Warn("failed to open dedicated channel for extraction consumer, reconnecting...", "error", err)
			_ = q.reconnectWithBackoff(ctx)
			time.Sleep(1 * time.Second)
			continue
		}

		if err := ch.Qos(3, 0, false); err != nil {
			slog.Warn("failed to set Qos for extraction consumer, reconnecting...", "error", err)
			_ = ch.Close()
			_ = q.reconnectWithBackoff(ctx)
			time.Sleep(1 * time.Second)
			continue
		}

		tag := "extraction-consumer-" + uuid.NewString()[:8]
		msgs, err := ch.Consume(QueueExtraction, tag, false, false, false, false, nil)
		if err != nil {
			slog.Warn("failed to start AMQP extraction consumer, reconnecting...", "error", err)
			_ = ch.Close()
			_ = q.reconnectWithBackoff(ctx)
			time.Sleep(1 * time.Second)
			continue
		}

		slog.Info("started AMQP extraction consumer", "tag", tag)
		q.consumeDeliveries(ctx, ch, msgs, tag, 3, QueueExtraction, QueueExtractionDLQ, func(body []byte) (consumedTask, error) {
			var t ExtractionTask
			if err := json.Unmarshal(body, &t); err != nil {
				return consumedTask{}, err
			}
			return consumedTask{
				retryCount: t.RetryCount,
				buildRetry: func(retry int) ([]byte, error) {
					t.RetryCount = retry
					return json.Marshal(t)
				},
				run: func(taskCtx context.Context) error {
					return q.handleExtraction(taskCtx, t.Platform)
				},
			}, nil
		})

		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (q *Queue) runSelfHealingSyncConsumer(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		q.mu.RLock()
		conn := q.AMQPConn
		closed := q.isClosed
		q.mu.RUnlock()

		if closed {
			return
		}

		if conn == nil || conn.IsClosed() {
			slog.Warn("AMQP connection closed, attempting reconnect before sync consumer restart...")
			if err := q.reconnectWithBackoff(ctx); err != nil {
				return
			}
			q.mu.RLock()
			conn = q.AMQPConn
			q.mu.RUnlock()
		}

		if conn == nil || conn.IsClosed() {
			time.Sleep(2 * time.Second)
			continue
		}

		ch, err := conn.Channel()
		if err != nil {
			slog.Warn("failed to open dedicated channel for sync consumer, reconnecting...", "error", err)
			_ = q.reconnectWithBackoff(ctx)
			time.Sleep(1 * time.Second)
			continue
		}

		if err := ch.Qos(10, 0, false); err != nil {
			slog.Warn("failed to set Qos for sync consumer, reconnecting...", "error", err)
			_ = ch.Close()
			_ = q.reconnectWithBackoff(ctx)
			time.Sleep(1 * time.Second)
			continue
		}

		tag := "sync-consumer-" + uuid.NewString()[:8]
		msgs, err := ch.Consume(QueueSync, tag, false, false, false, false, nil)
		if err != nil {
			slog.Warn("failed to start AMQP sync consumer, reconnecting...", "error", err)
			_ = ch.Close()
			_ = q.reconnectWithBackoff(ctx)
			time.Sleep(1 * time.Second)
			continue
		}

		slog.Info("started AMQP sync consumer", "tag", tag)
		q.consumeDeliveries(ctx, ch, msgs, tag, 10, QueueSync, QueueSyncDLQ, func(body []byte) (consumedTask, error) {
			var t SyncTask
			if err := json.Unmarshal(body, &t); err != nil {
				return consumedTask{}, err
			}
			return consumedTask{
				retryCount: t.RetryCount,
				buildRetry: func(retry int) ([]byte, error) {
					t.RetryCount = retry
					return json.Marshal(t)
				},
				run: func(taskCtx context.Context) error {
					if q.Syncer == nil {
						return fmt.Errorf("syncer is not configured")
					}
					return q.Syncer.SyncUser(taskCtx, t.UserID)
				},
			}, nil
		})

		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

type consumedTask struct {
	retryCount int
	buildRetry func(retry int) ([]byte, error)
	run        func(ctx context.Context) error
}

// consumeDeliveries owns one consumer session: it dispatches deliveries to
// handler goroutines, and on shutdown stops new deliveries, waits for the
// in-flight ones to settle (so their acks reach the broker) and only then
// closes the channel. Closing first would requeue work that is still running.
func (q *Queue) consumeDeliveries(
	ctx context.Context,
	ch *amqp.Channel,
	msgs <-chan amqp.Delivery,
	tag string,
	concurrency int,
	queueName, dlqName string,
	decode func([]byte) (consumedTask, error),
) {
	// Task context is intentionally decoupled from the shutdown signal so
	// in-flight work can finish and ack during graceful shutdown; it is still
	// bounded by each task's own timeouts.
	taskCtx := context.WithoutCancel(ctx)
	sem := make(chan struct{}, concurrency)
	var inflight stdSync.WaitGroup
	active := true

	for active {
		select {
		case msg, ok := <-msgs:
			if !ok {
				slog.Warn("AMQP consumer channel closed, restarting consumer...", "queue", queueName)
				active = false
				continue
			}

			task, err := decode(msg.Body)
			if err != nil {
				slog.Error("failed to decode task payload", "queue", queueName, "error", err)
				q.deadLetter(taskCtx, dlqName, msg.Body)
				if nackErr := msg.Nack(false, false); nackErr != nil {
					slog.Error("failed to nack invalid task payload", "queue", queueName, "error", nackErr)
				}
				continue
			}

			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				active = false
				continue
			}

			if !q.trackTask() {
				<-sem
				if nackErr := msg.Nack(false, true); nackErr != nil {
					slog.Error("failed to requeue delivery during drain", "queue", queueName, "error", nackErr)
				}
				// Stop consuming: the queue is draining and further deliveries
				// would only be requeued in a tight loop.
				active = false
				continue
			}

			inflight.Add(1)
			go func(d amqp.Delivery, t consumedTask) {
				defer inflight.Done()
				defer q.wg.Done()
				defer func() { <-sem }()
				defer func() {
					if rec := recover(); rec != nil {
						slog.Error("panic while handling task", "queue", queueName, "panic", rec, "stack", string(debug.Stack()))
						if nackErr := d.Nack(false, false); nackErr != nil {
							slog.Error("failed to nack after panic", "queue", queueName, "error", nackErr)
						}
					}
				}()

				taskErr := t.run(taskCtx)
				q.settleDelivery(taskCtx, d, queueName, dlqName, t.retryCount, taskErr, t.buildRetry)
			}(msg, task)

		case <-ctx.Done():
			active = false
		}
	}

	if ctx.Err() != nil {
		if err := ch.Cancel(tag, false); err != nil {
			slog.Debug("failed to cancel consumer before shutdown", "queue", queueName, "error", err)
		}
	}
	if !waitTimeout(&inflight, settleGracePeriod) {
		slog.Warn("timed out waiting for in-flight tasks to settle before closing consumer channel", "queue", queueName)
	}
	if err := ch.Close(); err != nil {
		slog.Debug("failed to close consumer channel", "queue", queueName, "error", err)
	}
}

// settleDelivery acks, retries with backoff, or dead-letters a delivery.
func (q *Queue) settleDelivery(
	ctx context.Context,
	d amqp.Delivery,
	queueName, dlqName string,
	retryCount int,
	taskErr error,
	buildRetry func(int) ([]byte, error),
) {
	if taskErr == nil {
		if err := d.Ack(false); err != nil {
			slog.Error("failed to ack delivery", "queue", queueName, "error", err)
		}
		return
	}

	// Equivalent work is already running elsewhere: this is not a failure.
	if errors.Is(taskErr, errPlatformBusy) || errors.Is(taskErr, sync.ErrAlreadySyncing) {
		slog.Info("task skipped because an equivalent task is already running", "queue", queueName, "reason", taskErr)
		if err := d.Ack(false); err != nil {
			slog.Error("failed to ack skipped delivery", "queue", queueName, "error", err)
		}
		return
	}

	if retryCount >= maxDeliveryRetries {
		slog.Warn("task exhausted all retries, dead-lettering", "queue", queueName, "retry_count", retryCount, "error", taskErr)
		q.deadLetter(ctx, dlqName, d.Body)
		if err := d.Ack(false); err != nil {
			slog.Error("failed to ack exhausted delivery", "queue", queueName, "error", err)
		}
		return
	}

	// Exponential backoff instead of an immediate republish, which used to
	// ping-pong a failing task between workers in milliseconds.
	backoff := time.Duration(1<<uint(retryCount)) * 2 * time.Second
	select {
	case <-time.After(backoff):
	case <-ctx.Done():
		if err := d.Nack(false, true); err != nil {
			slog.Error("failed to requeue delivery on shutdown", "queue", queueName, "error", err)
		}
		return
	}

	body, err := buildRetry(retryCount + 1)
	if err != nil {
		slog.Error("failed to marshal retry task", "queue", queueName, "error", err)
		q.deadLetter(ctx, dlqName, d.Body)
		if ackErr := d.Ack(false); ackErr != nil {
			slog.Error("failed to ack un-marshalable retry task", "queue", queueName, "error", ackErr)
		}
		return
	}

	if err := q.publish(ctx, queueName, body); err != nil {
		slog.Error("failed to republish retry task", "queue", queueName, "error", err)
		if nackErr := d.Nack(false, true); nackErr != nil {
			slog.Error("failed to requeue retry task", "queue", queueName, "error", nackErr)
		}
		return
	}
	if err := d.Ack(false); err != nil {
		slog.Error("failed to ack retried delivery", "queue", queueName, "error", err)
	}
}

func (q *Queue) deadLetter(ctx context.Context, dlqName string, body []byte) {
	if dlqName == "" {
		return
	}
	if err := q.publish(ctx, dlqName, body); err != nil {
		slog.Error("failed to publish dead-lettered task", "dlq", dlqName, "error", err)
	}
}

func waitTimeout(wg *stdSync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (q *Queue) reconnectWithBackoff(ctx context.Context) error {
	backoff := 1 * time.Second
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		q.mu.RLock()
		if q.isClosed {
			q.mu.RUnlock()
			return fmt.Errorf("queue is closed")
		}
		if q.AMQPConn != nil && !q.AMQPConn.IsClosed() && q.AMQPChannel != nil && !q.AMQPChannel.IsClosed() {
			q.mu.RUnlock()
			return nil
		}
		q.mu.RUnlock()

		slog.Info("attempting to reconnect to AMQP broker...", "backoff", backoff)
		if err := q.connectAMQP(); err == nil {
			slog.Info("reconnection to AMQP broker successful")
			return nil
		} else {
			slog.Warn("AMQP reconnection attempt failed", "error", err)
		}

		jitter := time.Duration(float64(backoff) * (0.8 + 0.4*float64(time.Now().UnixNano()%1000)/1000.0))
		select {
		case <-time.After(jitter):
		case <-ctx.Done():
			return ctx.Err()
		}

		backoff *= 2
		if backoff > 30*time.Second {
			backoff = 30 * time.Second
		}
	}
}

func (q *Queue) consumeExtractionInMemory(ctx context.Context) {
	slog.Info("started in-memory extraction consumer")
	sem := make(chan struct{}, 3)
	for {
		select {
		case platform := <-q.extractionCh:
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			if !q.trackTask() {
				<-sem
				continue
			}
			go func(plat string) {
				defer q.wg.Done()
				defer func() { <-sem }()
				defer func() {
					if rec := recover(); rec != nil {
						slog.Error("panic in in-memory extraction consumer", "panic", rec, "stack", string(debug.Stack()))
					}
				}()
				if err := q.handleExtraction(context.WithoutCancel(ctx), plat); err != nil {
					slog.Error("extraction failed in in-memory consumer", "platform", plat, "error", err)
				}
			}(platform)
		case <-ctx.Done():
			return
		}
	}
}

func (q *Queue) consumeSyncInMemory(ctx context.Context) {
	slog.Info("started in-memory sync consumer")
	sem := make(chan struct{}, 10)
	for {
		select {
		case userID := <-q.syncCh:
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				return
			}
			if !q.trackTask() {
				<-sem
				continue
			}
			go func(uid int) {
				defer q.wg.Done()
				defer func() { <-sem }()
				defer func() {
					if rec := recover(); rec != nil {
						slog.Error("panic in in-memory sync consumer", "panic", rec, "stack", string(debug.Stack()))
					}
				}()
				if q.Syncer == nil {
					slog.Error("syncer is not configured; dropping in-memory sync task", "user_id", uid)
					return
				}
				if err := q.Syncer.SyncUser(context.WithoutCancel(ctx), uid); err != nil {
					slog.Error("sync failed in in-memory consumer", "user_id", uid, "error", err)
				}
			}(userID)
		case <-ctx.Done():
			return
		}
	}
}

// trackTask registers an in-flight task unless the queue is draining. It
// closes the Add/Wait race that a bare WaitGroup has at shutdown.
func (q *Queue) trackTask() bool {
	q.drainMu.Lock()
	defer q.drainMu.Unlock()
	if q.draining {
		return false
	}
	q.wg.Add(1)
	return true
}

func (q *Queue) Drain() {
	q.drainMu.Lock()
	q.draining = true
	q.drainMu.Unlock()
	q.wg.Wait()
}

// DrainContext waits for in-flight tasks up to the context deadline.
func (q *Queue) DrainContext(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		q.Drain()
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		slog.Warn("timed out waiting for in-flight queue tasks to drain")
	}
}

func (q *Queue) handleExtraction(ctx context.Context, platform string) error {
	fetcher, ok := extractor.Fetchers[platform]
	if !ok {
		slog.Error("unknown platform in extraction task", "platform", platform)
		return fmt.Errorf("unknown platform: %s", platform)
	}

	release, acquired := q.acquireExtractionLock(ctx, platform)
	if !acquired {
		return errPlatformBusy
	}
	defer release()

	slog.Info("processing extraction task", "platform", platform)
	contests, err := fetcher(ctx)
	if err != nil {
		slog.Error("failed to fetch contests in consumer", "platform", platform, "error", err)
		return err
	}

	if len(contests) == 0 {
		slog.Info("scraper returned 0 upcoming contests, leaving existing database records intact", "platform", platform)
		return nil
	}

	newIDs := make([]string, 0, len(contests))
	for _, c := range contests {
		newIDs = append(newIDs, c.ID)
	}

	_, err = q.DB.Exec(ctx, "DELETE FROM contests WHERE platform = $1 AND start_time > NOW() AND id != ALL($2)", platform, newIDs)
	if err != nil {
		slog.Error("failed to prune obsolete upcoming contests in consumer", "platform", platform, "error", err)
	}

	batch := &pgx.Batch{}
	for _, c := range contests {
		batch.Queue(`
			INSERT INTO contests (id, name, url, start_time, end_time, duration, platform)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (id) DO UPDATE SET
				name = $2, url = $3, start_time = $4, end_time = $5, duration = $6, updated_at = NOW()
		`, c.ID, c.Name, c.URL, time.Unix(c.StartTime, 0), time.Unix(c.EndTime, 0), c.Duration, c.Platform)
	}

	br := q.DB.SendBatch(ctx, batch)
	defer br.Close()

	for range contests {
		if _, err := br.Exec(); err != nil {
			slog.Error("failed to save batch contest in consumer", "error", err)
			return err
		}
	}

	if err := q.InvalidateContestsCache(ctx, platform); err != nil {
		slog.Error("failed to invalidate contests cache", "platform", platform, "error", err)
	}

	if q.OTel != nil && q.OTel.ExtractionCounter != nil && len(contests) > 0 {
		q.OTel.ExtractionCounter.Add(ctx, int64(len(contests)), metric.WithAttributes(attribute.String("platform", platform)))
	}

	q.logDatabaseContestsTelemetry(ctx)
	return nil
}

// acquireExtractionLock guarantees a platform is scraped and written by one
// process at a time. Without it, overlapping cron/boot/admin triggers race the
// prune statement against each other's upserts.
func (q *Queue) acquireExtractionLock(ctx context.Context, platform string) (func(), bool) {
	if q.Syncer != nil && q.Syncer.Valkey != nil {
		key := models.ExtractionLockKey(platform)
		owner := uuid.NewString()
		ok, err := q.Syncer.Valkey.SetNX(ctx, key, owner, extractionLockTTL).Result()
		if err != nil {
			slog.Error("failed to acquire extraction lock; continuing without distributed lock", "platform", platform, "error", err)
			return func() {}, true
		}
		if !ok {
			return nil, false
		}
		return func() {
			releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := releaseLockScript.Run(releaseCtx, q.Syncer.Valkey, []string{key}, owner).Err(); err != nil {
				slog.Error("failed to release extraction lock", "platform", platform, "error", err)
			}
		}, true
	}

	if _, loaded := q.extracting.LoadOrStore(platform, struct{}{}); loaded {
		return nil, false
	}
	return func() { q.extracting.Delete(platform) }, true
}

func (q *Queue) logDatabaseContestsTelemetry(ctx context.Context) {
	rows, err := q.DB.Query(ctx, "SELECT platform, COUNT(*) FROM contests WHERE start_time > NOW() GROUP BY platform")
	if err != nil {
		slog.Error("failed to query contest counts telemetry", "error", err)
		return
	}
	defer rows.Close()

	var platformCounts []any
	var summaryText strings.Builder
	totalContests := 0
	for rows.Next() {
		var plat string
		var count int
		if err := rows.Scan(&plat, &count); err == nil {
			platformCounts = append(platformCounts, plat, count)
			fmt.Fprintf(&summaryText, "• <b>%s</b>: %d contest(s)\n", plat, count)
			totalContests += count
		}
	}
	if err := rows.Err(); err != nil {
		slog.Error("error iterating contest counts telemetry rows", "error", err)
		return
	}
	slog.Info("database contest metrics updated", platformCounts...)

	if q.OnTelegramEvent != nil && totalContests > 0 {
		msg := fmt.Sprintf("📊 <b>[CONTEST EXTRACTION METRICS]</b>\n\nTotal Upcoming Contests: <b>%d</b>\n\n%s", totalContests, summaryText.String())
		q.OnTelegramEvent("CONTEST_EXTRACTION_SUCCESS", msg)
	}
}

func (q *Queue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.isClosed = true
	if q.AMQPChannel != nil {
		_ = q.AMQPChannel.Close()
		q.AMQPChannel = nil
	}
	if q.AMQPConn != nil {
		err := q.AMQPConn.Close()
		q.AMQPConn = nil
		return err
	}
	return nil
}
