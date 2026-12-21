package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/0xarchit/contestsync/internal/extractor"
	"github.com/0xarchit/contestsync/internal/queue"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"github.com/robfig/cron/v3"
)

type Scheduler struct {
	ReadDB  *pgxpool.Pool
	WriteDB *pgxpool.Pool
	Cron    *cron.Cron
	Queue   *queue.Queue
	Valkey  *redis.Client
	OnEvent func(event, details string)
}

var releaseCronLockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)

func New(readDB *pgxpool.Pool, writeDB *pgxpool.Pool, q *queue.Queue, valkey *redis.Client) *Scheduler {
	return &Scheduler{
		ReadDB:  readDB,
		WriteDB: writeDB,
		Cron:    cron.New(),
		Queue:   q,
		Valkey:  valkey,
	}
}

func (s *Scheduler) Start() {
	jobs := []struct {
		name string
		spec string
		ttl  time.Duration
		fn   func(context.Context)
	}{
		{"contest-extraction", "@every 30m", 10 * time.Minute, s.RunExtraction},
		{"sync-all-users", "@daily", 30 * time.Minute, s.SyncAllUsers},
		{"prune-old-data", "@daily", 30 * time.Minute, s.PruneOldData},
		{"cleanup-oauth-states", "@every 15m", 5 * time.Minute, s.CleanupOAuthStates},
	}
	for _, job := range jobs {
		job := job
		if _, err := s.Cron.AddFunc(job.spec, func() {
			s.runIfLeader(context.Background(), job.name, job.ttl, job.fn)
		}); err != nil {
			slog.Error("failed to register cron job", "job", job.name, "schedule", job.spec, "error", err)
		}
	}
	s.Cron.Start()

	go s.runIfLeader(context.Background(), "contest-extraction", 10*time.Minute, s.RunExtraction)
}

// runIfLeader executes fn only if this instance wins the distributed lock for
// the job. Without it every server replica would enqueue a full duplicate task
// set on each cron tick.
func (s *Scheduler) runIfLeader(ctx context.Context, job string, ttl time.Duration, fn func(context.Context)) {
	if s.Valkey == nil {
		fn(ctx)
		return
	}

	key := "lock:cron:" + job
	owner := uuid.NewString()
	ok, err := s.Valkey.SetNX(ctx, key, owner, ttl).Result()
	if err != nil {
		slog.Error("cron leader lock unavailable; skipping run to avoid duplicate work", "job", job, "error", err)
		return
	}
	if !ok {
		slog.Debug("cron job is already running on another instance", "job", job)
		return
	}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := releaseCronLockScript.Run(releaseCtx, s.Valkey, []string{key}, owner).Err(); err != nil {
			slog.Error("failed to release cron leader lock", "job", job, "error", err)
		}
	}()

	fn(ctx)
}

func (s *Scheduler) PruneOldData(ctx context.Context) {
	slog.Info("starting data pruning task")
	res, err := s.WriteDB.Exec(ctx, "DELETE FROM contests WHERE end_time < NOW()")
	if err != nil {
		slog.Error("failed to prune old contests", "error", err)
	} else {
		slog.Info("pruned old contests", "count", res.RowsAffected())
	}

	delUngranted, err := s.WriteDB.Exec(ctx, "DELETE FROM users WHERE (refresh_token IS NULL OR refresh_token = '') AND created_at < NOW() - INTERVAL '24 hours'")
	if err != nil {
		slog.Error("failed to prune ungranted users older than 24 hours", "error", err)
	} else if delUngranted.RowsAffected() > 0 {
		slog.Info("pruned ungranted users older than 24 hours", "count", delUngranted.RowsAffected())
		if s.OnEvent != nil {
			s.OnEvent("CRON_PRUNE_UNGRANTED_USERS", fmt.Sprintf("Pruned %d ungranted user(s) older than 24 hours.", delUngranted.RowsAffected()))
		}
	}

	if s.Queue != nil {
		for _, platform := range extractor.Platforms {
			if err := s.Queue.InvalidateContestsCache(ctx, platform); err != nil {
				slog.Error("failed to invalidate contests cache on prune", "platform", platform, "error", err)
			}
		}
	}
}

func (s *Scheduler) CleanupOAuthStates(ctx context.Context) {
	_, err := s.WriteDB.Exec(ctx, "DELETE FROM oauth_states WHERE created_at < NOW() - INTERVAL '10 minutes'")
	if err != nil {
		slog.Error("failed to cleanup oauth states", "error", err)
	}
}

func (s *Scheduler) SyncAllUsers(ctx context.Context) {
	slog.Info("queuing global sync for all users")
	if s.OnEvent != nil {
		s.OnEvent("CRON_SYNC_ALL_USERS", "Triggered global user synchronization sync task queuing.")
	}
	limit := 500
	offset := 0
	for {
		rows, err := s.ReadDB.Query(ctx, "SELECT id FROM users WHERE has_calendar_access = TRUE AND refresh_token IS NOT NULL AND refresh_token != '' ORDER BY id LIMIT $1 OFFSET $2", limit, offset)
		if err != nil {
			slog.Error("failed to fetch users for sync", "error", err)
			return
		}
		count := 0
		for rows.Next() {
			count++
			var userID int
			if err := rows.Scan(&userID); err != nil {
				slog.Error("failed to scan user ID", "error", err)
				continue
			}
			if err := s.Queue.PublishSyncTask(ctx, userID); err != nil {
				slog.Error("failed to queue sync task", "user_id", userID, "error", err)
			}
		}
		rows.Close()
		if count < limit {
			break
		}
		offset += limit
	}
}

func (s *Scheduler) RunExtraction(ctx context.Context) {
	var platforms []string
	for name := range extractor.Fetchers {
		platforms = append(platforms, name)
		slog.Info("queuing extraction task", "platform", name)
		if err := s.Queue.PublishExtractionTask(ctx, name); err != nil {
			slog.Error("failed to queue extraction task", "platform", name, "error", err)
		}
	}
	if s.OnEvent != nil {
		s.OnEvent("CRON_CONTEST_EXTRACTION", fmt.Sprintf("Triggered contest extraction tasks queuing for: %s", strings.Join(platforms, ", ")))
	}
}

func (s *Scheduler) Stop() {
	s.Cron.Stop()
}
