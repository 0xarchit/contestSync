package sync

import (
	"context"
	"crypto/md5"
	"database/sql"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/0xarchit/contestsync/internal/auth"
	"github.com/0xarchit/contestsync/internal/observability"
	"github.com/0xarchit/contestsync/models"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/oauth2"
	"google.golang.org/api/calendar/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

// ErrAlreadySyncing means another process holds the lock for this user. It is
// not a failure: the caller should drop the duplicate task instead of retrying.
var ErrAlreadySyncing = errors.New("user already syncing")

const syncLockTTL = 15 * time.Minute

// releaseSyncLockScript deletes the lock only if this worker still owns it, so
// a lock that expired and was re-acquired elsewhere is never released by the
// original (slow) worker.
var releaseSyncLockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)

type Syncer struct {
	DB              *pgxpool.Pool
	ReadDB          *pgxpool.Pool
	AuthProvider    *auth.Provider
	EncryptionKey   []byte
	Valkey          *redis.Client
	OTel            *observability.OTelMetrics
	OnTelegramEvent func(event, details string)
	syncingUsers    sync.Map
}

func (s *Syncer) writePool() *pgxpool.Pool {
	if s.DB != nil {
		return s.DB
	}
	return s.ReadDB
}

func (s *Syncer) readPool() *pgxpool.Pool {
	if s.ReadDB != nil {
		return s.ReadDB
	}
	return s.DB
}

func (s *Syncer) acquireUserLock(ctx context.Context, userID int) (func(), error) {
	if s.Valkey != nil {
		lockKey := models.SyncLockKey(userID)
		owner := uuid.NewString()
		ok, err := s.Valkey.SetNX(ctx, lockKey, owner, syncLockTTL).Result()
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, ErrAlreadySyncing
		}
		return func() {
			releaseCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := releaseSyncLockScript.Run(releaseCtx, s.Valkey, []string{lockKey}, owner).Err(); err != nil {
				slog.Error("failed to release sync lock", "user_id", userID, "error", err)
			}
		}, nil
	}

	if _, loaded := s.syncingUsers.LoadOrStore(userID, true); loaded {
		return nil, ErrAlreadySyncing
	}
	return func() { s.syncingUsers.Delete(userID) }, nil
}

func (s *Syncer) SyncUser(ctx context.Context, userID int) (retErr error) {
	started := time.Now()

	// Bound the whole sync so a hung Google call cannot hold the user lock or
	// a worker slot forever. The budget stays below the lock TTL so the lock
	// cannot expire while this run is still working.
	ctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()

	release, err := s.acquireUserLock(ctx, userID)
	if err != nil {
		return err
	}
	defer release()

	var cachedUser models.CachedUser
	cacheKey := models.UserCacheKey(userID)
	cacheFound := false

	if s.Valkey != nil {
		cachedVal, err := s.Valkey.Get(ctx, cacheKey).Result()
		if err == nil {
			if err := json.Unmarshal([]byte(cachedVal), &cachedUser); err == nil {
				cacheFound = true
			}
		}
	}

	if !cacheFound {
		var dbCalendarID sql.NullString
		var dbEncryptedRefreshToken string
		// The user row (including the refresh token) may have just been
		// written by the OAuth callback: read it from the primary to avoid
		// replica lag. Every CachedUser field must be selected here, otherwise
		// the zero value poisons the shared cache for /me and preferences.
		err := s.writePool().QueryRow(ctx, "SELECT id, google_id, email, calendar_id, use_dedicated, platforms, refresh_token, has_calendar_access FROM users WHERE id = $1", userID).Scan(
			&cachedUser.ID, &cachedUser.GoogleID, &cachedUser.Email, &dbCalendarID, &cachedUser.UseDedicated, &cachedUser.Platforms, &dbEncryptedRefreshToken, &cachedUser.HasCalendarAccess,
		)
		if err != nil {
			return err
		}
		cachedUser.CalendarID = ""
		if dbCalendarID.Valid {
			cachedUser.CalendarID = dbCalendarID.String
		}
		cachedUser.RefreshToken = dbEncryptedRefreshToken

		if s.Valkey != nil {
			if serialized, err := json.Marshal(cachedUser); err == nil {
				if err := s.Valkey.Set(ctx, cacheKey, string(serialized), models.UserCacheTTL).Err(); err != nil {
					slog.Error("failed to write user cache in sync", "user_id", userID, "error", err)
				}
			}
		}
	}

	var user models.User
	user.ID = cachedUser.ID
	user.GoogleID = cachedUser.GoogleID
	user.Email = cachedUser.Email
	user.CalendarID = cachedUser.CalendarID
	user.UseDedicated = cachedUser.UseDedicated
	encryptedRefreshToken := cachedUser.RefreshToken
	platforms := cachedUser.Platforms

	if _, err := s.writePool().Exec(ctx, "UPDATE users SET sync_status = 'syncing' WHERE id = $1", userID); err != nil {
		slog.Error("failed to mark sync status as syncing", "user_id", userID, "error", err)
	}

	defer func() {
		status := "success"
		if retErr != nil {
			status = "failed"
		}
		if _, err := s.writePool().Exec(context.Background(), "UPDATE users SET sync_status = $1, last_sync_at = NOW() WHERE id = $2", status, userID); err != nil {
			slog.Error("failed to persist final sync status", "user_id", userID, "error", err)
		}
		if s.Valkey != nil {
			cacheKey := models.LastSyncCacheKey(userID)
			if err := s.Valkey.Set(context.Background(), cacheKey, time.Now().Format(time.RFC3339), 1*time.Hour).Err(); err != nil {
				slog.Error("failed to update last sync time cache", "user_id", userID, "error", err)
			}
		}
		if s.OTel != nil {
			attrs := metric.WithAttributes(attribute.String("status", status))
			if s.OTel.SyncCounter != nil {
				s.OTel.SyncCounter.Add(context.Background(), 1, attrs)
			}
			if s.OTel.SyncDurationHistogram != nil {
				s.OTel.SyncDurationHistogram.Record(context.Background(), time.Since(started).Seconds(), attrs)
			}
		}
		if s.OnTelegramEvent != nil {
			go func(uID int, syncStatus string, syncErr error, cID string) {
				if syncStatus == "success" {
					msg := fmt.Sprintf("🔄 <b>[USER CALENDAR SYNCED]</b>\n\nUser ID: <b>%d</b>\nCalendar ID: <code>%s</code>\nStatus: ✅ <b>Success</b>", uID, EscapeTelegramHTML(cID))
					s.OnTelegramEvent("USER_SYNC_SUCCESS", msg)
				} else {
					errStr := "unknown error"
					if syncErr != nil {
						errStr = syncErr.Error()
						if idx := strings.Index(errStr, "@"); idx > 0 {
							errStr = errStr[:idx] + "[REDACTED]"
						}
					}
					msg := fmt.Sprintf("⚠️ <b>[USER CALENDAR SYNC FAILED]</b>\n\nUser ID: <b>%d</b>\nError: <code>%s</code>", uID, EscapeTelegramHTML(errStr))
					s.OnTelegramEvent("USER_SYNC_FAILURE", msg)
				}
			}(userID, status, retErr, user.CalendarID)
		}
	}()

	refreshToken, err := auth.DecryptToken(encryptedRefreshToken, s.EncryptionKey)
	if err != nil {
		return err
	}

	tokenSource := s.AuthProvider.Config.TokenSource(ctx, &oauth2.Token{RefreshToken: refreshToken})
	oauthClient := oauth2.NewClient(ctx, tokenSource)
	oauthClient.Timeout = 60 * time.Second
	srv, err := calendar.NewService(ctx, option.WithHTTPClient(oauthClient))
	if err != nil {
		return err
	}

	cal, err := srv.Calendars.Get("primary").Do()
	if err != nil {
		if deleted, _ := s.handleSyncError(ctx, userID, err); deleted {
			return nil
		}
		return fmt.Errorf("failed to fetch primary calendar: %w", err)
	}
	timezone := "UTC"
	if cal.TimeZone != "" {
		timezone = cal.TimeZone
	}

	user.CalendarID = "primary"
	if user.UseDedicated {
		if cachedUser.CalendarID != "" && cachedUser.CalendarID != "primary" {
			user.CalendarID = cachedUser.CalendarID
		} else {
			newCal := &calendar.Calendar{
				Summary:  "ContestSync",
				TimeZone: timezone,
			}
			createdCal, err := srv.Calendars.Insert(newCal).Context(ctx).Do()
			if err != nil {
				if deleted, syncErr := s.handleSyncError(ctx, userID, err); deleted {
					return syncErr
				}
				// Do not silently sync to the primary calendar when the user
				// asked for a dedicated one; retry the task instead.
				return fmt.Errorf("failed to create dedicated calendar: %w", err)
			}
			user.CalendarID = createdCal.Id
			if _, dbErr := s.writePool().Exec(ctx, "UPDATE users SET calendar_id = $1 WHERE id = $2", createdCal.Id, userID); dbErr != nil {
				slog.Error("failed to persist dedicated calendar id", "user_id", userID, "calendar_id", createdCal.Id, "error", dbErr)
			}
			if s.Valkey != nil {
				cacheKey := models.UserCacheKey(userID)
				if err := s.Valkey.Del(ctx, cacheKey).Err(); err != nil {
					slog.Error("failed to invalidate user cache after calendar creation", "user_id", userID, "error", err)
				}
			}
		}
	}

	selectedPlatforms := make(map[string]bool)
	for _, p := range platforms {
		selectedPlatforms[p] = true
	}

	anyDeleted := false
	delRows, delErr := s.readPool().Query(ctx, "SELECT se.contest_id, se.google_event_id, c.platform FROM synced_events se JOIN contests c ON se.contest_id = c.id WHERE se.user_id = $1", userID)
	if delErr != nil {
		slog.Error("failed to query synced events for unselected platform cleanup", "user_id", userID, "error", delErr)
	} else {
		defer delRows.Close()
		type toDelete struct {
			contestID     string
			googleEventID string
		}
		var listToDelete []toDelete
		for delRows.Next() {
			var cid, geid, plat string
			if scanErr := delRows.Scan(&cid, &geid, &plat); scanErr == nil {
				if !selectedPlatforms[plat] {
					listToDelete = append(listToDelete, toDelete{contestID: cid, googleEventID: geid})
				}
			}
		}
		delRows.Close()

		for _, item := range listToDelete {
			var err error
			for attempt := 1; attempt <= 3; attempt++ {
				err = srv.Events.Delete(user.CalendarID, item.googleEventID).Context(ctx).Do()
				if err == nil {
					break
				}
				if gErr, ok := err.(*googleapi.Error); ok && gErr.Code == http.StatusNotFound {
					break
				}
				if attempt < 3 {
					time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
				}
			}
			if err != nil {
				if gErr, ok := err.(*googleapi.Error); ok && gErr.Code == http.StatusNotFound {
					slog.Info("google event already deleted for unselected platform", "user_id", userID, "event_id", item.googleEventID)
				} else {
					// Keep the DB row so the deletion is retried on the next sync
					// instead of leaving an orphan event in Google Calendar.
					slog.Error("failed to delete google event for unselected platform", "user_id", userID, "event_id", item.googleEventID, "error", err)
					continue
				}
			}
			if _, dbErr := s.writePool().Exec(ctx, "DELETE FROM synced_events WHERE user_id = $1 AND contest_id = $2", userID, item.contestID); dbErr != nil {
				slog.Error("failed to delete synced event from DB for unselected platform", "user_id", userID, "contest_id", item.contestID, "error", dbErr)
			} else {
				anyDeleted = true
			}
		}
	}

	syncedMap := make(map[string]bool)
	var syncedIDs []string
	cacheKeySE := models.SyncedEventsCacheKey(userID)
	cacheFoundSE := false

	if s.Valkey != nil {
		val, err := s.Valkey.Get(ctx, cacheKeySE).Result()
		if err == nil {
			if err := json.Unmarshal([]byte(val), &syncedIDs); err == nil {
				cacheFoundSE = true
			}
		}
	}

	if cacheFoundSE {
		for _, cid := range syncedIDs {
			syncedMap[cid] = true
		}
	} else {
		rows, err := s.readPool().Query(ctx, "SELECT contest_id FROM synced_events WHERE user_id = $1", userID)
		if err == nil {
			defer rows.Close()
			for rows.Next() {
				var cid string
				if err := rows.Scan(&cid); err != nil {
					slog.Error("failed to scan contest ID", "error", err)
					continue
				}
				syncedMap[cid] = true
				syncedIDs = append(syncedIDs, cid)
			}
			rows.Close()

			if s.Valkey != nil {
				if serialized, err := json.Marshal(syncedIDs); err == nil {
					if err := s.Valkey.Set(ctx, cacheKeySE, string(serialized), models.SyncedEventsCacheTTL).Err(); err != nil {
						slog.Error("failed to write synced events cache", "user_id", userID, "error", err)
					}
				}
			}
		}
	}

	if len(platforms) == 0 {
		return nil
	}

	var contests []models.Contest
	if s.Valkey != nil {
		var missedPlatforms []string
		for _, p := range platforms {
			cacheKey := models.ContestsCacheKey(p)
			val, err := s.Valkey.Get(ctx, cacheKey).Result()
			if err == nil {
				var platformContests []models.Contest
				if err := json.Unmarshal([]byte(val), &platformContests); err == nil {
					contests = append(contests, platformContests...)
					continue
				}
			}
			missedPlatforms = append(missedPlatforms, p)
		}

		if len(missedPlatforms) > 0 {
			dbRows, err := s.readPool().Query(ctx, "SELECT id, name, url, start_time, end_time, platform FROM contests WHERE platform = ANY($1) AND start_time > NOW()", missedPlatforms)
			if err != nil {
				return err
			}
			platformMap := make(map[string][]models.Contest)
			for _, p := range missedPlatforms {
				platformMap[p] = []models.Contest{}
			}
			for dbRows.Next() {
				var c models.Contest
				if err := dbRows.Scan(&c.ID, &c.Name, &c.URL, &c.StartTime, &c.EndTime, &c.Platform); err != nil {
					slog.Error("failed to scan contest row", "error", err)
					continue
				}
				platformMap[c.Platform] = append(platformMap[c.Platform], c)
			}
			dbRows.Close()

			for _, p := range missedPlatforms {
				platformContests := platformMap[p]
				cacheKey := models.ContestsCacheKey(p)
				if serialized, err := json.Marshal(platformContests); err == nil {
					if err := s.Valkey.Set(ctx, cacheKey, string(serialized), models.ContestsCacheTTL).Err(); err != nil {
						slog.Error("failed to write contests cache", "key", cacheKey, "error", err)
					}
				}
				contests = append(contests, platformContests...)
			}
		}
	} else {
		rows, err := s.readPool().Query(ctx, "SELECT id, name, url, start_time, end_time, platform FROM contests WHERE platform = ANY($1) AND start_time > NOW()", platforms)
		if err != nil {
			return err
		}
		defer rows.Close()

		for rows.Next() {
			var c models.Contest
			if err := rows.Scan(&c.ID, &c.Name, &c.URL, &c.StartTime, &c.EndTime, &c.Platform); err != nil {
				slog.Error("failed to scan contest row", "error", err)
				continue
			}
			contests = append(contests, c)
		}
		rows.Close()
	}

	anySynced := false
	var eventErrs []error
	for _, c := range contests {
		if syncedMap[c.ID] {
			continue
		}

		detID := GenerateDeterministicEventID(user.GoogleID, c.ID)

		event := &calendar.Event{
			Id:          detID,
			Summary:     "[" + c.Platform + "] " + c.Name,
			Description: "Platform: " + c.Platform + "\nURL: " + c.URL + "\n\nSynced by ContestSync",
			Location:    c.URL,
			Start: &calendar.EventDateTime{
				DateTime: c.StartTime.Format(time.RFC3339),
				TimeZone: timezone,
			},
			End: &calendar.EventDateTime{
				DateTime: c.EndTime.Format(time.RFC3339),
				TimeZone: timezone,
			},
			Reminders: &calendar.EventReminders{
				UseDefault: false,
				Overrides: []*calendar.EventReminder{
					{Method: "popup", Minutes: 30},
					{Method: "popup", Minutes: 10},
					{Method: "email", Minutes: 60},
				},
				ForceSendFields: []string{"UseDefault"},
			},
			Transparency: "opaque",
		}

		var res *calendar.Event
		var err error
		for attempt := 1; attempt <= 3; attempt++ {
			res, err = srv.Events.Insert(user.CalendarID, event).Context(ctx).Do()
			if err == nil {
				break
			}
			if gErr, ok := err.(*googleapi.Error); ok && gErr.Code == http.StatusConflict {
				break
			}
			if deleted, _ := s.handleSyncError(ctx, userID, err); deleted {
				return nil
			}
			if attempt < 3 {
				time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
			}
		}

		if err != nil {
			if gErr, ok := err.(*googleapi.Error); ok && gErr.Code == http.StatusConflict {
				event.Status = "confirmed"
				var updErr error
				for attempt := 1; attempt <= 3; attempt++ {
					_, updErr = srv.Events.Update(user.CalendarID, detID, event).Context(ctx).Do()
					if updErr == nil {
						break
					}
					if attempt < 3 {
						time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
					}
				}
				if updErr == nil {
					_, dbErr := s.writePool().Exec(ctx, "INSERT INTO synced_events (user_id, contest_id, google_event_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", userID, c.ID, detID)
					if dbErr != nil {
						slog.Error("failed to save synced event on restored conflict", "user_id", userID, "contest_id", c.ID, "error", dbErr)
						eventErrs = append(eventErrs, dbErr)
					} else {
						anySynced = true
					}
					continue
				}
				slog.Error("failed to update event on conflict", "user_id", userID, "contest_id", c.ID, "error", updErr)
				eventErrs = append(eventErrs, updErr)
			}
			if deleted, syncErr := s.handleSyncError(ctx, userID, err); deleted {
				return syncErr
			}
			slog.Error("failed to insert event", "user_id", userID, "contest_id", c.ID, "error", err)
			eventErrs = append(eventErrs, err)
			continue
		}

		_, err = s.writePool().Exec(ctx, "INSERT INTO synced_events (user_id, contest_id, google_event_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING", userID, c.ID, res.Id)
		if err != nil {
			slog.Error("failed to save synced event", "user_id", userID, "contest_id", c.ID, "error", err)
			eventErrs = append(eventErrs, err)
		} else {
			anySynced = true
		}
	}

	if (anySynced || anyDeleted) && s.Valkey != nil {
		cacheKeySE := models.SyncedEventsCacheKey(userID)
		if err := s.Valkey.Del(ctx, cacheKeySE).Err(); err != nil {
			slog.Error("failed to invalidate synced events cache", "user_id", userID, "error", err)
		}
	}

	if len(eventErrs) > 0 {
		return fmt.Errorf("sync finished with %d event error(s): %w", len(eventErrs), errors.Join(eventErrs...))
	}
	return nil
}

func GenerateDeterministicEventID(googleID string, contestID string) string {
	hasher := md5.New()
	hasher.Write(fmt.Appendf(nil, "%s_%s", googleID, contestID))
	return strings.ToLower(base32.HexEncoding.WithPadding(base32.NoPadding).EncodeToString(hasher.Sum(nil)))
}

// isRevokedCredentialError reports whether err definitively means the stored
// OAuth grant is gone. Substring matching on "invalid_grant" used to delete
// accounts for transient or misconfiguration errors that merely mentioned it.
func isRevokedCredentialError(err error) bool {
	var retrieveErr *oauth2.RetrieveError
	if errors.As(err, &retrieveErr) {
		return strings.EqualFold(retrieveErr.ErrorCode, "invalid_grant")
	}
	var gErr *googleapi.Error
	if errors.As(err, &gErr) && gErr.Code == http.StatusUnauthorized {
		return true
	}
	return false
}

func (s *Syncer) handleSyncError(ctx context.Context, userID int, err error) (bool, error) {
	if err == nil {
		return false, nil
	}
	if !isRevokedCredentialError(err) {
		return false, err
	}

	slog.Warn("user google oauth token has been revoked or expired, deleting account data", "user_id", userID, "error", err)
	if s.DB != nil {
		if _, delErr := s.DB.Exec(ctx, "DELETE FROM users WHERE id = $1", userID); delErr != nil {
			slog.Error("failed to delete user with revoked credentials", "user_id", userID, "error", delErr)
			return false, err
		}
	}
	if s.Valkey != nil {
		keys := []string{
			models.UserCacheKey(userID),
			models.SyncedEventsCacheKey(userID),
			models.CalendarValidationCacheKey(userID),
			models.LastSyncCacheKey(userID),
		}
		if delErr := s.Valkey.Del(ctx, keys...).Err(); delErr != nil {
			slog.Error("failed to invalidate caches after credential revocation", "user_id", userID, "error", delErr)
		}
	}
	return true, nil
}

func EscapeTelegramHTML(text string) string {
	text = strings.ReplaceAll(text, "&", "&amp;")
	text = strings.ReplaceAll(text, "<", "&lt;")
	text = strings.ReplaceAll(text, ">", "&gt;")
	return text
}
