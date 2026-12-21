package api

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/0xarchit/contestsync/internal/auth"
	"github.com/0xarchit/contestsync/internal/extractor"
	"github.com/0xarchit/contestsync/internal/observability"
	"github.com/0xarchit/contestsync/internal/queue"
	"github.com/0xarchit/contestsync/models"
	"github.com/gorilla/sessions"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"golang.org/x/oauth2"
	"google.golang.org/api/calendar/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

type Handlers struct {
	DB            *pgxpool.Pool
	ReadDB        *pgxpool.Pool
	SessionStore  sessions.Store
	AuthProvider  *auth.Provider
	EncryptionKey []byte
	SessionSecret []byte
	Queue         *queue.Queue
	Valkey        *redis.Client
	OTel          *observability.OTelMetrics
	Env           string
	CleanupWG     sync.WaitGroup
}

func (h *Handlers) ManualSync(w http.ResponseWriter, r *http.Request) {
	userID := r.Context().Value(ContextKeyUserID).(int)

	var lastSyncAt *time.Time
	cacheKey := models.LastSyncCacheKey(userID)
	cacheFound := false

	if h.Valkey != nil {
		val, err := h.Valkey.Get(r.Context(), cacheKey).Result()
		if err == nil && val != "" {
			if t, parseErr := time.Parse(time.RFC3339, val); parseErr == nil {
				lastSyncAt = &t
				cacheFound = true
			}
		}
	}

	if !cacheFound {
		readPool := h.ReadDB
		if readPool == nil {
			readPool = h.DB
		}
		err := readPool.QueryRow(r.Context(), "SELECT last_sync_at FROM users WHERE id = $1", userID).Scan(&lastSyncAt)
		if err != nil {
			slog.Error("failed to check last sync time from read db", "user_id", userID, "error", err)
			http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
			return
		}

		if h.Valkey != nil && lastSyncAt != nil {
			if err := h.Valkey.Set(r.Context(), cacheKey, lastSyncAt.Format(time.RFC3339), 1*time.Hour).Err(); err != nil {
				slog.Error("failed to cache last sync time", "user_id", userID, "error", err)
			}
		}
	}

	if lastSyncAt != nil && time.Since(*lastSyncAt) < 1*time.Minute {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{
			"status":  "rate_limited",
			"message": "Please wait 1 minute between manual syncs.",
		})
		return
	}

	readPool := h.DB

	var encryptedRefreshToken string
	if err := readPool.QueryRow(r.Context(), "SELECT refresh_token FROM users WHERE id = $1", userID).Scan(&encryptedRefreshToken); err != nil || encryptedRefreshToken == "" {
		http.Error(w, `{"error":"calendar access permission missing"}`, http.StatusForbidden)
		return
	}

	refreshToken, err := auth.DecryptToken(encryptedRefreshToken, h.EncryptionKey)
	if err != nil || refreshToken == "" {
		http.Error(w, `{"error":"invalid refresh token"}`, http.StatusForbidden)
		return
	}

	calValCacheKey := models.CalendarValidationCacheKey(userID)
	if h.Valkey != nil {
		if cachedVal, err := h.Valkey.Get(r.Context(), calValCacheKey).Result(); err == nil && cachedVal != "" {
			var valRes struct {
				Valid bool `json:"valid"`
			}
			if json.Unmarshal([]byte(cachedVal), &valRes) == nil && !valRes.Valid {
				http.Error(w, `{"error":"calendar access permission missing"}`, http.StatusForbidden)
				return
			}
		}
	}

	valCtx, valCancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer valCancel()
	tokenSource := h.AuthProvider.Config.TokenSource(valCtx, &oauth2.Token{RefreshToken: refreshToken})
	tok, tokErr := tokenSource.Token()
	if tokErr != nil {
		if valCtx.Err() != nil {
			slog.Warn("timed out validating google token during manual sync", "user_id", userID, "error", tokErr)
			http.Error(w, `{"error":"calendar validation timed out, please try again"}`, http.StatusServiceUnavailable)
			return
		}
		http.Error(w, `{"error":"google calendar permission revoked"}`, http.StatusForbidden)
		return
	}

	req, reqBuildErr := http.NewRequestWithContext(valCtx, http.MethodGet, "https://oauth2.googleapis.com/tokeninfo?access_token="+tok.AccessToken, nil)
	if reqBuildErr != nil {
		http.Error(w, `{"error":"failed to create validation request"}`, http.StatusInternalServerError)
		return
	}
	resp, reqErr := http.DefaultClient.Do(req)
	if reqErr != nil {
		slog.Warn("tokeninfo transport error during manual sync check", "user_id", userID, "error", reqErr)
		http.Error(w, `{"error":"unable to verify calendar permissions, please try again"}`, http.StatusServiceUnavailable)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			http.Error(w, `{"error":"calendar validation service temporarily unavailable, please try again"}`, http.StatusServiceUnavailable)
			return
		}
		http.Error(w, `{"error":"google calendar permission validation failed"}`, http.StatusForbidden)
		return
	}

	var info struct {
		Scope string `json:"scope"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil {
		slog.Warn("tokeninfo response decode error during manual sync check", "user_id", userID, "error", err)
		http.Error(w, `{"error":"unable to parse validation response, please try again"}`, http.StatusServiceUnavailable)
		return
	}

	if !strings.Contains(info.Scope, "https://www.googleapis.com/auth/calendar") {
		http.Error(w, `{"error":"google calendar permission scope missing"}`, http.StatusForbidden)
		return
	}

	if err := h.Queue.PublishSyncTask(r.Context(), userID); err != nil {
		slog.Error("manual sync queuing failed", "user_id", userID, "error", err)
		http.Error(w, `{"error":"sync failed to queue"}`, http.StatusInternalServerError)
		return
	}
	// Record the request time immediately so rapid double clicks are throttled
	// even before the worker finishes the sync.
	if h.Valkey != nil {
		if err := h.Valkey.Set(r.Context(), cacheKey, time.Now().Format(time.RFC3339), 1*time.Hour).Err(); err != nil {
			slog.Error("failed to cache manual sync request time", "user_id", userID, "error", err)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "sync queued"})
}

func (h *Handlers) Logout(w http.ResponseWriter, r *http.Request) {
	session, err := h.SessionStore.Get(r, "session")
	if err == nil {
		session.Options.MaxAge = -1
		if err := session.Save(r, w); err != nil {
			slog.Error("failed to clear session on logout", "error", err)
		}
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "logged out"})
}

func (h *Handlers) GoogleLogin(w http.ResponseWriter, r *http.Request) {
	state, err := generateRandomString(32)
	if err != nil {
		slog.Error("failed to generate oauth state", "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	_, err = h.DB.Exec(r.Context(), "INSERT INTO oauth_states (state) VALUES ($1)", state)
	if err != nil {
		slog.Error("failed to store oauth state", "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	cookie := &http.Cookie{
		Name:     "oauth_state",
		Value:    state,
		Path:     "/auth/google/callback",
		HttpOnly: true,
		Secure:   h.Env != "development" && h.Env != "dev" && h.Env != "local",
		SameSite: http.SameSiteLaxMode,
		MaxAge:   600,
	}
	http.SetCookie(w, cookie)

	url := h.AuthProvider.Config.AuthCodeURL(
		state,
		oauth2.AccessTypeOffline,
		oauth2.ApprovalForce,
		oauth2.SetAuthURLParam("prompt", "consent"),
	)
	http.Redirect(w, r, url, http.StatusTemporaryRedirect)
}

func (h *Handlers) GoogleCallback(w http.ResponseWriter, r *http.Request) {
	state := r.URL.Query().Get("state")
	cookie, err := r.Cookie("oauth_state")
	if err != nil {
		http.Error(w, `{"error":"missing state cookie"}`, http.StatusBadRequest)
		return
	}

	// The state cookie is single-use; clear it regardless of the outcome below.
	http.SetCookie(w, &http.Cookie{
		Name:     "oauth_state",
		Value:    "",
		Path:     "/auth/google/callback",
		HttpOnly: true,
		Secure:   h.Env != "development" && h.Env != "dev" && h.Env != "local",
		SameSite: http.SameSiteLaxMode,
		MaxAge:   -1,
	})

	if state == "" || subtle.ConstantTimeCompare([]byte(cookie.Value), []byte(state)) != 1 {
		http.Error(w, `{"error":"invalid state"}`, http.StatusBadRequest)
		return
	}

	var dbState string
	err = h.DB.QueryRow(r.Context(), "DELETE FROM oauth_states WHERE state = $1 AND created_at > $2 RETURNING state", state, time.Now().Add(-10*time.Minute)).Scan(&dbState)
	if err != nil {
		slog.Warn("invalid or expired oauth state", "state", state, "error", err)
		http.Error(w, `{"error":"invalid state or expired"}`, http.StatusBadRequest)
		return
	}

	code := r.URL.Query().Get("code")
	if code == "" {
		http.Error(w, `{"error":"missing authorization code"}`, http.StatusBadRequest)
		return
	}
	token, err := h.AuthProvider.Config.Exchange(r.Context(), code)
	if err != nil {
		slog.Error("failed to exchange oauth token", "error", err)
		http.Error(w, `{"error":"authentication failed"}`, http.StatusInternalServerError)
		return
	}

	client := h.AuthProvider.Config.Client(r.Context(), token)
	resp, err := client.Get("https://www.googleapis.com/oauth2/v2/userinfo")
	if err != nil {
		slog.Error("failed to get user info", "error", err)
		http.Error(w, `{"error":"failed to fetch user info"}`, http.StatusInternalServerError)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		slog.Error("userinfo endpoint returned non-200", "status", resp.StatusCode)
		http.Error(w, `{"error":"failed to fetch user info"}`, http.StatusInternalServerError)
		return
	}

	var userInfo struct {
		ID    string `json:"id"`
		Email string `json:"email"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&userInfo); err != nil {
		slog.Error("failed to decode user info", "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}
	if userInfo.ID == "" {
		slog.Error("google userinfo returned empty id")
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	scopeVal, _ := token.Extra("scope").(string)
	hasCalAccess := strings.Contains(scopeVal, "https://www.googleapis.com/auth/calendar")
	scopeKnown := scopeVal != ""

	encryptedRefreshToken := ""
	if token.RefreshToken != "" {
		encryptedRefreshToken, err = auth.EncryptToken(token.RefreshToken, h.EncryptionKey)
		if err != nil {
			slog.Error("failed to encrypt refresh token", "error", err)
		}
	}

	var userID int
	var platforms []string
	// When the token response does not advertise granted scopes, keep the
	// stored flag instead of downgrading it to false on a guess.
	err = h.DB.QueryRow(r.Context(), `
		INSERT INTO users (google_id, email, refresh_token, has_calendar_access)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (google_id) DO UPDATE SET
			email = $2,
			refresh_token = CASE WHEN $3 <> '' THEN $3 ELSE users.refresh_token END,
			has_calendar_access = CASE WHEN $5 THEN $4 ELSE users.has_calendar_access END
		RETURNING id, platforms
	`, userInfo.ID, userInfo.Email, encryptedRefreshToken, hasCalAccess, scopeKnown).Scan(&userID, &platforms)

	if err != nil {
		slog.Error("failed to upsert user", "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	if h.Valkey != nil {
		h.invalidateUserCaches(r.Context(), userID)
	}

	session, err := h.SessionStore.Get(r, "session")
	if err != nil {
		slog.Warn("corrupted session, creating new", "error", err)
		session, _ = h.SessionStore.New(r, "session")
	}
	if session == nil {
		slog.Error("session store returned nil session during login")
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	session.Options.MaxAge = -1
	if err := session.Save(r, w); err != nil {
		slog.Error("failed to clear old session during login", "error", err)
	}

	session, _ = h.SessionStore.New(r, "session")
	session.ID = ""
	session.Values["user_id"] = userID

	csrfToken, err := generateRandomString(32)
	if err != nil {
		slog.Error("failed to generate csrf token", "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}
	session.Values["csrf_token"] = csrfToken

	if err := session.Save(r, w); err != nil {
		slog.Error("failed to save session", "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	slog.Info("user logged in", "user_id", userID)

	if len(platforms) > 0 {
		if err := h.Queue.PublishSyncTask(r.Context(), userID); err != nil {
			slog.Error("failed to queue initial sync", "user_id", userID, "error", err)
		}
	}

	http.Redirect(w, r, "/preferences", http.StatusSeeOther)
}

// invalidateUserCaches clears every user-scoped cache entry. Centralizing the
// key list prevents partial invalidation bugs (e.g. a deleted account staying
// "already synced" for 24 hours).
func (h *Handlers) invalidateUserCaches(ctx context.Context, userID int) {
	if h.Valkey == nil {
		return
	}
	keys := []string{
		models.UserCacheKey(userID),
		models.CalendarValidationCacheKey(userID),
		models.SyncedEventsCacheKey(userID),
		models.LastSyncCacheKey(userID),
		models.ICalCacheKey(userID),
	}
	if err := h.Valkey.Del(ctx, keys...).Err(); err != nil {
		slog.Error("failed to invalidate user caches", "user_id", userID, "error", err)
	}
}

func (h *Handlers) ValidateCalendarAccess(w http.ResponseWriter, r *http.Request) {
	val := r.Context().Value(ContextKeyUserID)
	if val == nil {
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	}
	userID := val.(int)

	cacheKey := models.CalendarValidationCacheKey(userID)
	if h.Valkey != nil {
		cachedVal, err := h.Valkey.Get(r.Context(), cacheKey).Result()
		if err == nil && cachedVal != "" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(cachedVal))
			return
		}
	}

	// respond records the validation outcome metric and writes the cached JSON.
	respond := func(res map[string]any, ttl time.Duration) {
		if h.OTel != nil && h.OTel.CalendarValidateCounter != nil {
			valid, _ := res["valid"].(bool)
			code, _ := res["code"].(string)
			h.OTel.CalendarValidateCounter.Add(r.Context(), 1, metric.WithAttributes(
				attribute.Bool("valid", valid),
				attribute.String("code", code),
			))
		}
		writeJSONAndCache(w, r, h.Valkey, cacheKey, res, ttl)
	}

	// Token reads are consistency-critical (the row may have just been written
	// by the OAuth callback), so they bypass read replicas.
	var encryptedRefreshToken string
	err := h.DB.QueryRow(r.Context(), "SELECT refresh_token FROM users WHERE id = $1", userID).Scan(&encryptedRefreshToken)
	if err != nil || encryptedRefreshToken == "" {
		res := map[string]any{
			"valid":      false,
			"code":       "credential_failure",
			"error_type": "missing_refresh_token",
		}
		respond(res, 5*time.Minute)
		return
	}

	refreshToken, err := auth.DecryptToken(encryptedRefreshToken, h.EncryptionKey)
	if err != nil || refreshToken == "" {
		res := map[string]any{
			"valid":      false,
			"code":       "credential_failure",
			"error_type": "invalid_refresh_token",
		}
		respond(res, 5*time.Minute)
		return
	}

	valCtx, valCancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer valCancel()

	tokenSource := h.AuthProvider.Config.TokenSource(valCtx, &oauth2.Token{RefreshToken: refreshToken})
	tok, err := tokenSource.Token()
	if err != nil {
		slog.Warn("refresh token exchange failed in validation handler", "user_id", userID, "error", err)
		res := map[string]any{
			"valid":      false,
			"code":       "credential_failure",
			"error_type": "invalid_grant",
		}
		respond(res, 15*time.Minute)
		return
	}

	req, err := http.NewRequestWithContext(valCtx, http.MethodGet, "https://oauth2.googleapis.com/tokeninfo?access_token="+tok.AccessToken, nil)
	if err != nil {
		res := map[string]any{"valid": false, "code": "operational_failure", "error_type": "request_creation_failed"}
		respond(res, 1*time.Minute)
		return
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		slog.Warn("tokeninfo request failed", "user_id", userID, "error", err)
		res := map[string]any{"valid": false, "code": "operational_failure", "error_type": "tokeninfo_network_error"}
		respond(res, 1*time.Minute)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		res := map[string]any{"valid": false, "code": "credential_failure", "error_type": "token_invalid"}
		respond(res, 15*time.Minute)
		return
	}

	var info struct {
		Scope string `json:"scope"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&info); err != nil || !strings.Contains(info.Scope, "https://www.googleapis.com/auth/calendar") {
		slog.Warn("calendar scope missing in tokeninfo", "user_id", userID, "scope", info.Scope)
		res := map[string]any{"valid": false, "code": "credential_failure", "error_type": "missing_calendar_scope"}
		respond(res, 15*time.Minute)
		return
	}

	res := map[string]any{
		"valid": true,
		"code":  "success",
	}
	// Self-heal a stale permission flag once Google confirms the grant.
	if _, err := h.DB.Exec(r.Context(), "UPDATE users SET has_calendar_access = TRUE WHERE id = $1 AND has_calendar_access = FALSE", userID); err != nil {
		slog.Error("failed to update has_calendar_access after successful validation", "user_id", userID, "error", err)
	} else if h.Valkey != nil {
		if err := h.Valkey.Del(r.Context(), models.UserCacheKey(userID)).Err(); err != nil {
			slog.Error("failed to invalidate user cache after calendar validation", "user_id", userID, "error", err)
		}
	}
	respond(res, 15*time.Minute)
}

func writeJSONAndCache(w http.ResponseWriter, r *http.Request, rdb *redis.Client, cacheKey string, payload map[string]any, ttl time.Duration) {
	data, err := json.Marshal(payload)
	if err != nil {
		slog.Error("failed to marshal JSON response", "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	w.Write(data)
	if rdb != nil && cacheKey != "" {
		rdb.Set(r.Context(), cacheKey, string(data), ttl)
	}
}

func (h *Handlers) Me(w http.ResponseWriter, r *http.Request) {
	val := r.Context().Value(ContextKeyUserID)
	if val == nil {
		http.Error(w, `{"error":"unauthorized"}`, http.StatusUnauthorized)
		return
	}
	userID := val.(int)

	var cachedUser models.CachedUser
	cacheKey := models.UserCacheKey(userID)
	cacheFound := false

	if h.Valkey != nil {
		cachedVal, err := h.Valkey.Get(r.Context(), cacheKey).Result()
		if err == nil {
			if err := json.Unmarshal([]byte(cachedVal), &cachedUser); err == nil {
				cacheFound = true
			}
		}
	}

	if !cacheFound {
		var calendarID sql.NullString
		var encryptedRefreshToken string
		// Primary read: this row is the source of truth for auth/permission
		// state and may have just been updated.
		err := h.DB.QueryRow(r.Context(), "SELECT id, google_id, email, calendar_id, use_dedicated, platforms, COALESCE(refresh_token, ''), has_calendar_access FROM users WHERE id = $1", userID).Scan(
			&cachedUser.ID, &cachedUser.GoogleID, &cachedUser.Email, &calendarID, &cachedUser.UseDedicated, &cachedUser.Platforms, &encryptedRefreshToken, &cachedUser.HasCalendarAccess,
		)
		if err != nil {
			slog.Error("failed to fetch user", "user_id", userID, "error", err)
			http.Error(w, `{"error":"user not found"}`, http.StatusNotFound)
			return
		}
		cachedUser.CalendarID = ""
		if calendarID.Valid {
			cachedUser.CalendarID = calendarID.String
		}
		cachedUser.RefreshToken = encryptedRefreshToken

		if h.Valkey != nil {
			if serialized, err := json.Marshal(cachedUser); err == nil {
				if err := h.Valkey.Set(r.Context(), cacheKey, string(serialized), models.UserCacheTTL).Err(); err != nil {
					slog.Error("failed to write user cache", "user_id", userID, "error", err)
				}
			}
		}
	}

	feedToken := FeedToken(cachedUser.ID, h.SessionSecret)

	var userResp struct {
		Email               string   `json:"email"`
		UseDedicated        bool     `json:"use_dedicated"`
		Platforms           []string `json:"platforms"`
		HasCalendarAccess   bool     `json:"has_calendar_access"`
		CSRFToken           string   `json:"csrf_token"`
		RefreshTokenMissing bool     `json:"refresh_token_missing"`
		ICalFeedURL         string   `json:"ical_feed_url"`
	}
	userResp.Email = cachedUser.Email
	userResp.UseDedicated = cachedUser.UseDedicated
	userResp.Platforms = cachedUser.Platforms
	userResp.HasCalendarAccess = cachedUser.HasCalendarAccess
	userResp.RefreshTokenMissing = cachedUser.RefreshToken == ""
	userResp.ICalFeedURL = fmt.Sprintf("/feed/ical?token=%s", feedToken)

	session, err := h.SessionStore.Get(r, "session")
	if err == nil {
		if csrf, ok := session.Values["csrf_token"].(string); ok {
			userResp.CSRFToken = csrf
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(userResp)
}

func (h *Handlers) DeleteAccount(w http.ResponseWriter, r *http.Request) {
	userID := r.Context().Value(ContextKeyUserID).(int)

	deleteGoogleData := r.URL.Query().Get("delete_google_data") == "true"

	var calendarID string
	var encryptedRefreshToken string
	err := h.DB.QueryRow(r.Context(), "SELECT COALESCE(calendar_id, ''), refresh_token FROM users WHERE id = $1", userID).Scan(&calendarID, &encryptedRefreshToken)

	var eventIDs []string
	if err == nil && deleteGoogleData {
		rows, qErr := h.DB.Query(r.Context(), "SELECT google_event_id FROM synced_events WHERE user_id = $1", userID)
		if qErr == nil {
			for rows.Next() {
				var eid string
				if scanErr := rows.Scan(&eid); scanErr == nil {
					eventIDs = append(eventIDs, eid)
				}
			}
			rows.Close()
		} else {
			slog.Error("failed to query synced events on account deletion", "user_id", userID, "error", qErr)
		}
	}

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			json.NewEncoder(w).Encode(map[string]string{"status": "deleted"})
			return
		}
		slog.Error("failed to fetch user details on account deletion", "user_id", userID, "error", err)
	}

	if err == nil && encryptedRefreshToken != "" {
		refreshToken, decryptErr := auth.DecryptToken(encryptedRefreshToken, h.EncryptionKey)
		if decryptErr != nil {
			slog.Error("failed to decrypt refresh token on account deletion", "user_id", userID, "error", decryptErr)
		} else if refreshToken == "" {
			slog.Warn("decrypted refresh token is empty on account deletion", "user_id", userID)
		} else {
			h.CleanupWG.Add(1)
			go func() {
				defer h.CleanupWG.Done()
				defer func() {
					if r := recover(); r != nil {
						slog.Error("panic in background account cleanup", "user_id", userID, "recover", r, "stack", string(debug.Stack()))
					}
				}()
				timeout := time.Duration(len(eventIDs)) * 100 * time.Millisecond
				if timeout < 10*time.Second {
					timeout = 10 * time.Second
				}
				if timeout > 20*time.Second {
					timeout = 20 * time.Second
				}
				ctx, cancel := context.WithTimeout(context.Background(), timeout)
				defer cancel()
				slog.Info("starting google cleanup in background", "user_id", userID, "delete_google_data", deleteGoogleData, "calendar_id", calendarID, "event_count", len(eventIDs))
				defer slog.Info("google cleanup finished in background", "user_id", userID)
				if deleteGoogleData {
					tokenSource := h.AuthProvider.Config.TokenSource(ctx, &oauth2.Token{RefreshToken: refreshToken})
					srv, srvErr := calendar.NewService(ctx, option.WithTokenSource(tokenSource))
					if srvErr != nil {
						slog.Error("failed to create calendar service in background on account deletion", "user_id", userID, "error", srvErr)
					} else {
						if calendarID != "" && calendarID != "primary" {
							var delErr error
							for attempt := 1; attempt <= 3; attempt++ {
								delErr = srv.Calendars.Delete(calendarID).Context(ctx).Do()
								if delErr == nil {
									break
								}
								if gErr, ok := delErr.(*googleapi.Error); ok {
									if gErr.Code == http.StatusNotFound {
										break
									}
									if gErr.Code == http.StatusBadRequest || gErr.Code == http.StatusUnauthorized {
										break
									}
								}
								if attempt < 3 {
									time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
								}
							}
							if delErr != nil {
								if gErr, ok := delErr.(*googleapi.Error); ok && gErr.Code == http.StatusNotFound {
									slog.Info("custom calendar already deleted in background", "user_id", userID, "calendar_id", calendarID)
								} else {
									slog.Error("failed to delete custom calendar in background", "user_id", userID, "calendar_id", calendarID, "error", delErr)
								}
							} else {
								slog.Info("successfully deleted custom calendar in background", "user_id", userID, "calendar_id", calendarID)
							}
						} else if len(eventIDs) > 0 {
							toDelete := eventIDs
							if len(toDelete) > 200 {
								slog.Warn("large event batch on primary calendar deletion, capping to 200", "user_id", userID, "total_events", len(eventIDs))
								toDelete = toDelete[:200]
							}
							var wg sync.WaitGroup
							sem := make(chan struct{}, 20)
							badToken := false
							var mu sync.Mutex
							for _, eid := range toDelete {
								mu.Lock()
								if badToken {
									mu.Unlock()
									break
								}
								mu.Unlock()
								wg.Add(1)
								go func(id string) {
									defer wg.Done()
									select {
									case sem <- struct{}{}:
									case <-ctx.Done():
										return
									}
									defer func() { <-sem }()
									var delErr error
									for attempt := 1; attempt <= 3; attempt++ {
										delErr = srv.Events.Delete("primary", id).Context(ctx).Do()
										if delErr == nil {
											break
										}
										if gErr, ok := delErr.(*googleapi.Error); ok {
											if gErr.Code == http.StatusNotFound || gErr.Code == http.StatusGone {
												break
											}
											if gErr.Code == http.StatusBadRequest || gErr.Code == http.StatusUnauthorized {
												mu.Lock()
												badToken = true
												mu.Unlock()
												break
											}
										}
										if attempt < 3 {
											time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
										}
									}
									if delErr != nil {
										if gErr, ok := delErr.(*googleapi.Error); ok && (gErr.Code == http.StatusNotFound || gErr.Code == http.StatusGone) {
											slog.Info("primary calendar event already deleted in background", "user_id", userID, "event_id", id)
										} else {
											slog.Error("failed to delete primary calendar event in background", "user_id", userID, "event_id", id, "error", delErr)
										}
									}
								}(eid)
							}
							wg.Wait()
						} else {
							slog.Info("no custom calendar or primary events to delete", "user_id", userID)
						}
					}
				}
				revokeCtx, revokeCancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
				form := url.Values{"token": {refreshToken}}
				revokeReq, reqErr := http.NewRequestWithContext(revokeCtx, http.MethodPost, "https://oauth2.googleapis.com/revoke", strings.NewReader(form.Encode()))
				if reqErr != nil {
					slog.Error("failed to build oauth revoke request in background", "user_id", userID, "error", reqErr)
				} else {
					revokeReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
					revokeClient := &http.Client{Timeout: 10 * time.Second}
					resp, postErr := revokeClient.Do(revokeReq)
					if postErr != nil {
						slog.Error("failed to revoke oauth token in background", "user_id", userID, "error", postErr)
					} else {
						_, _ = io.Copy(io.Discard, resp.Body)
						resp.Body.Close()
						if resp.StatusCode != http.StatusOK {
							slog.Warn("oauth revoke returned non-200 status in background", "user_id", userID, "status", resp.StatusCode)
						} else {
							slog.Info("successfully revoked oauth token in background", "user_id", userID)
						}
					}
				}
				revokeCancel()
			}()
		}
	} else if err == nil && encryptedRefreshToken == "" {
		slog.Warn("refresh token is empty on account deletion", "user_id", userID)
	}

	_, delErr := h.DB.Exec(r.Context(), "DELETE FROM users WHERE id = $1", userID)
	if delErr != nil {
		slog.Error("failed to delete user account", "user_id", userID, "error", delErr)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	h.invalidateUserCaches(r.Context(), userID)

	session, _ := h.SessionStore.Get(r, "session")
	session.Options.MaxAge = -1
	session.Save(r, w)

	slog.Info("user deleted account", "user_id", userID)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "deleted"})
}

func (h *Handlers) GetPlatforms(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")

	cacheKey := models.PlatformsCacheKey()
	if h.Valkey != nil {
		val, err := h.Valkey.Get(r.Context(), cacheKey).Result()
		if err == nil {
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(val))
			return
		}
	}

	payload := map[string][]string{"platforms": extractor.Platforms}
	serialized, err := json.Marshal(payload)
	if err != nil {
		slog.Error("failed to marshal platforms payload", "error", err)
		http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
		return
	}

	if h.Valkey != nil {
		if err := h.Valkey.Set(r.Context(), cacheKey, string(serialized), models.PlatformsCacheTTL).Err(); err != nil {
			slog.Error("failed to write platforms cache", "error", err)
		}
	}

	w.WriteHeader(http.StatusOK)
	w.Write(serialized)
}

func (h *Handlers) SavePreferences(w http.ResponseWriter, r *http.Request) {
	userID := r.Context().Value(ContextKeyUserID).(int)
	var req struct {
		Platforms       []string `json:"platforms"`
		UseDedicated    bool     `json:"use_dedicated"`
		CaptchaResponse string   `json:"h-captcha-response"`
	}
	r.Body = http.MaxBytesReader(w, r.Body, 1048576)
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, `{"error":"invalid request"}`, http.StatusBadRequest)
		return
	}

	secret := os.Getenv("HCAPTCHA_SECRET")
	isDev := h.Env == "development" || h.Env == "dev" || h.Env == "local" || h.Env == ""
	if secret == "" && !isDev {
		http.Error(w, `{"error":"captcha configuration error"}`, http.StatusInternalServerError)
		return
	}
	if secret != "" || !isDev {
		if req.CaptchaResponse == "" {
			http.Error(w, `{"error":"captcha verification required"}`, http.StatusBadRequest)
			return
		}
		valid, err := verifyHCaptcha(r.Context(), req.CaptchaResponse)
		if err != nil || !valid {
			http.Error(w, `{"error":"captcha verification failed"}`, http.StatusForbidden)
			return
		}
	}

	allowed := make(map[string]bool)
	for _, p := range extractor.Platforms {
		allowed[p] = true
	}
	for _, p := range req.Platforms {
		if !allowed[p] {
			http.Error(w, `{"error":"invalid platform"}`, http.StatusBadRequest)
			return
		}
	}

	// Deduplicate while preserving order: duplicates are accepted by the DB
	// column and skew every downstream length comparison.
	seen := make(map[string]struct{}, len(req.Platforms))
	deduped := req.Platforms[:0]
	for _, p := range req.Platforms {
		if _, ok := seen[p]; ok {
			continue
		}
		seen[p] = struct{}{}
		deduped = append(deduped, p)
	}
	req.Platforms = deduped

	var currentPlatforms []string
	var currentUseDedicated bool
	cacheKey := models.UserCacheKey(userID)
	cacheFound := false

	if h.Valkey != nil {
		cachedVal, err := h.Valkey.Get(r.Context(), cacheKey).Result()
		if err == nil {
			var cachedUser models.CachedUser
			if err := json.Unmarshal([]byte(cachedVal), &cachedUser); err == nil {
				currentPlatforms = cachedUser.Platforms
				currentUseDedicated = cachedUser.UseDedicated
				cacheFound = true
			}
		}
	}

	if !cacheFound {
		// Read-modify-write on preferences must observe the primary, not a
		// possibly lagging replica.
		var cachedUser models.CachedUser
		var calendarID sql.NullString
		var encryptedRefreshToken string
		// Every CachedUser field must be selected: the zero values are written
		// back into the shared Valkey cache below.
		err := h.DB.QueryRow(r.Context(), "SELECT id, google_id, email, calendar_id, use_dedicated, platforms, refresh_token, has_calendar_access FROM users WHERE id = $1", userID).Scan(
			&cachedUser.ID, &cachedUser.GoogleID, &cachedUser.Email, &calendarID, &cachedUser.UseDedicated, &cachedUser.Platforms, &encryptedRefreshToken, &cachedUser.HasCalendarAccess,
		)
		if err != nil {
			slog.Error("failed to fetch current preferences from read db", "user_id", userID, "error", err)
			http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
			return
		}
		cachedUser.CalendarID = ""
		if calendarID.Valid {
			cachedUser.CalendarID = calendarID.String
		}
		cachedUser.RefreshToken = encryptedRefreshToken

		currentPlatforms = cachedUser.Platforms
		currentUseDedicated = cachedUser.UseDedicated

		if h.Valkey != nil {
			if serialized, err := json.Marshal(cachedUser); err == nil {
				if err := h.Valkey.Set(r.Context(), cacheKey, string(serialized), models.UserCacheTTL).Err(); err != nil {
					slog.Error("failed to write user cache in save preferences", "user_id", userID, "error", err)
				}
			}
		}
	}

	changed := false
	if len(req.Platforms) != len(currentPlatforms) || req.UseDedicated != currentUseDedicated {
		changed = true
	} else {
		counts := make(map[string]int)
		for _, p := range currentPlatforms {
			counts[p]++
		}
		for _, p := range req.Platforms {
			counts[p]--
		}
		for _, c := range counts {
			if c != 0 {
				changed = true
				break
			}
		}
	}

	if changed {
		var err error
		if req.UseDedicated {
			_, err = h.DB.Exec(r.Context(), "UPDATE users SET platforms = $1, use_dedicated = $2 WHERE id = $3", req.Platforms, req.UseDedicated, userID)
		} else {
			_, err = h.DB.Exec(r.Context(), "UPDATE users SET platforms = $1, use_dedicated = $2, calendar_id = NULL WHERE id = $3", req.Platforms, req.UseDedicated, userID)
		}
		if err != nil {
			slog.Error("failed to update user platforms in write db", "user_id", userID, "error", err)
			http.Error(w, `{"error":"internal server error"}`, http.StatusInternalServerError)
			return
		}

		if h.Valkey != nil {
			if err := h.Valkey.Del(r.Context(), cacheKey, models.ICalCacheKey(userID)).Err(); err != nil {
				slog.Error("failed to invalidate user cache on preference update", "user_id", userID, "error", err)
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":  "ok",
		"changed": changed,
	})
}

func escapeICalText(text string) string {
	text = strings.ReplaceAll(text, "\\", "\\\\")
	text = strings.ReplaceAll(text, ";", "\\;")
	text = strings.ReplaceAll(text, ",", "\\,")
	text = strings.ReplaceAll(text, "\n", "\\n")
	text = strings.ReplaceAll(text, "\r", "")
	return text
}

// sanitizeICalValue strips CR/LF so externally sourced values can never inject
// extra iCalendar properties or lines.
func sanitizeICalValue(v string) string {
	v = strings.ReplaceAll(v, "\r", "")
	v = strings.ReplaceAll(v, "\n", "")
	return v
}

// foldICalLine writes a content line folded at 75 octets as required by
// RFC 5545. Long lines (descriptions, URLs) are otherwise rejected by strict
// calendar clients.
func foldICalLine(buf *strings.Builder, line string) {
	const limit = 75
	for len(line) > limit {
		buf.WriteString(line[:limit])
		buf.WriteString("\r\n ")
		line = line[limit:]
	}
	buf.WriteString(line)
	buf.WriteString("\r\n")
}

func (h *Handlers) ServeICalFeed(w http.ResponseWriter, r *http.Request) {
	token := r.URL.Query().Get("token")
	if token == "" {
		http.Error(w, "missing feed token", http.StatusBadRequest)
		return
	}
	if len(h.SessionSecret) == 0 {
		slog.Error("ical feed requested but no feed secret is configured")
		http.Error(w, "feed unavailable", http.StatusInternalServerError)
		return
	}

	userID, ok := ParseFeedToken(token, h.SessionSecret)
	if !ok {
		http.Error(w, "feed not found", http.StatusNotFound)
		return
	}

	// Calendar clients poll this endpoint frequently; serve a short-lived
	// cached rendering instead of querying Postgres on every poll.
	cacheKey := models.ICalCacheKey(userID)
	if h.Valkey != nil {
		if cached, err := h.Valkey.Get(r.Context(), cacheKey).Result(); err == nil && cached != "" {
			writeICalResponse(w, cached)
			return
		}
	}

	readPool := h.ReadDB
	if readPool == nil {
		readPool = h.DB
	}

	var platforms []string
	err := readPool.QueryRow(r.Context(), "SELECT platforms FROM users WHERE id = $1", userID).Scan(&platforms)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			http.Error(w, "feed not found", http.StatusNotFound)
			return
		}
		slog.Error("failed to load user for ical feed", "user_id", userID, "error", err)
		http.Error(w, "database error", http.StatusInternalServerError)
		return
	}

	if len(platforms) == 0 {
		platforms = extractor.Platforms
	}

	rows, err := readPool.Query(r.Context(), "SELECT id, name, url, start_time, end_time, platform FROM contests WHERE platform = ANY($1) AND start_time > NOW() - INTERVAL '7 days' AND start_time < NOW() + INTERVAL '60 days' ORDER BY start_time ASC LIMIT 500", platforms)
	if err != nil {
		http.Error(w, "failed to query contests", http.StatusInternalServerError)
		return
	}
	defer rows.Close()

	nowStamp := time.Now().UTC().Format("20060102T150405Z")

	hostDomain := sanitizeICalValue(r.Host)
	if hostDomain == "" {
		hostDomain = "contestsync.0xarchit.is-a.dev"
	}

	var buf strings.Builder
	buf.WriteString("BEGIN:VCALENDAR\r\n")
	buf.WriteString("VERSION:2.0\r\n")
	buf.WriteString("PRODID:-//ContestSync//Competitive Programming Calendar Feed//EN\r\n")
	buf.WriteString("CALSCALE:GREGORIAN\r\n")
	buf.WriteString("METHOD:PUBLISH\r\n")
	buf.WriteString("X-WR-CALNAME:ContestSync Contests\r\n")

	for rows.Next() {
		var c models.Contest
		if err := rows.Scan(&c.ID, &c.Name, &c.URL, &c.StartTime, &c.EndTime, &c.Platform); err != nil {
			continue
		}

		escapedSummary := escapeICalText(fmt.Sprintf("[%s] %s", strings.ToUpper(c.Platform), c.Name))
		escapedDesc := escapeICalText(fmt.Sprintf("Platform: %s\nURL: %s\n\nSynced by ContestSync", c.Platform, c.URL))
		escapedLoc := escapeICalText(c.URL)

		foldICalLine(&buf, "BEGIN:VEVENT")
		foldICalLine(&buf, fmt.Sprintf("UID:%s@%s", sanitizeICalValue(c.ID), hostDomain))
		foldICalLine(&buf, fmt.Sprintf("DTSTAMP:%s", nowStamp))
		foldICalLine(&buf, fmt.Sprintf("SUMMARY:%s", escapedSummary))
		foldICalLine(&buf, fmt.Sprintf("DESCRIPTION:%s", escapedDesc))
		foldICalLine(&buf, fmt.Sprintf("URL:%s", sanitizeICalValue(c.URL)))
		foldICalLine(&buf, fmt.Sprintf("LOCATION:%s", escapedLoc))
		foldICalLine(&buf, fmt.Sprintf("DTSTART:%s", c.StartTime.UTC().Format("20060102T150405Z")))
		foldICalLine(&buf, fmt.Sprintf("DTEND:%s", c.EndTime.UTC().Format("20060102T150405Z")))
		foldICalLine(&buf, "BEGIN:VALARM")
		foldICalLine(&buf, "TRIGGER:-PT30M")
		foldICalLine(&buf, "ACTION:DISPLAY")
		foldICalLine(&buf, "DESCRIPTION:Reminder")
		foldICalLine(&buf, "END:VALARM")
		foldICalLine(&buf, "END:VEVENT")
	}

	if err := rows.Err(); err != nil {
		slog.Error("error during contest row iteration in iCal feed", "error", err)
		http.Error(w, "error generating feed", http.StatusInternalServerError)
		return
	}

	buf.WriteString("END:VCALENDAR\r\n")

	body := buf.String()
	writeICalResponse(w, body)

	if h.Valkey != nil {
		if err := h.Valkey.Set(r.Context(), cacheKey, body, 10*time.Minute).Err(); err != nil {
			slog.Error("failed to cache ical feed", "user_id", userID, "error", err)
		}
	}
}

func writeICalResponse(w http.ResponseWriter, body string) {
	w.Header().Set("Content-Type", "text/calendar; charset=utf-8")
	w.Header().Set("Content-Disposition", "inline; filename=\"contestsync.ics\"")
	w.Header().Set("Cache-Control", "private, no-cache, no-store, must-revalidate")
	w.WriteHeader(http.StatusOK)
	w.Write([]byte(body))
}
func generateRandomString(n int) (string, error) {
	b := make([]byte, n)
	if _, err := io.ReadFull(rand.Reader, b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func verifyHCaptcha(ctx context.Context, responseToken string) (bool, error) {
	secret := os.Getenv("HCAPTCHA_SECRET")
	if secret == "" {
		env := os.Getenv("ENV")
		if env == "development" || env == "dev" || env == "local" || env == "" {
			return true, nil
		}
		return false, fmt.Errorf("hcaptcha secret is missing")
	}
	form := url.Values{
		"secret":   {secret},
		"response": {responseToken},
	}
	client := &http.Client{Timeout: 5 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://hcaptcha.com/siteverify", strings.NewReader(form.Encode()))
	if err != nil {
		return false, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return false, err
	}
	var res struct {
		Success bool `json:"success"`
	}
	if err := json.Unmarshal(body, &res); err != nil {
		return false, err
	}
	return res.Success, nil
}
