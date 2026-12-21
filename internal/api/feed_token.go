package api

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
)

// FeedToken derives the private iCal feed token for a user.
//
// The token embeds the user ID so verification is an indexed lookup instead of
// a full-table scan, and it is authenticated with a server-side secret so it
// cannot be computed by clients (the previous scheme was derived from a
// hard-coded, publicly known suffix).
func FeedToken(userID int, secret []byte) string {
	return fmt.Sprintf("%d.%s", userID, feedSignature(userID, secret))
}

func feedSignature(userID int, secret []byte) string {
	mac := hmac.New(sha256.New, secret)
	fmt.Fprintf(mac, "ical-feed:v1:%d", userID)
	return hex.EncodeToString(mac.Sum(nil))
}

// ParseFeedToken verifies a feed token and returns the embedded user ID.
func ParseFeedToken(token string, secret []byte) (int, bool) {
	uidStr, sig, ok := strings.Cut(token, ".")
	if !ok || uidStr == "" || sig == "" || len(uidStr) > 18 {
		return 0, false
	}
	userID, err := strconv.Atoi(uidStr)
	if err != nil || userID <= 0 {
		return 0, false
	}
	expected := feedSignature(userID, secret)
	if subtle.ConstantTimeCompare([]byte(expected), []byte(sig)) != 1 {
		return 0, false
	}
	return userID, true
}
