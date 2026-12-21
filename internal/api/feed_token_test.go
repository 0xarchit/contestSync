package api

import (
	"strings"
	"testing"
)

func TestFeedTokenRoundTrip(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	token := FeedToken(42, secret)

	uid, ok := ParseFeedToken(token, secret)
	if !ok || uid != 42 {
		t.Fatalf("expected round trip to yield user 42, got %d (ok=%v)", uid, ok)
	}
}

func TestFeedTokenRejectsTampering(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	token := FeedToken(42, secret)

	cases := []string{
		"",
		"42",
		"42.",
		".deadbeef",
		"43." + strings.SplitN(token, ".", 2)[1],
		token + "00",
		"0." + strings.SplitN(token, ".", 2)[1],
		"-1." + strings.SplitN(token, ".", 2)[1],
	}
	for _, tc := range cases {
		if _, ok := ParseFeedToken(tc, secret); ok {
			t.Errorf("expected token %q to be rejected", tc)
		}
	}
}

func TestFeedTokenRejectsWrongSecret(t *testing.T) {
	token := FeedToken(7, []byte("0123456789abcdef0123456789abcdef"))
	if _, ok := ParseFeedToken(token, []byte("ffffffffffffffffffffffffffffffff")); ok {
		t.Error("expected token signed with another secret to be rejected")
	}
}
