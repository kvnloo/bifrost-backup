package schemas

import (
	"strings"
	"testing"
)

// TestRedactSensitiveHeaders pins that captured request headers exported to
// observability backends have credential-bearing values replaced (keys kept),
// covering the identity-aware-proxy headers IsSensitiveHeader now matches.
func TestRedactSensitiveHeaders(t *testing.T) {
	in := map[string]string{
		"cf-access-jwt-assertion": "eyJ.jwt.sig",
		"x-amzn-oidc-data":        "eyJ.jwt.sig",
		"authorization":           "Bearer sk-ant",
		"x-api-key":               "sk-key",
		"x-app":                   "cli",
		"anthropic-beta":          "interleaved-thinking-2025-05-14",
	}
	out := RedactSensitiveHeaders(in)

	redacted := []string{"cf-access-jwt-assertion", "x-amzn-oidc-data", "authorization", "x-api-key"}
	for _, k := range redacted {
		if out[k] != RedactedAttrValue {
			t.Errorf("%q = %q, want %q", k, out[k], RedactedAttrValue)
		}
	}
	if out["x-app"] != "cli" {
		t.Errorf("x-app = %q, want it preserved", out["x-app"])
	}
	if out["anthropic-beta"] != "interleaved-thinking-2025-05-14" {
		t.Errorf("anthropic-beta = %q, want it preserved", out["anthropic-beta"])
	}
}

// Redacting a nil map must not panic and returns nil.
func TestRedactSensitiveHeaders_Nil(t *testing.T) {
	if got := RedactSensitiveHeaders(nil); got != nil {
		t.Errorf("got %v, want nil", got)
	}
}

// The virtual key travels in Bifrost's own x-bf-vk header, which no generic credential pattern
// names. It is a credential all the same and is redacted like Authorization, in any casing.
func TestRedactSensitiveHeaders_VirtualKeyHeader(t *testing.T) {
	for _, name := range []string{"x-bf-vk", "X-BF-VK", " x-bf-vk "} {
		if !IsSensitiveHeader(name) {
			t.Errorf("IsSensitiveHeader(%q) = false, want true", name)
		}
	}
	out := RedactSensitiveHeaders(map[string]string{"x-bf-vk": "sk-bf-secret", "x-bf-session-id": "sess-1"})
	if out["x-bf-vk"] != RedactedAttrValue {
		t.Errorf("x-bf-vk = %q, want %q", out["x-bf-vk"], RedactedAttrValue)
	}
	if out["x-bf-session-id"] != "sess-1" {
		t.Errorf("x-bf-session-id = %q, want it preserved", out["x-bf-session-id"])
	}
}

// Ocp-Apim-Subscription-Key carries an Azure AI Speech key or a virtual key, and no generic pattern names it.
func TestIsSensitiveHeader_AzureSpeechKeyHeader(t *testing.T) {
	for _, name := range []string{"ocp-apim-subscription-key", "Ocp-Apim-Subscription-Key"} {
		if !IsSensitiveHeader(name) {
			t.Errorf("IsSensitiveHeader(%q) = false, want true", name)
		}
	}
}

// BenchmarkIsSensitiveHeader measures the redaction check run on every captured header when a
// trace is exported, over a typical request's header names.
func BenchmarkIsSensitiveHeader(b *testing.B) {
	names := []string{"content-type", "user-agent", "accept", "authorization", "x-bf-vk", "x-request-id", "x-api-key", "x-stainless-os", "cookie", "traceparent"}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for _, name := range names {
			_ = IsSensitiveHeader(name)
		}
	}
}

// Relay job validation and Relay Logs redaction share this check, so they agree on every name.
func TestIsCredentialQueryParam(t *testing.T) {
	for _, name := range []string{"api_key", "API-KEY", "apikey", "key", "token", "access_token", "refresh_token", "client_secret",
		"password", "pwd", "sig", "Signature", "X-Amz-Signature", "x-amz-credential", "X-Amz-Security-Token", "x-goog-api-key", " auth_token ",
		"subscription-key", "subscription_key", "x-functions-key"} {
		if !IsCredentialQueryParam(name) {
			t.Errorf("IsCredentialQueryParam(%q) = false, want true", name)
		}
	}
	// Generic words that status APIs use for ordinary values are not credentials.
	for _, name := range []string{"code", "auth", "id", "page", "q", "status", "job_id"} {
		if IsCredentialQueryParam(name) {
			t.Errorf("IsCredentialQueryParam(%q) = true, want false", name)
		}
	}
}

// TestHeaderPatternMatcher pins exact, prefix, "*" and nil behaviour of the compiled matcher,
// and that it agrees with MatchHeaderPattern on every pattern and name.
func TestHeaderPatternMatcher(t *testing.T) {
	compacted := NewHeaderPatternMatcher([]string{"x-team-a*", "x-b*", "x-team-*", "x-team-*", "y*", "x-bb*", "x-team-ab*"})
	if strings.Join(compacted.prefixes, ",") != "x-b,x-team-,y" {
		t.Fatalf("covered and duplicate prefixes must be dropped, got %v", compacted.prefixes)
	}
	if NewHeaderPatternMatcher(nil) != nil || NewHeaderPatternMatcher([]string{"", "  "}) != nil {
		t.Fatal("an empty pattern list must compile to nil")
	}
	var nilMatcher *HeaderPatternMatcher
	if nilMatcher.Matches("x") || nilMatcher.Names("x") || nilMatcher.MatchesAll() {
		t.Fatal("a nil matcher must match nothing")
	}
	patterns := []string{" X-Team-ID ", "x-org-*", "x-org-unit-*", "x-*", "anthropic-beta"}
	m := NewHeaderPatternMatcher(patterns)
	names := []string{"x-team-id", "x-org-unit", "x-anything", "anthropic-beta", "anthropic-version", "y-team-id", ""}
	for _, name := range names {
		want := false
		for _, p := range patterns {
			if MatchHeaderPattern(name, p) {
				want = true
			}
		}
		if got := m.Matches(name); got != want {
			t.Errorf("Matches(%q) = %v, want %v", name, got, want)
		}
	}
	if len(m.prefixes) != 1 || m.prefixes[0] != "x-" {
		t.Errorf("covered prefixes must be dropped, got %v", m.prefixes)
	}
	if !m.Names("x-team-id") || m.Names("x-org-unit") {
		t.Error("Names must report only exact entries")
	}
	star := NewHeaderPatternMatcher([]string{"*", "x-a"})
	if !star.MatchesAll() || !star.Matches("anything") || !star.Names("x-a") || star.Names("anything") {
		t.Error("a bare * matches every name and Names still reports only exact entries")
	}
}

// TestNormalizeHeaderPatterns pins trimming, lowercasing, dropping empties, the wildcard
// position rule, and that the input slice is never modified.
func TestNormalizeHeaderPatterns(t *testing.T) {
	if out, err := NormalizeHeaderPatterns(nil); out != nil || err != nil {
		t.Fatalf("nil input: got %v, %v", out, err)
	}
	in := []string{" X-A ", "", "x-b-*", "*"}
	out, err := NormalizeHeaderPatterns(in)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"x-a", "x-b-*", "*"}
	if len(out) != len(want) {
		t.Fatalf("got %v, want %v", out, want)
	}
	for i := range want {
		if out[i] != want[i] {
			t.Fatalf("got %v, want %v", out, want)
		}
	}
	if in[0] != " X-A " {
		t.Fatal("the input slice must not be modified")
	}
	if out, err := NormalizeHeaderPatterns([]string{""}); err != nil || out == nil || len(out) != 0 {
		t.Fatalf("all-empty input must return an empty non-nil slice, got %v, %v", out, err)
	}
	for _, bad := range []string{"x-*-a", "*x", "**"} {
		if _, err := NormalizeHeaderPatterns([]string{bad}); err == nil {
			t.Errorf("%q must be refused", bad)
		}
	}
}

// BenchmarkHeaderPatternMatcher measures one match against an exact entry, a prefix entry and
// a miss on a matcher with many prefixes.
func BenchmarkHeaderPatternMatcher(b *testing.B) {
	patterns := []string{"x-team-id", "anthropic-beta"}
	for i := 0; i < 32; i++ {
		patterns = append(patterns, "x-p"+string(rune('a'+i%26))+string(rune('a'+i/26))+"-*")
	}
	m := NewHeaderPatternMatcher(patterns)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = m.Matches("x-team-id")
		_ = m.Matches("x-pab-value")
		_ = m.Matches("content-type")
	}
}

// TestValidateForwardHeaderPatterns pins what a provider's forward_headers list accepts at write.
func TestValidateForwardHeaderPatterns(t *testing.T) {
	out, err := ValidateForwardHeaderPatterns([]string{" X-Team-ID ", "x-team-id", "auth*", "x-org-*", ""})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(out, ",") != "x-team-id,auth*,x-org-*" {
		t.Fatalf("got %v", out)
	}
	for _, bad := range []string{"*", "x-*-a", "x team", "x:team", "authorization", "Api-Key", "ocp-apim-subscription-key",
		"x-bf-vk", "x-bf-*", "cookie", "host", "x-api-key", "x-goog-api-key", "xi-api-key", "proxy-authorization",
		"content-length", "connection", "transfer-encoding", "content-type", "Content-Encoding", "accept-encoding", "accept", "te",
		"upgrade", "trailer", "expect", "range"} {
		if _, err := ValidateForwardHeaderPatterns([]string{bad}); err == nil {
			t.Errorf("%q must be refused", bad)
		}
	}
	if out, err := ValidateForwardHeaderPatterns(nil); out != nil || err != nil {
		t.Fatalf("nil list: %v %v", out, err)
	}
}
