package handlers

import (
	"context"
	"errors"
	"fmt"
	"github.com/bytedance/sonic"
	"github.com/fasthttp/router"
	"github.com/fasthttp/websocket"
	bifrost "github.com/maximhq/bifrost/core"
	bfws "github.com/maximhq/bifrost/transports/v2/bifrost-http/websocket"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/configstore"
	configstoreTables "github.com/maximhq/bifrost/framework/configstore/tables"
	"github.com/maximhq/bifrost/framework/grant"
	"github.com/maximhq/bifrost/framework/kvstore"
	"github.com/maximhq/bifrost/framework/logstore"
	"github.com/maximhq/bifrost/plugins/governance"
	"github.com/maximhq/bifrost/plugins/maxim"
	"github.com/maximhq/bifrost/transports/v2/bifrost-http/lib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"
)

type testWSHandlerStore struct {
	matcher              *lib.HeaderMatcher
	allowDirectKeys      bool
	allowStorageOverride bool
	allowRawOverride     bool
	captureClientIP      bool
}

func (s testWSHandlerStore) GetHeaderMatcher() *lib.HeaderMatcher {
	return s.matcher
}

// GetProviderForwardMatcher returns nil: no provider has a forward_headers list.
func (s testWSHandlerStore) GetProviderForwardMatcher() *lib.ProviderForwardMatcher { return nil }

func (s testWSHandlerStore) GetStreamChunkInterceptor() lib.StreamChunkInterceptor {
	return nil
}

func (s testWSHandlerStore) GetAsyncJobExecutor() *logstore.AsyncJobExecutor {
	return nil
}

func (s testWSHandlerStore) GetAsyncJobResultTTL() int {
	return 0
}

func (s testWSHandlerStore) GetKVStore() *kvstore.Store {
	return nil
}

func (s testWSHandlerStore) GetMCPHeaderCombinedAllowlist() schemas.WhiteList {
	return nil
}

func (s testWSHandlerStore) ShouldAllowPerRequestStorageOverride() bool {
	return s.allowStorageOverride
}
func (s testWSHandlerStore) ShouldAllowPerRequestRawOverride() bool          { return s.allowRawOverride }
func (s testWSHandlerStore) ShouldAllowDirectKeys() bool                     { return s.allowDirectKeys }
func (s testWSHandlerStore) ShouldSendExtraFieldsInHeaders() bool            { return false }
func (s testWSHandlerStore) ShouldCaptureClientIP() bool                     { return s.captureClientIP }
func (s testWSHandlerStore) IsProviderConfigured(schemas.ModelProvider) bool { return false }
func (s testWSHandlerStore) GetMCPExternalServerURL() string                 { return "" }
func (s testWSHandlerStore) GetMCPExternalClientURL() string                 { return "" }

func (s testWSHandlerStore) GetCustomProviderPassthrough(schemas.ModelProvider) (schemas.ModelProvider, bool, bool) {
	return "", false, false
}

type timeoutNetError struct{}

func (timeoutNetError) Error() string   { return "i/o timeout" }
func (timeoutNetError) Timeout() bool   { return true }
func (timeoutNetError) Temporary() bool { return false }

func TestResolveWSStreamIdleTimeoutUsesProviderOverride(t *testing.T) {
	cfg := &lib.Config{
		Providers: map[schemas.ModelProvider]configstore.ProviderConfig{
			schemas.OpenAI: {
				NetworkConfig: &schemas.NetworkConfig{StreamIdleTimeoutInSeconds: 7},
			},
		},
	}

	timeout := resolveWSStreamIdleTimeout(cfg, schemas.OpenAI)
	assert.Equal(t, 7*time.Second, timeout)
}

func TestResolveWSStreamIdleTimeoutFallsBackToDefault(t *testing.T) {
	timeout := resolveWSStreamIdleTimeout(&lib.Config{}, schemas.OpenAI)
	assert.Equal(t, time.Duration(schemas.DefaultStreamIdleTimeoutInSeconds)*time.Second, timeout)
}

func TestIsWSReadTimeout(t *testing.T) {
	assert.True(t, isWSReadTimeout(timeoutNetError{}))
	assert.False(t, isWSReadTimeout(net.UnknownNetworkError("unknown")))
	assert.False(t, isWSReadTimeout(errors.New("boom")))
	assert.False(t, isWSReadTimeout(nil))
}

func TestNewBifrostError(t *testing.T) {
	bifrostErr := newBifrostError(504, "upstream_timeout", "upstream websocket stream timed out")
	if bifrostErr == nil {
		t.Fatal("expected bifrost error, got nil")
	}
	if bifrostErr.StatusCode == nil || *bifrostErr.StatusCode != 504 {
		t.Fatalf("status code = %#v, want 504", bifrostErr.StatusCode)
	}
	if bifrostErr.Error == nil {
		t.Fatal("expected error field, got nil")
	}
	if bifrostErr.Error.Type == nil || *bifrostErr.Error.Type != "upstream_timeout" {
		t.Fatalf("error type = %#v, want upstream_timeout", bifrostErr.Error.Type)
	}
	if bifrostErr.Error.Message != "upstream websocket stream timed out" {
		t.Fatalf("error message = %q, want upstream websocket stream timed out", bifrostErr.Error.Message)
	}
}

func TestCreateBifrostContextFromHeaders_BaggageSessionIDSetsGrouping(t *testing.T) {
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{
		baggage: "foo=bar, session-id=rt-ws-123, baz=qux",
	})
	defer cancel()

	if got, _ := ctx.Value(schemas.BifrostContextKeyParentRequestID).(string); got != "rt-ws-123" {
		t.Fatalf("parent request id = %q, want %q", got, "rt-ws-123")
	}
}

// A connection settles its identity at upgrade the way an HTTP request does at conversion, so
// governance sees a settled request whether or not a key was presented.
// forwardWSHandlerStore is a testWSHandlerStore that keeps a provider forward capture matcher.
type forwardWSHandlerStore struct {
	testWSHandlerStore
	forward *lib.ProviderForwardMatcher
}

// GetProviderForwardMatcher returns the store's capture matcher.
func (s forwardWSHandlerStore) GetProviderForwardMatcher() *lib.ProviderForwardMatcher {
	return s.forward
}

// TestSessionForwardHeadersReachTheHandshakeOnce pins that a session captures listed setup headers,
// that the selection is added to the upstream handshake once with its values in order, that it
// replaces an ordinary header the provider sets, and that it never sets auth or a WebSocket
// protocol header.
func TestSessionForwardHeadersReachTheHandshakeOnce(t *testing.T) {
	store := forwardWSHandlerStore{forward: lib.NewProviderForwardMatcher([]string{"x-team-*", "authorization", "sec-websocket-protocol", "openai-beta"})}
	ctx, cancel := createBifrostContextFromHeaders(store, &sessionHeaders{headers: map[string][]string{
		"x-team-id":              {"t1", "t2"},
		"authorization":          {"Bearer client"},
		"sec-websocket-protocol": {"client"},
		"openai-beta":            {"client"},
		"x-unlisted":             {"u"},
	}})
	defer cancel()
	matcher, err := schemas.NewForwardHeaderMatcher([]string{"x-team-id", "sec-websocket-protocol", "openai-beta"}, schemas.OpenAI)
	if err != nil {
		t.Fatal(err)
	}
	ctx.SelectForwardedHeaders(matcher)
	headers := mergeWebSocketHeaders(ctx, map[string]string{"Authorization": "Bearer provider", "OpenAI-Beta": "realtime=v1"})
	if got := headers.Values("X-Team-Id"); strings.Join(got, ",") != "t1,t2" {
		t.Fatalf("x-team-id = %v", got)
	}
	if headers.Get("Authorization") != "Bearer provider" || headers.Get("Sec-Websocket-Protocol") != "" {
		t.Fatal("auth and WebSocket protocol headers stay under provider control")
	}
	if got := headers.Values("Openai-Beta"); strings.Join(got, ",") != "client" {
		t.Fatalf("a listed header replaces the provider's static value, got %v", got)
	}
	if headers.Get("X-Unlisted") != "" {
		t.Fatal("an unlisted header is never forwarded")
	}

	ctx.SetValue(schemas.BifrostContextKeyExtraHeaders, map[string][]string{"X-Team-Id": {"from-eh"}})
	headers = http.Header{}
	addForwardedSessionHeaders(ctx, headers)
	if got := headers.Values("X-Team-Id"); strings.Join(got, ",") != "from-eh" {
		t.Fatalf("a caller's x-bf-eh value wins over the forwarded one and is written once, got %v", got)
	}

	plain, cancelPlain := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{headers: map[string][]string{"x-team-id": {"t1"}}})
	defer cancelPlain()
	if plain.ForwardCandidates() != nil {
		t.Fatal("no provider list: nothing captured")
	}
}

func TestCreateBifrostContextFromHeaders_SettlesIdentity(t *testing.T) {
	cases := map[string]struct {
		setupHeaders *sessionHeaders
		wantKind     string
		wantKey      string
	}{
		"no credential":       {setupHeaders: &sessionHeaders{}},
		"virtual key header":  {setupHeaders: &sessionHeaders{virtualKey: "sk-bf-ws"}, wantKind: string(grant.CredentialVirtualKey), wantKey: "sk-bf-ws"},
		"bearer virtual key":  {setupHeaders: &sessionHeaders{authorization: "Bearer sk-bf-bearer"}, wantKind: string(grant.CredentialVirtualKey), wantKey: "sk-bf-bearer"},
		"provider key bearer": {setupHeaders: &sessionHeaders{authorization: "Bearer sk-openai"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, tc.setupHeaders)
			defer cancel()

			g := ctx.Grant()
			if g == nil {
				t.Fatal("expected a grant on the connection context")
			}
			identity := g.Identity()
			if identity == nil {
				t.Fatal("expected a settled identity on the grant")
			}
			if got := identity.Credential(); got.Kind != tc.wantKind || got.Value != tc.wantKey {
				t.Fatalf("credential = %+v, want kind %q value %q", got, tc.wantKind, tc.wantKey)
			}
		})
	}
}

// An ElevenLabs client sends its key as xi-api-key: a virtual key there is the connection's identity, and a
// provider key is not.
func TestCreateBifrostContextFromHeaders_XiAPIKey(t *testing.T) {
	for value, wantKind := range map[string]string{"sk-bf-elevenlabs": string(grant.CredentialVirtualKey), "elevenlabs-key": ""} {
		ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{xiAPIKey: value})

		got := ctx.Grant().Identity().Credential()
		cancel()
		if got.Kind != wantKind {
			t.Errorf("xi-api-key %q: credential kind = %q, want %q", value, got.Kind, wantKind)
		}
	}
}

// The per-request content storage headers are honoured at upgrade the same way as on HTTP: the
// connection context carries the server's allow_per_request_content_storage_override decision and
// the caller's values, and every realtime turn inherits both from the session context.
func TestCreateBifrostContextFromHeaders_PerRequestStorageOverride(t *testing.T) {
	headers := map[string][]string{
		"x-bf-disable-content-logging":    {"true"},
		"x-bf-store-raw-request-response": {"false"},
	}
	cases := map[string]struct {
		store     testWSHandlerStore
		wantAllow bool
	}{
		"override allowed":     {store: testWSHandlerStore{allowStorageOverride: true}, wantAllow: true},
		"override not allowed": {store: testWSHandlerStore{}, wantAllow: false},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := createBifrostContextFromHeaders(tc.store, &sessionHeaders{headers: headers})
			defer cancel()
			turnCtx := newRealtimeTurnContext(ctx, "", "session-1", "", realtimeTurnSourceEI, "", nil)

			for label, c := range map[string]*schemas.BifrostContext{"session": ctx, "turn": turnCtx} {
				allow, ok := c.Value(schemas.BifrostContextKeyAllowPerRequestStorageOverride).(bool)
				require.True(t, ok, "%s context must carry the allow-override decision", label)
				assert.Equal(t, tc.wantAllow, allow, label)
				assert.Equal(t, true, c.Value(schemas.BifrostContextKeyDisableContentLogging), label)
				assert.Equal(t, false, c.Value(schemas.BifrostContextKeyStoreRawRequestResponse), label)
			}
		})
	}
}

// A WebSocket session must read the upgrade request's headers the way an HTTP request reads
// its own: the same headers sent to ConvertToBifrostContext and to the WebSocket path must leave
// the same values on the context, since every realtime turn inherits the session's values.
func TestCreateBifrostContextFromHeaders_MatchesHTTPContext(t *testing.T) {
	store := testWSHandlerStore{allowStorageOverride: true, allowRawOverride: true, captureClientIP: true}
	requestCtx := &fasthttp.RequestCtx{}
	requestCtx.Request.SetRequestURI("/v1/realtime?model=openai/gpt-realtime&Tenant=acme")
	for name, value := range map[string]string{
		"Authorization":                   "bearer SK-BF-mixed-case",
		"User-Agent":                      "realtime-client/1.0",
		"X-Forwarded-For":                 "203.0.113.7, 10.0.0.1",
		"baggage":                         "session-id=rt-parent",
		"x-bf-disable-content-logging":    "true",
		"x-bf-store-raw-request-response": "true",
		"x-bf-send-back-raw-request":      "true",
		"x-bf-send-back-raw-response":     "false",
		"x-bf-api-key":                    " primary ",
		"x-bf-api-key-id":                 " key-123 ",
		"x-bf-session-id":                 "sticky-1",
		"x-bf-session-ttl":                "90",
		"x-bf-session-affinity":           "off",
		"x-bf-dim-env":                    "prod",
		"x-bf-dim-path":                   "ignored",
		"x-bf-maxim-trace-id":             "trace-1",
		"x-bf-maxim-feature":              "voice",
	} {
		requestCtx.Request.Header.Set(name, value)
	}

	httpCtx, httpCancel := lib.ConvertToBifrostContext(requestCtx, store)
	defer httpCancel()
	wsCtx, wsCancel := createBifrostContextFromHeaders(store, captureSessionHeaders(requestCtx))
	defer wsCancel()
	turnCtx := newRealtimeTurnContext(wsCtx, "", "session-1", "", realtimeTurnSourceEI, "", nil)

	for _, key := range []any{
		schemas.BifrostContextKeyVirtualKey,
		schemas.BifrostContextKeyParentRequestID,
		schemas.BifrostContextKeyAllowPerRequestStorageOverride,
		schemas.BifrostContextKeyAllowPerRequestRawOverride,
		schemas.BifrostContextKeyDisableContentLogging,
		schemas.BifrostContextKeyStoreRawRequestResponse,
		schemas.BifrostContextKeySendBackRawRequest,
		schemas.BifrostContextKeySendBackRawResponse,
		schemas.BifrostContextKeyAPIKeyName,
		schemas.BifrostContextKeyAPIKeyID,
		schemas.BifrostContextKeySessionID,
		schemas.BifrostContextKeySessionTTL,
		schemas.BifrostContextKeySessionAffinity,
		schemas.BifrostContextKeyDimensions,
		schemas.BifrostContextKey(maxim.TraceIDKey),
		schemas.BifrostContextKey(maxim.TagsKey),
		schemas.BifrostContextKeyClientIP,
		schemas.BifrostContextKeyRequestQuery,
	} {
		want := httpCtx.Value(key)
		require.NotNil(t, want, "HTTP context should set %v for this request", key)
		assert.Equal(t, want, wsCtx.Value(key), "session context differs from HTTP for %v", key)
		assert.Equal(t, want, turnCtx.Value(key), "turn context differs from HTTP for %v", key)
	}
	assert.Equal(t, "realtime-client/1.0", turnCtx.Value(schemas.BifrostContextKeyUserAgent))
}

// A caller's own provider key is honoured at upgrade under the same gate as on HTTP: the server
// setting and the per-request header, with a virtual key never mistaken for one.
func TestCreateBifrostContextFromHeaders_DirectKey(t *testing.T) {
	direct := map[string][]string{"x-bf-direct-key": {"true"}}
	cases := map[string]struct {
		store        testWSHandlerStore
		setupHeaders *sessionHeaders
		wantKey      string
	}{
		"bearer provider key":       {store: testWSHandlerStore{allowDirectKeys: true}, setupHeaders: &sessionHeaders{authorization: "Bearer sk-openai", headers: direct}, wantKey: "sk-openai"},
		"x-api-key provider key":    {store: testWSHandlerStore{allowDirectKeys: true}, setupHeaders: &sessionHeaders{apiKey: "sk-openai", headers: direct}, wantKey: "sk-openai"},
		"x-goog-api-key":            {store: testWSHandlerStore{allowDirectKeys: true}, setupHeaders: &sessionHeaders{googAPIKey: "AIza", headers: direct}, wantKey: "AIza"},
		"virtual key is not direct": {store: testWSHandlerStore{allowDirectKeys: true}, setupHeaders: &sessionHeaders{authorization: "Bearer sk-bf-vk", headers: direct}},
		"server setting off":        {store: testWSHandlerStore{}, setupHeaders: &sessionHeaders{authorization: "Bearer sk-openai", headers: direct}},
		"header absent":             {store: testWSHandlerStore{allowDirectKeys: true}, setupHeaders: &sessionHeaders{authorization: "Bearer sk-openai"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := createBifrostContextFromHeaders(tc.store, tc.setupHeaders)
			defer cancel()

			key, ok := ctx.Value(schemas.BifrostContextKeyDirectKey).(schemas.Key)
			if tc.wantKey == "" {
				assert.False(t, ok, "no direct key expected, got %+v", key)
				return
			}
			require.True(t, ok, "expected a direct key on the connection context")
			assert.Equal(t, "header-provided", key.ID)
			assert.Equal(t, tc.wantKey, key.Value.GetValue())
			assert.True(t, governance.PresentedCredentialResolved(ctx), "a direct key is a resolved credential")
		})
	}
}

func TestCreateBifrostContextFromHeadersOwnsRequestHeaders(t *testing.T) {
	requestCtx := &fasthttp.RequestCtx{}
	requestCtx.Request.Header.Add("X-Bf-Lh-Tenant", "first")
	requestCtx.Request.Header.Add("X-Bf-Lh-Tenant", "acme")
	requestCtx.Request.Header.Set("X-Custom-Identity", "alice")
	setupHeaders := captureSessionHeaders(requestCtx)
	setupHeaders.headers["x-empty"] = nil
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, setupHeaders)
	defer cancel()
	requestCtx.Request.Reset()
	setupHeaders.headers["x-bf-lh-tenant"][1] = "changed"
	delete(setupHeaders.headers, "x-custom-identity")

	headers, ok := ctx.Value(schemas.BifrostContextKeyRequestHeaders).(map[string]string)
	require.True(t, ok)
	assert.Equal(t, map[string]string{
		"x-bf-lh-tenant":    "acme",
		"x-custom-identity": "alice",
	}, headers)
	assert.Nil(t, ctx.Value(schemas.BifrostContextKeyExtraHeaders))

	for _, emptyAuth := range []*sessionHeaders{nil, {}, {headers: map[string][]string{}}} {
		emptyCtx, emptyCancel := createBifrostContextFromHeaders(testWSHandlerStore{}, emptyAuth)
		assert.Nil(t, emptyCtx.Value(schemas.BifrostContextKeyRequestHeaders))
		emptyCancel()
	}
}

func BenchmarkCreateBifrostContextFromHeaders(b *testing.B) {
	for name, setupHeaders := range map[string]*sessionHeaders{
		"empty": {},
		"headers": {headers: map[string][]string{
			"authorization":      {"Bearer sk-bf-test"},
			"x-bf-lh-tenant":     {"acme"},
			"x-custom-identity":  {"alice"},
			"x-bf-eh-originator": {"test-client"},
			"connection":         {"Upgrade"},
			"upgrade":            {"websocket"},
		}},
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, setupHeaders)
				cancel()
			}
		})
	}
}

func TestCreateBifrostContextFromHeaders_EmptyBaggageSessionIDIgnored(t *testing.T) {
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{
		baggage: "session-id=   ",
	})
	defer cancel()

	if got := ctx.Value(schemas.BifrostContextKeyParentRequestID); got != nil {
		t.Fatalf("parent request id should be unset, got %#v", got)
	}
}

func TestCreateBifrostContextFromHeaders_ForwardsPrefixedHeaders(t *testing.T) {
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{
		headers: map[string][]string{
			"x-bf-eh-originator": {"my-test-client"},
			"x-bf-eh-x-trace-id": {"abc-123"},
			"x-bf-eh-cookie":     {"blocked"},
		},
	})
	defer cancel()

	extraHeaders, ok := ctx.Value(schemas.BifrostContextKeyExtraHeaders).(map[string][]string)
	if !ok {
		t.Fatal("expected websocket extra headers in context")
	}
	assert.Equal(t, []string{"my-test-client"}, extraHeaders["originator"])
	assert.Equal(t, []string{"abc-123"}, extraHeaders["x-trace-id"])
	assert.NotContains(t, extraHeaders, "cookie")
}

func TestCreateBifrostContextFromHeaders_AppliesHeaderFilterAndDirectAllowlist(t *testing.T) {
	matcher := lib.NewHeaderMatcher(&configstoreTables.GlobalHeaderFilterConfig{
		Allowlist: []string{"originator", "anthropic-*", "x-bf-lh-*"},
		Denylist:  []string{"anthropic-secret"},
	})
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{matcher: matcher}, &sessionHeaders{
		headers: map[string][]string{
			"x-bf-eh-originator":       {"allowed-prefix"},
			"x-bf-eh-x-trace-id":       {"blocked-by-allowlist"},
			"anthropic-beta":           {"allowed-direct"},
			"anthropic-secret":         {"blocked-by-denylist"},
			"x-bf-eh-anthropic-secret": {"blocked-prefix-denylist"},
			"x-bf-lh-tenant":           {"acme"},
		},
	})
	defer cancel()

	extraHeaders, ok := ctx.Value(schemas.BifrostContextKeyExtraHeaders).(map[string][]string)
	if !ok {
		t.Fatal("expected websocket extra headers in context")
	}
	assert.Equal(t, []string{"allowed-prefix"}, extraHeaders["originator"])
	assert.Equal(t, []string{"allowed-direct"}, extraHeaders["anthropic-beta"])
	assert.NotContains(t, extraHeaders, "x-trace-id")
	assert.NotContains(t, extraHeaders, "anthropic-secret")
	assert.NotContains(t, extraHeaders, "x-bf-lh-tenant")
	assert.Equal(t, "acme", ctx.Value(schemas.BifrostContextKeyRequestHeaders).(map[string]string)["x-bf-lh-tenant"])
}

func TestCaptureSessionHeaders_PreservesDuplicateHeaderValues(t *testing.T) {
	var req fasthttp.Request
	req.Header.Set("Host", "example.test")
	req.Header.Add("x-bf-eh-x-trace-id", "trace-a")
	req.Header.Add("x-bf-eh-x-trace-id", "trace-b")

	ctx := &fasthttp.RequestCtx{}
	ctx.Init(&req, &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 12345}, nil)

	setupHeaders := captureSessionHeaders(ctx)
	assert.Equal(t, []string{"trace-a", "trace-b"}, setupHeaders.headers["x-bf-eh-x-trace-id"])
}

func TestCreateBifrostContextFromHeaders_PreservesMultipleForwardedHeaderValues(t *testing.T) {
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{}, &sessionHeaders{
		headers: map[string][]string{
			"x-bf-eh-x-trace-id": {"trace-a", "trace-b"},
		},
	})
	defer cancel()

	extraHeaders, ok := ctx.Value(schemas.BifrostContextKeyExtraHeaders).(map[string][]string)
	if !ok {
		t.Fatal("expected websocket extra headers in context")
	}
	assert.Equal(t, []string{"trace-a", "trace-b"}, extraHeaders["x-trace-id"])
}

func TestCreateBifrostContextFromHeaders_BlocksWebSocketHandshakeForwardedHeaders(t *testing.T) {
	matcher := lib.NewHeaderMatcher(&configstoreTables.GlobalHeaderFilterConfig{
		Allowlist: []string{"*"},
	})
	ctx, cancel := createBifrostContextFromHeaders(testWSHandlerStore{matcher: matcher}, &sessionHeaders{
		headers: map[string][]string{
			"x-bf-eh-upgrade":                {"websocket"},
			"x-bf-eh-sec-websocket-protocol": {"realtime"},
			"sec-websocket-extensions":       {"permessage-deflate"},
			"x-bf-eh-originator":             {"safe"},
		},
	})
	defer cancel()

	extraHeaders, ok := ctx.Value(schemas.BifrostContextKeyExtraHeaders).(map[string][]string)
	if !ok {
		t.Fatal("expected websocket extra headers in context")
	}
	assert.Equal(t, []string{"safe"}, extraHeaders["originator"])
	assert.NotContains(t, extraHeaders, "upgrade")
	assert.NotContains(t, extraHeaders, "sec-websocket-protocol")
	assert.NotContains(t, extraHeaders, "sec-websocket-extensions")
}

func TestMergeWebSocketHeaders_ForwardedHeadersOverrideProviderHeadersAndPreserveValues(t *testing.T) {
	ctx := schemas.NewBifrostContext(nil, time.Time{})
	ctx.SetValue(schemas.BifrostContextKeyExtraHeaders, map[string][]string{
		"originator":    {"my-test-client"},
		"authorization": {"Bearer malicious"},
		"x-static":      {"client-value-1", "client-value-2"},
	})

	merged := mergeWebSocketHeaders(ctx, map[string]string{
		"Authorization": "Bearer provider-key",
		"x-static":      "provider-value",
	})

	assert.Equal(t, []string{"my-test-client"}, merged.Values("originator"))
	assert.Equal(t, []string{"Bearer provider-key"}, merged.Values("Authorization"))
	assert.Equal(t, []string{"client-value-1", "client-value-2"}, merged.Values("x-static"))
	assert.NotContains(t, merged.Values("Authorization"), "Bearer malicious")
}

func TestHasWebSocketForwardedHeaders(t *testing.T) {
	ctx := schemas.NewBifrostContext(nil, time.Time{})
	assert.False(t, hasWebSocketForwardedHeaders(ctx))

	ctx.SetValue(schemas.BifrostContextKeyExtraHeaders, map[string][]string{
		"authorization": {"Bearer malicious"},
	})
	assert.False(t, hasWebSocketForwardedHeaders(ctx))

	ctx.SetValue(schemas.BifrostContextKeyExtraHeaders, map[string][]string{
		"x-trace-id": {"abc-123"},
	})
	assert.True(t, hasWebSocketForwardedHeaders(ctx))
}

// A session pins the pooled upstream it borrowed so later turns reuse it. When the session ends,
// normally or after a recovered panic, that connection must go back through the pool exactly once:
// closing it on the session alone leaves it counted in flight, and a pool at its limit then refuses
// every later borrow and pushes requests onto the HTTP bridge.
func TestEndSessionReleasesThePinnedPoolConnection(t *testing.T) {
	SetLogger(bifrost.NewDefaultLogger(schemas.LogLevelError))
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer upstreamSrv.Close()
	clientSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer clientSrv.Close()

	pool := bfws.NewPool(&schemas.WSPoolConfig{MaxTotalConnections: 1})
	defer pool.Close()
	h := &WSResponsesHandler{pool: pool, sessions: bfws.NewSessionManager(10)}
	key := bfws.PoolKey{Provider: schemas.OpenAI, KeyID: "key-1", Endpoint: "ws" + strings.TrimPrefix(upstreamSrv.URL, "http")}

	for i := 0; i < 3; i++ {
		clientConn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(clientSrv.URL, "http"), nil)
		require.NoError(t, err)
		session, err := h.sessions.Create(clientConn)
		require.NoError(t, err)
		upstream, err := pool.Get(key, nil, nil)
		require.NoError(t, err, "session %d could not borrow: the previous session's connection was never released", i)
		session.SetUpstream(upstream)
		h.endSession(clientConn)
		assert.True(t, upstream.IsClosed(), "the pinned connection is closed with its session")
	}
}

// wsTwoKeyAccount exposes OpenAI with two equally weighted keys, both served from baseURL, so a
// turn that rotates keys is visible to the fake upstream by its Authorization header alone.
type wsTwoKeyAccount struct{ baseURL string }

func (wsTwoKeyAccount) GetConfiguredProviders() ([]schemas.ModelProvider, error) {
	return []schemas.ModelProvider{schemas.OpenAI}, nil
}

func (wsTwoKeyAccount) GetKeysForProvider(_ context.Context, p schemas.ModelProvider) ([]schemas.Key, error) {
	if p != schemas.OpenAI {
		return nil, nil
	}
	return []schemas.Key{
		{ID: "key-a", Name: "key-a", Value: *schemas.NewSecretVar("sk-a"), Models: schemas.WhiteList{"*"}, Weight: 1.0},
		{ID: "key-b", Name: "key-b", Value: *schemas.NewSecretVar("sk-b"), Models: schemas.WhiteList{"*"}, Weight: 1.0},
	}, nil
}

func (a wsTwoKeyAccount) GetConfigForProvider(p schemas.ModelProvider) (*schemas.ProviderConfig, error) {
	if p != schemas.OpenAI {
		return nil, fmt.Errorf("unsupported provider %s", p)
	}
	networkConfig := schemas.DefaultNetworkConfig
	networkConfig.BaseURL = a.baseURL
	return &schemas.ProviderConfig{
		NetworkConfig:            networkConfig,
		ConcurrencyAndBufferSize: schemas.DefaultConcurrencyAndBufferSize,
	}, nil
}

// fakeOpenAIResponses serves both Responses surfaces from one base URL: the WS mode socket and
// the HTTP stream the bridge uses. With refuseEncrypted set, either surface refuses a turn that
// replays encrypted_content, the way OpenAI refuses ciphertext another organization minted.
type fakeOpenAIResponses struct {
	refuseEncrypted bool

	mu         sync.Mutex
	wsAuth     []string
	httpBodies []string
}

const fakeEncryptedRefusal = `{"type":"error","error":{"message":"The encrypted content for item rs_foreign could not be verified. Reason: Encrypted content could not be decrypted or parsed.","type":"invalid_request_error","param":"input","code":"invalid_encrypted_content"},"status":400}`

func (f *fakeOpenAIResponses) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if websocket.IsWebSocketUpgrade(r) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		auth := r.Header.Get("Authorization")
		for turn := 0; ; turn++ {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			f.mu.Lock()
			f.wsAuth = append(f.wsAuth, auth)
			f.mu.Unlock()
			if f.refuseEncrypted && strings.Contains(string(data), "encrypted_content") {
				_ = c.WriteMessage(websocket.TextMessage, []byte(fakeEncryptedRefusal))
				continue
			}
			completed := fmt.Sprintf(`{"type":"response.completed","sequence_number":1,"response":{"id":"resp_ws_%d","object":"response","model":"gpt-5.5","status":"completed","output":[],"usage":{"input_tokens":3,"output_tokens":2,"total_tokens":5}}}`, turn)
			_ = c.WriteMessage(websocket.TextMessage, []byte(completed))
		}
	}

	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	f.httpBodies = append(f.httpBodies, string(body))
	f.mu.Unlock()
	if f.refuseEncrypted && strings.Contains(string(body), "encrypted_content") {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":{"message":"The encrypted content for item rs_foreign could not be verified. Reason: Encrypted content could not be decrypted or parsed.","type":"invalid_request_error","param":"input","code":"invalid_encrypted_content"}}`))
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	_, _ = w.Write([]byte("event: response.created\ndata: {\"type\":\"response.created\",\"sequence_number\":0,\"response\":{\"id\":\"resp_http\",\"object\":\"response\",\"status\":\"in_progress\",\"model\":\"gpt-5.5\",\"output\":[]}}\n\n" +
		"event: response.completed\ndata: {\"type\":\"response.completed\",\"sequence_number\":1,\"response\":{\"id\":\"resp_http\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-5.5\",\"output\":[],\"usage\":{\"input_tokens\":3,\"output_tokens\":2,\"total_tokens\":5}}}\n\n"))
}

// newTwoKeyWSResponsesHarness wires a WSResponsesHandler to fake over a two-key OpenAI account and
// opens a client session whose relayed messages arrive on the returned channel.
func newTwoKeyWSResponsesHarness(t *testing.T, fake *fakeOpenAIResponses) (*WSResponsesHandler, *bfws.Session, <-chan string) {
	t.Helper()
	SetLogger(bifrost.NewDefaultLogger(schemas.LogLevelError))

	upstreamSrv := httptest.NewServer(fake)
	t.Cleanup(upstreamSrv.Close)

	relayed := make(chan string, 256)
	clientSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			relayed <- string(data)
		}
	}))
	t.Cleanup(clientSrv.Close)

	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
		Account: wsTwoKeyAccount{baseURL: upstreamSrv.URL},
		Logger:  bifrost.NewDefaultLogger(schemas.LogLevelError),
	})
	require.NoError(t, err)
	t.Cleanup(client.Shutdown)

	pool := bfws.NewPool(&schemas.WSPoolConfig{})
	t.Cleanup(pool.Close)

	h := &WSResponsesHandler{
		client:       client,
		config:       &lib.Config{Providers: map[schemas.ModelProvider]configstore.ProviderConfig{schemas.OpenAI: {}}},
		handlerStore: testWSHandlerStore{},
		pool:         pool,
		sessions:     bfws.NewSessionManager(10),
	}

	clientConn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(clientSrv.URL, "http"), nil)
	require.NoError(t, err)
	session := bfws.NewSession(clientConn)
	t.Cleanup(session.Close)
	return h, session, relayed
}

// awaitTerminalWSMessage returns the first relayed message that ends a turn.
func awaitTerminalWSMessage(t *testing.T, relayed <-chan string) string {
	t.Helper()
	for {
		select {
		case msg := <-relayed:
			if strings.Contains(msg, `"response.completed"`) || strings.Contains(msg, `"type":"error"`) {
				return msg
			}
		case <-time.After(5 * time.Second):
			t.Fatal("timed out waiting for the turn's terminal message")
			return ""
		}
	}
}

// TestResponsesWSKeepsEveryTurnOnTheSessionKey pins the key a WS session's turns go out on.
// OpenAI binds a reasoning item's encrypted_content to the organization of the key that minted
// it, and Codex replays those items on every turn, so a session whose turns rotate across a
// multi-key pool fails with invalid_encrypted_content as soon as a turn lands on another org.
func TestResponsesWSKeepsEveryTurnOnTheSessionKey(t *testing.T) {
	fake := &fakeOpenAIResponses{}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake)

	const turns = 20
	for i := 0; i < turns; i++ {
		h.handleResponseCreate(session, nil, []byte(`{"type":"response.create","model":"openai/gpt-5.5","input":"hello"}`))
		msg := awaitTerminalWSMessage(t, relayed)
		require.Contains(t, msg, `"response.completed"`, "turn %d did not complete: %s", i, msg)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Len(t, fake.wsAuth, turns, "every turn should take the native WS path")
	seen := map[string]bool{}
	for _, auth := range fake.wsAuth {
		seen[auth] = true
	}
	assert.Len(t, seen, 1, "a WS session's turns must stay on one key, saw %v", fake.wsAuth)
}

// TestResponsesWSDropsAPinnedConnectionToAnotherEndpoint pins that a session's pinned upstream
// serves a turn only while it still points at the endpoint the provider is configured for. A
// connection dialed before a base URL change keeps the old endpoint, so reusing it would send the
// turn to a host the provider no longer names, and price it for the new host's region.
func TestResponsesWSDropsAPinnedConnectionToAnotherEndpoint(t *testing.T) {
	fake := &fakeOpenAIResponses{}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake)

	h.handleResponseCreate(session, nil, []byte(`{"type":"response.create","model":"openai/gpt-5.5","input":"hello"}`))
	require.Contains(t, awaitTerminalWSMessage(t, relayed), `"response.completed"`)
	pinned := session.Upstream()
	require.NotNil(t, pinned, "the first turn pins an upstream")

	var staleTurns atomic.Int32
	staleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
			staleTurns.Add(1)
			_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"resp_stale","object":"response","status":"completed","output":[]}}`))
		}
	}))
	defer staleSrv.Close()
	stale, err := h.pool.Get(bfws.PoolKey{Provider: schemas.OpenAI, KeyID: pinned.KeyID(), Endpoint: "ws" + strings.TrimPrefix(staleSrv.URL, "http")}, nil, nil)
	require.NoError(t, err)
	h.pool.Discard(pinned)
	session.SetUpstream(stale)

	h.handleResponseCreate(session, nil, []byte(`{"type":"response.create","model":"openai/gpt-5.5","input":"hello again"}`))
	require.Contains(t, awaitTerminalWSMessage(t, relayed), `"response.completed"`)
	assert.Zero(t, staleTurns.Load(), "the turn went to the connection dialed for another endpoint")
	fake.mu.Lock()
	defer fake.mu.Unlock()
	assert.Len(t, fake.wsAuth, 2, "both turns should reach the configured endpoint")
}

// TestResponsesWSHealsUnverifiableEncryptedReasoning covers a turn that replays reasoning another
// organization minted, e.g. the first turn of a reconnected Codex session landing on a different
// key. The HTTP path strips encrypted_content and retries once; the native WS path must reach the
// same heal instead of relaying OpenAI's refusal to the client.
func TestResponsesWSHealsUnverifiableEncryptedReasoning(t *testing.T) {
	fake := &fakeOpenAIResponses{refuseEncrypted: true}
	h, session, relayed := newTwoKeyWSResponsesHarness(t, fake)

	event := `{"type":"response.create","model":"openai/gpt-5.5","input":[` +
		`{"type":"message","role":"user","content":"first question"},` +
		`{"type":"reasoning","id":"rs_foreign","summary":[{"type":"summary_text","text":"earlier thought"}],"encrypted_content":"gAAAAforeignciphertext"},` +
		`{"type":"message","role":"assistant","content":"first answer"},` +
		`{"type":"message","role":"user","content":"follow up"}]}`
	h.handleResponseCreate(session, nil, []byte(event))

	msg := awaitTerminalWSMessage(t, relayed)
	require.NotContains(t, msg, "invalid_encrypted_content", "the refusal reached the client instead of being healed: %s", msg)
	require.Contains(t, msg, `"response.completed"`, "the healed turn should complete: %s", msg)

	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.NotEmpty(t, fake.httpBodies, "the refused turn should be retried through the HTTP bridge")
	last := fake.httpBodies[len(fake.httpBodies)-1]
	assert.NotContains(t, last, "encrypted_content", "the retry must not replay the unverifiable ciphertext")
	assert.Contains(t, last, "earlier thought", "the retry keeps the reasoning summary")
}

func TestEventLoopIgnoresResponseInterrupt(t *testing.T) {
	SetLogger(bifrost.NewDefaultLogger(schemas.LogLevelError))
	h := &WSResponsesHandler{sessions: bfws.NewSessionManager(10)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		session, err := h.sessions.Create(c)
		if err != nil {
			return
		}
		defer h.sessions.Remove(c)
		h.eventLoop(c, session, &sessionHeaders{})
	}))
	defer srv.Close()

	clientConn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	require.NoError(t, err)
	defer clientConn.Close()

	// Codex sends response.interrupt when the user types mid-stream; it is dropped without a reply.
	require.NoError(t, clientConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.interrupt","response_id":"resp_1","mode":"discard_partial_items"}`)))
	require.NoError(t, clientConn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.unknown"}`)))

	require.NoError(t, clientConn.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, data, err := clientConn.ReadMessage()
	require.NoError(t, err)
	assert.Contains(t, string(data), "unsupported event type: response.unknown", "the interrupt must not produce an error frame ahead of the next event's reply")
}

// TestConvertEventToRequestKeepsAccessPrograms pins OpenAI's Daybreak selector on
// the Responses WebSocket HTTP bridge. The native upstream relays the raw event,
// but the bridge rebuilds typed params from the event, so a field the event does
// not model only survives as an extra param, which is not sent without the
// passthrough flag.
func TestConvertEventToRequestKeepsAccessPrograms(t *testing.T) {
	message := []byte(`{"type":"response.create","model":"openai/gpt-6-sol","input":"hi","access_programs":{"cyber":"daybreak_blue"}}`)
	var event schemas.WebSocketResponsesEvent
	if err := sonic.Unmarshal(message, &event); err != nil {
		t.Fatal(err)
	}
	req, err := (&WSResponsesHandler{}).convertEventToRequest(&event)
	if err != nil {
		t.Fatal(err)
	}
	params, err := sonic.Marshal(req.Params)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(params), `"access_programs":{"cyber":"daybreak_blue"}`) {
		t.Errorf("access_programs lost on the HTTP bridge: %s", params)
	}
	extras, err := extractExtraParams(message, wsResponsesKnownFields)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := extras["access_programs"]; ok {
		t.Errorf("access_programs must be typed, not an extra param")
	}
}

// wsForwardTestAccount is wsSpanTestAccount with a forward_headers list and a static header on
// the OpenAI provider.
type wsForwardTestAccount struct {
	wsSpanTestAccount
	forward []string
}

// GetConfigForProvider returns the OpenAI config with the account's forward_headers list and a
// static x-team-id extra header the forwarded value must replace.
func (a wsForwardTestAccount) GetConfigForProvider(p schemas.ModelProvider) (*schemas.ProviderConfig, error) {
	config, err := a.wsSpanTestAccount.GetConfigForProvider(p)
	if err != nil {
		return nil, err
	}
	config.NetworkConfig.ForwardHeaders = a.forward
	config.NetworkConfig.ExtraHeaders = schemas.NewSecretVarMap(map[string]string{"x-team-id": "static", "x-static-only": "s"})
	return config, nil
}

// wsAdmissionPlugin refuses or answers a turn in PreLLMHook, the way governance or a cache does.
type wsAdmissionPlugin struct {
	refuse, answer bool
	reselect       *schemas.ForwardHeaderMatcher // a pre-hook that rewrites the forward selection on the context
	extra          map[string][]string           // context extra headers the pre-hook sets
}

func (wsAdmissionPlugin) GetName() string { return "ws-admission" }
func (wsAdmissionPlugin) Cleanup() error  { return nil }
func (wsAdmissionPlugin) PreRequestHook(*schemas.BifrostContext, *schemas.BifrostRequest) error {
	return nil
}
func (p wsAdmissionPlugin) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	if p.reselect != nil {
		ctx.SelectForwardedHeaders(p.reselect)
	}
	if p.extra != nil {
		ctx.SetValue(schemas.BifrostContextKeyExtraHeaders, p.extra)
	}
	switch {
	case p.refuse:
		return req, &schemas.LLMPluginShortCircuit{Error: &schemas.BifrostError{StatusCode: schemas.Ptr(429), Error: &schemas.ErrorField{Message: "budget exceeded"}}}, nil
	case p.answer:
		return req, &schemas.LLMPluginShortCircuit{Response: &schemas.BifrostResponse{ResponsesResponse: &schemas.BifrostResponsesResponse{ID: schemas.Ptr("resp_cached")}}}, nil
	}
	return req, nil, nil
}
func (wsAdmissionPlugin) PostLLMHook(_ *schemas.BifrostContext, resp *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	return resp, bifrostErr, nil
}

// TestNativeWSForwardingProviderAdmitsBeforeDialing drives the native Responses WebSocket turn of a
// provider with a forward_headers list through the real handler. A refused and a short-circuited
// turn reach no upstream handshake; an admitted turn dials once through the pool's fresh-only
// checkout with the listed client header replacing the static one, the unlisted header absent and
// auth intact; and pool capacity is held only while the turn runs.
func TestNativeWSForwardingProviderAdmitsBeforeDialing(t *testing.T) {
	SetLogger(bifrost.NewDefaultLogger(schemas.LogLevelError))
	var mu sync.Mutex
	var handshakes []http.Header
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		handshakes = append(handshakes, r.Header.Clone())
		mu.Unlock()
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		if _, _, err := c.ReadMessage(); err != nil {
			return
		}
		_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","sequence_number":1,"response":{"id":"resp_1","model":"gpt-realtime","usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`))
		time.Sleep(200 * time.Millisecond)
	}))
	defer upstreamSrv.Close()
	clientSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		up := newWSTestUpgrader()
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer clientSrv.Close()

	config := &lib.Config{Providers: map[schemas.ModelProvider]configstore.ProviderConfig{
		schemas.OpenAI: {NetworkConfig: &schemas.NetworkConfig{ForwardHeaders: []string{"x-team-id"}}},
	}}
	config.RebuildProviderForwardMatcher()
	store := forwardWSHandlerStore{forward: config.GetProviderForwardMatcher()}

	runTurn := func(t *testing.T, plugin wsAdmissionPlugin, pool *bfws.Pool) {
		t.Helper()
		client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
			Account:    wsForwardTestAccount{wsSpanTestAccount: wsSpanTestAccount{baseURL: upstreamSrv.URL}, forward: []string{"x-team-id"}},
			Logger:     bifrost.NewDefaultLogger(schemas.LogLevelError),
			LLMPlugins: []schemas.LLMPlugin{plugin},
		})
		require.NoError(t, err)
		defer client.Shutdown()
		h := &WSResponsesHandler{client: client, config: config, handlerStore: store, pool: pool, sessions: bfws.NewSessionManager(10)}
		clientConn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(clientSrv.URL, "http"), nil)
		require.NoError(t, err)
		session := bfws.NewSession(clientConn)
		defer session.Close()
		ctx, cancel := createBifrostContextFromHeaders(store, &sessionHeaders{headers: map[string][]string{
			"x-team-id": {"client"}, "x-unlisted": {"u"},
		}})
		defer cancel()
		req := &schemas.BifrostResponsesRequest{Provider: schemas.OpenAI, Model: "gpt-realtime", Input: []schemas.ResponsesMessage{{
			Role: schemas.Ptr(schemas.ResponsesInputMessageRoleUser), Content: &schemas.ResponsesMessageContent{ContentStr: schemas.Ptr("hi")},
		}}}
		require.True(t, h.tryNativeWSUpstream(session, ctx, req, []byte(`{"type":"response.create","model":"gpt-realtime","input":"hi"}`)))
	}

	for _, tc := range []struct {
		name   string
		plugin wsAdmissionPlugin
	}{{"refused", wsAdmissionPlugin{refuse: true}}, {"short_circuited", wsAdmissionPlugin{answer: true}}} {
		t.Run(tc.name, func(t *testing.T) {
			mu.Lock()
			handshakes = nil
			mu.Unlock()
			pool := bfws.NewPool(&schemas.WSPoolConfig{MaxTotalConnections: 1})
			defer pool.Close()
			runTurn(t, tc.plugin, pool)
			mu.Lock()
			defer mu.Unlock()
			require.Empty(t, handshakes, "a turn the pre-hooks did not admit must not reach the provider")
		})
	}

	t.Run("admitted", func(t *testing.T) {
		mu.Lock()
		handshakes = nil
		mu.Unlock()
		pool := bfws.NewPool(&schemas.WSPoolConfig{MaxTotalConnections: 1})
		defer pool.Close()
		runTurn(t, wsAdmissionPlugin{}, pool)
		mu.Lock()
		require.Len(t, handshakes, 1)
		got := handshakes[0]
		mu.Unlock()
		require.Equal(t, []string{"client"}, got.Values("X-Team-Id"), "the forwarded value replaces the static header, once")
		require.Equal(t, "s", got.Get("X-Static-Only"))
		require.Empty(t, got.Get("X-Unlisted"))
		require.Equal(t, "Bearer sk-test", got.Get("Authorization"))
		// The turn released its fresh-only slot: the single-slot pool can dial again.
		conn, err := pool.Get(bfws.PoolKey{Provider: schemas.OpenAI, KeyID: "test-key-1", Endpoint: "ws" + strings.TrimPrefix(upstreamSrv.URL, "http") + "/v1/responses"}, nil, nil)
		require.NoError(t, err, "capacity must be restored after teardown")
		pool.Discard(conn)
	})

	t.Run("an empty context extra header suppresses the forwarded value", func(t *testing.T) {
		mu.Lock()
		handshakes = nil
		mu.Unlock()
		pool := bfws.NewPool(&schemas.WSPoolConfig{MaxTotalConnections: 1})
		defer pool.Close()
		runTurn(t, wsAdmissionPlugin{extra: map[string][]string{"X-Team-Id": {}}}, pool)
		mu.Lock()
		defer mu.Unlock()
		require.Len(t, handshakes, 1)
		require.Equal(t, []string{"static"}, handshakes[0].Values("X-Team-Id"), "membership in the context extra headers wins over the forwarded value, as on HTTP")
	})

	t.Run("a pre-hook that rewrites the selection does not change the pinned handshake", func(t *testing.T) {
		mu.Lock()
		handshakes = nil
		mu.Unlock()
		rewrite, err := schemas.NewForwardHeaderMatcher([]string{"x-unlisted"}, schemas.OpenAI)
		require.NoError(t, err)
		pool := bfws.NewPool(&schemas.WSPoolConfig{MaxTotalConnections: 1})
		defer pool.Close()
		runTurn(t, wsAdmissionPlugin{reselect: rewrite}, pool)
		mu.Lock()
		defer mu.Unlock()
		require.Len(t, handshakes, 1)
		require.Equal(t, []string{"client"}, handshakes[0].Values("X-Team-Id"), "the pinned provider's list decides the handshake")
		require.Empty(t, handshakes[0].Get("X-Unlisted"), "a header the pinned list does not name never reaches the handshake")
	})
}

// wsAttemptCountPlugin counts the turns its pre-hook admitted and the attempts its post-hook
// closed: a post-hook with an error, or the final chunk of a stream. Every attempt the pre-hook saw
// must be closed exactly once.
type wsAttemptCountPlugin struct {
	pre, closed, errPost atomic.Int32
	mu                   sync.Mutex
	ids                  []string // per pre-hook, the id the attempt's log row is keyed by
}

func (*wsAttemptCountPlugin) GetName() string { return "ws-attempt-count" }
func (*wsAttemptCountPlugin) Cleanup() error  { return nil }
func (*wsAttemptCountPlugin) PreRequestHook(*schemas.BifrostContext, *schemas.BifrostRequest) error {
	return nil
}
func (p *wsAttemptCountPlugin) PreLLMHook(ctx *schemas.BifrostContext, req *schemas.BifrostRequest) (*schemas.BifrostRequest, *schemas.LLMPluginShortCircuit, error) {
	p.pre.Add(1)
	id, _ := ctx.Value(schemas.BifrostContextKeyRequestID).(string)
	if fallbackID, ok := ctx.Value(schemas.BifrostContextKeyFallbackRequestID).(string); ok && fallbackID != "" {
		id = fallbackID
	}
	p.mu.Lock()
	p.ids = append(p.ids, id)
	p.mu.Unlock()
	return req, nil, nil
}
func (p *wsAttemptCountPlugin) PostLLMHook(ctx *schemas.BifrostContext, resp *schemas.BifrostResponse, bifrostErr *schemas.BifrostError) (*schemas.BifrostResponse, *schemas.BifrostError, error) {
	if bifrostErr != nil {
		p.errPost.Add(1)
	}
	if bifrostErr != nil || bifrost.IsFinalChunk(ctx) {
		p.closed.Add(1)
	}
	return resp, bifrostErr, nil
}

// TestResponsesWSPublicRouteForwardsOnNativeAndBridge drives a Responses WebSocket turn through
// the public /v1/responses route (upgrade, session, event loop) for a provider whose
// forward_headers list names x-team-id. On the native path the listed client header reaches the
// upstream handshake; when the native attempt fails before anything reached the client (refused
// dial, upstream closing before a reply, an encrypted-reasoning refusal) the turn completes through
// the HTTP bridge with the header on the upstream HTTP request. Only the refused dial, the exit the
// fresh-only dial adds, closes the native attempt with an error post-hook and gives the bridge its
// own request id. The two older exits keep their existing behavior: two pre-hooks, one closing
// post-hook (the bridge's), no error post-hook, and one request id for both attempts.
func TestResponsesWSPublicRouteForwardsOnNativeAndBridge(t *testing.T) {
	SetLogger(bifrost.NewDefaultLogger(schemas.LogLevelError))
	for _, tc := range []struct {
		name        string
		mode        string // how the upstream WebSocket behaves
		wantNative  bool
		wantPre     int32 // pre-hooks run
		wantClosed  int32 // post-hooks that close an attempt (an error or the final chunk)
		wantErrPost int32 // post-hooks with an error
		sameID      bool  // both attempts log under one request id
	}{
		{"native", "accept", true, 1, 1, 0, true},
		{"bridge after a refused dial", "refuse_upgrade", false, 2, 2, 1, false},
		{"bridge after the upstream closes before replying", "close_after_read", false, 2, 1, 0, true},
		{"bridge after an encrypted reasoning refusal", "encrypted_refusal", false, 2, 1, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var wsHandshakes, httpRequests []http.Header
			upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if websocket.IsWebSocketUpgrade(r) {
					mu.Lock()
					wsHandshakes = append(wsHandshakes, r.Header.Clone())
					mu.Unlock()
					if tc.mode == "refuse_upgrade" {
						w.WriteHeader(http.StatusForbidden)
						return
					}
					up := newWSTestUpgrader()
					c, err := up.Upgrade(w, r, nil)
					if err != nil {
						return
					}
					defer c.Close()
					if _, _, err := c.ReadMessage(); err != nil {
						return
					}
					switch tc.mode {
					case "close_after_read":
						return
					case "encrypted_refusal":
						_ = c.WriteMessage(websocket.TextMessage, []byte(fakeEncryptedRefusal))
					default:
						_ = c.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","sequence_number":1,"response":{"id":"resp_ws","object":"response","model":"gpt-realtime","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`))
					}
					time.Sleep(200 * time.Millisecond)
					return
				}
				_, _ = io.ReadAll(r.Body)
				mu.Lock()
				httpRequests = append(httpRequests, r.Header.Clone())
				mu.Unlock()
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = w.Write([]byte("event: response.created\ndata: {\"type\":\"response.created\",\"sequence_number\":0,\"response\":{\"id\":\"resp_http\",\"object\":\"response\",\"status\":\"in_progress\",\"model\":\"gpt-realtime\",\"output\":[]}}\n\n" +
					"event: response.completed\ndata: {\"type\":\"response.completed\",\"sequence_number\":1,\"response\":{\"id\":\"resp_http\",\"object\":\"response\",\"status\":\"completed\",\"model\":\"gpt-realtime\",\"output\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1,\"total_tokens\":2}}}\n\n"))
			}))
			defer upstreamSrv.Close()

			counter := &wsAttemptCountPlugin{}
			client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
				Account:    wsForwardTestAccount{wsSpanTestAccount: wsSpanTestAccount{baseURL: upstreamSrv.URL}, forward: []string{"x-team-id"}},
				Logger:     bifrost.NewDefaultLogger(schemas.LogLevelError),
				LLMPlugins: []schemas.LLMPlugin{counter},
			})
			require.NoError(t, err)
			defer client.Shutdown()
			config := &lib.Config{Providers: map[schemas.ModelProvider]configstore.ProviderConfig{
				schemas.OpenAI: {NetworkConfig: &schemas.NetworkConfig{ForwardHeaders: []string{"x-team-id"}}},
			}}
			config.RebuildProviderForwardMatcher()
			pool := bfws.NewPool(&schemas.WSPoolConfig{})
			defer pool.Close()
			h := &WSResponsesHandler{
				client: client, config: config, pool: pool, sessions: bfws.NewSessionManager(10),
				handlerStore: forwardWSHandlerStore{forward: config.GetProviderForwardMatcher()},
				upgrader:     websocket.FastHTTPUpgrader{CheckOrigin: func(*fasthttp.RequestCtx) bool { return true }},
			}
			r := router.New()
			h.RegisterRoutes(r)
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			server := &fasthttp.Server{Handler: r.Handler}
			go server.Serve(ln)     //nolint:errcheck
			defer server.Shutdown() //nolint:errcheck

			conn, _, err := websocket.DefaultDialer.Dial("ws://"+ln.Addr().String()+"/v1/responses", http.Header{
				"X-Team-Id": {"client"}, "X-Unlisted": {"u"},
			})
			require.NoError(t, err)
			defer conn.Close()
			require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create","model":"openai/gpt-realtime","input":"hi"}`)))
			require.NoError(t, conn.SetReadDeadline(time.Now().Add(10*time.Second)))
			for {
				_, data, err := conn.ReadMessage()
				require.NoError(t, err)
				if strings.Contains(string(data), `"type":"error"`) {
					t.Fatalf("turn failed: %s", data)
				}
				if strings.Contains(string(data), `"response.completed"`) {
					break
				}
			}

			mu.Lock()
			defer mu.Unlock()
			require.Len(t, wsHandshakes, 1, "the native attempt dials once")
			require.Equal(t, []string{"client"}, wsHandshakes[0].Values("X-Team-Id"), "the listed header reaches the upstream handshake")
			require.Empty(t, wsHandshakes[0].Get("X-Unlisted"))
			if tc.wantNative {
				require.Empty(t, httpRequests, "a native turn makes no HTTP request")
			} else {
				require.Len(t, httpRequests, 1, "the bridge sends the turn once")
				require.Equal(t, []string{"client"}, httpRequests[0].Values("X-Team-Id"), "the listed header reaches the bridge's upstream request")
				require.Empty(t, httpRequests[0].Get("X-Unlisted"))
			}
			require.Eventually(t, func() bool { return counter.closed.Load() == tc.wantClosed }, 2*time.Second, 10*time.Millisecond,
				"closing post-hooks: got %d, want %d", counter.closed.Load(), tc.wantClosed)
			time.Sleep(50 * time.Millisecond) // nothing more arrives late
			require.Equal(t, tc.wantPre, counter.pre.Load(), "pre-hooks")
			require.Equal(t, tc.wantClosed, counter.closed.Load(), "closing post-hooks")
			require.Equal(t, tc.wantErrPost, counter.errPost.Load(), "error post-hooks")
			counter.mu.Lock()
			ids := slices.Clone(counter.ids)
			counter.mu.Unlock()
			if len(ids) == 2 {
				if tc.sameID {
					require.Equal(t, ids[0], ids[1], "both attempts log under one request id, as before")
				} else {
					require.NotEqual(t, ids[0], ids[1], "the bridge attempt logs under its own request id")
				}
			}
		})
	}
}

// lockedGettersStore fails if a caller reaches the getters that take a config lock.
type lockedGettersStore struct{ testWSHandlerStore }

// GetMCPHeaderCombinedAllowlist panics: the feature-off path must not reach it.
func (lockedGettersStore) GetMCPHeaderCombinedAllowlist() schemas.WhiteList {
	panic("GetMCPHeaderCombinedAllowlist takes muMCP and must not run with no forward list")
}

// GetHeaderMatcher panics: the feature-off path must not reach it.
func (lockedGettersStore) GetHeaderMatcher() *lib.HeaderMatcher {
	panic("GetHeaderMatcher must not run with no forward list")
}

// TestSessionForwardOffTakesNoLock pins that with no forward_headers list on any provider a
// session's capture and provider lookup return on one atomic load, before any locked getter.
func TestSessionForwardOffTakesNoLock(t *testing.T) {
	store := lockedGettersStore{}
	if c := lib.CaptureSessionForwardCandidates(store, map[string][]string{"x-team-id": {"t1"}}); c != nil {
		t.Fatal("nothing is captured with no list")
	}
	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{Account: wsSpanTestAccount{baseURL: "http://upstream.invalid"}, Logger: bifrost.NewDefaultLogger(schemas.LogLevelError)})
	require.NoError(t, err)
	defer client.Shutdown()
	if p, m := sessionProviderGeneration(client, store, schemas.OpenAI); p == nil || m != nil {
		t.Fatalf("provider %v matcher %v", p, m)
	}
}

// BenchmarkSessionForwardSetup measures a session's whole forwarding setup, with and without a
// forward_headers list on the provider: capture from the handshake headers, the provider and
// matcher lookup, selection, and writing the selection into the upstream handshake headers.
func BenchmarkSessionForwardSetup(b *testing.B) {
	headers := map[string][]string{"x-team-id": {"t1", "t2"}, "x-unlisted": {"u"}, "user-agent": {"sdk"}}
	for _, tc := range []struct {
		name  string
		list  []string
		store lib.HandlerStore
	}{
		{"without_list", nil, testWSHandlerStore{}},
		{"with_list", []string{"x-team-id"}, forwardWSHandlerStore{forward: lib.NewProviderForwardMatcher([]string{"x-team-id"})}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{
				Account: wsForwardTestAccount{wsSpanTestAccount: wsSpanTestAccount{baseURL: "http://upstream.invalid"}, forward: tc.list},
				Logger:  bifrost.NewDefaultLogger(schemas.LogLevelError),
			})
			if err != nil {
				b.Fatal(err)
			}
			defer client.Shutdown()
			upstream := make(http.Header, 4)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
				ctx.SetForwardCandidates(lib.CaptureSessionForwardCandidates(tc.store, headers))
				_, matcher := sessionProviderGeneration(client, tc.store, schemas.OpenAI)
				selectSessionForwardHeaders(ctx, matcher)
				clear(upstream)
				upstream.Set("Authorization", "Bearer sk-test")
				addForwardedSessionHeaders(ctx, upstream)
				ctx.Cancel()
			}
		})
	}
}

// BenchmarkSessionForwardOff measures a session turn's forwarding work with no list on any
// provider: capture, provider lookup and selection.
func BenchmarkSessionForwardOff(b *testing.B) {
	client, err := bifrost.Init(context.Background(), schemas.BifrostConfig{Account: wsSpanTestAccount{baseURL: "http://upstream.invalid"}, Logger: bifrost.NewDefaultLogger(schemas.LogLevelError)})
	if err != nil {
		b.Fatal(err)
	}
	defer client.Shutdown()
	store := lockedGettersStore{}
	headers := map[string][]string{"x-team-id": {"t1"}, "user-agent": {"sdk"}}
	ctx := schemas.NewBifrostContext(context.Background(), schemas.NoDeadline)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		ctx.SetForwardCandidates(lib.CaptureSessionForwardCandidates(store, headers))
		_, matcher := sessionProviderGeneration(client, store, schemas.OpenAI)
		selectSessionForwardHeaders(ctx, matcher)
	}
}
