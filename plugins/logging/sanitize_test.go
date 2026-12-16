package logging

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/core/schemas"
	"github.com/maximhq/bifrost/framework/logstore"
)

func errorWithRawPayloads() *schemas.BifrostError {
	return &schemas.BifrostError{
		IsBifrostError: false,
		Error:          &schemas.ErrorField{Message: "provider rejected request"},
		ExtraFields: schemas.BifrostErrorExtraFields{
			RawRequest:  map[string]any{"messages": "RAW_REQUEST_MARKER"},
			RawResponse: map[string]any{"body": "RAW_RESPONSE_MARKER"},
		},
	}
}

// Regression test: logstore's SerializeFields serializes ErrorDetailsParsed
// into ErrorDetails on write. If the parsed field holds the unsanitized error,
// raw request/response payloads reach the store even when content logging is
// disabled.
func TestSanitizedErrorDetailsSurviveSerializeFields(t *testing.T) {
	entry := &logstore.Log{ID: "req-1"}
	entry.ErrorDetailsParsed = sanitizeErrorForLogging(errorWithRawPayloads(), false, false)

	if entry.ErrorDetailsParsed == nil {
		t.Fatal("ErrorDetailsParsed should be set")
	}
	if entry.ErrorDetailsParsed.ExtraFields.RawRequest != nil ||
		entry.ErrorDetailsParsed.ExtraFields.RawResponse != nil {
		t.Error("ErrorDetailsParsed should not retain raw payloads when content logging is disabled")
	}

	// Simulate the DB write path (BeforeCreate calls SerializeFields).
	if err := entry.SerializeFields(); err != nil {
		t.Fatalf("SerializeFields() error: %v", err)
	}
	if strings.Contains(entry.ErrorDetails, "RAW_REQUEST_MARKER") ||
		strings.Contains(entry.ErrorDetails, "RAW_RESPONSE_MARKER") {
		t.Error("serialized ErrorDetails must not contain raw payloads when content logging is disabled")
	}
	if !strings.Contains(entry.ErrorDetails, "provider rejected request") {
		t.Error("serialized ErrorDetails should still contain the error message")
	}
}

// When content logging and raw storage are both enabled, raw payloads are
// intentionally preserved.
func TestRawErrorDetailsPreservedWhenEnabled(t *testing.T) {
	entry := &logstore.Log{ID: "req-2"}
	entry.ErrorDetailsParsed = sanitizeErrorForLogging(errorWithRawPayloads(), true, true)

	if entry.ErrorDetailsParsed == nil {
		t.Fatal("ErrorDetailsParsed should be set")
	}
	if entry.ErrorDetailsParsed.ExtraFields.RawRequest == nil {
		t.Error("raw payloads should be preserved when content logging and raw storage are enabled")
	}
	if err := entry.SerializeFields(); err != nil {
		t.Fatalf("SerializeFields() error: %v", err)
	}
	if !strings.Contains(entry.ErrorDetails, "RAW_REQUEST_MARKER") {
		t.Error("serialized ErrorDetails should contain raw payloads when explicitly enabled")
	}
}

func TestSanitizeErrorForLoggingNilError(t *testing.T) {
	entry := &logstore.Log{ID: "req-3"}
	entry.ErrorDetailsParsed = sanitizeErrorForLogging(nil, false, false)
	if entry.ErrorDetailsParsed != nil {
		t.Error("nil error should leave ErrorDetailsParsed nil")
	}
	if err := entry.SerializeFields(); err != nil {
		t.Fatalf("SerializeFields() error: %v", err)
	}
	if entry.ErrorDetails != "" {
		t.Error("nil error should leave ErrorDetails empty")
	}
}

// MCPToolLog counterpart: same sanitization semantics through its own
// SerializeFields.
func TestSanitizedMCPErrorDetailsSurviveSerializeFields(t *testing.T) {
	entry := &logstore.MCPToolLog{ID: "mcp-1"}
	entry.ErrorDetailsParsed = sanitizeErrorForLogging(errorWithRawPayloads(), false, false)

	if entry.ErrorDetailsParsed == nil {
		t.Fatal("ErrorDetailsParsed should be set")
	}
	if entry.ErrorDetailsParsed.ExtraFields.RawRequest != nil ||
		entry.ErrorDetailsParsed.ExtraFields.RawResponse != nil {
		t.Error("ErrorDetailsParsed should not retain raw payloads when content logging is disabled")
	}
	if err := entry.SerializeFields(); err != nil {
		t.Fatalf("SerializeFields() error: %v", err)
	}
	if strings.Contains(entry.ErrorDetails, "RAW_REQUEST_MARKER") {
		t.Error("serialized ErrorDetails must not contain raw payloads when content logging is disabled")
	}
	if !strings.Contains(entry.ErrorDetails, "provider rejected request") {
		t.Error("serialized ErrorDetails should still contain the error message")
	}
}

// Update-path regression: updateLogEntry must sanitize UpdateLogData.ErrorDetails
// before SerializeFields copies it into the error_details column update.
func TestUpdateLogEntrySanitizesErrorDetails(t *testing.T) {
	store := newTestStore(t)
	plugin := &LoggerPlugin{
		store:  store,
		logger: testLogger{},
	}

	requestID := "req-err-update"
	initial := &InitialLogData{
		Object:   "chat_completion",
		Provider: "openai",
		Model:    "gpt-4o-mini",
	}
	if err := plugin.insertInitialLogEntry(context.Background(), requestID, "", time.Now().UTC(), 0, nil, initial); err != nil {
		t.Fatalf("insertInitialLogEntry() error = %v", err)
	}

	update := &UpdateLogData{
		Status:       "error",
		ErrorDetails: errorWithRawPayloads(),
	}
	if err := plugin.updateLogEntry(context.Background(), requestID, "", "", 10, "", "", "", "", 0, nil, "", update, false); err != nil {
		t.Fatalf("updateLogEntry() error = %v", err)
	}

	logEntry, err := store.FindByID(context.Background(), requestID)
	if err != nil {
		t.Fatalf("FindByID() error = %v", err)
	}
	if strings.Contains(logEntry.ErrorDetails, "RAW_REQUEST_MARKER") ||
		strings.Contains(logEntry.ErrorDetails, "RAW_RESPONSE_MARKER") {
		t.Errorf("stored error_details must not contain raw payloads when content logging is disabled, got %q", logEntry.ErrorDetails)
	}
	if !strings.Contains(logEntry.ErrorDetails, "provider rejected request") {
		t.Errorf("stored error_details should still contain the error message, got %q", logEntry.ErrorDetails)
	}
}

// TestSanitizedErrorCopiesFallbackRoutingStrings: a logged error keeps copies
// of the fallback routing strings (primary provider and model, server-side
// fallback model), never the caller's strings, which can point into the
// decoded request or response body.
func TestSanitizedErrorCopiesFallbackRoutingStrings(t *testing.T) {
	body := "openai gpt-4o claude-fallback"
	primaryProvider, primaryModel := schemas.ModelProvider(body[:6]), body[7:13]
	err := errorWithRawPayloads()
	err.ExtraFields.RoutingInfo.PrimaryProvider = &primaryProvider
	err.ExtraFields.RoutingInfo.PrimaryModel = &primaryModel
	fallback := body[14:]
	err.ExtraFields.RoutingInfo.ServerSideFallbackModel = &fallback
	got := sanitizeErrorForLogging(err, false, false).ExtraFields.RoutingInfo
	if got.PrimaryProvider == nil || *got.PrimaryProvider != primaryProvider || unsafe.StringData(string(*got.PrimaryProvider)) == unsafe.StringData(body) {
		t.Fatalf("primary provider %v must be a copy", got.PrimaryProvider)
	}
	if got.PrimaryModel == nil || *got.PrimaryModel != primaryModel || unsafe.StringData(*got.PrimaryModel) == unsafe.StringData(primaryModel) {
		t.Fatalf("primary model %v must be a copy", got.PrimaryModel)
	}
	if got.ServerSideFallbackModel == nil || *got.ServerSideFallbackModel != fallback || unsafe.StringData(*got.ServerSideFallbackModel) == unsafe.StringData(fallback) {
		t.Fatal("the server-side fallback model must be a copy")
	}
	if *err.ExtraFields.RoutingInfo.PrimaryModel != primaryModel {
		t.Fatal("the caller's error must be left as it was")
	}
}

// TestOwnUsageStringsCopiesIterationStrings: the per-pass usage of a row keeps
// copies of each pass's type and model, so a queued row does not keep the
// decoded response body alive.
func TestOwnUsageStringsCopiesIterationStrings(t *testing.T) {
	body := "message claude-fallback"
	kind, model := body[:7], body[8:]
	iterations := []schemas.ResponsesResponseUsage{{Type: &kind, Model: &model}, {}}
	usage := ownUsageStrings(&schemas.BifrostLLMUsage{Iterations: iterations})
	got := usage.Iterations[0]
	if got.Type == nil || *got.Type != kind || unsafe.StringData(*got.Type) == unsafe.StringData(body) {
		t.Fatal("the iteration type must be a copy")
	}
	if got.Model == nil || *got.Model != model || unsafe.StringData(*got.Model) == unsafe.StringData(model) {
		t.Fatal("the iteration model must be a copy")
	}
	if iterations[0].Type != &kind || iterations[0].Model != &model {
		t.Fatal("the caller's iterations must be left as they were")
	}
	if usage.Iterations[1].Type != nil || usage.Iterations[1].Model != nil {
		t.Fatal("an iteration without strings must stay without them")
	}
}

// pointsInto reports whether s's bytes lie inside buf's.
func pointsInto(s, buf string) bool {
	if len(s) == 0 || len(buf) == 0 {
		return false
	}
	start, end := uintptr(unsafe.Pointer(unsafe.StringData(buf))), uintptr(unsafe.Pointer(unsafe.StringData(buf)))+uintptr(len(buf))
	at := uintptr(unsafe.Pointer(unsafe.StringData(s)))
	return at >= start && at < end
}

// TestSanitizedErrorCopiesItsDecodedStrings: a logged error keeps copies of the
// strings decoded from the provider's error body (the outer type, a string
// param) and of its billed usage, so a short value does not keep a large
// decoded response alive.
func TestSanitizedErrorCopiesItsDecodedStrings(t *testing.T) {
	body := "invalid_request messages[0].content claude-billed " + strings.Repeat("x", 1<<20)
	kind, param, model := body[:15], body[16:35], body[36:49]
	err := errorWithRawPayloads()
	err.Type = &kind
	err.Error.Param = param
	err.ExtraFields.BilledUsage = &schemas.BifrostLLMUsage{Iterations: []schemas.ResponsesResponseUsage{{Model: &model}}}
	got := sanitizeErrorForLogging(err, false, false)
	if got.Type == nil || *got.Type != kind || pointsInto(*got.Type, body) {
		t.Fatal("the error type must be a copy")
	}
	if p, ok := got.Error.Param.(string); !ok || p != param || pointsInto(p, body) {
		t.Fatalf("the error param %v must be a copy", got.Error.Param)
	}
	billed := got.ExtraFields.BilledUsage
	if billed == nil || billed == err.ExtraFields.BilledUsage || *billed.Iterations[0].Model != model || pointsInto(*billed.Iterations[0].Model, body) {
		t.Fatal("the billed usage must be an owned copy")
	}
	if err.Error.Param != param || *err.ExtraFields.BilledUsage.Iterations[0].Model != model {
		t.Fatal("the caller's error must be left as it was")
	}
}

// TestOwnUsageStringsCopiesNestedUsage: nested passes and the tool usage of a
// pass keep copies of their model and container names.
func TestOwnUsageStringsCopiesNestedUsage(t *testing.T) {
	body := "inner-model image-model container-a " + strings.Repeat("x", 1<<20)
	inner, image, container := body[:11], body[12:23], body[24:35]
	usage := ownUsageStrings(&schemas.BifrostLLMUsage{Iterations: []schemas.ResponsesResponseUsage{{
		Iterations: []schemas.ResponsesResponseUsage{{Model: &inner}},
		ToolUsage:  &schemas.ToolUsage{ImageGenModel: image, ContainerSessions: map[string]int{container: 1}},
	}}})
	pass := usage.Iterations[0]
	if m := pass.Iterations[0].Model; m == nil || *m != inner || pointsInto(*m, body) {
		t.Fatal("a nested pass's model must be a copy")
	}
	if pass.ToolUsage.ImageGenModel != image || pointsInto(pass.ToolUsage.ImageGenModel, body) {
		t.Fatal("a pass's image model must be a copy")
	}
	for name := range pass.ToolUsage.ContainerSessions {
		if pointsInto(name, body) {
			t.Fatal("a pass's container names must be copies")
		}
	}
}

// TestToolCallNamesDoNotKeepTheResponseAlive: with content logging off a row
// still records the tool call names; they are copies, so rows built from
// large tool-calling responses retain about what they are charged, not the
// decoded responses.
func TestToolCallNamesDoNotKeepTheResponseAlive(t *testing.T) {
	const rows = 50
	body := []byte(`{"choices":[{"index":0,"message":{"role":"assistant","tool_calls":[{"id":"c","type":"function","function":{"name":"lookup","arguments":"` + strings.Repeat("a", 500<<10) + `"}}]}}]}`)
	before := retainedHeap()
	keep := make([]*logstore.Log, 0, rows)
	charged := 0
	for i := 0; i < rows; i++ {
		var resp schemas.BifrostChatResponse
		if err := sonic.Unmarshal(body, &resp); err != nil {
			t.Fatal(err)
		}
		entry := &logstore.Log{ID: fmt.Sprint(i)}
		applyToolCallsToEntry(entry, collectToolCalls(resp.Choices[0].Message, nil), false)
		charged += chargeOf(&writeQueueEntry{log: entry})
		keep = append(keep, entry)
	}
	retained := int64(retainedHeap()) - int64(before)
	if keep[0].ToolCallNames[0] != "lookup" {
		t.Fatalf("names %v", keep[0].ToolCallNames)
	}
	if retained > int64(4*charged)+(1<<20) {
		t.Fatalf("%d rows charged %d bytes retain %d: the names keep the decoded responses alive", rows, charged, retained)
	}
	runtime.KeepAlive(keep)
}
