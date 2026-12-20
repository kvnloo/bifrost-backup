package utils

import (
	"encoding/json"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"io/fs"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/bytedance/sonic"
	"github.com/maximhq/bifrost/core/schemas"
)

// TestPayloadParseErrorQuotesNoPayload: the description of a failed parse names
// the error's type and the payload's length, never the payload or the parser's
// text, and does not wrap the parser error.
func TestPayloadParseErrorQuotesNoPayload(t *testing.T) {
	payload := []byte(`{"bytes": secret-marker-81 not json`)
	var v map[string]any
	parseErr := sonic.Unmarshal(payload, &v)
	if parseErr == nil || !strings.Contains(parseErr.Error(), "secret-marker-81") {
		t.Fatalf("the parser error is expected to quote the payload: %v", parseErr)
	}
	err := PayloadParseError(parseErr, len(payload))
	if strings.Contains(err.Error(), "secret-marker-81") {
		t.Fatalf("the description quotes the payload: %s", err)
	}
	if !strings.HasSuffix(err.Error(), ", 35 bytes") {
		t.Errorf("the description does not give the payload length: %s", err)
	}
	if errors.Unwrap(err) != nil || errors.Is(err, parseErr) {
		t.Errorf("the description wraps the parser error, which quotes the payload")
	}
}

// TestNewPayloadUnmarshalErrorQuotesNoPayload: the error for a provider response
// that failed to parse quotes no payload in its message or in the wrapped error the
// caller receives as its "error" field, and the shared unary path returns it.
func TestNewPayloadUnmarshalErrorQuotesNoPayload(t *testing.T) {
	payload := []byte(`{"choices": secret-marker-82 not json`)
	var v map[string]any
	parseErr := sonic.Unmarshal(payload, &v)
	bifrostErr := NewPayloadUnmarshalError(parseErr, len(payload))
	wire, err := json.Marshal(bifrostErr.Error)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(wire), "secret-marker-82") {
		t.Fatalf("the error sent to the caller quotes the payload: %s", wire)
	}
	if NewPayloadUnmarshalError(nil, 3).Error.Error != nil {
		t.Error("a nil parser error must wrap nothing")
	}
	var out map[string]any
	_, _, handled := HandleProviderResponse(payload, &out, nil, false, false)
	if handled == nil {
		t.Fatal("an unreadable response was accepted")
	}
	if wire, _ := json.Marshal(handled.Error); strings.Contains(string(wire), "secret-marker-82") {
		t.Fatalf("the shared unary path quotes the payload: %s", wire)
	}
	raw := NewPayloadRawResponseUnmarshalError(parseErr, len(payload))
	if raw.Error.Message != schemas.ErrProviderRawResponseUnmarshal {
		t.Errorf("raw response parse message = %q, want %q", raw.Error.Message, schemas.ErrProviderRawResponseUnmarshal)
	}
	if wire, _ := json.Marshal(raw.Error); strings.Contains(string(wire), "secret-marker-82") {
		t.Fatalf("the raw response parse error quotes the payload: %s", wire)
	}
	if NewPayloadRawResponseUnmarshalError(nil, 3).Error.Error != nil {
		t.Error("a nil raw response parser error must wrap nothing")
	}
}

var parseWords = regexp.MustCompile(`(?i)pars|unmarshal|decod`)

// parseLogAllowed lists log arguments that carry no parser error over payload bytes,
// keyed file:argument:format, with the reason.
var parseLogAllowed = map[string]string{
	"gemini/gemini.go:err:Failed to decode base64 audio data: %v":      "a base64 error names only a byte offset",
	"bedrock/bedrock.go:err:Error decoding EventStream message: %v":    "an EventStream framing error (length, checksum) quotes no payload bytes",
	"bedrock/bedrock.go:err:error decoding %s EventStream message: %v": "an EventStream framing error (length, checksum) quotes no payload bytes",
}

// unmarshalSentinels are the messages whose wrapped error is a parser error over a
// provider payload.
var unmarshalSentinels = map[string]bool{
	"ErrProviderResponseUnmarshal":    true,
	"ErrProviderRawResponseUnmarshal": true,
	"ErrProviderRawRequestUnmarshal":  true,
}

// callName is the name a call is made by: the function, or the method's selector.
func callName(call *ast.CallExpr) string {
	switch fn := call.Fun.(type) {
	case *ast.Ident:
		return fn.Name
	case *ast.SelectorExpr:
		return fn.Sel.Name
	}
	return ""
}

// rawParseErrorSites returns every call in file (named rel in the report) that
// returns or logs a parser error over provider payload bytes as it is:
//   - NewBifrostOperationError with an unmarshal sentinel and a wrapped error that is
//     neither PayloadParseError nor a constant message (NewPayloadUnmarshalError and
//     NewPayloadRawResponseUnmarshalError build it sanitized);
//   - a logger call whose format names a parse, unmarshal or decode and one of whose
//     arguments carries error text (an identifier or field ending in "err", or an
//     X.Error() call) that is neither PayloadParseError nor a variable whose last
//     assignment before the call, in source order, gave it PayloadParseError's result
//     (a shadowing variable of the same name is a different variable), unless
//     parseLogAllowed lists it.
//
// An argument of another shape (a count, an index, a name) carries no parser error.
func rawParseErrorSites(fset *token.FileSet, file *ast.File, rel string) []string {
	var sites []string
	for _, decl := range file.Decls {
		fn, ok := decl.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		// sanitized holds, for each variable (its declaration, so a shadowing variable
		// is another one), whether the assignment seen last in source order gave it
		// PayloadParseError's result; any other assignment clears it.
		sanitized := map[any]bool{}
		varOf := func(id *ast.Ident) any {
			if id.Obj != nil {
				return id.Obj
			}
			return id.Name
		}
		assign := func(lhs []ast.Expr, rhs []ast.Expr) {
			for i, l := range lhs {
				id, ok := l.(*ast.Ident)
				if !ok || id.Name == "_" {
					continue
				}
				clean := false
				if len(lhs) == len(rhs) {
					if call, ok := rhs[i].(*ast.CallExpr); ok && callName(call) == "PayloadParseError" {
						clean = true
					}
				}
				sanitized[varOf(id)] = clean
			}
		}
		isSanitized := func(arg ast.Expr) bool {
			if call, ok := arg.(*ast.CallExpr); ok && callName(call) == "PayloadParseError" {
				return true
			}
			// A constant message (errors.New or fmt.Errorf of a literal alone) quotes nothing.
			if call, ok := arg.(*ast.CallExpr); ok && (callName(call) == "New" || callName(call) == "Errorf") && len(call.Args) == 1 {
				if lit, ok := call.Args[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
					return true
				}
			}
			if id, ok := arg.(*ast.Ident); ok && sanitized[varOf(id)] {
				return true
			}
			return false
		}
		// One walk in source order: an assignment updates the variable's state before
		// the calls that follow it are checked.
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch st := n.(type) {
			case *ast.AssignStmt:
				assign(st.Lhs, st.Rhs)
				return true
			case *ast.ValueSpec:
				lhs := make([]ast.Expr, len(st.Names))
				for i, name := range st.Names {
					lhs[i] = name
				}
				assign(lhs, st.Values)
				return true
			}
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			pos := fset.Position(call.Pos())
			at := rel + ":" + strconv.Itoa(pos.Line)
			switch name := callName(call); {
			case name == "NewBifrostOperationError" && len(call.Args) == 2:
				sel, ok := call.Args[0].(*ast.SelectorExpr)
				if !ok || !unmarshalSentinels[sel.Sel.Name] {
					return true
				}
				if id, ok := call.Args[1].(*ast.Ident); ok && id.Name == "nil" {
					return true
				}
				if !isSanitized(call.Args[1]) {
					sites = append(sites, at+": returns a raw parser error; use NewPayloadUnmarshalError or NewPayloadRawResponseUnmarshalError")
				}
			case name == "Warn" || name == "Error" || name == "Debug" || name == "Info":
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok || !strings.Contains(strings.ToLower(types.ExprString(sel.X)), "logger") || len(call.Args) < 2 {
					return true
				}
				lit, ok := call.Args[0].(*ast.BasicLit)
				if !ok || lit.Kind != token.STRING {
					return true
				}
				format, err := strconv.Unquote(lit.Value)
				if err != nil || !strings.Contains(format, "%") || !parseWords.MatchString(format) {
					return true
				}
				for _, arg := range call.Args[1:] {
					if !carriesErrorText(arg) || isSanitized(arg) {
						continue
					}
					if errCall, ok := arg.(*ast.CallExpr); ok && callName(errCall) == "Error" {
						if recv, ok := errCall.Fun.(*ast.SelectorExpr); ok && isSanitized(recv.X) {
							continue
						}
					}
					if _, ok := parseLogAllowed[rel+":"+types.ExprString(arg)+":"+format]; ok {
						continue
					}
					sites = append(sites, at+": logs a raw parser error ("+types.ExprString(arg)+"); wrap it in PayloadParseError")
				}
			}
			return true
		})
	}
	return sites
}

// carriesErrorText reports whether a log argument is error-shaped: an identifier or a
// field whose name ends in "err", or a call to an Error method.
func carriesErrorText(arg ast.Expr) bool {
	switch a := arg.(type) {
	case *ast.Ident:
		return strings.HasSuffix(strings.ToLower(a.Name), "err")
	case *ast.SelectorExpr:
		return strings.HasSuffix(strings.ToLower(a.Sel.Name), "err")
	case *ast.CallExpr:
		return callName(a) == "Error" && len(a.Args) == 0
	}
	return false
}

// TestRawParseErrorSitesFlagsEveryForm: the guard flags a raw parser error logged
// with other arguments, logged through err.Error(), and returned under an unmarshal
// sentinel, and accepts the sanitized forms and logs that are not about parsing.
func TestRawParseErrorSitesFlagsEveryForm(t *testing.T) {
	src := `package p

func multi(index int, err error)       { logger.Warn("Failed to parse chunk %d: %v", index, err) }
func errorText(err error)              { provider.logger.Warn("Failed to parse chunk: %s", err.Error()) }
func returned(err error) any            { return providerUtils.NewBifrostOperationError(schemas.ErrProviderResponseUnmarshal, err) }
func rawReturned(err error) any         { return providerUtils.NewBifrostOperationError(schemas.ErrProviderRawResponseUnmarshal, err) }
func wrapped(err error, n int)          { logger.Warn("Failed to parse chunk: %v", providerUtils.PayloadParseError(err, n)) }
func assigned(i int, err error, n int) {
	parseErr := providerUtils.PayloadParseError(err, n)
	logger.Warn("failed to parse line %d: %v", i, parseErr)
	logger.Debug("failed to parse line: %s", parseErr.Error())
}
func nilWrapped() any                   { return providerUtils.NewBifrostOperationError(schemas.ErrProviderResponseUnmarshal, nil) }
func constant() any                     { return providerUtils.NewBifrostOperationError(schemas.ErrProviderResponseUnmarshal, fmt.Errorf("empty response")) }
func formatted(err error) any           { return providerUtils.NewBifrostOperationError(schemas.ErrProviderResponseUnmarshal, fmt.Errorf("bad: %w", err)) }
func unrelated(ms int, err error)       { logger.Warn("request done in %d ms: %v", ms, err) }
func notAnError(index int, name string) { logger.Warn("Failed to parse chunk %d of %s", index, name) }
func reassigned(first error, payload []byte, n int) {
	err := providerUtils.PayloadParseError(first, n)
	err = sonic.Unmarshal(payload, &out)
	logger.Warn("failed to parse: %v", err)
}
func shadowed(raw error, n int, ok bool) {
	parseErr := raw
	if ok {
		parseErr := providerUtils.PayloadParseError(raw, n)
		logger.Warn("failed to parse: %v", parseErr)
	}
	logger.Warn("failed to parse: %v", parseErr)
}
func resanitized(first error, payload []byte, n int) {
	err := sonic.Unmarshal(payload, &out)
	err = providerUtils.PayloadParseError(err, n)
	logger.Warn("failed to parse: %v", err)
}
`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "fixture.go", src, 0)
	// Lines 18 to 35 hold the reassignment, shadowing and resanitizing functions.
	if err != nil {
		t.Fatalf("parse fixture: %v", err)
	}
	got := rawParseErrorSites(fset, file, "fixture.go")
	want := []string{
		"fixture.go:3: logs a raw parser error (err); wrap it in PayloadParseError",
		"fixture.go:4: logs a raw parser error (err.Error()); wrap it in PayloadParseError",
		"fixture.go:5: returns a raw parser error; use NewPayloadUnmarshalError or NewPayloadRawResponseUnmarshalError",
		"fixture.go:6: returns a raw parser error; use NewPayloadUnmarshalError or NewPayloadRawResponseUnmarshalError",
		"fixture.go:15: returns a raw parser error; use NewPayloadUnmarshalError or NewPayloadRawResponseUnmarshalError",
		"fixture.go:21: logs a raw parser error (err); wrap it in PayloadParseError",
		"fixture.go:29: logs a raw parser error (parseErr); wrap it in PayloadParseError",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Errorf("flagged:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// TestProviderPayloadParseErrorsGoThroughPayloadParseError fails on a provider
// source file that returns or logs a parser error over provider payload bytes as it
// is (rawParseErrorSites): a returned unmarshal error must wrap PayloadParseError
// (NewPayloadUnmarshalError, NewPayloadRawResponseUnmarshalError), and a log about a
// failed parse must pass PayloadParseError, directly or through a variable assigned
// from it.
func TestProviderPayloadParseErrorsGoThroughPayloadParseError(t *testing.T) {
	root := ".."
	var problems []string
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		problems = append(problems, rawParseErrorSites(fset, file, filepath.ToSlash(rel))...)
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	for _, p := range problems {
		t.Error(p)
	}
}
