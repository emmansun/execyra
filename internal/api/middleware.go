package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"unicode"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/emmansun/execyra/internal/scheduler"
	"github.com/emmansun/execyra/internal/store"
)

type identity struct {
	Principal string
	Role      string
	DaemonID  string
}

type identityContextKey struct{}

type requestIDContextKey struct{}

func identityFromContext(ctx context.Context) (identity, bool) {
	ident, ok := ctx.Value(identityContextKey{}).(identity)
	return ident, ok
}

func requestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDContextKey{}).(string)
	return id
}

var validRequestIDRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,128}$`)

// normalizeRequestID accepts a well-formed client X-Request-ID or generates a
// fresh one. The value is echoed in the response header and used in logs.
func normalizeRequestID(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed != "" && validRequestIDRe.MatchString(trimmed) {
		return trimmed
	}
	return uuid.NewString()
}

type pathScope int

const (
	scopeNone pathScope = iota
	scopeManagement
	scopeDaemon
)

func pathScopeFor(path string) pathScope {
	switch {
	case path == "/v1" || strings.HasPrefix(path, "/v1/"):
		return scopeManagement
	case path == "/internal" || strings.HasPrefix(path, "/internal/"):
		return scopeDaemon
	default:
		return scopeNone
	}
}

// statusWriter records the response status and translates ServeMux default
// plain-text 404/405 responses into the unified JSON error body, while
// suppressing the original body written by the mux.
type statusWriter struct {
	http.ResponseWriter
	status       int
	wroteHeader  bool
	suppressBody bool
}

func newStatusWriter(w http.ResponseWriter) *statusWriter {
	return &statusWriter{ResponseWriter: w}
}

func (w *statusWriter) WriteHeader(code int) {
	if w.wroteHeader {
		return
	}
	if (code == http.StatusNotFound || code == http.StatusMethodNotAllowed) &&
		isDefaultMuxContentType(w.Header().Get("Content-Type")) {
		w.Header().Del("Content-Length")
		w.Header().Del("X-Content-Type-Options")
		w.Header().Set("Content-Type", "application/json")
		w.wroteHeader = true
		w.status = code
		w.ResponseWriter.WriteHeader(code)
		body := errorEnvelope{Error: errorBody{
			Code:    CodeNotFound,
			Message: "route not found",
		}}
		if code == http.StatusMethodNotAllowed {
			body = errorEnvelope{Error: errorBody{
				Code:    CodeMethodNotAllowed,
				Message: "method not allowed",
			}}
		}
		encoded, _ := json.Marshal(body)
		_, _ = w.ResponseWriter.Write(encoded)
		w.suppressBody = true
		return
	}
	w.wroteHeader = true
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	if !w.wroteHeader {
		w.WriteHeader(http.StatusOK)
	}
	if w.suppressBody {
		return len(p), nil
	}
	return w.ResponseWriter.Write(p)
}

func (w *statusWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *statusWriter) statusCode() int {
	if !w.wroteHeader {
		return http.StatusOK
	}
	return w.status
}

func isDefaultMuxContentType(value string) bool {
	return value == "" || strings.HasPrefix(value, "text/plain")
}

func unauthorizedError() *scheduler.Error {
	return scheduler.NewError(http.StatusUnauthorized, CodeUnauthorized, "missing or invalid bearer token", nil)
}

// authenticate resolves the Bearer token against api_tokens (SHA-256 constant
// time comparison, unexpired and unrevoked) and derives the caller identity.
// For daemon tokens the daemon_id comes exclusively from the credential row.
func (s *Server) authenticate(r *http.Request) (identity, *scheduler.Error) {
	fields := strings.Fields(r.Header.Get("Authorization"))
	if len(fields) != 2 || !strings.EqualFold(fields[0], "Bearer") || fields[1] == "" {
		return identity{}, unauthorizedError()
	}
	token := fields[1]
	if strings.IndexFunc(token, func(c rune) bool { return unicode.IsControl(c) }) >= 0 {
		return identity{}, unauthorizedError()
	}
	sum := store.TokenHash(token)
	row, found, err := s.lookupActiveToken(r.Context(), sum)
	if err != nil {
		s.logger.Error("authenticate: token lookup failed",
			"request_id", requestIDFromContext(r.Context()),
			"error", err.Error())
		return identity{}, scheduler.InternalError(err)
	}
	if !found || subtle.ConstantTimeCompare(row.TokenHash, sum) != 1 {
		return identity{}, unauthorizedError()
	}
	switch row.Role {
	case "management":
		if row.DaemonID.Valid && strings.TrimSpace(row.DaemonID.String) != "" {
			s.logger.Error("authenticate: management token has unexpected daemon_id binding",
				"request_id", requestIDFromContext(r.Context()))
			return identity{}, scheduler.InternalError(errors.New("management token has unexpected daemon_id"))
		}
		return identity{Principal: row.Principal, Role: row.Role}, nil
	case "daemon":
		if !row.DaemonID.Valid || strings.TrimSpace(row.DaemonID.String) == "" {
			s.logger.Error("authenticate: daemon token is missing daemon_id binding",
				"request_id", requestIDFromContext(r.Context()))
			return identity{}, scheduler.InternalError(errors.New("daemon token is missing daemon_id"))
		}
		return identity{Principal: row.Principal, Role: row.Role, DaemonID: row.DaemonID.String}, nil
	default:
		s.logger.Error("authenticate: token has unknown role",
			"request_id", requestIDFromContext(r.Context()),
			"role", row.Role)
		return identity{}, scheduler.InternalError(fmt.Errorf("token has unknown role %q", row.Role))
	}
}

func (s *Server) lookupActiveToken(ctx context.Context, tokenHash []byte) (store.ApiToken, bool, error) {
	tx, err := s.db.BeginTx(ctx, pgx.TxOptions{
		IsoLevel:   pgx.ReadCommitted,
		AccessMode: pgx.ReadOnly,
	})
	if err != nil {
		return store.ApiToken{}, false, fmt.Errorf("begin token lookup: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	row, err := store.New(tx).GetActiveAPITokenByHash(ctx, tokenHash)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ApiToken{}, false, nil
		}
		return store.ApiToken{}, false, fmt.Errorf("load api token: %w", err)
	}
	return row, true, nil
}
