package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPlaceholderHandlerReturnsNotImplemented(t *testing.T) {
	t.Parallel()
	h := NewPlaceholderHandler()
	for _, path := range []string{"/v1/tasks", "/internal/claims", "/anything"} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotImplemented {
			t.Errorf("%s status = %d, want 501", path, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
			t.Errorf("%s content-type = %q, want application/json", path, ct)
		}
		if !strings.Contains(rec.Body.String(), "NOT_IMPLEMENTED") {
			t.Errorf("%s body = %q, want NOT_IMPLEMENTED", path, rec.Body.String())
		}
	}
}
