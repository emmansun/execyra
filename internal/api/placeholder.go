package api

import "net/http"

// NewPlaceholderHandler returns a minimal HTTP handler used during batch 1.
// Every request receives 501 NOT_IMPLEMENTED; batch 6 replaces this with the
// real router, authentication middleware and management/internal handlers.
func NewPlaceholderHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotImplemented)
		_, _ = w.Write([]byte(`{"error":{"code":"NOT_IMPLEMENTED","message":"execyra-api HTTP layer is not implemented yet"}}`))
	})
	return mux
}
