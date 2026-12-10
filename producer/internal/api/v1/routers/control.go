package routers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"learn-kafka/producer/internal/core"
	serviceerrors "learn-kafka/producer/internal/errors"
)

type startGenerationRequest struct {
	WorkersCount int    `json:"workersCount"`
	Interval     string `json:"interval"`
}

func RegisterControlRoutes(mux *http.ServeMux, ctx context.Context, service *core.KeysService) {
	mux.HandleFunc("POST /generation", newStartGenerationHandler(ctx, service))
	mux.HandleFunc("DELETE /generation", newStopGenerationHandler(service))
	mux.HandleFunc("POST /keys", newCreateKeysHandler(service))
	mux.HandleFunc("GET /keys", newGetKeysHandler(service))
}

func newStartGenerationHandler(ctx context.Context, service *core.KeysService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
		if err != nil {
			http.Error(w, "could not read request body", http.StatusBadRequest)
			return
		}

		var params startGenerationRequest
		if err := json.Unmarshal(body, &params); err != nil {
			http.Error(w, "expected JSON with workersCount and interval", http.StatusBadRequest)
			return
		}
		interval, err := time.ParseDuration(params.Interval)
		if err != nil {
			http.Error(w, "interval must be a duration such as 0.5s", http.StatusBadRequest)
			return
		}
		if err := service.StartGenerate(ctx, params.WorkersCount, interval); err != nil {
			writeServiceError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func newStopGenerationHandler(service *core.KeysService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := service.StopGenerate(); err != nil {
			writeServiceError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func newCreateKeysHandler(service *core.KeysService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		key, err := service.GenerateNewKeyPair(r.Context())
		if err != nil {
			writeServiceError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, key)
	}
}

func newGetKeysHandler(service *core.KeysService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, service.PublicKeys())
	}
}

func writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, serviceerrors.ErrBadArguments),
		errors.Is(err, serviceerrors.ErrAlreadyExists),
		errors.Is(err, serviceerrors.ErrNotExists):
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
