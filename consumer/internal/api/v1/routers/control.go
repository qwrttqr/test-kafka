package routers

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"learn-kafka/consumer/internal/core"
	serviceerrors "learn-kafka/consumer/internal/errors"
)

type startConsumptionRequest struct {
	WorkersCount            int `json:"workersCount"`
	PublicKeyBufferSize     int `json:"publicKeyBufferSize"`
	SignedMessageBufferSize int `json:"signedMessageBufferSize"`
}

func RegisterControlRoutes(mux *http.ServeMux, ctx context.Context, service *core.KeysService) {
	mux.HandleFunc("POST /consumption", newStartConsumptionHandler(ctx, service))
	mux.HandleFunc("DELETE /consumption", newStopConsumptionHandler(service))

}

func newStartConsumptionHandler(ctx context.Context, service *core.KeysService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4096))
		if err != nil {
			http.Error(w, "could not read request body", http.StatusBadRequest)
			return
		}

		var params startConsumptionRequest
		if err := json.Unmarshal(body, &params); err != nil {
			http.Error(w, "expected JSON with workersCount and optional buffer sizes", http.StatusBadRequest)
			return
		}
		if err := service.Run(ctx, params.PublicKeyBufferSize, params.SignedMessageBufferSize, params.WorkersCount); err != nil {
			writeServiceError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

func newStopConsumptionHandler(service *core.KeysService) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if err := service.Stop(); err != nil {
			writeServiceError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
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
