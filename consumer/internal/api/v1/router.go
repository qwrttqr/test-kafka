package v1

import (
	"context"
	"net/http"

	"learn-kafka/consumer/internal/api/v1/routers"
	"learn-kafka/consumer/internal/core"
)

func RegisterRoutes(mux *http.ServeMux, ctx context.Context, service *core.KeysService) {
	v1Mux := http.NewServeMux()
	routers.RegisterControlRoutes(v1Mux, ctx, service)
	mux.Handle("/api/v1/", http.StripPrefix("/api/v1", v1Mux))
}
