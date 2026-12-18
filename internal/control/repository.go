package control

import (
	"net/http"

	"aegisplane/internal/core"
)

func (s *Server) listActors(w http.ResponseWriter, r *http.Request) {
	tenant := core.TenantID(r.Header.Get("X-Aegis-Tenant"))
	if tenant == "" {
		tenant = core.TenantID(r.URL.Query().Get("tenant"))
	}
	if tenant == "" {
		http.Error(w, "tenant is required", http.StatusBadRequest)
		return
	}
	actors, err := s.Store.ListActors(r.Context(), tenant)
	if err != nil {
		failure(w, err)
		return
	}
	reply(w, http.StatusOK, actors)
}
