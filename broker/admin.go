package broker

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
)

type AdminServer struct {
	addr    string
	manager *PartitionManager
	metrics *Metrics
	logger  *slog.Logger
}

func NewAdminServer(addr string, manager *PartitionManager, metrics *Metrics, logger *slog.Logger) *AdminServer {
	return &AdminServer{
		addr:    addr,
		manager: manager,
		metrics: metrics,
		logger:  logger,
	}
}

func (a *AdminServer) Start() error {
	a.logger.Info("admin listening", "addr", a.addr)
	server := &http.Server{
		Addr:    a.addr,
		Handler: a.Handler(),
	}
	return server.ListenAndServe()
}

func (a *AdminServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/topics", a.handleTopics)
	mux.HandleFunc("/topics/", a.handleTopic)
	mux.HandleFunc("/metrics", a.handleMetrics)
	return mux
}

func (a *AdminServer) handleTopics(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		a.writeJSON(w, http.StatusOK, a.manager.ListTopics())
	case http.MethodPost:
		var payload struct {
			Name       string `json:"name"`
			Partitions int    `json:"partitions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			a.writeError(w, http.StatusBadRequest, "invalid payload")
			return
		}
		payload.Name = strings.TrimSpace(payload.Name)
		if payload.Name == "" {
			a.writeError(w, http.StatusBadRequest, "name required")
			return
		}
		meta, err := a.manager.CreateTopic(payload.Name, payload.Partitions, TopicConfig{})
		if err != nil {
			status := http.StatusInternalServerError
			if errors.Is(err, ErrTopicExists) {
				status = http.StatusConflict
			} else if strings.Contains(err.Error(), "partitions") {
				status = http.StatusBadRequest
			}
			a.writeError(w, status, err.Error())
			return
		}
		a.writeJSON(w, http.StatusCreated, meta)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (a *AdminServer) handleTopic(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/topics/")
	if name == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	meta, err := a.manager.DescribeTopic(name)
	if err != nil {
		if errors.Is(err, ErrTopicNotFound) {
			a.writeError(w, http.StatusNotFound, err.Error())
			return
		}
		a.writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	a.writeJSON(w, http.StatusOK, meta)
}

func (a *AdminServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	a.writeJSON(w, http.StatusOK, a.metrics.Snapshot())
}

func (a *AdminServer) writeError(w http.ResponseWriter, status int, message string) {
	a.writeJSON(w, status, map[string]string{"error": message})
}

func (a *AdminServer) writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		a.logger.Error("failed to write admin response", "error", err)
	}
}
