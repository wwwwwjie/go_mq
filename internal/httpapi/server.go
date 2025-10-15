package httpapi

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/username/go_mq/internal/broker"
)

type Server struct {
	addr   string
	broker *broker.Broker
	role   string
	leader string
}

func NewServer(addr string, role string) *http.Server {
	dataDir := filepath.Join("data")
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		log.Fatalf("failed to create data dir: %v", err)
	}
	br := broker.New(dataDir)
	if err := br.Load(); err != nil {
		log.Fatalf("failed to load topics: %v", err)
	}
	leader := os.Getenv("LEADER_URL")
	if role == "" {
		role = "leader"
	}
	s := &Server{addr: addr, broker: br, role: role, leader: leader}
	mux := http.NewServeMux()
	mux.HandleFunc("/topics", s.handleTopics)
	mux.HandleFunc("/produce", s.handleProduce)
	mux.HandleFunc("/consume", s.handleConsume)
	// start follower replication loop if needed
	srv := &http.Server{Addr: addr, Handler: mux}
	//go s.startFollowerReplicator()
	return srv
}

func (s *Server) handleTopics(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		var req struct {
			Name string `json:"name"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		if err := s.broker.CreateTopic(req.Name); err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"name": req.Name})
	case http.MethodGet:
		_ = json.NewEncoder(w).Encode(map[string]any{"topics": s.broker.Topics()})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleProduce(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if s.role == "follower" {
		writeErr(w, http.StatusForbidden, errors.New("produce not allowed on follower"))
		return
	}
	var req struct {
		Topic   string `json:"topic"`
		Message string `json:"message"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	off, err := s.broker.Produce(req.Topic, []byte(req.Message))
	if err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"offset": off})
}

func (s *Server) handleConsume(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	topic := r.URL.Query().Get("topic")
	offsetStr := r.URL.Query().Get("offset")
	maxStr := r.URL.Query().Get("maxNum")
	if maxStr == "" {
		maxStr = "1"
	}
	maxNum, err := strconv.Atoi(maxStr)
	if err != nil || maxNum <= 0 {
		maxNum = 1
	}
	var offset int64
	if offsetStr == "" {
		offset = 0
	} else {
		v, err := strconv.ParseInt(offsetStr, 10, 64)
		if err != nil {
			writeErr(w, http.StatusBadRequest, err)
			return
		}
		offset = v
	}
	msgs, next, err := s.broker.Consume(topic, offset, maxNum)
	if err != nil && err.Error() != "EOF" {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	// Convert []byte to string slice for JSON convenience
	out := make([]string, 0, len(msgs))
	for _, m := range msgs {
		out = append(out, string(m))
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"messages":    out,
		"next_offset": next,
	})
}

// startFollowerReplicator: follower polls leader's /topics and /consume to mirror data locally
func (s *Server) startFollowerReplicator() {
	if s.role != "follower" || s.leader == "" {
		return
	}
	client := &http.Client{Timeout: 10 * time.Second}
	go func() {
		offsets := map[string]int64{}
		for {
			// fetch topics list
			resp, err := client.Get(s.leader + "/topics")
			if err != nil {
				time.Sleep(500 * time.Millisecond)
				continue
			}
			var tlist struct {
				Topics []string `json:"topics"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&tlist)
			_ = resp.Body.Close()
			for _, t := range tlist.Topics {
				// ensure topic exists locally
				_ = s.broker.CreateTopic(t)
				// get current offset to fetch from
				cur := offsets[t]
				// pull a batch from leader using existing consume API (strings)
				url := s.leader + "/consume?topic=" + t + "&offset=" + strconv.FormatInt(cur, 10) + "&maxNum=100"
				cresp, err := client.Get(url)
				if err != nil {
					continue
				}
				var cr struct {
					Messages []string `json:"messages"`
					Next     int64    `json:"next_offset"`
				}
				if err := json.NewDecoder(cresp.Body).Decode(&cr); err == nil {
					_ = cresp.Body.Close()
					if len(cr.Messages) == 0 {
						continue
					}
					for _, m := range cr.Messages {
						// append locally via broker
						_, _ = s.broker.Produce(t, []byte(m))
					}
					offsets[t] = cr.Next
				} else {
					_ = cresp.Body.Close()
				}
			}
			time.Sleep(200 * time.Millisecond)
		}
	}()
}

func writeErr(w http.ResponseWriter, code int, err error) {
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": err.Error()})
}
