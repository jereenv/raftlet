// Package httpapi exposes the replicated key-value store over HTTP.
//
// Writes must go through the leader, so a follower answers them with a
// redirect to the leader's own address rather than silently proxying: the
// client then knows which node actually holds the write, and a redirect loop
// is impossible because a leader never redirects.
//
// Reads are served from any node, but only after a ReadIndex barrier. See
// DESIGN.md for why reading a leader's local state without a quorum check is
// not linearizable.
package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jereenv/raftlet/internal/kv"
	"github.com/jereenv/raftlet/internal/node"
	"github.com/jereenv/raftlet/internal/raft"
	"github.com/jereenv/raftlet/proto/kvpb"
)

const (
	// clientIDHeader and seqHeader let a client opt into exactly-once
	// semantics. A client that sets both may safely retry a request after a
	// timeout: the state machine de-duplicates by (client, sequence), so the
	// command is applied at most once however many times it is proposed.
	clientIDHeader = "X-Raftlet-Client-Id"
	seqHeader      = "X-Raftlet-Sequence"

	// maxValueBytes bounds a single value, so one request cannot force an
	// unbounded allocation or an unreplicable log entry.
	maxValueBytes = 1 << 20
)

// Config configures the HTTP server.
type Config struct {
	// Node is the local replica. Required.
	Node *node.Node
	// Store is the state machine reads are served from. Required.
	Store *kv.Store
	// Peers maps node ids to client-facing base URLs, used to redirect writes
	// to the leader. Required for a multi-node cluster.
	Peers map[uint64]string
	// RequestTimeout bounds how long a request waits for consensus.
	RequestTimeout time.Duration
	// Logger receives server-side errors.
	Logger raft.Logger
}

// Server serves the key-value API.
type Server struct {
	node    *node.Node
	store   *kv.Store
	peers   map[uint64]string
	timeout time.Duration
	logger  raft.Logger
}

// New builds a Server.
func New(cfg Config) (*Server, error) {
	if cfg.Node == nil {
		return nil, errors.New("httpapi: node is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("httpapi: store is required")
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	logger := cfg.Logger
	if logger == nil {
		logger = nopLogger{}
	}

	peers := make(map[uint64]string, len(cfg.Peers))
	for id, addr := range cfg.Peers {
		peers[id] = strings.TrimSuffix(addr, "/")
	}

	return &Server{
		node:    cfg.Node,
		store:   cfg.Store,
		peers:   peers,
		timeout: cfg.RequestTimeout,
		logger:  logger,
	}, nil
}

type nopLogger struct{}

func (nopLogger) Logf(string, ...any) {}

// Handler returns the HTTP routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /kv/{key}", s.handleGet)
	mux.HandleFunc("PUT /kv/{key}", s.handlePut)
	mux.HandleFunc("DELETE /kv/{key}", s.handleDelete)
	mux.HandleFunc("POST /kv/{key}/cas", s.handleCAS)
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("GET /healthz", s.handleHealth)
	return mux
}

// valueResponse is the body of a successful read.
type valueResponse struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

// writeResponse is the body of a successful write. Previous reports what the
// key held before the operation, which makes a Put or a CAS self-describing.
type writeResponse struct {
	Key      string `json:"key"`
	OK       bool   `json:"ok"`
	Found    bool   `json:"found"`
	Previous string `json:"previous,omitempty"`
}

type errorResponse struct {
	Error string `json:"error"`
	// Leader is the address to retry against when the error was caused by
	// this node not being the leader.
	Leader string `json:"leader,omitempty"`
}

type casRequest struct {
	// Expected is the value the client believes the key holds.
	Expected string `json:"expected"`
	// ExpectAbsent asks for the swap to happen only if the key is missing.
	// It exists because an empty Expected is ambiguous with an empty value.
	ExpectAbsent bool `json:"expect_absent"`
	// Value is what to write if the expectation holds.
	Value string `json:"value"`
}

type statusResponse struct {
	ID        uint64 `json:"id"`
	State     string `json:"state"`
	Term      uint64 `json:"term"`
	Leader    uint64 `json:"leader"`
	LeaderURL string `json:"leader_url,omitempty"`
	Commit    uint64 `json:"commit"`
	Applied   uint64 `json:"applied"`
	LastIndex uint64 `json:"last_index"`
	Keys      int    `json:"keys"`
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		writeError(w, http.StatusBadRequest, "key must not be empty", "")
		return
	}

	ctx, cancel := s.requestContext(r)
	defer cancel()

	// The read barrier is the whole point: it establishes a log index that is
	// guaranteed to include every write committed before this request arrived,
	// and waits until this replica has applied up to it.
	if err := s.node.LinearizableRead(ctx); err != nil {
		s.writeReadError(w, err)
		return
	}

	value, found := s.store.Get(key)
	if !found {
		writeError(w, http.StatusNotFound, "key not found", "")
		return
	}
	writeJSON(w, http.StatusOK, valueResponse{Key: key, Value: string(value)})
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		writeError(w, http.StatusBadRequest, "key must not be empty", "")
		return
	}
	value, err := readBody(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error(), "")
		return
	}

	clientID, seq, err := requestIdentity(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error(), "")
		return
	}

	data, err := kv.EncodePut(clientID, seq, key, value)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error(), "")
		return
	}
	s.propose(w, r, key, data, http.StatusOK)
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		writeError(w, http.StatusBadRequest, "key must not be empty", "")
		return
	}
	clientID, seq, err := requestIdentity(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error(), "")
		return
	}

	data, err := kv.EncodeDelete(clientID, seq, key)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error(), "")
		return
	}
	s.propose(w, r, key, data, http.StatusOK)
}

func (s *Server) handleCAS(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		writeError(w, http.StatusBadRequest, "key must not be empty", "")
		return
	}

	body, err := readBody(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error(), "")
		return
	}
	var req casRequest
	if err := json.Unmarshal(body, &req); err != nil {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid JSON body: %v", err), "")
		return
	}
	if req.ExpectAbsent && req.Expected != "" {
		writeError(w, http.StatusBadRequest,
			"expect_absent cannot be combined with an expected value", "")
		return
	}

	clientID, seq, err := requestIdentity(r)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error(), "")
		return
	}

	data, err := kv.EncodeCAS(clientID, seq, key, []byte(req.Expected), []byte(req.Value), req.ExpectAbsent)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error(), "")
		return
	}
	// A compare-and-swap that does not fire is a precondition failure, not a
	// server error: the client's view of the key was simply out of date.
	s.propose(w, r, key, data, http.StatusPreconditionFailed)
}

// propose submits a command and waits for it to be applied. failureStatus is
// the status returned when the command applied but its condition did not hold.
func (s *Server) propose(w http.ResponseWriter, r *http.Request, key string, data []byte, failureStatus int) {
	ctx, cancel := s.requestContext(r)
	defer cancel()

	pending, err := s.node.Propose(data)
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			s.redirectToLeader(w, r)
			return
		}
		writeError(w, http.StatusServiceUnavailable, err.Error(), "")
		return
	}

	select {
	case resp := <-pending.Done:
		if resp.Err != nil {
			// The proposal's fate is genuinely unknown: it may still commit.
			// A client that set the identity headers can retry safely.
			writeError(w, http.StatusServiceUnavailable, resp.Err.Error(), s.leaderURL())
			return
		}
		result, ok := resp.Result.(*kvpb.Result)
		if !ok {
			writeError(w, http.StatusInternalServerError,
				fmt.Sprintf("unexpected result type %T", resp.Result), "")
			return
		}
		status := http.StatusOK
		if !result.Ok {
			status = failureStatus
		}
		writeJSON(w, status, writeResponse{
			Key:      key,
			OK:       result.Ok,
			Found:    result.Found,
			Previous: string(result.Value),
		})
	case <-ctx.Done():
		writeError(w, http.StatusGatewayTimeout, "timed out waiting for the command to commit", "")
	}
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	st := s.node.Status()
	writeJSON(w, http.StatusOK, statusResponse{
		ID:        st.ID,
		State:     st.RaftState.String(),
		Term:      st.Term,
		Leader:    st.Lead,
		LeaderURL: s.peers[st.Lead],
		Commit:    st.Commit,
		Applied:   st.Applied,
		LastIndex: st.LastIndex,
		Keys:      s.store.Len(),
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if _, err := io.WriteString(w, "ok\n"); err != nil {
		s.logger.Logf("httpapi: write health response: %v", err)
	}
}

// redirectToLeader answers a write that arrived at a follower.
func (s *Server) redirectToLeader(w http.ResponseWriter, r *http.Request) {
	url := s.leaderURL()
	if url == "" {
		writeError(w, http.StatusServiceUnavailable, "no leader is currently known", "")
		return
	}
	// 307 preserves the method and body, so the client's PUT stays a PUT.
	w.Header().Set("Location", url+r.URL.RequestURI())
	writeJSON(w, http.StatusTemporaryRedirect, errorResponse{
		Error:  "this node is not the leader",
		Leader: url,
	})
}

func (s *Server) leaderURL() string {
	return s.peers[s.node.Leader()]
}

func (s *Server) writeReadError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, raft.ErrNoLeader), errors.Is(err, node.ErrLeadershipLost):
		writeError(w, http.StatusServiceUnavailable, err.Error(), s.leaderURL())
	case errors.Is(err, node.ErrStopped):
		writeError(w, http.StatusServiceUnavailable, err.Error(), "")
	default:
		writeError(w, http.StatusGatewayTimeout, "timed out establishing a read index", "")
	}
}

// requestContext bounds a request by the smaller of the server's timeout and
// whatever deadline the client itself set.
func (s *Server) requestContext(r *http.Request) (context.Context, context.CancelFunc) {
	return context.WithTimeout(r.Context(), s.timeout)
}

// requestIdentity reads the optional exactly-once headers.
func requestIdentity(r *http.Request) (clientID, seq uint64, err error) {
	rawID := r.Header.Get(clientIDHeader)
	rawSeq := r.Header.Get(seqHeader)
	if rawID == "" && rawSeq == "" {
		// Without an identity the command is applied whenever it commits, so
		// a client that retries may see it applied twice.
		return 0, 0, nil
	}
	if rawID == "" || rawSeq == "" {
		return 0, 0, fmt.Errorf("%s and %s must be set together", clientIDHeader, seqHeader)
	}

	clientID, err = strconv.ParseUint(rawID, 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid %s: %w", clientIDHeader, err)
	}
	if clientID == 0 {
		return 0, 0, fmt.Errorf("%s must not be zero", clientIDHeader)
	}
	seq, err = strconv.ParseUint(rawSeq, 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid %s: %w", seqHeader, err)
	}
	return clientID, seq, nil
}

func readBody(r *http.Request) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxValueBytes+1))
	if err != nil {
		return nil, fmt.Errorf("reading request body: %w", err)
	}
	if len(body) > maxValueBytes {
		return nil, fmt.Errorf("value exceeds the %d byte limit", maxValueBytes)
	}
	return body, nil
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	// The status line is already sent, so a failure here can only be logged by
	// the caller's transport; there is nothing useful left to say to the
	// client.
	_ = json.NewEncoder(w).Encode(body)
}

func writeError(w http.ResponseWriter, status int, message, leader string) {
	writeJSON(w, status, errorResponse{Error: message, Leader: leader})
}
