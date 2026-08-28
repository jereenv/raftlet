// Command raftlet runs a single replica of the replicated key-value store.
//
// A cluster is formed by starting one process per node, each with the same
// --peers list and its own --id. Every node exposes two listeners: a gRPC port
// that peers use to exchange Raft messages, and an HTTP port that clients use.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"github.com/jereenv/raftlet/internal/httpapi"
	"github.com/jereenv/raftlet/internal/kv"
	"github.com/jereenv/raftlet/internal/node"
	"github.com/jereenv/raftlet/internal/raft"
	"github.com/jereenv/raftlet/internal/transport"
	"github.com/jereenv/raftlet/internal/wal"
	raftpb "github.com/jereenv/raftlet/proto/raftpb"
)

func main() {
	if err := run(); err != nil {
		log.Printf("raftlet: %v", err)
		os.Exit(1)
	}
}

type options struct {
	id            uint64
	peers         map[uint64]string
	httpPeers     map[uint64]string
	listenPeer    string
	listenHTTP    string
	dataDir       string
	tickInterval  time.Duration
	electionTick  int
	heartbeatTick int

	snapshotThreshold      uint64
	snapshotCatchUpEntries uint64

	preVote        bool
	checkQuorum    bool
	requestTimeout time.Duration
	verbose        bool
}

func parseFlags() (*options, error) {
	var (
		opts      options
		peers     string
		httpPeers string
	)

	fs := flag.NewFlagSet("raftlet", flag.ContinueOnError)
	fs.Uint64Var(&opts.id, "id", 0, "this node's id (must be non-zero and present in -peers)")
	fs.StringVar(&peers, "peers", "",
		"comma-separated id=host:port list of peer gRPC addresses, e.g. 1=node1:9001,2=node2:9001")
	fs.StringVar(&httpPeers, "http-peers", "",
		"comma-separated id=url list of peer client addresses, used to redirect writes to the leader")
	fs.StringVar(&opts.listenPeer, "listen-peer", ":9001", "address to serve the Raft gRPC transport on")
	fs.StringVar(&opts.listenHTTP, "listen-http", ":8001", "address to serve the client HTTP API on")
	fs.StringVar(&opts.dataDir, "data-dir", "", "directory for the write-ahead log and snapshots")
	fs.DurationVar(&opts.tickInterval, "tick", 100*time.Millisecond, "duration of one Raft logical tick")
	fs.IntVar(&opts.electionTick, "election-tick", 10, "ticks without a leader before an election starts")
	fs.IntVar(&opts.heartbeatTick, "heartbeat-tick", 1, "ticks between leader heartbeats")
	fs.Uint64Var(&opts.snapshotThreshold, "snapshot-threshold", 10000,
		"entries applied beyond the last snapshot before the log is compacted (0 disables)")
	fs.Uint64Var(&opts.snapshotCatchUpEntries, "snapshot-catch-up", 512,
		"entries kept after compaction so a lagging follower can catch up without a snapshot")
	fs.BoolVar(&opts.preVote, "pre-vote", true,
		"require a pre-vote round before an election, so a rejoining node cannot depose a healthy leader")
	fs.BoolVar(&opts.checkQuorum, "check-quorum", true,
		"make a leader step down when it stops hearing from a majority")
	fs.DurationVar(&opts.requestTimeout, "request-timeout", 5*time.Second,
		"how long a client request waits for consensus")
	fs.BoolVar(&opts.verbose, "verbose", false, "log Raft state transitions")

	if err := fs.Parse(os.Args[1:]); err != nil {
		return nil, err
	}

	if opts.id == 0 {
		return nil, errors.New("-id is required and must be non-zero")
	}
	if opts.dataDir == "" {
		return nil, errors.New("-data-dir is required")
	}

	var err error
	if opts.peers, err = parseAddressMap(peers); err != nil {
		return nil, fmt.Errorf("-peers: %w", err)
	}
	if len(opts.peers) == 0 {
		return nil, errors.New("-peers is required")
	}
	if _, ok := opts.peers[opts.id]; !ok {
		return nil, fmt.Errorf("-id %d does not appear in -peers", opts.id)
	}
	if opts.httpPeers, err = parseAddressMap(httpPeers); err != nil {
		return nil, fmt.Errorf("-http-peers: %w", err)
	}
	if opts.electionTick <= opts.heartbeatTick {
		return nil, errors.New("-election-tick must be greater than -heartbeat-tick")
	}
	return &opts, nil
}

// parseAddressMap parses "1=a:1,2=b:2" into a map.
func parseAddressMap(raw string) (map[uint64]string, error) {
	out := make(map[uint64]string)
	if strings.TrimSpace(raw) == "" {
		return out, nil
	}
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		if !ok {
			return nil, fmt.Errorf("entry %q is not of the form id=address", part)
		}
		parsed, err := strconv.ParseUint(strings.TrimSpace(id), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("entry %q has an invalid id: %w", part, err)
		}
		if parsed == 0 {
			return nil, fmt.Errorf("entry %q has id zero, which is reserved", part)
		}
		addr = strings.TrimSpace(addr)
		if addr == "" {
			return nil, fmt.Errorf("entry %q has an empty address", part)
		}
		if _, dup := out[parsed]; dup {
			return nil, fmt.Errorf("id %d appears more than once", parsed)
		}
		out[parsed] = addr
	}
	return out, nil
}

// stdLogger adapts the standard logger to the raft.Logger interface.
type stdLogger struct{}

func (stdLogger) Logf(format string, args ...any) { log.Printf(format, args...) }

func run() error {
	opts, err := parseFlags()
	if err != nil {
		return err
	}

	var logger raft.Logger
	if opts.verbose {
		logger = stdLogger{}
	}

	peerIDs := make([]uint64, 0, len(opts.peers))
	for id := range opts.peers {
		peerIDs = append(peerIDs, id)
	}
	sort.Slice(peerIDs, func(i, j int) bool { return peerIDs[i] < peerIDs[j] })

	// Recover whatever the previous incarnation of this node made durable.
	durableLog, recovered, err := wal.Open(opts.dataDir)
	if err != nil {
		return fmt.Errorf("opening the write-ahead log: %w", err)
	}

	peerList := make([]transport.Peer, 0, len(opts.peers))
	for _, id := range peerIDs {
		peerList = append(peerList, transport.Peer{ID: id, Addr: opts.peers[id]})
	}
	tr, err := transport.NewGRPCTransport(transport.Options{
		Self:   opts.id,
		Peers:  peerList,
		Logger: logger,
	})
	if err != nil {
		durableLog.Close()
		return fmt.Errorf("creating the peer transport: %w", err)
	}

	store := kv.New()
	replica, err := node.New(node.Config{
		ID:                     opts.id,
		Peers:                  peerIDs,
		Log:                    durableLog,
		Recovered:              recovered,
		FSM:                    &kvStateMachine{store: store},
		Transport:              tr,
		ElectionTick:           opts.electionTick,
		HeartbeatTick:          opts.heartbeatTick,
		SnapshotThreshold:      opts.snapshotThreshold,
		SnapshotCatchUpEntries: opts.snapshotCatchUpEntries,
		PreVote:                opts.preVote,
		CheckQuorum:            opts.checkQuorum,
		Logger:                 logger,
		// Seeding the election jitter from the process start time means two
		// nodes restarted together do not campaign in lockstep.
		Rand: rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), opts.id)),
	})
	if err != nil {
		tr.Close()
		durableLog.Close()
		return fmt.Errorf("creating the Raft node: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	grpcServer := grpc.NewServer(transport.ServerOptions()...)
	raftpb.RegisterRaftTransportServer(grpcServer, transport.NewServer(replica, logger))

	peerListener, err := net.Listen("tcp", opts.listenPeer)
	if err != nil {
		replica.Stop()
		tr.Close()
		return fmt.Errorf("listening on %s: %w", opts.listenPeer, err)
	}

	api, err := httpapi.New(httpapi.Config{
		Node:           replica,
		Store:          store,
		Peers:          opts.httpPeers,
		RequestTimeout: opts.requestTimeout,
		Logger:         logger,
	})
	if err != nil {
		peerListener.Close()
		replica.Stop()
		tr.Close()
		return fmt.Errorf("creating the HTTP API: %w", err)
	}

	httpServer := &http.Server{
		Addr:              opts.listenHTTP,
		Handler:           api.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	errs := make(chan error, 3)

	go func() {
		log.Printf("raftlet: node %d serving the Raft transport on %s", opts.id, opts.listenPeer)
		if err := grpcServer.Serve(peerListener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errs <- fmt.Errorf("peer transport: %w", err)
			return
		}
		errs <- nil
	}()

	go func() {
		log.Printf("raftlet: node %d serving the client API on %s", opts.id, opts.listenHTTP)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errs <- fmt.Errorf("client API: %w", err)
			return
		}
		errs <- nil
	}()

	go func() {
		errs <- replica.Run(ctx, opts.tickInterval)
	}()

	// Wait for a shutdown signal or the first component to fail.
	var runErr error
	select {
	case <-ctx.Done():
		log.Printf("raftlet: node %d shutting down", opts.id)
	case runErr = <-errs:
	}
	stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil && runErr == nil {
		runErr = fmt.Errorf("shutting down the client API: %w", err)
	}
	grpcServer.GracefulStop()
	if err := tr.Close(); err != nil && runErr == nil {
		runErr = fmt.Errorf("closing the peer transport: %w", err)
	}
	if err := replica.Stop(); err != nil && runErr == nil {
		runErr = fmt.Errorf("stopping the node: %w", err)
	}
	return runErr
}

// kvStateMachine adapts the key-value store to the driver's interface.
type kvStateMachine struct {
	store *kv.Store
}

func (s *kvStateMachine) Apply(data []byte) (any, error) { return s.store.Apply(data) }
func (s *kvStateMachine) Snapshot() ([]byte, error)      { return s.store.Snapshot() }
func (s *kvStateMachine) Restore(data []byte) error      { return s.store.Restore(data) }
