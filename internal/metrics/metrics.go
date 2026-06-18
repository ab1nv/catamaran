package metrics

import (
	"fmt"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

var (
	MetricTerm = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "catamaran_raft_term",
		Help: "Current Raft term number",
	}, []string{"node_id"})

	MetricState = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "catamaran_raft_state",
		Help: "Node state: 0=follower 1=candidate 2=leader",
	}, []string{"node_id"})

	MetricElections = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "catamaran_raft_elections_total",
		Help: "Total number of elections started",
	}, []string{"node_id"})

	MetricCommitLatency = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "catamaran_raft_commit_latency_seconds",
		Help:    "Time from entry append to commit (leader only)",
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 12),
	}, []string{"node_id"})

	MetricLogLength = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "catamaran_raft_log_entries_total",
		Help: "Current Raft log length (after compaction)",
	}, []string{"node_id"})

	MetricReplicationLag = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "catamaran_raft_replication_lag_entries",
		Help: "Entries behind per peer (leader only)",
	}, []string{"node_id", "peer"})

	MetricRPCTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "catamaran_rpc_total",
		Help: "RPC calls by method and outcome",
	}, []string{"node_id", "method", "status"})
)

type Recorder struct {
	nodeID string
}

func NewRecorder(nodeID int) *Recorder {
	return &Recorder{
		nodeID: fmt.Sprintf("%d", nodeID),
	}
}

func init() {
	prometheus.MustRegister(
		MetricTerm, MetricState, MetricElections,
		MetricCommitLatency, MetricLogLength,
		MetricReplicationLag, MetricRPCTotal,
	)
}

func StartMetricsEndpoint(addr string) {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.Handler())
	go func() {
		if err := http.ListenAndServe(addr, mux); err != nil {
			panic(err)
		}
	}()
}

func (r *Recorder) RecordTerm(term int64) {
	MetricTerm.WithLabelValues(r.nodeID).Set(float64(term))
}

func (r *Recorder) RecordState(state int) {
	MetricState.WithLabelValues(r.nodeID).Set(float64(state))
}

func (r *Recorder) RecordElection() {
	MetricElections.WithLabelValues(r.nodeID).Inc()
}

func (r *Recorder) RecordCommitLatency(d time.Duration) {
	MetricCommitLatency.WithLabelValues(r.nodeID).Observe(d.Seconds())
}

func (r *Recorder) RecordLogLength(length int) {
	MetricLogLength.WithLabelValues(r.nodeID).Set(float64(length))
}

func (r *Recorder) RecordReplicationLag(peer int, lag int) {
	MetricReplicationLag.WithLabelValues(r.nodeID, fmt.Sprintf("peer%d", peer)).Set(float64(lag))
}

func (r *Recorder) RecordRPC(method string, success bool) {
	status := "ok"
	if !success {
		status = "error"
	}
	MetricRPCTotal.WithLabelValues(r.nodeID, method, status).Inc()
}
