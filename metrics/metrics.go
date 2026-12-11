// Package metrics defines the Prometheus metrics a RaftKV node exports.
package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
)

var (
	Term = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_term", Help: "Current Raft term."})
	IsLeader = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_is_leader", Help: "1 if this node is the leader."})
	LeaderID = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_leader_id", Help: "ID of the leader this node knows of (0 = none)."})
	CommitIndex = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_commit_index", Help: "Highest committed log index."})
	AppliedIndex = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_applied_index", Help: "Highest log index applied to the KV store."})
	LogEntries = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_log_entries", Help: "Entries held in the log after the last snapshot."})
	LogBytes = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "raft_log_bytes", Help: "Approximate payload bytes held in the log."})
	ElectionsStarted = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "raft_elections_started_total", Help: "Elections this node started as candidate."})
	LeaderChanges = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "raft_leader_changes_total", Help: "Times this node saw the leader change."})
	SnapshotsTaken = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "raft_snapshots_taken_total", Help: "Local snapshots taken (log compactions)."})
	SnapshotsInstalled = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "raft_snapshots_installed_total", Help: "Snapshots received from a leader and installed."})
	MessagesSent = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "raft_messages_sent_total", Help: "Raft messages handed to the transport."}, []string{"type"})
	MessagesDropped = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "raft_messages_dropped_total", Help: "Messages dropped because a peer queue was full or down."})
	FsyncSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "raft_wal_fsync_seconds", Help: "WAL fsync latency.",
		Buckets: prometheus.ExponentialBuckets(0.00005, 2, 16)})
	ReadyBatchEntries = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "raft_ready_entries", Help: "Entries persisted per Ready (group commit size).",
		Buckets: prometheus.ExponentialBuckets(1, 2, 12)})
	CommitSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "raft_commit_latency_seconds", Help: "Leader: time from proposal to apply.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16)})
	RequestSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "kv_request_seconds", Help: "KV request latency by operation.",
		Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16)}, []string{"op", "code"})
	ReadIndexRounds = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "raft_read_index_rounds_total", Help: "Heartbeat rounds used to confirm ReadIndex reads."})
	ReadIndexLeases = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "raft_read_index_lease_total", Help: "Reads served under a leader lease."})
)

func init() {
	prometheus.MustRegister(Term, IsLeader, LeaderID, CommitIndex, AppliedIndex, LogEntries, LogBytes,
		ElectionsStarted, LeaderChanges, SnapshotsTaken, SnapshotsInstalled, MessagesSent, MessagesDropped,
		FsyncSeconds, ReadyBatchEntries, CommitSeconds, RequestSeconds, ReadIndexRounds, ReadIndexLeases)
}
