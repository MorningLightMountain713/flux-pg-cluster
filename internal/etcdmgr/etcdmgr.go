// Package etcdmgr wraps the etcdctl v3 binary to manage cluster membership.
// We shell out to etcdctl (v3 API) rather than using the Go client
// library to keep the binary self-contained without a gRPC dependency.
package etcdmgr

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"time"
)

// Member represents a single member entry parsed from `etcdctl member list`.
type Member struct {
	ID         string
	Name       string // empty for unstarted (ghost) members
	PeerURLs   string
	ClientURLs string
	IsLeader   bool // NOTE: not available in etcd v3.5 CSV member list output
	IsLearner  bool
	Unstarted  bool
}

// Client wraps etcdctl with SSL options and an endpoint.
type Client struct {
	Endpoint string
	SSLOpts  []string // e.g. ["--cert=...", "--key=...", "--cacert=..."]
}

// New creates a client for the given endpoint with optional SSL options.
func New(endpoint string, sslOpts []string) *Client {
	return &Client{Endpoint: endpoint, SSLOpts: sslOpts}
}

// run executes etcdctl (v3 API) with the given args and returns stdout (trimmed).
func (c *Client) run(ctx context.Context, timeout time.Duration, args ...string) (string, error) {
	full := append([]string{}, c.SSLOpts...)
	full = append(full, "--endpoints="+c.Endpoint, "--dial-timeout="+timeout.String())
	full = append(full, args...)
	cctx, cancel := context.WithTimeout(ctx, timeout+5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, "etcdctl", full...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("etcdctl %v: %w (stderr=%s)", args, err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(stdout.String()), nil
}

// MemberList queries the cluster and returns parsed members.
func (c *Client) MemberList(ctx context.Context) ([]Member, error) {
	out, err := c.run(ctx, 5*time.Second, "member", "list")
	if err != nil {
		return nil, err
	}
	return ParseMemberList(out), nil
}

func (c *Client) ClusterID(ctx context.Context) (string, error) {
	out, err := c.run(ctx, 5*time.Second, "endpoint", "status", "--write-out=json")
	if err != nil {
		return "", err
	}
	return ParseClusterID(out)
}

func ParseClusterID(out string) (string, error) {
	var statuses []struct {
		Status struct {
			Header struct {
				ClusterID uint64 `json:"cluster_id"`
			} `json:"header"`
		} `json:"Status"`
	}
	if err := json.Unmarshal([]byte(out), &statuses); err != nil {
		return "", err
	}
	if len(statuses) != 1 || statuses[0].Status.Header.ClusterID == 0 {
		return "", fmt.Errorf("etcd status has no unique cluster identity")
	}
	return fmt.Sprintf("%x", statuses[0].Status.Header.ClusterID), nil
}

// Status is one etcd member's view of itself: its member ID and its leader's, in
// the hexadecimal form member list prints.
type Status struct {
	MemberID string
	LeaderID string
}

// Status reads this endpoint's member ID and leader.
func (c *Client) Status(ctx context.Context) (Status, error) {
	out, err := c.run(ctx, 5*time.Second, "endpoint", "status", "--write-out=json")
	if err != nil {
		return Status{}, err
	}
	return ParseStatus(out)
}

// ParseStatus reads endpoint status JSON for one endpoint.
func ParseStatus(out string) (Status, error) {
	var statuses []struct {
		Status struct {
			Header struct {
				MemberID uint64 `json:"member_id"`
			} `json:"header"`
			Leader uint64 `json:"leader"`
		} `json:"Status"`
	}
	if err := json.Unmarshal([]byte(out), &statuses); err != nil {
		return Status{}, err
	}
	if len(statuses) != 1 || statuses[0].Status.Header.MemberID == 0 {
		return Status{}, fmt.Errorf("etcd status has no unique member")
	}
	st := statuses[0].Status
	return Status{MemberID: fmt.Sprintf("%x", st.Header.MemberID), LeaderID: fmt.Sprintf("%x", st.Leader)}, nil
}

// MoveLeader asks this endpoint, which must be the leader, to hand leadership
// to the member with this hexadecimal ID.
func (c *Client) MoveLeader(ctx context.Context, id string) error {
	_, err := c.run(ctx, 10*time.Second, "move-leader", id)
	return err
}

// MemberAdd registers a new peer as a full voting member.
func (c *Client) MemberAdd(ctx context.Context, name, peerURL string) error {
	_, err := c.run(ctx, 10*time.Second, "member", "add", name, "--peer-urls="+peerURL)
	return err
}

// MemberAddLearner registers a new peer as a non-voting learner.
// The learner replicates data without counting toward quorum until promoted.
func (c *Client) MemberAddLearner(ctx context.Context, name, peerURL string) error {
	_, err := c.run(ctx, 10*time.Second, "member", "add", name, "--peer-urls="+peerURL, "--learner")
	return err
}

// MemberPromote promotes a learner member to a full voting member.
// Returns an error if the learner is not yet in sync with the leader.
func (c *Client) MemberPromote(ctx context.Context, id string) error {
	_, err := c.run(ctx, 10*time.Second, "member", "promote", id)
	return err
}

// MemberRemove removes a member by ID.
func (c *Client) MemberRemove(ctx context.Context, id string) error {
	_, err := c.run(ctx, 10*time.Second, "member", "remove", id)
	return err
}

// SetWithTTL sets a key with a TTL via a lease. Used as a write-quorum probe.
func (c *Client) SetWithTTL(ctx context.Context, key, value string, ttlSecs int) error {
	out, err := c.run(ctx, 5*time.Second, "lease", "grant", fmt.Sprintf("%d", ttlSecs))
	if err != nil {
		return err
	}
	// Output: "lease 694d5765fc15afcd granted with TTL(1s)"
	parts := strings.Fields(out)
	if len(parts) < 2 {
		return fmt.Errorf("unexpected lease grant output: %s", out)
	}
	leaseID := parts[1]
	_, err = c.run(ctx, 5*time.Second, "put", "--lease="+leaseID, key, value)
	return err
}

// Set sets a key to a value without a TTL (permanent key).
func (c *Client) Set(ctx context.Context, key, value string) error {
	_, err := c.run(ctx, 5*time.Second, "put", key, value)
	return err
}

// CompareAndSwap never replaces a concurrently changed initialization identity.
func (c *Client) CompareAndSwap(ctx context.Context, key, old, value string) error {
	if strings.ContainsAny(key+old+value, "\n\r\"") {
		return fmt.Errorf("invalid transaction value")
	}
	full := append([]string{}, c.SSLOpts...)
	full = append(full, "--endpoints="+c.Endpoint, "--dial-timeout=5s", "txn", "--interactive=false")
	cmd := exec.CommandContext(ctx, "etcdctl", full...)
	cmd.Stdin = strings.NewReader(fmt.Sprintf("value(\"%s\") = \"%s\"\n\nput %s %s\n\n\n", key, old, key, value))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("etcd CAS: %w: %s", err, out)
	}
	if !strings.HasPrefix(strings.TrimSpace(string(out)), "SUCCESS") {
		return fmt.Errorf("initialization identity changed concurrently")
	}
	return nil
}

// Get retrieves a key's value. Returns ("", nil) if the key does not exist.
func (c *Client) Get(ctx context.Context, key string) (string, error) {
	out, err := c.run(ctx, 5*time.Second, "get", "--print-value-only", key)
	if err != nil {
		return "", err
	}
	return out, nil
}

// GetPrefix returns every key under prefix with its value. Values must be one
// line each, as etcdctl prints a key and its value on lines of their own.
func (c *Client) GetPrefix(ctx context.Context, prefix string) (map[string]string, error) {
	out, err := c.run(ctx, 5*time.Second, "get", "--prefix", prefix)
	if err != nil {
		return nil, err
	}
	return ParsePrefixListing(out), nil
}

// ParsePrefixListing reads etcdctl get --prefix output: a key line, then its value line.
func ParsePrefixListing(out string) map[string]string {
	kv := map[string]string{}
	lines := strings.Split(strings.TrimRight(out, "\n"), "\n")
	for i := 0; i+1 < len(lines); i += 2 {
		kv[lines[i]] = lines[i+1]
	}
	return kv
}

// RevisionedValue is a key's value and the revision that last changed it.
type RevisionedValue struct {
	Value  string
	ModRev int64
}

// GetPrefixRevisions returns every key under prefix with its value and revision.
func (c *Client) GetPrefixRevisions(ctx context.Context, prefix string) (map[string]RevisionedValue, error) {
	out, err := c.run(ctx, 5*time.Second, "get", "--prefix", "-w", "json", prefix)
	if err != nil {
		return nil, err
	}
	return ParseRevisionedListing(out)
}

// ParseRevisionedListing reads etcdctl get -w json output.
func ParseRevisionedListing(out string) (map[string]RevisionedValue, error) {
	var r struct {
		Kvs []struct {
			Key    []byte `json:"key"`
			Value  []byte `json:"value"`
			ModRev int64  `json:"mod_revision"`
		} `json:"kvs"`
	}
	if err := json.Unmarshal([]byte(out), &r); err != nil {
		return nil, err
	}
	kv := map[string]RevisionedValue{}
	for _, e := range r.Kvs {
		kv[string(e.Key)] = RevisionedValue{Value: string(e.Value), ModRev: e.ModRev}
	}
	return kv, nil
}

// KeyEvent is one version of a key: a put with its value, or a delete.
type KeyEvent struct {
	Rev    int64
	Delete bool
	Value  string
}

// keyHistoryWait bounds a replay: past versions come in the watch's first
// responses, and a watch never ends on its own.
const keyHistoryWait = 3 * time.Second

// KeyHistory replays every version of key from revision fromRev on, in order.
// A start below the compaction point starts again at it: older versions are
// gone. The replay ends as soon as it has the key's current version; for a
// key that does not exist now it waits keyHistoryWait.
func (c *Client) KeyHistory(ctx context.Context, key string, fromRev int64) ([]KeyEvent, error) {
	cur, err := c.GetRevisioned(ctx, key)
	if err != nil {
		return nil, err
	}
	if cur.ModRev != 0 && cur.ModRev < fromRev {
		return nil, nil
	}
	for attempt := 0; attempt < 2; attempt++ {
		out, err := c.watchFor(ctx, key, fromRev, cur.ModRev)
		if err != nil {
			return nil, err
		}
		events, compact := ParseWatchHistory(out)
		if compact == 0 {
			return events, nil
		}
		fromRev = compact
	}
	return nil, fmt.Errorf("history of %s: compacted while it was read", key)
}

// watchFor runs etcdctl watch from fromRev and returns what it printed, once
// an event at untilRev or later arrives (untilRev > 0), the watch is cancelled
// (compaction), or keyHistoryWait passes.
func (c *Client) watchFor(ctx context.Context, key string, fromRev, untilRev int64) (string, error) {
	full := append([]string{}, c.SSLOpts...)
	full = append(full, "--endpoints="+c.Endpoint, "--dial-timeout=5s", "watch", "-w", "json",
		fmt.Sprintf("--rev=%d", fromRev), key)
	wctx, cancel := context.WithTimeout(ctx, keyHistoryWait)
	defer cancel()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(wctx, "etcdctl", full...)
	cmd.Stderr = &stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return "", err
	}
	if err := cmd.Start(); err != nil {
		return "", err
	}
	var out strings.Builder
	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	done := false
	for !done && sc.Scan() {
		line := sc.Text()
		out.WriteString(line)
		out.WriteByte('\n')
		events, compact := ParseWatchHistory(line)
		if compact > 0 {
			done = true
		}
		for _, e := range events {
			if untilRev > 0 && e.Rev >= untilRev {
				done = true
			}
		}
	}
	cancel()
	waitErr := cmd.Wait()
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if !done && wctx.Err() == nil && waitErr != nil && !strings.Contains(stderr.String(), "compacted") {
		return "", fmt.Errorf("etcdctl watch %s: %w (stderr=%s)", key, waitErr, strings.TrimSpace(stderr.String()))
	}
	return out.String(), nil
}

// ParseWatchHistory reads etcdctl watch -w json output: the events, and the
// compaction revision when the watch was cancelled for starting below it.
func ParseWatchHistory(out string) ([]KeyEvent, int64) {
	var events []KeyEvent
	for _, line := range strings.Split(out, "\n") {
		var r struct {
			Events []struct {
				Type int `json:"type"`
				Kv   struct {
					ModRev int64  `json:"mod_revision"`
					Value  []byte `json:"value"`
				} `json:"kv"`
			} `json:"Events"`
			CompactRevision int64 `json:"CompactRevision"`
			Canceled        bool  `json:"Canceled"`
		}
		if json.Unmarshal([]byte(line), &r) != nil {
			continue
		}
		if r.Canceled && r.CompactRevision > 0 {
			return nil, r.CompactRevision
		}
		for _, e := range r.Events {
			events = append(events, KeyEvent{Rev: e.Kv.ModRev, Delete: e.Type == 1, Value: string(e.Kv.Value)})
		}
	}
	return events, 0
}

// RM removes a single key.
func (c *Client) RM(ctx context.Context, key string) error {
	_, err := c.run(ctx, 5*time.Second, "del", key)
	return err
}

// RMRecursive removes all keys with the given prefix.
func (c *Client) RMRecursive(ctx context.Context, prefix string) error {
	_, err := c.run(ctx, 5*time.Second, "del", "--prefix", prefix)
	return err
}

// ParseMemberList parses etcdctl v3 member list output into Member structs.
// etcd v3.5 CSV format has 6 fields (no IsLeader column):
//
//	"<hex-id>, started,   <name>, <peerURLs>, <clientURLs>, <isLearner>"
//	"<hex-id>, unstarted,       , <peerURLs>,             ,       false"
func ParseMemberList(output string) []Member {
	var members []Member
	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		// Split into at most 6 fields on ", "
		fields := strings.SplitN(line, ", ", 6)
		if len(fields) < 2 {
			continue
		}
		m := Member{}
		m.ID = strings.TrimSpace(fields[0])
		status := strings.TrimSpace(fields[1])
		m.Unstarted = status == "unstarted"
		if len(fields) > 2 {
			m.Name = strings.TrimSpace(fields[2])
		}
		if len(fields) > 3 {
			m.PeerURLs = strings.TrimSpace(fields[3])
		}
		if len(fields) > 4 {
			m.ClientURLs = strings.TrimSpace(fields[4])
			if m.ClientURLs == "" {
				m.Unstarted = true
			}
		}
		// Field 5 is IsLearner (etcd v3.5 dropped IsLeader from CSV output).
		if len(fields) > 5 {
			m.IsLearner = strings.EqualFold(strings.TrimSpace(fields[5]), "true")
		}
		members = append(members, m)
	}
	return members
}

// FindByPeerURL returns the first member whose PeerURLs match. Returns nil if not found.
func FindByPeerURL(members []Member, peerURL string) *Member {
	for i := range members {
		if members[i].PeerURLs == peerURL {
			return &members[i]
		}
	}
	return nil
}

// FindByName returns the first member with the given name.
func FindByName(members []Member, name string) *Member {
	for i := range members {
		if members[i].Name == name {
			return &members[i]
		}
	}
	return nil
}

// FindByClientIP returns the first member whose client URL contains the IP:port.
func FindByClientIP(members []Member, ipPort string) *Member {
	for i := range members {
		if strings.Contains(members[i].ClientURLs, ipPort) {
			return &members[i]
		}
	}
	return nil
}

// EndpointHealthy reports whether the endpoint answers etcd's health check,
// which needs a committed (linearizable) read and so a quorum.
func (c *Client) EndpointHealthy(ctx context.Context) bool {
	_, err := c.run(ctx, 3*time.Second, "endpoint", "health")
	return err == nil
}

// GetRevisioned returns key's value and the revision it was last written at;
// a key that does not exist has revision 0 and no value.
func (c *Client) GetRevisioned(ctx context.Context, key string) (RevisionedValue, error) {
	out, err := c.run(ctx, 5*time.Second, "get", "-w", "json", key)
	if err != nil {
		return RevisionedValue{}, err
	}
	kv, err := ParseRevisionedListing(out)
	if err != nil {
		return RevisionedValue{}, err
	}
	return kv[key], nil
}

// ErrChanged is PutIfModRev's answer when the key was written after the
// revision given.
var ErrChanged = errors.New("key changed since it was read")

// PutIfModRev puts value at key only if key was last written at modRev, or,
// with modRev 0, only if it does not exist; atomically. value may hold any
// text.
func (c *Client) PutIfModRev(ctx context.Context, key, value string, modRev int64) error {
	if strings.ContainsAny(key, "\n\r\" \t") {
		return fmt.Errorf("invalid transaction key")
	}
	full := append([]string{}, c.SSLOpts...)
	full = append(full, "--endpoints="+c.Endpoint, "--dial-timeout=5s", "txn", "--interactive=false")
	cmd := exec.CommandContext(ctx, "etcdctl", full...)
	cmd.Stdin = strings.NewReader(fmt.Sprintf("mod(\"%s\") = \"%d\"\n\nput %s %s\n\n\n",
		key, modRev, key, strconv.Quote(value)))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("etcd conditional put: %w: %s", err, out)
	}
	if !strings.HasPrefix(strings.TrimSpace(string(out)), "SUCCESS") {
		return fmt.Errorf("%s: %w", key, ErrChanged)
	}
	return nil
}

// DeleteIfModRev deletes key only if it was last written at modRev,
// atomically; ErrChanged when it was written since.
func (c *Client) DeleteIfModRev(ctx context.Context, key string, modRev int64) error {
	if strings.ContainsAny(key, "\n\r\" \t") {
		return fmt.Errorf("invalid transaction key")
	}
	full := append([]string{}, c.SSLOpts...)
	full = append(full, "--endpoints="+c.Endpoint, "--dial-timeout=5s", "txn", "--interactive=false")
	cmd := exec.CommandContext(ctx, "etcdctl", full...)
	cmd.Stdin = strings.NewReader(fmt.Sprintf("mod(\"%s\") = \"%d\"\n\ndel %s\n\n\n", key, modRev, key))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("etcd conditional delete: %w: %s", err, out)
	}
	if !strings.HasPrefix(strings.TrimSpace(string(out)), "SUCCESS") {
		return fmt.Errorf("%s: %w", key, ErrChanged)
	}
	return nil
}

// ErrExists is CreateIfAbsent's answer when the key exists.
var ErrExists = errors.New("key exists")

// CreateIfAbsent puts value at key only if key does not exist, atomically.
// value must hold no quote or line break.
func (c *Client) CreateIfAbsent(ctx context.Context, key, value string) error {
	if strings.ContainsAny(key+value, "\n\r\"") {
		return fmt.Errorf("invalid transaction value")
	}
	full := append([]string{}, c.SSLOpts...)
	full = append(full, "--endpoints="+c.Endpoint, "--dial-timeout=5s", "txn", "--interactive=false")
	cmd := exec.CommandContext(ctx, "etcdctl", full...)
	cmd.Stdin = strings.NewReader(fmt.Sprintf("create(\"%s\") = \"0\"\n\nput %s %s\n\n\n", key, key, value))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("etcd create: %w: %s", err, out)
	}
	if !strings.HasPrefix(strings.TrimSpace(string(out)), "SUCCESS") {
		return fmt.Errorf("%s: %w", key, ErrExists)
	}
	return nil
}
