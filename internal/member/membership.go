package member

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
)

// OwnEtcdMembers is the membership this member's own etcd has, with a quorum or
// without, as a voter or as a learner. etcdctl's member list answers for neither
// a learner nor a cluster without a quorum, so it is read from the peer port.
// Until etcd has applied one it is the list etcd was started with, which knows
// no learners: see Applied.
func OwnEtcdMembers(cfg *config.Config) ([]etcdmgr.Member, error) {
	const timeout = 2 * time.Second
	tr := &http.Transport{TLSClientConfig: EtcdClientTLS(cfg), TLSHandshakeTimeout: timeout}
	defer tr.CloseIdleConnections()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	url := fmt.Sprintf("%s://127.0.0.1:%d/members", cfg.EtcdProtocol(), cfg.EtcdPeerPort)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := (&http.Client{Transport: tr}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("etcd's peer port answers %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, err
	}
	return parsePeerMembers(body)
}

func parsePeerMembers(body []byte) ([]etcdmgr.Member, error) {
	var listed []struct {
		ID         uint64   `json:"id"`
		Name       string   `json:"name"`
		PeerURLs   []string `json:"peerURLs"`
		ClientURLs []string `json:"clientURLs"`
		IsLearner  bool     `json:"isLearner"`
	}
	if err := json.Unmarshal(body, &listed); err != nil {
		return nil, err
	}
	var members []etcdmgr.Member
	for _, m := range listed {
		if m.ID == 0 || len(m.PeerURLs) == 0 {
			return nil, fmt.Errorf("etcd lists a member without an ID or a peer URL")
		}
		one := etcdmgr.Member{ID: fmt.Sprintf("%x", m.ID), Name: m.Name, PeerURLs: m.PeerURLs[0],
			IsLearner: m.IsLearner, Unstarted: m.Name == ""}
		if len(m.ClientURLs) > 0 {
			one.ClientURLs = m.ClientURLs[0]
		}
		members = append(members, one)
	}
	return members, nil
}

// Applied reports whether an etcd has applied this membership. A member makes its
// client address known through the cluster, so a list without any is the one
// etcd was started with: it says neither who votes nor who learns.
func Applied(members []etcdmgr.Member) bool {
	return slices.ContainsFunc(members, func(m etcdmgr.Member) bool { return m.ClientURLs != "" })
}

// OwnPeerURL is where the other members reach this member's etcd.
func OwnPeerURL(cfg *config.Config) string {
	return fmt.Sprintf("%s://%s:%d", cfg.EtcdProtocol(), cfg.MemberAddress, cfg.HostEtcdPeerPort)
}

// OwnEtcdEntry is this member in a membership, known by its peer URL: a member
// that has just joined is listed without a name.
func OwnEtcdEntry(cfg *config.Config, members []etcdmgr.Member) *etcdmgr.Member {
	return etcdmgr.FindByPeerURL(members, OwnPeerURL(cfg))
}

// VotingIPs are the addresses of every member that votes, started or not: each
// counts toward the majority an election needs.
func VotingIPs(members []etcdmgr.Member) []string {
	var ips []string
	for _, m := range members {
		if !m.IsLearner {
			ips = append(ips, ExtractHostFromURL(m.PeerURLs))
		}
	}
	return UnionIPs(ips)
}
