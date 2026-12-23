package member

import (
	"context"
	"fmt"
	"net"
	"sort"
	"strings"
	"time"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/etcdmgr"
	"github.com/RunOnFlux/flux-pg-cluster/internal/fluxapi"
	pkglog "github.com/RunOnFlux/flux-pg-cluster/internal/log"
)

func UnionIPs(groups ...[]string) []string {
	seen := map[string]bool{}
	for _, group := range groups {
		for _, ip := range group {
			ip = strings.TrimSpace(ip)
			if net.ParseIP(ip) != nil {
				seen[ip] = true
			}
		}
	}
	var ips []string
	for ip := range seen {
		ips = append(ips, ip)
	}
	sort.Strings(ips)
	return ips
}

func MembersIPs(members []etcdmgr.Member, clientPort int) []string {
	var out []string
	for _, m := range members {
		if m.ClientURLs == "" {
			continue
		}
		ip := ExtractHostFromURL(m.ClientURLs)
		if ip != "" {
			out = append(out, ip)
		}
	}
	return out
}

// PresentMembers are the members a majority is counted of: etcd's voters, or
// every remembered one until the agent has seen etcd with write quorum.
func PresentMembers(cfg *config.Config) []string {
	if voters := config.List(cfg.EtcdVoters); len(voters) > 0 {
		return voters
	}
	return CandidateIPs(cfg)
}

// VoterIPs are the addresses of the started voting members: a learner serves
// neither linearizable reads nor leases.
func VoterIPs(members []etcdmgr.Member) []string {
	var ips []string
	for _, m := range members {
		if ip := ExtractHostFromURL(m.ClientURLs); ip != "" && !m.IsLearner && !m.Unstarted {
			ips = append(ips, ip)
		}
	}
	sort.Strings(ips)
	return ips
}

// OtherIPsFromInitialCluster parses "name=URL,name=URL" and returns the IPs of
// members whose name is not memberName.
func OtherIPsFromInitialCluster(initial, memberName string) []string {
	var out []string
	for _, part := range strings.Split(initial, ",") {
		part = strings.TrimSpace(part)
		name, url, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		if name == memberName {
			continue
		}
		ip := ExtractHostFromURL(url)
		if ip != "" {
			out = append(out, ip)
		}
	}
	return out
}

// ExtractHostFromURL strips scheme:// prefix and :port suffix from a URL like
// "https://1.2.3.4:2380".
func ExtractHostFromURL(u string) string {
	if i := strings.Index(u, "://"); i >= 0 {
		u = u[i+3:]
	}
	if i := strings.LastIndex(u, ":"); i > 0 {
		u = u[:i]
	}
	return u
}

func NodeNameFromIP(ip string) string {
	return "node-" + strings.ReplaceAll(ip, ".", "-")
}

// PatroniProbeTarget returns the host and port to use when polling Patroni.
func PatroniProbeTarget(cfg *config.Config, ip string) (host string, port int) {
	host = ip
	port = cfg.HostPatroniAPIPort
	if cfg.MemberAddress != "" && ip == cfg.MemberAddress {
		host = "127.0.0.1"
		port = cfg.PatroniAPIPort
	}
	return host, port
}

// CandidateIPs derives the list of candidate node IPs from ETCD_HOSTS.
// Format: "IP:PORT,IP:PORT" — we split and strip ports.
func CandidateIPs(cfg *config.Config) []string {
	hosts := cfg.EtcdHosts
	if hosts == "" {
		return nil
	}
	var ips []string
	for _, h := range config.List(hosts) {
		if i := indexByte(h, ':'); i > 0 {
			ips = append(ips, h[:i])
		} else if h != "" {
			ips = append(ips, h)
		}
	}
	return ips
}

func DiscoverClusterIPs(cfg *config.Config) ([]string, error) {
	return DiscoverAppIPs(cfg, cfg.AppName)
}

// DiscoverAppIPs reads appName's member addresses from the Flux API.
func DiscoverAppIPs(cfg *config.Config, appName string) ([]string, error) {
	// Retry with backoff: at container start the Flux API container may not
	// yet be accepting connections. Without this retry we fall back to MEMBER_ADDRESS
	// only, causing a 1-node etcd bootstrap that fights with co-booting peers.
	c := fluxapi.New(cfg.FluxAPIURL)
	var lastErr error
	deadline := time.Now().Add(60 * time.Second)
	delay := 1 * time.Second
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		ips, err := c.ListIPs(ctx, appName)
		cancel()
		if err == nil && len(ips) > 0 {
			return ips, nil
		}
		lastErr = err
		if time.Now().After(deadline) {
			return nil, lastErr
		}
		pkglog.Infof("Flux API retry in %s (last error: %v)", delay, lastErr)
		time.Sleep(delay)
		if delay < 5*time.Second {
			delay += 1 * time.Second
		}
	}
}

func BuildEtcdTopology(cfg *config.Config, ips []string) (string, string) {
	var hostsParts, initialParts []string
	for _, ip := range ips {
		name := NodeNameFromIP(ip)
		clientURL := fmt.Sprintf("%s:%d", ip, cfg.HostEtcdClientPort)
		peerURL := fmt.Sprintf("%s://%s:%d", cfg.EtcdProtocol(), ip, cfg.HostEtcdPeerPort)
		hostsParts = append(hostsParts, clientURL)
		initialParts = append(initialParts, name+"="+peerURL)
	}
	return strings.Join(hostsParts, ","), strings.Join(initialParts, ",")
}

func indexByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}
