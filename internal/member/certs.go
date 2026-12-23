package member

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/RunOnFlux/flux-pg-cluster/internal/config"
	"github.com/RunOnFlux/flux-pg-cluster/internal/files"
	"github.com/RunOnFlux/flux-pg-cluster/internal/paths"
)

// PeerCAs are the CAs a member's outgoing connections trust: its own
// cluster's, the source's while it moves, the target's once it moved away.
func PeerCAs(cfg *config.Config) []string {
	cas := []string{paths.ClusterCerts + "/ca/ca.crt"}
	if files.Exists(paths.SourceCerts + "/ca/ca.crt") {
		cas = append(cas, paths.SourceCerts+"/ca/ca.crt")
	}
	if files.Exists(paths.TargetCerts + "/ca/ca.crt") {
		cas = append(cas, paths.TargetCerts+"/ca/ca.crt")
	}
	return cas
}

// MemberClientCert is what this member shows PostgreSQL servers of its own
// cluster and of the one it moves from. A server drops a connection whose
// certificate it cannot verify. The source knows its own CA alone, and this
// cluster knows both (PeerCAs), so a moving member shows the source's.
func MemberClientCert(cfg *config.Config) (cert, key string) {
	dir := paths.ClusterCerts
	if _, moving, _ := cfg.MoveSource(); moving {
		dir = paths.SourceCerts
	}
	return dir + "/postgres/client.crt", dir + "/postgres/client.key"
}

// WritePeerCABundle writes the CA certificates cas into out, in order.
func WritePeerCABundle(out string, cas ...string) error {
	var bundle []byte
	for _, ca := range cas {
		b, err := os.ReadFile(ca)
		if err != nil {
			return err
		}
		bundle = append(bundle, b...)
		if len(b) > 0 && b[len(b)-1] != '\n' {
			bundle = append(bundle, '\n')
		}
	}
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return err
	}
	return os.WriteFile(out, bundle, 0o644)
}

// RunCertsScript derives appName's certificates into certDir.
func RunCertsScript(script string, cfg *config.Config, appName, certDir string) error {
	cmd := exec.Command(script)
	cmd.Env = append(os.Environ(),
		"TLS_CA_SECRET="+cfg.TLSCASecret,
		"TLS_CERT_VALIDITY_DAYS="+strconv.Itoa(cfg.TLSCertValidityDays),
		"APP_NAME="+appName,
		"CERT_DIR="+certDir,
		"MEMBER_ADDRESS="+cfg.MemberAddress,
		// The members name the server certificates; only init has discovered
		// ClusterIPs, the agent's later runs read them from ETCD_HOSTS.
		"CLUSTER_IPS="+strings.Join(UnionIPs(cfg.ClusterIPs, CandidateIPs(cfg), []string{cfg.MemberAddress}), " "),
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}
