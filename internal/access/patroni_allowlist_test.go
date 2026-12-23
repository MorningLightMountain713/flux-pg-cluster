package access

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/RunOnFlux/flux-pg-cluster/internal/settings"
)

func TestPatroniAPIAllowlistNamesEveryMember(t *testing.T) {
	got := patroniAPIAllowlist("10.0.0.1:2379,10.0.0.2:2381,10.0.0.1:2379,bad,10.0.0.3:2383")
	want := "['127.0.0.1', '10.0.0.1', '10.0.0.2', '10.0.0.3']"
	if got != want {
		t.Fatalf("allowlist = %s, want %s", got, want)
	}
	if got := patroniAPIAllowlist(""); got != "['127.0.0.1']" {
		t.Fatalf("no members: %s", got)
	}
}

func TestMemberChangeRewritesTheAllowlist(t *testing.T) {
	path := filepath.Join(t.TempDir(), "patroni.yml")
	before := "restapi:\n  allowlist: ['127.0.0.1', '10.0.0.1']\n  allowlist_include_members: true\n  verify_client: none\netcd3:\n  hosts: 127.0.0.1:2379\n"
	if err := os.WriteFile(path, []byte(before), 0o644); err != nil {
		t.Fatal(err)
	}
	UpdatePatroniYAMLMembers(path, "127.0.0.1:2379", PatroniRESTAccess(false, "10.0.0.9:2379"))
	b, _ := os.ReadFile(path)
	if !strings.Contains(string(b), "  allowlist: ['127.0.0.1', '10.0.0.9']\n  allowlist_include_members: true\n  verify_client: none\n") {
		t.Fatalf("allowlist not rewritten:\n%s", b)
	}
	UpdatePatroniYAMLMembers(path, "127.0.0.1:2379", PatroniRESTAccess(true, "10.0.0.9:2379"))
	b, _ = os.ReadFile(path)
	if !strings.Contains(string(b), "  allowlist: []\n  allowlist_include_members: false\n  verify_client: optional\n") {
		t.Fatalf("client-certificate access not written:\n%s", b)
	}
}

func restCert(a settings.MemberAdvert) bool { return a.RESTClientCert }

func TestClientCertificatesRequiredOnlyOnceEveryMemberPresentsOne(t *testing.T) {
	members := []string{"a", "b", "c"}
	running := map[string]bool{"a": true, "b": true, "c": true}
	all := map[string]settings.MemberAdvert{"a": {RESTClientCert: true}, "b": {RESTClientCert: true}, "c": {RESTClientCert: true}}
	if want, known := everyMember(membersView{members: members, running: running, adverts: all}, restCert); !want || !known {
		t.Fatal("every member presents one, yet none is required")
	}
	oldImage := map[string]settings.MemberAdvert{"a": {RESTClientCert: true}, "b": {RESTClientCert: true}} // c advertises nothing
	if want, known := everyMember(membersView{members: members, running: running, adverts: oldImage}, restCert); want || !known {
		t.Fatal("required while a running member on an older image presents none")
	}
	if _, known := everyMember(membersView{members: nil, running: running, adverts: all}, restCert); known {
		t.Fatal("decided with no member read")
	}
}

func TestAMemberThatIsDownKeepsCertificatesRequired(t *testing.T) {
	members := []string{"a", "b", "c"}
	adverts := map[string]settings.MemberAdvert{"a": {RESTClientCert: true}, "b": {RESTClientCert: true}} // c's advert expired
	if want, known := everyMember(membersView{members: members, running: map[string]bool{"a": true, "b": true}, adverts: adverts}, restCert); !want || !known {
		t.Fatal("a member that is down dropped the certificate requirement")
	}
	if _, known := everyMember(membersView{members: members, running: map[string]bool{"x": true}, adverts: adverts}, restCert); known {
		t.Fatal("decided with no voting member running")
	}
}
