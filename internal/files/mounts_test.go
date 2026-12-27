package files

import "testing"

func TestWhatIsKeptOutsideTheContainer(t *testing.T) {
	const root = "3582 3355 0:411 / / rw,relatime - overlay overlay rw,lowerdir=/x\n3585 3582 0:448 / /dev rw,nosuid - tmpfs tmpfs rw\n"
	const data = "3606 3582 8:2 /v/postgres/_data /var/lib/postgresql/data rw,relatime master:1 - ext4 /dev/sda2 rw\n"
	mount := func(at, kind string) string {
		return "3604 3582 8:2 /v/etcd/_data " + at + " rw,relatime master:1 - " + kind + " /dev/sda2 rw\n"
	}
	for _, c := range []struct {
		what, table string
		want        bool
	}{
		{"its own mount", root + data + mount("/var/lib/etcd", "ext4"), true},
		{"a mount above it", root + data + mount("/var/lib", "xfs"), true},
		{"only another directory is mounted", root + data, false},
		{"a mount below it", root + mount("/var/lib/etcd/member", "ext4"), false},
		{"a mount whose name begins with its name", root + mount("/var/lib/etcd2", "ext4"), false},
		{"in memory", root + mount("/var/lib/etcd", "tmpfs"), false},
		{"memory over a disk", root + mount("/var/lib/etcd", "ext4") + mount("/var/lib/etcd", "tmpfs"), false},
	} {
		if got, err := KeptOutsideContainer(c.table, "/var/lib/etcd"); err != nil || got != c.want {
			t.Errorf("%s: %v %v", c.what, got, err)
		}
	}
	if _, err := KeptOutsideContainer("", "/var/lib/etcd"); err == nil {
		t.Error("an empty mount table gave an answer")
	}
}
