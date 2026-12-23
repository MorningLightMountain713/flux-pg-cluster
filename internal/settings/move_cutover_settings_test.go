package settings

import "testing"

func TestTheStandbyClusterIsReadFromPatronisConfig(t *testing.T) {
	for raw, want := range map[string]bool{
		`{"standby_cluster":{"host":"10.0.0.1","port":5432}}`: true,
		`{"ttl":30}`: false,
		``:           false,
	} {
		if got, err := standbyClusterIn(raw); err != nil || got != want {
			t.Errorf("%q: %v %v", raw, got, err)
		}
	}
	if _, err := standbyClusterIn("{"); err == nil {
		t.Fatal("an unreadable config must fail")
	}
}
