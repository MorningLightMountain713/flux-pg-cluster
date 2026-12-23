package upgrade

import "testing"

func TestAStandbyClusterNeitherConvertsNorUpgrades(t *testing.T) {
	v := convertingView()
	v.StandbyCluster = true
	if act, _ := decideLayout(v); act != layoutNone {
		t.Fatalf("a standby cluster converted its layout: %q", act)
	}
	u := readyView("node-a", true)
	u.StandbyCluster = true
	if a, why := decideUpgrade(u); a != actNone || why == "" {
		t.Fatalf("a standby cluster began an upgrade: %q %q", a, why)
	}
}
