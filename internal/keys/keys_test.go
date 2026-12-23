package keys

import "testing"

// A key's name is kept by every member of every release that reads it.
func TestTheKeysKeepTheirNames(t *testing.T) {
	for got, want := range map[string]string{
		Patroni("pg"):                  "/patroni/pg",
		PatroniConfig("pg"):            "/patroni/pg/config",
		PatroniInitialize("pg"):        "/patroni/pg/initialize",
		PatroniLeader("pg"):            "/patroni/pg/leader",
		PatroniHistory("pg"):           "/patroni/pg/history",
		PatroniSync("pg"):              "/patroni/pg/sync",
		PatroniMembers("pg"):           "/patroni/pg/members/",
		QuorumProbe:                    "/_cluster_mgmt/quorum_probe",
		Upgrade("pg"):                  "/flux-pg/pg/upgrade",
		UpgradeAck("pg", "n1"):         "/flux-pg/pg/upgrade-ack/n1",
		Image("pg", "n1"):              "/flux-pg/pg/image/n1",
		LayoutConvert("pg"):            "/flux-pg/pg/layout-convert",
		PrimaryPlacement("pg"):         "/flux-pg/pg/primary-placement",
		Move("pg"):                     "/flux-pg/pg/move",
		MoveClone("pg"):                "/flux-pg/pg/move/clone",
		MovedTo("pg"):                  "/flux-pg/pg/moved_to",
		OutsideLogins("pg", "n1"):      "/flux-pg/pg/outside_logins/n1",
		ProxyOutsideLogins("pg", "n1"): "/flux-pg/pg/outside_logins/n1/proxy",
		Timelines("pg", "77"):          "/flux-pg/pg/timeline/77/",
	} {
		if got != want {
			t.Errorf("%s, want %s", got, want)
		}
	}
}
