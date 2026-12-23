// Package keys names every etcd key the agent reads or writes: Patroni's own
// under /patroni/<scope>, and the agent's under /flux-pg/<scope>.
package keys

// PatroniRoot is above every cluster's keys of Patroni's.
const PatroniRoot = "/patroni/"

// QuorumProbe is written and read to learn whether etcd has a quorum.
const QuorumProbe = "/_cluster_mgmt/quorum_probe"

// Patroni is the cluster's own prefix among Patroni's keys, without a slash
// at its end.
func Patroni(scope string) string { return PatroniRoot + scope }

// PatroniConfig holds the cluster's dynamic configuration.
func PatroniConfig(scope string) string { return Patroni(scope) + "/config" }

// PatroniInitialize holds the system identifier the cluster was created with.
func PatroniInitialize(scope string) string { return Patroni(scope) + "/initialize" }

// PatroniLeader is the leader's lease.
func PatroniLeader(scope string) string { return Patroni(scope) + "/leader" }

// PatroniHistory holds the cluster's timeline history.
func PatroniHistory(scope string) string { return Patroni(scope) + "/history" }

// PatroniSync names the leader and the members it replicates to synchronously.
func PatroniSync(scope string) string { return Patroni(scope) + "/sync" }

// PatroniMembers is the prefix of the members' own keys.
func PatroniMembers(scope string) string { return Patroni(scope) + "/members/" }

// Agent is the prefix of the agent's keys for a cluster, without a slash at
// its end.
func Agent(scope string) string { return "/flux-pg/" + scope }

// Upgrade is the record of a major upgrade.
func Upgrade(scope string) string { return Agent(scope) + "/upgrade" }

// UpgradeAck is the step of an upgrade a member last completed.
func UpgradeAck(scope, member string) string { return Agent(scope) + "/upgrade-ack/" + member }

// Image is what a member advertises about the image it runs.
func Image(scope, member string) string { return Agent(scope) + "/image/" + member }

// LayoutConvert is the lease of the member converting its data's layout.
func LayoutConvert(scope string) string { return Agent(scope) + "/layout-convert" }

// PrimaryPlacement is the record of a hand-over of the primary.
func PrimaryPlacement(scope string) string { return Agent(scope) + "/primary-placement" }

// Move is the record of a move's cutover.
func Move(scope string) string { return Agent(scope) + "/move" }

// MoveClone is the lease of the target member copying the source.
func MoveClone(scope string) string { return Agent(scope) + "/move/clone" }

// MovedTo names the app a cluster moved to.
func MovedTo(scope string) string { return Agent(scope) + "/moved_to" }

// OutsideLogins holds the logins a member saw at PostgreSQL's port that
// CLIENT_ACCESS=members would refuse.
func OutsideLogins(scope, member string) string { return Agent(scope) + "/outside_logins/" + member }

// ProxyOutsideLogins holds the same for a member's proxy, under the member's
// own key: one read of the prefix shows both.
func ProxyOutsideLogins(scope, member string) string { return OutsideLogins(scope, member) + "/proxy" }

// Timelines is the prefix of the claims on the timelines of the database with
// systemID.
func Timelines(scope, systemID string) string { return Agent(scope) + "/timeline/" + systemID + "/" }
