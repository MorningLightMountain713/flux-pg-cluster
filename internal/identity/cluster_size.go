package identity

import "fmt"

// ClusterSizeProblem says why a deployment of instances members cannot hold a
// cluster, or "" when it can. One member runs PostgreSQL without failover.
// Two members are refused: etcd needs both for a quorum, so losing either
// stops writes, which is worse than one member. An even count above two
// tolerates no more failures than the odd count below it.
func ClusterSizeProblem(instances int) string {
	switch {
	case instances < 1:
		return "the app declares no instances"
	case instances == 2:
		return "two instances cannot keep a quorum when either fails; deploy 1 (no failover) or 3 or more"
	}
	return ""
}

// clusterSizeNote is advice for a size that works but wastes a member.
func clusterSizeNote(instances int) string {
	if instances > 2 && instances%2 == 0 {
		return fmt.Sprintf("%d instances tolerate no more failures than %d", instances, instances-1)
	}
	return ""
}
