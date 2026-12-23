package cycle

import "testing"

func TestHealthVerdict(t *testing.T) {
	ready := memberHealth{EtcdHealthy: true, EtcdVoter: true, PatroniReady: true}
	if err := healthVerdict(ready); err != nil {
		t.Fatalf("a healthy voter with Patroni ready is healthy: %v", err)
	}
	for name, h := range map[string]memberHealth{
		"etcd unhealthy":    {EtcdVoter: true, PatroniReady: true},
		"etcd learner":      {EtcdHealthy: true, PatroniReady: true},
		"patroni not ready": {EtcdHealthy: true, EtcdVoter: true, PatroniDetail: "/readiness answered 503"},
		"nothing up at all": {},
	} {
		if healthVerdict(h) == nil {
			t.Errorf("%s must be unhealthy", name)
		}
	}
}
