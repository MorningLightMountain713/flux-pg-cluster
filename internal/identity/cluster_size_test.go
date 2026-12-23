package identity

import "testing"

func TestClusterSize(t *testing.T) {
	for n, refused := range map[int]bool{0: true, 1: false, 2: true, 3: false, 4: false, 5: false} {
		if got := ClusterSizeProblem(n) != ""; got != refused {
			t.Errorf("%d instances: refused=%v, want %v", n, got, refused)
		}
	}
	if clusterSizeNote(4) == "" || clusterSizeNote(3) != "" || clusterSizeNote(5) != "" {
		t.Error("only an even count above two gets a note")
	}
}
