package member

import (
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestEveryAddressIsAskedAtOnceAndTheFirstAnswerIsTaken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		delay := map[string]time.Duration{"slow": 4 * time.Second, "down": 5 * time.Second, "quick": time.Second}
		var asked atomic.Int32
		ask := func(ip string) (string, error) {
			asked.Add(1)
			time.Sleep(delay[ip])
			if ip == "down" {
				return "", errors.New("no answer")
			}
			return ip + "!", nil
		}
		start := time.Now()
		for ip, answer := range Answering([]string{"down", "slow", "quick"}, ask) {
			if ip != "quick" || answer != "quick!" {
				t.Errorf("first %s: %s", ip, answer)
			}
			break
		}
		if took := time.Since(start); took != time.Second || asked.Load() != 3 {
			t.Errorf("the first answer took %s, %d asked", took, asked.Load())
		}
		var all []string
		for ip := range Answering([]string{"down", "slow", "quick"}, ask) {
			all = append(all, ip)
		}
		if !slices.Equal(all, []string{"quick", "slow"}) {
			t.Errorf("answered: %v", all)
		}
		start = time.Now()
		for ip := range Answering([]string{"down", "down", "down", "down"}, ask) {
			t.Errorf("%s answered", ip)
		}
		if took := time.Since(start); took != 5*time.Second {
			t.Errorf("nobody there: %s, want one time-out", took)
		}
	})
}
