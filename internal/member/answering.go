package member

import "iter"

// Answering asks every address at the same time and yields the answers as they
// come, those that failed left out. Taking the first costs no more than the
// quickest; with nobody there it ends after one time-out, not one for each.
func Answering[T any](ips []string, ask func(ip string) (T, error)) iter.Seq2[string, T] {
	type answer struct {
		ip    string
		value T
		err   error
	}
	return func(yield func(string, T) bool) {
		answers := make(chan answer, len(ips)) // room for all: nobody waits for a reader that stopped
		for _, ip := range ips {
			go func() {
				value, err := ask(ip)
				answers <- answer{ip, value, err}
			}()
		}
		for range ips {
			if a := <-answers; a.err == nil && !yield(a.ip, a.value) {
				return
			}
		}
	}
}
