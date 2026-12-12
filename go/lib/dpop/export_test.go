package dpop

// CountFullChecks counts the proofs the verifier parses and checks in full
// (not reused from a WithVerifyOnce slot) until the returned stop is called.
func CountFullChecks() (count func() int, stop func()) {
	n := 0
	fullCheckHook = func() { n++ }
	return func() int { return n }, func() { fullCheckHook = nil }
}
