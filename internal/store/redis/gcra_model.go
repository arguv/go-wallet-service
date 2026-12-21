package redis

// Decide is the pure-Go reference model of gcra.lua (integer microseconds).
// It is the oracle for the miniredis and real-Redis parity tests.
// tatUs ≤ 0 means "no key". Returns the new TAT only when allowed.
func Decide(tatUs, nowUs, intervalUs, burst int64) (allowed bool, newTat, retryAfterUs, remaining int64) {
	tau := intervalUs * (burst - 1)
	tat := tatUs
	if tat < nowUs {
		tat = nowUs
	}
	allowAt := tat - tau
	if nowUs < allowAt {
		return false, tatUs, allowAt - nowUs, 0
	}
	return true, tat + intervalUs, 0, (nowUs + tau - tat) / intervalUs
}

// TTLMillis is the key lifetime the script sets after an allowed call:
// until the bucket is full again, rounded up to a millisecond, plus 1 s.
func TTLMillis(newTatUs, nowUs int64) int64 {
	return (newTatUs-nowUs+999)/1000 + 1000
}
