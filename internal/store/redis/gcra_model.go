package redis

// Decide is the pure-Go reference model of gcra.lua (integer milliseconds).
// It is the oracle for the miniredis and real-Redis parity tests.
// tatMs ≤ 0 means "no key". Returns the new TAT only when allowed.
func Decide(tatMs, nowMs, intervalMs, burst int64) (allowed bool, newTat, retryAfterMs, remaining int64) {
	tau := intervalMs * (burst - 1)
	tat := tatMs
	if tat < nowMs {
		tat = nowMs
	}
	allowAt := tat - tau
	if nowMs < allowAt {
		return false, tatMs, allowAt - nowMs, 0
	}
	return true, tat + intervalMs, 0, (nowMs + tau - tat) / intervalMs
}
