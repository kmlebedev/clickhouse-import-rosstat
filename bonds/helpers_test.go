package bonds

import "math"

func almostEqual(a, b, eps float64) bool {
	return math.Abs(a-b) <= eps
}

func hasRiskFlag(flags []string, want string) bool {
	for _, flag := range flags {
		if flag == want {
			return true
		}
	}
	return false
}
