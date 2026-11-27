//go:build (!amd64 && !arm64) || purego

package pjson

func scanStringFast(b []byte) int {
	return scanStringScalar(b)
}

func skipWSFast(b []byte) int {
	return skipWSScalar(b)
}
