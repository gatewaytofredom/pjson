//go:build go1.20

package pjson

import "unsafe"

func stringToBytes(s string) []byte {
	return unsafe.Slice(unsafe.StringData(s), len(s))
}
