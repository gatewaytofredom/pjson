//go:build !go1.20

package pjson

import "unsafe"

type stringHeader struct {
	data *byte
	len  int
}

func stringToBytes(s string) []byte {
	if len(s) == 0 {
		return nil
	}
	h := *(*stringHeader)(unsafe.Pointer(&s))
	return unsafe.Slice(h.data, h.len)
}
