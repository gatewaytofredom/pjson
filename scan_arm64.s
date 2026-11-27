//go:build arm64 && !purego

#include "textflag.h"

// 16-byte VTBL lookup table for JSON whitespace:
//   tbl[0]  = 0x20 (' ')
//   tbl[9]  = 0x09 ('\t')
//   tbl[10] = 0x0a ('\n')
//   tbl[13] = 0x0d ('\r')
//   all other entries = 0x00
DATA constWSTable16<>+0(SB)/8, $0x0000000000000020
DATA constWSTable16<>+8(SB)/8, $0x00000d00000a0900
GLOBL constWSTable16<>(SB), RODATA|NOPTR, $16

// func scanStringNEONAsm(b []byte) int
// Scans full 16-byte chunks of b for '"', '\\', < 0x20, or >= 0x80.
// Returns index of first match, or len(b)&^15 if none in full chunks.
TEXT ·scanStringNEONAsm(SB), NOSPLIT, $0-32
	MOVD b_base+0(FP), R0
	MOVD b_len+8(FP), R1
	MOVD R0, R8               // save base pointer
	BIC  $15, R1, R2          // R2 = len(b) &^ 15
	CBZ  R2, done

	MOVD $0x22, R3
	VDUP R3, V0.B16           // V0 = '"'
	MOVD $0x5c, R3
	VDUP R3, V1.B16           // V1 = '\\'
	MOVD $0x20, R3
	VDUP R3, V2.B16           // V2 = 0x20
	MOVD $0x5f, R3
	VDUP R3, V14.B16          // V14 = 0x5f (max safe offset from 0x20)
	MOVD $0xff, R3
	VDUP R3, V15.B16          // V15 = 0xff

	// 32-byte unrolled loop
	BIC  $31, R1, R5          // R5 = len(b) &^ 31
	ADD  R0, R5, R6           // R6 = end32
	ADD  R0, R2, R7           // R7 = end16
	CMP  R0, R6
	BEQ  loop16_check

loop32:
	// Load 32 bytes into contiguous V3, V4
	VLD1.P 32(R0), [V3.B16, V4.B16]

	// First 16 bytes (V3) -> special mask in V5
	VCMEQ  V3.B16, V0.B16, V5.B16   // == '"'
	VCMEQ  V3.B16, V1.B16, V6.B16   // == '\\'
	VSUB   V2.B16, V3.B16, V7.B16   // c - 0x20 (safe ASCII in [0x00, 0x5f])
	VUMAX  V7.B16, V14.B16, V7.B16  // 0x5f iff safe, >0x5f iff <0x20 || >=0x80
	VCMEQ  V7.B16, V14.B16, V7.B16  // 0xff iff safe
	VEOR   V7.B16, V15.B16, V7.B16  // 0xff iff <0x20 || >=0x80
	VORR   V5.B16, V6.B16, V5.B16
	VORR   V5.B16, V7.B16, V5.B16

	// Second 16 bytes (V4) -> special mask in V8
	VCMEQ  V4.B16, V0.B16, V8.B16   // == '"'
	VCMEQ  V4.B16, V1.B16, V9.B16   // == '\\'
	VSUB   V2.B16, V4.B16, V10.B16  // c - 0x20
	VUMAX  V10.B16, V14.B16, V10.B16
	VCMEQ  V10.B16, V14.B16, V10.B16
	VEOR   V10.B16, V15.B16, V10.B16
	VORR   V8.B16, V9.B16, V8.B16
	VORR   V8.B16, V10.B16, V8.B16

	// Combined zero test across all 32 bytes
	VORR   V5.B16, V8.B16, V11.B16
	VMOV   V11.D[0], R4
	VMOV   V11.D[1], R9
	ORR    R4, R9, R4
	CBNZ   R4, found32

	CMP  R0, R6
	BNE  loop32

loop16_check:
	CMP  R0, R7
	BEQ  done_all

loop16:
	VLD1.P 16(R0), [V3.B16]
	VCMEQ  V3.B16, V0.B16, V5.B16
	VCMEQ  V3.B16, V1.B16, V6.B16
	VSUB   V2.B16, V3.B16, V7.B16
	VUMAX  V7.B16, V14.B16, V7.B16
	VCMEQ  V7.B16, V14.B16, V7.B16
	VEOR   V7.B16, V15.B16, V7.B16
	VORR   V5.B16, V6.B16, V5.B16
	VORR   V5.B16, V7.B16, V5.B16

	VMOV   V5.D[0], R4
	CBNZ   R4, found16_lo
	VMOV   V5.D[1], R4
	CBNZ   R4, found16_hi

	CMP  R0, R7
	BNE  loop16

done_all:
	SUB  R8, R0, R2
done:
	MOVD R2, ret+24(FP)
	RET

found32:
	VMOV  V5.D[0], R4
	CBNZ  R4, found32_q0
	VMOV  V5.D[1], R4
	CBNZ  R4, found32_q1
	VMOV  V8.D[0], R4
	CBNZ  R4, found32_q2
	VMOV  V8.D[1], R4
	// Match in bytes 24..31
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $8, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

found32_q0:
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $32, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

found32_q1:
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $24, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

found32_q2:
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $16, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

found16_lo:
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $16, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

found16_hi:
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $8, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

// func skipWSNEONAsm(b []byte) int
// Scans full 16-byte chunks of b for the first byte not in {' ', '\t', '\n', '\r'}.
// Returns index of first non-whitespace byte, or len(b)&^15 if all full chunks are whitespace.
TEXT ·skipWSNEONAsm(SB), NOSPLIT, $0-32
	MOVD b_base+0(FP), R0
	MOVD b_len+8(FP), R1
	MOVD R0, R8               // save base pointer
	BIC  $15, R1, R2          // R2 = len(b) &^ 15
	CBZ  R2, done

	MOVD $constWSTable16<>(SB), R3
	VLD1 (R3), [V0.B16]       // V0 = whitespace lookup table
	MOVD $0x0f, R3
	VDUP R3, V1.B16           // V1 = 0x0f low-nibble mask
	MOVD $0xff, R3
	VDUP R3, V15.B16          // V15 = 0xff

	// 32-byte unrolled loop
	BIC  $31, R1, R5          // R5 = len(b) &^ 31
	ADD  R0, R5, R6           // R6 = end32
	ADD  R0, R2, R7           // R7 = end16
	CMP  R0, R6
	BEQ  ws_loop16_check

ws_loop32:
	// Load 32 bytes into contiguous V2, V3
	VLD1.P 32(R0), [V2.B16, V3.B16]

	// First 16 bytes (V2) -> non-ws mask in V5
	VAND   V2.B16, V1.B16, V4.B16
	VTBL   V4.B16, [V0.B16], V4.B16
	VCMEQ  V2.B16, V4.B16, V5.B16
	VEOR   V5.B16, V15.B16, V5.B16

	// Second 16 bytes (V3) -> non-ws mask in V8
	VAND   V3.B16, V1.B16, V6.B16
	VTBL   V6.B16, [V0.B16], V6.B16
	VCMEQ  V3.B16, V6.B16, V8.B16
	VEOR   V8.B16, V15.B16, V8.B16

	// Combined zero test across all 32 bytes
	VORR   V5.B16, V8.B16, V11.B16
	VMOV   V11.D[0], R4
	VMOV   V11.D[1], R9
	ORR    R4, R9, R4
	CBNZ   R4, ws_found32

	CMP  R0, R6
	BNE  ws_loop32

ws_loop16_check:
	CMP  R0, R7
	BEQ  ws_done_all

ws_loop16:
	VLD1.P 16(R0), [V2.B16]
	VAND   V2.B16, V1.B16, V4.B16
	VTBL   V4.B16, [V0.B16], V4.B16
	VCMEQ  V2.B16, V4.B16, V5.B16
	VEOR   V5.B16, V15.B16, V5.B16

	VMOV   V5.D[0], R4
	CBNZ   R4, ws_found16_lo
	VMOV   V5.D[1], R4
	CBNZ   R4, ws_found16_hi

	CMP  R0, R7
	BNE  ws_loop16

ws_done_all:
	SUB  R8, R0, R2
done:
	MOVD R2, ret+24(FP)
	RET

ws_found32:
	VMOV  V5.D[0], R4
	CBNZ  R4, ws_found32_q0
	VMOV  V5.D[1], R4
	CBNZ  R4, ws_found32_q1
	VMOV  V8.D[0], R4
	CBNZ  R4, ws_found32_q2
	VMOV  V8.D[1], R4
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $8, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

ws_found32_q0:
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $32, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

ws_found32_q1:
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $24, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

ws_found32_q2:
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $16, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

ws_found16_lo:
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $16, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET

ws_found16_hi:
	RBIT  R4, R4
	CLZ   R4, R4
	LSR   $3, R4, R4
	SUB   $8, R0, R0
	SUB   R8, R0, R2
	ADD   R4, R2, R2
	MOVD  R2, ret+24(FP)
	RET
