//go:build amd64 && !purego

#include "textflag.h"

// Read-only SIMD constants.
DATA constQuote<>+0(SB)/1, $0x22
GLOBL constQuote<>(SB), RODATA|NOPTR, $1

DATA constSlash<>+0(SB)/1, $0x5c
GLOBL constSlash<>(SB), RODATA|NOPTR, $1

DATA constSpace<>+0(SB)/1, $0x20
GLOBL constSpace<>(SB), RODATA|NOPTR, $1

DATA constQuote16<>+0(SB)/8, $0x2222222222222222
DATA constQuote16<>+8(SB)/8, $0x2222222222222222
GLOBL constQuote16<>(SB), RODATA|NOPTR, $16

DATA constSlash16<>+0(SB)/8, $0x5c5c5c5c5c5c5c5c
DATA constSlash16<>+8(SB)/8, $0x5c5c5c5c5c5c5c5c
GLOBL constSlash16<>(SB), RODATA|NOPTR, $16

DATA constSpace16<>+0(SB)/8, $0x2020202020202020
DATA constSpace16<>+8(SB)/8, $0x2020202020202020
GLOBL constSpace16<>(SB), RODATA|NOPTR, $16

DATA constTab16<>+0(SB)/8, $0x0909090909090909
DATA constTab16<>+8(SB)/8, $0x0909090909090909
GLOBL constTab16<>(SB), RODATA|NOPTR, $16

DATA constNL16<>+0(SB)/8, $0x0a0a0a0a0a0a0a0a
DATA constNL16<>+8(SB)/8, $0x0a0a0a0a0a0a0a0a
GLOBL constNL16<>(SB), RODATA|NOPTR, $16

DATA constCR16<>+0(SB)/8, $0x0d0d0d0d0d0d0d0d
DATA constCR16<>+8(SB)/8, $0x0d0d0d0d0d0d0d0d
GLOBL constCR16<>(SB), RODATA|NOPTR, $16

// Two identical 16-byte VPSHUFB lookup tables for JSON whitespace:
//   tbl[0]  = 0x20 (' ')
//   tbl[9]  = 0x09 ('\t')
//   tbl[10] = 0x0a ('\n')
//   tbl[13] = 0x0d ('\r')
//   all other entries = 0x00 (never equals any byte whose low nibble != 0 or bit7 == 1)
DATA constWSTable32<>+0(SB)/8,  $0x0000000000000020
DATA constWSTable32<>+8(SB)/8,  $0x00000d00000a0900
DATA constWSTable32<>+16(SB)/8, $0x0000000000000020
DATA constWSTable32<>+24(SB)/8, $0x00000d00000a0900
GLOBL constWSTable32<>(SB), RODATA|NOPTR, $32

// func cpuHasAVX2() bool
TEXT ·cpuHasAVX2(SB), NOSPLIT, $0-1
	// Ensure CPUID supports leaf 7.
	XORL AX, AX
	CPUID
	CMPL AX, $7
	JB   no_avx2

	// Leaf 1: check ECX bit 27 (OSXSAVE) and bit 28 (AVX).
	MOVL $1, AX
	CPUID
	ANDL $0x18000000, CX
	CMPL CX, $0x18000000
	JNE  no_avx2

	// XGETBV(0): check EAX bits 1 (XMM) and 2 (YMM) are enabled by OS.
	XORL CX, CX
	XGETBV
	ANDL $0x6, AX
	CMPL AX, $0x6
	JNE  no_avx2

	// Leaf 7, subleaf 0: check EBX bit 5 (AVX2).
	MOVL $7, AX
	XORL CX, CX
	CPUID
	ANDL $0x20, BX
	JZ   no_avx2

	MOVB $1, ret+0(FP)
	RET

no_avx2:
	MOVB $0, ret+0(FP)
	RET

// func scanStringAVX2Asm(b []byte) int
// Scans full 32-byte chunks of b for '"', '\\', < 0x20, or >= 0x80.
// Returns index of first match, or len(b)&^31 if none in full chunks.
TEXT ·scanStringAVX2Asm(SB), NOSPLIT, $0-32
	MOVQ b_base+0(FP), SI
	MOVQ b_len+8(FP), CX
	XORQ DX, DX
	ANDQ $-32, CX
	JZ   done

	VPBROADCASTB constQuote<>(SB), Y0 // 0x22 '"'
	VPBROADCASTB constSlash<>(SB), Y1 // 0x5C '\\'
	VPBROADCASTB constSpace<>(SB), Y2 // 0x20

loop:
	VMOVDQU   (SI)(DX*1), Y3
	VPCMPEQB  Y3, Y0, Y4              // Y4 = (chunk == '"')
	VPCMPEQB  Y3, Y1, Y5              // Y5 = (chunk == '\\')
	VPCMPGTB  Y3, Y2, Y6              // Y6 = (0x20 > chunk) signed => <0x20 || >=0x80
	VPOR      Y4, Y5, Y4
	VPOR      Y4, Y6, Y4
	VPMOVMSKB Y4, AX
	TESTL     AX, AX
	JNZ       found

	ADDQ $32, DX
	CMPQ DX, CX
	JB   loop

	VZEROUPPER
done:
	MOVQ DX, ret+24(FP)
	RET

found:
	BSFL AX, AX
	ADDQ AX, DX
	VZEROUPPER
	MOVQ DX, ret+24(FP)
	RET

// func scanStringSSE2Asm(b []byte) int
// Scans full 16-byte chunks of b for '"', '\\', < 0x20, or >= 0x80.
// Returns index of first match, or len(b)&^15 if none in full chunks.
TEXT ·scanStringSSE2Asm(SB), NOSPLIT, $0-32
	MOVQ b_base+0(FP), SI
	MOVQ b_len+8(FP), CX
	XORQ DX, DX
	ANDQ $-16, CX
	JZ   done

	MOVOU constQuote16<>(SB), X0 // 0x22 '"'
	MOVOU constSlash16<>(SB), X1 // 0x5C '\\'
	MOVOU constSpace16<>(SB), X2 // 0x20

loop:
	MOVOU    (SI)(DX*1), X3
	MOVO     X3, X4
	PCMPEQB  X0, X4              // X4 = (chunk == '"')
	MOVO     X3, X5
	PCMPEQB  X1, X5              // X5 = (chunk == '\\')
	MOVO     X2, X6
	PCMPGTB  X3, X6              // X6 = (0x20 > chunk) signed => <0x20 || >=0x80
	POR      X5, X4
	POR      X6, X4
	PMOVMSKB X4, AX
	TESTL    AX, AX
	JNZ      found

	ADDQ $16, DX
	CMPQ DX, CX
	JB   loop

done:
	MOVQ DX, ret+24(FP)
	RET

found:
	BSFL AX, AX
	ADDQ AX, DX
	MOVQ DX, ret+24(FP)
	RET

// func skipWSAVX2Asm(b []byte) int
// Scans full 32-byte chunks of b for the first byte not in {' ', '\t', '\n', '\r'}.
// Returns index of first non-whitespace byte, or len(b)&^31 if all full chunks are whitespace.
TEXT ·skipWSAVX2Asm(SB), NOSPLIT, $0-32
	MOVQ b_base+0(FP), SI
	MOVQ b_len+8(FP), CX
	XORQ DX, DX
	ANDQ $-32, CX
	JZ   done

	VMOVDQU constWSTable32<>(SB), Y0

loop:
	VMOVDQU   (SI)(DX*1), Y1
	VPSHUFB   Y1, Y0, Y2         // Y2 = wstable[chunk & 0xF] (0 if bit7 set)
	VPCMPEQB  Y1, Y2, Y2         // Y2 = 0xFF iff whitespace
	VPMOVMSKB Y2, AX
	NOTL      AX                 // 1-bits at non-whitespace positions
	TESTL     AX, AX
	JNZ       found

	ADDQ $32, DX
	CMPQ DX, CX
	JB   loop

	VZEROUPPER
done:
	MOVQ DX, ret+24(FP)
	RET

found:
	BSFL AX, AX
	ADDQ AX, DX
	VZEROUPPER
	MOVQ DX, ret+24(FP)
	RET

// func skipWSSSE2Asm(b []byte) int
// Scans full 16-byte chunks of b for the first byte not in {' ', '\t', '\n', '\r'}.
// Returns index of first non-whitespace byte, or len(b)&^15 if all full chunks are whitespace.
TEXT ·skipWSSSE2Asm(SB), NOSPLIT, $0-32
	MOVQ b_base+0(FP), SI
	MOVQ b_len+8(FP), CX
	XORQ DX, DX
	ANDQ $-16, CX
	JZ   done

	MOVOU constSpace16<>(SB), X0 // 0x20 ' '
	MOVOU constTab16<>(SB), X1   // 0x09 '\t'
	MOVOU constNL16<>(SB), X2    // 0x0A '\n'
	MOVOU constCR16<>(SB), X3    // 0x0D '\r'

loop:
	MOVOU    (SI)(DX*1), X4
	MOVO     X4, X5
	PCMPEQB  X0, X5              // == ' '
	MOVO     X4, X6
	PCMPEQB  X1, X6              // == '\t'
	POR      X6, X5
	MOVO     X4, X6
	PCMPEQB  X2, X6              // == '\n'
	POR      X6, X5
	PCMPEQB  X3, X4              // == '\r'
	POR      X4, X5
	PMOVMSKB X5, AX
	XORL     $0xFFFF, AX         // 1-bits at non-whitespace positions
	JNZ      found

	ADDQ $16, DX
	CMPQ DX, CX
	JB   loop

done:
	MOVQ DX, ret+24(FP)
	RET

found:
	BSFL AX, AX
	ADDQ AX, DX
	MOVQ DX, ret+24(FP)
	RET
