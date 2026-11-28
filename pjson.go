// Package pjson provides a zero-dependency, pure-Go O(N) incremental streaming
// partial JSON parser and path-delta engine designed for LLM structured outputs,
// SSE proxies, and AI gateways.
package pjson

import (
	"encoding/binary"
	"errors"
	"math/bits"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// EventKind identifies a streaming JSON event emitted by Parser.Feed.
type EventKind uint8

const (
	EventObjectStart EventKind = iota + 1
	EventObjectEnd
	EventArrayStart
	EventArrayEnd
	EventStringDelta
	EventStringEnd
	EventNumber
	EventBool
	EventNull
)

func (k EventKind) String() string {
	switch k {
	case EventObjectStart:
		return "ObjectStart"
	case EventObjectEnd:
		return "ObjectEnd"
	case EventArrayStart:
		return "ArrayStart"
	case EventArrayEnd:
		return "ArrayEnd"
	case EventStringDelta:
		return "StringDelta"
	case EventStringEnd:
		return "StringEnd"
	case EventNumber:
		return "Number"
	case EventBool:
		return "Bool"
	case EventNull:
		return "Null"
	default:
		return "Unknown"
	}
}

// Event represents a single incremental structural or value delta.
type Event struct {
	Kind  EventKind
	Path  string // Dot/bracket path, e.g. "items[0].summary"
	Value string // Decoded delta text (EventStringDelta) or raw literal (Number/Bool/Null)
}

// RawEvent represents a zero-copy incremental structural or value delta emitted
// by Parser.FeedRaw. Path and Value are borrowed slices valid only for the
// duration of the callback invocation.
type RawEvent struct {
	Kind  EventKind
	Path  []byte
	Value []byte
}

var (
	ErrMaxDepth      = errors.New("pjson: maximum nesting depth exceeded")
	ErrInvalidSyntax = errors.New("pjson: invalid JSON syntax")
)

const defaultMaxDepth = 64

var (
	bytesTrue  = []byte("true")
	bytesFalse = []byte("false")
	bytesNull  = []byte("null")
)

var numCharTable = [256]bool{
	'0': true, '1': true, '2': true, '3': true, '4': true,
	'5': true, '6': true, '7': true, '8': true, '9': true,
	'-': true, '+': true, '.': true, 'e': true, 'E': true,
}

// Option configures a Parser.
type Option func(*Parser)

// WithMaxDepth sets the maximum allowed container nesting depth (default 64).
func WithMaxDepth(n int) Option {
	return func(p *Parser) {
		if n > 0 {
			p.maxDepth = n
		}
	}
}

// WithMarkdownFence enables skipping leading prose and ```json ... ``` fences
// commonly emitted by LLMs around structured JSON outputs.
func WithMarkdownFence() Option {
	return func(p *Parser) {
		p.stripFence = true
	}
}

// WithDisableSnapshot disables maintaining the internal sanitized JSON buffer
// used by CompleteJSON and CompleteJSONAppend, eliminating snapshot copying on
// the streaming hot path.
func WithDisableSnapshot() Option {
	return func(p *Parser) {
		p.snapshotEnabled = false
	}
}

// WithTrailingCommas allows trailing commas before closing '}' and ']'
// delimiters. When snapshot mode is enabled, trailing commas are stripped from
// the snapshot buffer so CompleteJSON remains valid JSON.
func WithTrailingCommas() Option {
	return func(p *Parser) {
		p.trailingCommas = true
	}
}

// WithCompleteLiterals enables completing truncated JSON literals ("t" -> "true",
// "fals" -> "false", "nul" -> "null") in CompleteJSON / CompleteJSONAppend,
// matching Vercel AI SDK's fixJson semantics. By default, incomplete literals
// are trimmed until completed.
func WithCompleteLiterals() Option {
	return func(p *Parser) {
		p.completeLiterals = true
	}
}

// WithInitialCapacity sets the initial byte capacity of the internal snapshot
// buffer when snapshot mode is enabled, avoiding repeated slice growth for
// known-size inputs.
func WithInitialCapacity(n int) Option {
	return func(p *Parser) {
		if n > 0 {
			p.initialCap = n
		}
	}
}

type containerKind uint8

const (
	containerObject containerKind = iota + 1
	containerArray
)

type frame struct {
	kind       containerKind
	pathStart  int // length of p.pathBuf before this frame's key or [index]
	index      int
	expectKey  bool // object: waiting for key or '}'
	expectCol  bool // object: waiting for ':'
	expectVal  bool // object/array: waiting for value
	afterVal   bool // object/array: waiting for ',' or closing delimiter
	hasAnyItem bool
}

type lexState uint8

const (
	stateValue lexState = iota
	stateString
	stateStringEsc
	stateStringUni
	stateNumber
	stateLiteral
	stateDone
)

// Parser is a resumable O(N) byte-level streaming partial JSON parser.
type Parser struct {
	maxDepth         int
	initialCap       int
	stripFence       bool
	snapshotEnabled  bool
	trailingCommas   bool
	completeLiterals bool
	skipStrBuf       bool

	started bool
	state   lexState
	stack   []frame

	// String decoding buffers (reused across Feed calls)
	inKey       bool
	strBuf      []byte
	keyBuf      []byte
	utf8Pending [4]byte
	utf8Len     int
	uniHex      [4]byte
	uniLen      int
	highSurr    rune // non-zero when waiting for low surrogate \uDC00-\uDFFF

	// Scalar literal/number buffer
	litBuf []byte

	// Raw sanitized JSON stream buffer + safe commit offset for O(1) CompleteJSON()
	rawBuf        []byte
	safeRawLen    int // last byte offset where closing open containers yields valid JSON
	pendingKeyPos int // start of current object key/comma in rawBuf so incomplete keys can be trimmed

	// Reusable output slice & live byte-slice path stack
	events    []Event
	pathBuf   []byte
	pathStr   string
	pathDirty bool
}

// New creates a new streaming partial JSON parser.
func New(opts ...Option) *Parser {
	return newParser(512, opts)
}

func newParser(defaultRawCap int, opts []Option) *Parser {
	p := &Parser{
		maxDepth:        defaultMaxDepth,
		snapshotEnabled: true,
		stack:           make([]frame, 0, 16),
		keyBuf:          make([]byte, 0, 64),
		litBuf:          make([]byte, 0, 32),
		pendingKeyPos:   -1,
		pathBuf:         make([]byte, 0, 128),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	if p.snapshotEnabled {
		rawCap := defaultRawCap
		if p.initialCap > rawCap {
			rawCap = p.initialCap
		}
		if rawCap < 512 {
			rawCap = 512
		}
		p.rawBuf = make([]byte, 0, rawCap)
	}
	return p
}

// Reset clears parser state while retaining allocated buffers for reuse.
func (p *Parser) Reset() {
	p.started = false
	p.state = stateValue
	p.stack = p.stack[:0]
	p.inKey = false
	p.strBuf = p.strBuf[:0]
	p.keyBuf = p.keyBuf[:0]
	p.utf8Len = 0
	p.uniLen = 0
	p.highSurr = 0
	p.litBuf = p.litBuf[:0]
	p.rawBuf = p.rawBuf[:0]
	p.safeRawLen = 0
	p.pendingKeyPos = -1
	p.events = p.events[:0]
	p.pathBuf = p.pathBuf[:0]
	p.pathStr = ""
	p.pathDirty = false
}

// Feed consumes the next chunk of bytes in O(len(chunk)) time and returns
// any newly emitted incremental events. The returned slice is owned by the
// Parser and overwritten on the next Feed call; copy it if you need to retain it.
func (p *Parser) Feed(chunk []byte) ([]Event, error) {
	if p.events == nil {
		p.events = make([]Event, 0, 32)
	} else {
		p.events = p.events[:0]
	}
	err := p.feedEvents(chunk, nil, true)
	return p.events, err
}

// FeedFunc consumes the next chunk of bytes in O(len(chunk)) time and invokes
// fn for each newly emitted incremental event without allocating a return slice.
// If fn is nil, the parser still advances state and updates CompleteJSON().
func (p *Parser) FeedFunc(chunk []byte, fn func(Event)) error {
	return p.feedEvents(chunk, fn, false)
}

// FeedRaw consumes the next chunk of bytes in O(len(chunk)) time and invokes
// fn for each newly emitted incremental event with zero-copy borrowed slices.
// Path and Value on each RawEvent are only valid during the callback invocation.
// If fn is nil, the parser still advances state and updates CompleteJSON().
func (p *Parser) FeedRaw(chunk []byte, fn func(RawEvent)) error {
	_, err := p.feedRaw(chunk, fn)
	return err
}

func (p *Parser) feedRaw(chunk []byte, fn func(RawEvent)) (int, error) {
	if len(chunk) == 0 || p.state == stateDone {
		return len(chunk), nil
	}

	p.skipStrBuf = (fn == nil)
	i := 0
	if !p.started {
		var ok bool
		i, ok = p.skipStart(chunk)
		if !ok {
			return len(chunk), nil
		}
	}

	for i < len(chunk) {
		switch p.state {
		case stateDone:
			return len(chunk), nil

		case stateValue:
		valueLoop:
			for i < len(chunk) {
				b := chunk[i]
				if b <= ' ' {
					if b == ' ' || b == '\t' || b == '\n' || b == '\r' {
						if len(chunk)-i >= 16 {
							i += skipWSFast(chunk[i:])
						} else {
							i++
							for i < len(chunk) {
								c := chunk[i]
								if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
									break
								}
								i++
							}
						}
						if i >= len(chunk) {
							break
						}
						b = chunk[i]
					}
					if b <= ' ' {
						return i, ErrInvalidSyntax
					}
				}

				if len(p.stack) > 0 {
					top := &p.stack[len(p.stack)-1]
					if top.kind == containerObject {
						if top.expectKey {
							if b == '}' {
								if err := p.prepareCloseObject(top); err != nil {
									return i, err
								}
								if fn != nil {
									fn(RawEvent{Kind: EventObjectEnd, Path: p.pathBuf})
								}
								p.popFrame('}')
								i++
								if p.state != stateValue {
									return len(chunk), nil
								}
								continue
							}
							if b != '"' {
								return i, ErrInvalidSyntax
							}
							if n := scanStringShortOrFast(chunk[i+1:]); i+1+n < len(chunk) && chunk[i+1+n] == '"' {
								p.setObjectKeyBytes(top, chunk[i+1:i+1+n])
								top.expectKey = false
								top.expectCol = true
								if p.snapshotEnabled {
									p.rawBuf = append(p.rawBuf, chunk[i:i+2+n]...)
								}
								i += n + 2
								if i < len(chunk) && chunk[i] == ':' {
									top.expectCol = false
									top.expectVal = true
									if p.snapshotEnabled {
										p.rawBuf = append(p.rawBuf, ':')
									}
									i++
								}
								continue
							}
							p.inKey = true
							p.keyBuf = p.keyBuf[:0]
							if p.snapshotEnabled {
								p.rawBuf = append(p.rawBuf, '"')
							}
							p.state = stateString
							i++
							break valueLoop
						}
						if top.expectCol {
							if b != ':' {
								return i, ErrInvalidSyntax
							}
							top.expectCol = false
							top.expectVal = true
							if p.snapshotEnabled {
								p.rawBuf = append(p.rawBuf, ':')
							}
							i++
							continue
						}
						if top.afterVal {
							if b == ',' {
								top.afterVal = false
								top.expectKey = true
								if p.snapshotEnabled {
									p.pendingKeyPos = len(p.rawBuf)
									p.rawBuf = append(p.rawBuf, ',')
								}
								i++
								continue
							}
							if b == '}' {
								if fn != nil {
									fn(RawEvent{Kind: EventObjectEnd, Path: p.pathBuf})
								}
								p.popFrame('}')
								i++
								if p.state != stateValue {
									return len(chunk), nil
								}
								continue
							}
							return i, ErrInvalidSyntax
						}
					} else {
						// containerArray
						if top.expectVal {
							if b == ']' {
								if err := p.prepareCloseArray(top); err != nil {
									return i, err
								}
								if fn != nil {
									fn(RawEvent{Kind: EventArrayEnd, Path: p.pathBuf})
								}
								p.popFrame(']')
								i++
								if p.state != stateValue {
									return len(chunk), nil
								}
								continue
							}
						} else if top.afterVal {
							if b == ',' {
								top.afterVal = false
								top.expectVal = true
								top.index++
								p.appendArrayIndex(top.pathStart, top.index)
								if p.snapshotEnabled {
									p.rawBuf = append(p.rawBuf, ',')
								}
								i++
								continue
							}
							if b == ']' {
								if fn != nil {
									fn(RawEvent{Kind: EventArrayEnd, Path: p.pathBuf})
								}
								p.popFrame(']')
								i++
								if p.state != stateValue {
									return len(chunk), nil
								}
								continue
							}
							return i, ErrInvalidSyntax
						}
					}
				}

				switch b {
				case '"':
					if n := scanStringShortOrFast(chunk[i+1:]); i+1+n < len(chunk) && chunk[i+1+n] == '"' {
						seg := chunk[i+1 : i+1+n]
						if p.snapshotEnabled {
							p.rawBuf = append(p.rawBuf, chunk[i:i+2+n]...)
							p.safeRawLen = len(p.rawBuf)
						}
						if n > 0 && fn != nil {
							fn(RawEvent{Kind: EventStringDelta, Path: p.pathBuf, Value: seg})
						}
						if fn != nil {
							fn(RawEvent{Kind: EventStringEnd, Path: p.pathBuf})
						}
						p.finishValue()
						i += n + 2
						if p.state != stateValue {
							return len(chunk), nil
						}
						continue
					}
					p.inKey = false
					p.strBuf = p.strBuf[:0]
					if p.snapshotEnabled {
						p.rawBuf = append(p.rawBuf, '"')
						p.safeRawLen = len(p.rawBuf)
					}
					p.state = stateString
					i++
					break valueLoop

				case '{':
					if len(p.stack) >= p.maxDepth {
						return i, ErrMaxDepth
					}
					if fn != nil {
						fn(RawEvent{Kind: EventObjectStart, Path: p.pathBuf})
					}
					p.pushObjectFrame()
					i++
					continue

				case '[':
					if len(p.stack) >= p.maxDepth {
						return i, ErrMaxDepth
					}
					if fn != nil {
						fn(RawEvent{Kind: EventArrayStart, Path: p.pathBuf})
					}
					p.pushArrayFrame()
					i++
					continue

				case 't':
					if i+4 <= len(chunk) && chunk[i+1] == 'r' && chunk[i+2] == 'u' && chunk[i+3] == 'e' {
						if p.snapshotEnabled {
							p.rawBuf = append(p.rawBuf, bytesTrue...)
							p.safeRawLen = len(p.rawBuf)
						}
						if fn != nil {
							fn(RawEvent{Kind: EventBool, Path: p.pathBuf, Value: bytesTrue})
						}
						p.finishValue()
						i += 4
						if p.state != stateValue {
							return len(chunk), nil
						}
						continue
					}
					p.litBuf = append(p.litBuf[:0], b)
					if p.snapshotEnabled {
						p.rawBuf = append(p.rawBuf, b)
					}
					p.state = stateLiteral
					i++
					break valueLoop

				case 'f':
					if i+5 <= len(chunk) && chunk[i+1] == 'a' && chunk[i+2] == 'l' && chunk[i+3] == 's' && chunk[i+4] == 'e' {
						if p.snapshotEnabled {
							p.rawBuf = append(p.rawBuf, bytesFalse...)
							p.safeRawLen = len(p.rawBuf)
						}
						if fn != nil {
							fn(RawEvent{Kind: EventBool, Path: p.pathBuf, Value: bytesFalse})
						}
						p.finishValue()
						i += 5
						if p.state != stateValue {
							return len(chunk), nil
						}
						continue
					}
					p.litBuf = append(p.litBuf[:0], b)
					if p.snapshotEnabled {
						p.rawBuf = append(p.rawBuf, b)
					}
					p.state = stateLiteral
					i++
					break valueLoop

				case 'n':
					if i+4 <= len(chunk) && chunk[i+1] == 'u' && chunk[i+2] == 'l' && chunk[i+3] == 'l' {
						if p.snapshotEnabled {
							p.rawBuf = append(p.rawBuf, bytesNull...)
							p.safeRawLen = len(p.rawBuf)
						}
						if fn != nil {
							fn(RawEvent{Kind: EventNull, Path: p.pathBuf, Value: bytesNull})
						}
						p.finishValue()
						i += 4
						if p.state != stateValue {
							return len(chunk), nil
						}
						continue
					}
					p.litBuf = append(p.litBuf[:0], b)
					if p.snapshotEnabled {
						p.rawBuf = append(p.rawBuf, b)
					}
					p.state = stateLiteral
					i++
					break valueLoop

				default:
					if b == '-' || (b >= '0' && b <= '9') {
						start := i
						j := i + 1
						for j < len(chunk) && numCharTable[chunk[j]] {
							j++
						}
						if j < len(chunk) {
							num := chunk[start:j]
							if !isCompleteNumber(num) {
								return i, ErrInvalidSyntax
							}
							if p.snapshotEnabled {
								p.rawBuf = append(p.rawBuf, num...)
								p.safeRawLen = len(p.rawBuf)
							}
							if fn != nil {
								fn(RawEvent{Kind: EventNumber, Path: p.pathBuf, Value: num})
							}
							p.finishValue()
							i = j
							if p.state != stateValue {
								return len(chunk), nil
							}
							continue
						}
						num := chunk[start:j]
						p.litBuf = append(p.litBuf[:0], num...)
						if p.snapshotEnabled {
							p.rawBuf = append(p.rawBuf, num...)
							p.updateNumberSafeRawLen(p.litBuf)
						}
						p.state = stateNumber
						i = j
						break valueLoop
					}
					return i, ErrInvalidSyntax
				}
			}

		case stateString:
			for i < len(chunk) {
				if n := scanStringShortOrFast(chunk[i:]); n > 0 {
					seg := chunk[i : i+n]
					if p.inKey {
						if len(p.keyBuf) == 0 && p.utf8Len == 0 && p.highSurr == 0 && i+n < len(chunk) && chunk[i+n] == '"' {
							top := &p.stack[len(p.stack)-1]
							p.setObjectKeyBytes(top, seg)
							top.expectKey = false
							top.expectCol = true
							p.inKey = false
							if p.snapshotEnabled {
								p.rawBuf = append(p.rawBuf, chunk[i:i+n+1]...)
							}
							p.state = stateValue
							i += n + 1
							break
						}
						if p.utf8Len > 0 {
							p.flushPendingUTF8()
						}
						if p.highSurr != 0 {
							p.flushPendingSurrogate()
						}
						p.keyBuf = append(p.keyBuf, seg...)
						if p.snapshotEnabled {
							p.rawBuf = append(p.rawBuf, seg...)
						}
					} else {
						if (fn == nil || len(p.strBuf) == 0) && p.utf8Len == 0 && p.highSurr == 0 {
							if p.snapshotEnabled {
								p.rawBuf = append(p.rawBuf, seg...)
								p.safeRawLen = len(p.rawBuf)
							}
							if fn != nil {
								fn(RawEvent{Kind: EventStringDelta, Path: p.pathBuf, Value: seg})
							}
							i += n
							if i < len(chunk) && chunk[i] == '"' {
								if p.snapshotEnabled {
									p.rawBuf = append(p.rawBuf, '"')
									p.safeRawLen = len(p.rawBuf)
								}
								if fn != nil {
									fn(RawEvent{Kind: EventStringEnd, Path: p.pathBuf})
								}
								p.finishValue()
								if p.state != stateDone {
									p.state = stateValue
								}
								i++
								break
							}
							if i >= len(chunk) {
								break
							}
							goto handleSpecialRawStringByte
						}
						if p.utf8Len > 0 {
							p.flushPendingUTF8()
						}
						if p.highSurr != 0 {
							p.flushPendingSurrogate()
						}
						if fn != nil {
							p.strBuf = append(p.strBuf, seg...)
						}
						if p.snapshotEnabled {
							p.rawBuf = append(p.rawBuf, seg...)
							p.safeRawLen = len(p.rawBuf)
						}
					}
					i += n
					if i >= len(chunk) {
						break
					}
				}

			handleSpecialRawStringByte:
				b := chunk[i]
				if b == '"' {
					if p.utf8Len > 0 {
						p.flushPendingUTF8()
					}
					if p.highSurr != 0 {
						p.flushPendingSurrogate()
					}
					if p.snapshotEnabled {
						p.rawBuf = append(p.rawBuf, '"')
					}
					if p.inKey {
						top := &p.stack[len(p.stack)-1]
						p.setObjectKeyBytes(top, p.keyBuf)
						top.expectKey = false
						top.expectCol = true
						p.keyBuf = p.keyBuf[:0]
						p.inKey = false
					} else {
						p.flushStringDeltaRaw(fn)
						if fn != nil {
							fn(RawEvent{Kind: EventStringEnd, Path: p.pathBuf})
						}
						p.finishValue()
						if p.snapshotEnabled {
							p.safeRawLen = len(p.rawBuf)
						}
					}
					if p.state != stateDone {
						p.state = stateValue
					}
					i++
					break
				} else if b == '\\' {
					if p.utf8Len > 0 {
						p.flushPendingUTF8()
					}
					if p.snapshotEnabled {
						p.rawBuf = append(p.rawBuf, '\\')
					}
					p.state = stateStringEsc
					i++
					break
				} else if b < 0x20 {
					p.handleStringControlByte(b)
					i++
				} else {
					if p.highSurr != 0 {
						p.flushPendingSurrogate()
					}
					if p.snapshotEnabled {
						p.rawBuf = append(p.rawBuf, b)
					}
					p.feedStringByte(b)
					if !p.inKey && p.utf8Len == 0 && p.snapshotEnabled {
						p.safeRawLen = len(p.rawBuf)
					}
					i++
				}
			}

		case stateStringEsc:
			if err := p.stepStringEsc(chunk[i]); err != nil {
				return i, err
			}
			i++

		case stateStringUni:
			if err := p.stepStringUni(chunk[i]); err != nil {
				return i, err
			}
			i++

		case stateNumber:
			j := i
			for j < len(chunk) && numCharTable[chunk[j]] {
				j++
			}
			if j > i {
				seg := chunk[i:j]
				p.litBuf = append(p.litBuf, seg...)
				if p.snapshotEnabled {
					p.rawBuf = append(p.rawBuf, seg...)
				}
			}
			if j < len(chunk) {
				if !isCompleteNumber(p.litBuf) {
					return j, ErrInvalidSyntax
				}
				if p.snapshotEnabled {
					p.safeRawLen = len(p.rawBuf)
				}
				if fn != nil {
					fn(RawEvent{Kind: EventNumber, Path: p.pathBuf, Value: p.litBuf})
				}
				p.litBuf = p.litBuf[:0]
				p.finishValue()
				if p.state != stateDone {
					p.state = stateValue
				}
				i = j
			} else {
				if p.snapshotEnabled {
					p.updateNumberSafeRawLen(p.litBuf)
				}
				i = j
			}

		case stateLiteral:
			b := chunk[i]
			if b >= 'a' && b <= 'z' {
				p.litBuf = append(p.litBuf, b)
				if p.snapshotEnabled {
					p.rawBuf = append(p.rawBuf, b)
				}
				i++
				if len(p.litBuf) == 4 && string(p.litBuf) == "true" {
					if fn != nil {
						fn(RawEvent{Kind: EventBool, Path: p.pathBuf, Value: bytesTrue})
					}
					p.litBuf = p.litBuf[:0]
					p.finishValue()
					if p.snapshotEnabled {
						p.safeRawLen = len(p.rawBuf)
					}
					if p.state != stateDone {
						p.state = stateValue
					}
				} else if len(p.litBuf) == 4 && string(p.litBuf) == "null" {
					if fn != nil {
						fn(RawEvent{Kind: EventNull, Path: p.pathBuf, Value: bytesNull})
					}
					p.litBuf = p.litBuf[:0]
					p.finishValue()
					if p.snapshotEnabled {
						p.safeRawLen = len(p.rawBuf)
					}
					if p.state != stateDone {
						p.state = stateValue
					}
				} else if len(p.litBuf) == 5 && string(p.litBuf) == "false" {
					if fn != nil {
						fn(RawEvent{Kind: EventBool, Path: p.pathBuf, Value: bytesFalse})
					}
					p.litBuf = p.litBuf[:0]
					p.finishValue()
					if p.snapshotEnabled {
						p.safeRawLen = len(p.rawBuf)
					}
					if p.state != stateDone {
						p.state = stateValue
					}
				} else if !isValidLiteralPrefix(p.litBuf) {
					p.litBuf = p.litBuf[:len(p.litBuf)-1]
					if p.snapshotEnabled {
						p.rawBuf = p.rawBuf[:len(p.rawBuf)-1]
					}
					return i - 1, ErrInvalidSyntax
				}
			} else {
				return i, ErrInvalidSyntax
			}
		}
	}

	if p.state == stateString && !p.inKey && len(p.strBuf) > 0 {
		p.flushStringDeltaRaw(fn)
	}

	return len(chunk), nil
}

func (p *Parser) feedEvents(chunk []byte, fn func(Event), collect bool) error {
	if len(chunk) == 0 || p.state == stateDone {
		return nil
	}
	p.skipStrBuf = (!collect && fn == nil)

	i := 0
	if !p.started {
		var ok bool
		i, ok = p.skipStart(chunk)
		if !ok {
			return nil
		}
	}

	for i < len(chunk) {
		switch p.state {
		case stateDone:
			return nil

		case stateValue:
			for i < len(chunk) {
				b := chunk[i]
				if b <= ' ' {
					if b == ' ' || b == '\t' || b == '\n' || b == '\r' {
						if len(chunk)-i >= 16 {
							i += skipWSFast(chunk[i:])
						} else {
							i++
							for i < len(chunk) {
								c := chunk[i]
								if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
									break
								}
								i++
							}
						}
						if i >= len(chunk) {
							break
						}
						b = chunk[i]
					}
					if b <= ' ' {
						return ErrInvalidSyntax
					}
				}

				if err := p.stepEventValue(b, fn, collect); err != nil {
					return err
				}
				i++
				if p.state != stateValue {
					break
				}
			}

		case stateString:
			if n := scanStringFast(chunk[i:]); n > 0 {
				if p.utf8Len > 0 {
					p.flushPendingUTF8()
				}
				if p.highSurr != 0 {
					p.flushPendingSurrogate()
				}
				seg := chunk[i : i+n]
				if p.snapshotEnabled {
					p.rawBuf = append(p.rawBuf, seg...)
				}
				if p.inKey {
					p.keyBuf = append(p.keyBuf, seg...)
				} else {
					p.strBuf = append(p.strBuf, seg...)
					if p.snapshotEnabled {
						p.safeRawLen = len(p.rawBuf)
					}
				}
				i += n
				if i >= len(chunk) {
					break
				}
			}
			b := chunk[i]
			if b == '"' {
				if p.utf8Len > 0 {
					p.flushPendingUTF8()
				}
				if p.highSurr != 0 {
					p.flushPendingSurrogate()
				}
				if p.snapshotEnabled {
					p.rawBuf = append(p.rawBuf, '"')
				}
				if p.inKey {
					top := &p.stack[len(p.stack)-1]
					p.setObjectKeyBytes(top, p.keyBuf)
					top.expectKey = false
					top.expectCol = true
					p.keyBuf = p.keyBuf[:0]
					p.inKey = false
				} else {
					p.flushStringDelta(fn, collect)
					p.emit(EventStringEnd, "", fn, collect)
					p.finishValue()
					if p.snapshotEnabled {
						p.safeRawLen = len(p.rawBuf)
					}
				}
				if p.state != stateDone {
					p.state = stateValue
				}
				i++
			} else if b == '\\' {
				if p.utf8Len > 0 {
					p.flushPendingUTF8()
				}
				if p.snapshotEnabled {
					p.rawBuf = append(p.rawBuf, '\\')
				}
				p.state = stateStringEsc
				i++
			} else if b < 0x20 {
				p.handleStringControlByte(b)
				i++
			} else {
				if p.highSurr != 0 {
					p.flushPendingSurrogate()
				}
				if p.snapshotEnabled {
					p.rawBuf = append(p.rawBuf, b)
				}
				p.feedStringByte(b)
				if !p.inKey && p.utf8Len == 0 && p.snapshotEnabled {
					p.safeRawLen = len(p.rawBuf)
				}
				i++
			}

		case stateStringEsc:
			if err := p.stepStringEsc(chunk[i]); err != nil {
				return err
			}
			i++

		case stateStringUni:
			if err := p.stepStringUni(chunk[i]); err != nil {
				return err
			}
			i++

		case stateNumber:
			j := i
			for j < len(chunk) && numCharTable[chunk[j]] {
				j++
			}
			if j > i {
				seg := chunk[i:j]
				p.litBuf = append(p.litBuf, seg...)
				if p.snapshotEnabled {
					p.rawBuf = append(p.rawBuf, seg...)
				}
			}
			if j < len(chunk) {
				if !isCompleteNumber(p.litBuf) {
					return ErrInvalidSyntax
				}
				if p.snapshotEnabled {
					p.safeRawLen = len(p.rawBuf)
				}
				if collect || fn != nil {
					p.emit(EventNumber, string(p.litBuf), fn, collect)
				}
				p.litBuf = p.litBuf[:0]
				p.finishValue()
				if p.state != stateDone {
					p.state = stateValue
				}
				i = j
			} else {
				if p.snapshotEnabled {
					p.updateNumberSafeRawLen(p.litBuf)
				}
				i = j
			}

		case stateLiteral:
			b := chunk[i]
			if b >= 'a' && b <= 'z' {
				p.litBuf = append(p.litBuf, b)
				if p.snapshotEnabled {
					p.rawBuf = append(p.rawBuf, b)
				}
				i++
				if len(p.litBuf) == 4 && string(p.litBuf) == "true" {
					p.emit(EventBool, "true", fn, collect)
					p.litBuf = p.litBuf[:0]
					p.finishValue()
					if p.snapshotEnabled {
						p.safeRawLen = len(p.rawBuf)
					}
					if p.state != stateDone {
						p.state = stateValue
					}
				} else if len(p.litBuf) == 4 && string(p.litBuf) == "null" {
					p.emit(EventNull, "null", fn, collect)
					p.litBuf = p.litBuf[:0]
					p.finishValue()
					if p.snapshotEnabled {
						p.safeRawLen = len(p.rawBuf)
					}
					if p.state != stateDone {
						p.state = stateValue
					}
				} else if len(p.litBuf) == 5 && string(p.litBuf) == "false" {
					p.emit(EventBool, "false", fn, collect)
					p.litBuf = p.litBuf[:0]
					p.finishValue()
					if p.snapshotEnabled {
						p.safeRawLen = len(p.rawBuf)
					}
					if p.state != stateDone {
						p.state = stateValue
					}
				} else if !isValidLiteralPrefix(p.litBuf) {
					return ErrInvalidSyntax
				}
			} else {
				return ErrInvalidSyntax
			}
		}
	}

	// Flush any accumulated string value delta at end of chunk so UIs update immediately!
	if p.state == stateString && !p.inKey && len(p.strBuf) > 0 {
		p.flushStringDelta(fn, collect)
	}

	return nil
}

// CompleteJSONAppend appends a valid JSON snapshot of all data parsed so far
// to dst by trimming any incomplete trailing key/comma/literal and closing open
// quotes, arrays, and objects, and returns the extended slice. If no JSON root
// has started yet, or snapshot buffering was disabled, dst is returned unchanged.
func (p *Parser) CompleteJSONAppend(dst []byte) []byte {
	if !p.started || !p.snapshotEnabled {
		return dst
	}
	var base []byte
	var litSuffix string
	if p.completeLiterals && p.state == stateLiteral && len(p.litBuf) > 0 {
		base = p.rawBuf
		switch p.litBuf[0] {
		case 't':
			litSuffix = "true"[len(p.litBuf):]
		case 'f':
			litSuffix = "false"[len(p.litBuf):]
		case 'n':
			litSuffix = "null"[len(p.litBuf):]
		}
	} else {
		if p.safeRawLen == 0 {
			return dst
		}
		base = p.rawBuf[:p.safeRawLen]
	}

	need := len(base) + len(litSuffix) + len(p.stack) + 1
	if cap(dst)-len(dst) < need {
		grown := make([]byte, len(dst), len(dst)+need)
		copy(grown, dst)
		dst = grown
	}
	dst = append(dst, base...)
	if len(litSuffix) > 0 {
		dst = append(dst, litSuffix...)
	}

	// Determine whether we are currently inside an active string value that is included in `base`.
	if (p.state == stateString || p.state == stateStringEsc || p.state == stateStringUni) && !p.inKey {
		dst = append(dst, '"')
	}

	for i := len(p.stack) - 1; i >= 0; i-- {
		if p.stack[i].kind == containerObject {
			dst = append(dst, '}')
		} else {
			dst = append(dst, ']')
		}
	}
	return dst
}

// CompleteJSON returns a valid JSON snapshot of all data parsed so far by
// trimming any incomplete trailing key/comma/literal and closing open quotes,
// arrays, and objects. Returns nil if no JSON root has started yet or snapshot
// buffering was disabled.
func (p *Parser) CompleteJSON() []byte {
	return p.CompleteJSONAppend(nil)
}

func (p *Parser) stepEventValue(b byte, fn func(Event), collect bool) error {
	if len(p.stack) > 0 {
		top := &p.stack[len(p.stack)-1]
		if top.kind == containerObject {
			if top.expectKey {
				if b == '}' {
					if err := p.prepareCloseObject(top); err != nil {
						return err
					}
					p.emit(EventObjectEnd, "", fn, collect)
					p.popFrame('}')
					return nil
				}
				if b != '"' {
					return ErrInvalidSyntax
				}
				p.inKey = true
				p.keyBuf = p.keyBuf[:0]
				if p.snapshotEnabled {
					p.rawBuf = append(p.rawBuf, '"')
				}
				p.state = stateString
				return nil
			}
			if top.expectCol {
				if b != ':' {
					return ErrInvalidSyntax
				}
				top.expectCol = false
				top.expectVal = true
				if p.snapshotEnabled {
					p.rawBuf = append(p.rawBuf, ':')
				}
				return nil
			}
			if top.afterVal {
				if b == ',' {
					top.afterVal = false
					top.expectKey = true
					if p.snapshotEnabled {
						p.pendingKeyPos = len(p.rawBuf)
						p.rawBuf = append(p.rawBuf, ',')
					}
					return nil
				}
				if b == '}' {
					p.emit(EventObjectEnd, "", fn, collect)
					p.popFrame('}')
					return nil
				}
				return ErrInvalidSyntax
			}
		} else {
			// containerArray
			if top.expectVal {
				if b == ']' {
					if err := p.prepareCloseArray(top); err != nil {
						return err
					}
					p.emit(EventArrayEnd, "", fn, collect)
					p.popFrame(']')
					return nil
				}
			} else if top.afterVal {
				if b == ',' {
					top.afterVal = false
					top.expectVal = true
					top.index++
					p.appendArrayIndex(top.pathStart, top.index)
					if p.snapshotEnabled {
						p.rawBuf = append(p.rawBuf, ',')
					}
					return nil
				}
				if b == ']' {
					p.emit(EventArrayEnd, "", fn, collect)
					p.popFrame(']')
					return nil
				}
				return ErrInvalidSyntax
			}
		}
	}

	// Starting a JSON value
	switch b {
	case '{':
		if len(p.stack) >= p.maxDepth {
			return ErrMaxDepth
		}
		p.emit(EventObjectStart, "", fn, collect)
		p.pushObjectFrame()
		return nil

	case '[':
		if len(p.stack) >= p.maxDepth {
			return ErrMaxDepth
		}
		p.emit(EventArrayStart, "", fn, collect)
		p.pushArrayFrame()
		return nil

	case '"':
		p.inKey = false
		p.strBuf = p.strBuf[:0]
		if p.snapshotEnabled {
			p.rawBuf = append(p.rawBuf, '"')
			p.safeRawLen = len(p.rawBuf)
		}
		p.state = stateString
		return nil

	case 't', 'f', 'n':
		p.litBuf = append(p.litBuf[:0], b)
		if p.snapshotEnabled {
			p.rawBuf = append(p.rawBuf, b)
		}
		p.state = stateLiteral
		return nil

	default:
		if b == '-' || (b >= '0' && b <= '9') {
			p.litBuf = append(p.litBuf[:0], b)
			if p.snapshotEnabled {
				p.rawBuf = append(p.rawBuf, b)
				if b != '-' {
					p.safeRawLen = len(p.rawBuf)
				}
			}
			p.state = stateNumber
			return nil
		}
		return ErrInvalidSyntax
	}
}

func (p *Parser) skipStart(chunk []byte) (int, bool) {
	i := 0
	for i < len(chunk) {
		if chunk[i] <= ' ' {
			if len(chunk)-i >= 16 {
				i += skipWSFast(chunk[i:])
			} else {
				for i < len(chunk) {
					c := chunk[i]
					if c != ' ' && c != '\t' && c != '\n' && c != '\r' {
						break
					}
					i++
				}
			}
			if i >= len(chunk) {
				break
			}
		}
		b := chunk[i]
		if p.stripFence && b != '{' && b != '[' {
			i++
			continue
		}
		p.started = true
		return i, true
	}
	return i, false
}

func (p *Parser) pushObjectFrame() {
	if p.snapshotEnabled {
		p.rawBuf = append(p.rawBuf, '{')
		p.safeRawLen = len(p.rawBuf)
	}
	p.stack = append(p.stack, frame{
		kind:      containerObject,
		pathStart: len(p.pathBuf),
		expectKey: true,
	})
}

func (p *Parser) pushArrayFrame() {
	if p.snapshotEnabled {
		p.rawBuf = append(p.rawBuf, '[')
		p.safeRawLen = len(p.rawBuf)
	}
	pathStart := len(p.pathBuf)
	p.stack = append(p.stack, frame{
		kind:      containerArray,
		pathStart: pathStart,
		expectVal: true,
		index:     0,
	})
	p.appendArrayIndex(pathStart, 0)
}

func (p *Parser) popFrame(delim byte) {
	top := len(p.stack) - 1
	p.pathBuf = p.pathBuf[:p.stack[top].pathStart]
	p.stack = p.stack[:top]
	p.pathDirty = true
	p.finishValue()
	if p.snapshotEnabled {
		p.rawBuf = append(p.rawBuf, delim)
		p.safeRawLen = len(p.rawBuf)
	}
}

func (p *Parser) prepareCloseObject(top *frame) error {
	if !top.hasAnyItem {
		return nil
	}
	if p.trailingCommas {
		if p.snapshotEnabled {
			p.rawBuf = p.rawBuf[:len(p.rawBuf)-1]
		}
		return nil
	}
	return ErrInvalidSyntax
}

func (p *Parser) prepareCloseArray(top *frame) error {
	if !top.hasAnyItem {
		return nil
	}
	if p.trailingCommas {
		if p.snapshotEnabled {
			p.rawBuf = p.rawBuf[:len(p.rawBuf)-1]
		}
		top.index--
		p.appendArrayIndex(top.pathStart, top.index)
		return nil
	}
	return ErrInvalidSyntax
}

func (p *Parser) finishValue() {
	if len(p.stack) == 0 {
		p.state = stateDone
		return
	}
	top := &p.stack[len(p.stack)-1]
	top.expectVal = false
	top.afterVal = true
	top.hasAnyItem = true
}

func (p *Parser) eventPath() string {
	if len(p.pathBuf) == 0 {
		return ""
	}
	if p.pathDirty {
		p.pathStr = string(p.pathBuf)
		p.pathDirty = false
	}
	return p.pathStr
}

func (p *Parser) emit(kind EventKind, val string, fn func(Event), collect bool) {
	if collect {
		p.events = append(p.events, Event{
			Kind:  kind,
			Path:  p.eventPath(),
			Value: val,
		})
	} else if fn != nil {
		fn(Event{
			Kind:  kind,
			Path:  p.eventPath(),
			Value: val,
		})
	}
}

func (p *Parser) setObjectKeyBytes(top *frame, key []byte) {
	p.pathBuf = p.pathBuf[:top.pathStart]
	if len(key) > 0 {
		if top.pathStart > 0 {
			p.pathBuf = append(p.pathBuf, '.')
		}
		p.pathBuf = append(p.pathBuf, key...)
	}
	p.pathDirty = true
}

func (p *Parser) appendArrayIndex(pathStart, idx int) {
	p.pathBuf = p.pathBuf[:pathStart]
	if uint(idx) < 10 {
		p.pathBuf = append(p.pathBuf, '[', byte('0'+idx), ']')
	} else if uint(idx) < 100 {
		p.pathBuf = append(p.pathBuf, '[', byte('0'+idx/10), byte('0'+idx%10), ']')
	} else if uint(idx) < 1000 {
		d2 := idx / 100
		rem := idx - d2*100
		p.pathBuf = append(p.pathBuf, '[', byte('0'+d2), byte('0'+rem/10), byte('0'+rem%10), ']')
	} else {
		p.appendArrayIndexLarge(idx)
	}
	p.pathDirty = true
}

func (p *Parser) appendArrayIndexLarge(idx int) {
	p.pathBuf = append(p.pathBuf, '[')
	p.pathBuf = strconv.AppendInt(p.pathBuf, int64(idx), 10)
	p.pathBuf = append(p.pathBuf, ']')
}

// scanStringShortOrFast quickly scans short plain ASCII runs inline via SWAR
// or scalar loop, and hands off longer runs (>= 8 bytes) to SIMD scanStringFast.
func scanStringShortOrFast(b []byte) int {
	const (
		lo8   = 0x0101010101010101
		hi8   = 0x8080808080808080
		quote = 0x2222222222222222
		slash = 0x5c5c5c5c5c5c5c5c
		ctl   = 0x2020202020202020
	)
	if len(b) >= 8 {
		w := binary.LittleEndian.Uint64(b)
		xq := w ^ quote
		xs := w ^ slash
		mask := (w & hi8) |
			((w - ctl) & ^w & hi8) |
			((xq - lo8) & ^xq & hi8) |
			((xs - lo8) & ^xs & hi8)
		if mask != 0 {
			return bits.TrailingZeros64(mask) >> 3
		}
		return 8 + scanStringFast(b[8:])
	}
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c-0x20 >= 0x60 || c == '"' || c == '\\' {
			return i
		}
	}
	return len(b)
}

func (p *Parser) handleStringControlByte(b byte) {
	if p.utf8Len > 0 {
		p.flushPendingUTF8()
	}
	if p.highSurr != 0 {
		p.flushPendingSurrogate()
	}
	p.appendDecodedByte(b)
	if p.snapshotEnabled {
		switch b {
		case '\n':
			p.rawBuf = append(p.rawBuf, '\\', 'n')
		case '\r':
			p.rawBuf = append(p.rawBuf, '\\', 'r')
		case '\t':
			p.rawBuf = append(p.rawBuf, '\\', 't')
		default:
			p.rawBuf = append(p.rawBuf, '\\', 'u', '0', '0', hexDigit(b>>4), hexDigit(b&0xF))
		}
		if !p.inKey {
			p.safeRawLen = len(p.rawBuf)
		}
	}
}

func (p *Parser) stepStringEsc(b byte) error {
	switch b {
	case '"', '\\', '/':
		p.flushPendingSurrogate()
		p.appendDecodedByte(b)
		p.state = stateString
	case 'b':
		p.flushPendingSurrogate()
		p.appendDecodedByte('\b')
		p.state = stateString
	case 'f':
		p.flushPendingSurrogate()
		p.appendDecodedByte('\f')
		p.state = stateString
	case 'n':
		p.flushPendingSurrogate()
		p.appendDecodedByte('\n')
		p.state = stateString
	case 'r':
		p.flushPendingSurrogate()
		p.appendDecodedByte('\r')
		p.state = stateString
	case 't':
		p.flushPendingSurrogate()
		p.appendDecodedByte('\t')
		p.state = stateString
	case 'u':
		p.uniLen = 0
		p.state = stateStringUni
	default:
		return ErrInvalidSyntax
	}
	if p.snapshotEnabled {
		p.rawBuf = append(p.rawBuf, b)
		if !p.inKey && p.state == stateString {
			p.safeRawLen = len(p.rawBuf)
		}
	}
	return nil
}

func (p *Parser) stepStringUni(b byte) error {
	if !isHex(b) {
		return ErrInvalidSyntax
	}
	if p.snapshotEnabled {
		p.rawBuf = append(p.rawBuf, b)
	}
	p.uniHex[p.uniLen] = b
	p.uniLen++
	if p.uniLen == 4 {
		r := parseHex4(p.uniHex)
		p.handleUnicodeEscape(r)
		p.state = stateString
		if !p.inKey && p.highSurr == 0 && p.snapshotEnabled {
			p.safeRawLen = len(p.rawBuf)
		}
	}
	return nil
}

func (p *Parser) updateNumberSafeRawLen(lit []byte) {
	valid := validNumberPrefixLen(lit)
	if valid > 0 {
		p.safeRawLen = len(p.rawBuf) - len(lit) + valid
	}
}

func validNumberPrefixLen(b []byte) int {
	n := len(b)
	if n == 0 {
		return 0
	}
	i := 0
	if b[i] == '-' {
		i++
		if i >= n {
			return 0
		}
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return 0
	}
	lastValid := i
	if i < n && b[i] == '.' {
		i++
		if i >= n || b[i] < '0' || b[i] > '9' {
			return lastValid
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		lastValid = i
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < n && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= n || b[i] < '0' || b[i] > '9' {
			return lastValid
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		lastValid = i
	}
	return lastValid
}

func (p *Parser) appendDecodedByte(b byte) {
	if p.inKey {
		p.keyBuf = append(p.keyBuf, b)
	} else if !p.skipStrBuf {
		p.strBuf = append(p.strBuf, b)
	}
}

func (p *Parser) appendDecodedRune(r rune) {
	if !p.inKey && p.skipStrBuf {
		return
	}
	var tmp [4]byte
	n := utf8.EncodeRune(tmp[:], r)
	if p.inKey {
		p.keyBuf = append(p.keyBuf, tmp[:n]...)
	} else {
		p.strBuf = append(p.strBuf, tmp[:n]...)
	}
}

func (p *Parser) feedStringByte(b byte) {
	if p.utf8Len == 0 && b < utf8.RuneSelf {
		p.appendDecodedByte(b)
		return
	}
	p.utf8Pending[p.utf8Len] = b
	p.utf8Len++
	if utf8.FullRune(p.utf8Pending[:p.utf8Len]) {
		r, size := utf8.DecodeRune(p.utf8Pending[:p.utf8Len])
		p.appendDecodedRune(r)
		rem := p.utf8Len - size
		copy(p.utf8Pending[:rem], p.utf8Pending[size:p.utf8Len])
		p.utf8Len = rem
	} else if p.utf8Len == 4 {
		p.flushPendingUTF8()
	}
}

func (p *Parser) flushPendingUTF8() {
	for p.utf8Len > 0 {
		r, size := utf8.DecodeRune(p.utf8Pending[:p.utf8Len])
		p.appendDecodedRune(r)
		rem := p.utf8Len - size
		copy(p.utf8Pending[:rem], p.utf8Pending[size:p.utf8Len])
		p.utf8Len = rem
	}
}

func (p *Parser) handleUnicodeEscape(r rune) {
	if p.highSurr != 0 {
		if utf16.IsSurrogate(r) && r >= 0xDC00 && r <= 0xDFFF {
			p.appendDecodedRune(utf16.DecodeRune(p.highSurr, r))
			p.highSurr = 0
			return
		}
		p.appendDecodedRune(utf8.RuneError)
		p.highSurr = 0
	}
	if r >= 0xD800 && r <= 0xDBFF {
		p.highSurr = r
		return
	}
	if r >= 0xDC00 && r <= 0xDFFF {
		p.appendDecodedRune(utf8.RuneError)
		return
	}
	p.appendDecodedRune(r)
}

func (p *Parser) flushPendingSurrogate() {
	if p.highSurr != 0 {
		p.appendDecodedRune(utf8.RuneError)
		p.highSurr = 0
	}
}

func (p *Parser) flushStringDelta(fn func(Event), collect bool) {
	if len(p.strBuf) == 0 {
		return
	}
	if collect || fn != nil {
		p.emit(EventStringDelta, string(p.strBuf), fn, collect)
	}
	p.strBuf = p.strBuf[:0]
}

func (p *Parser) flushStringDeltaRaw(fn func(RawEvent)) {
	if len(p.strBuf) == 0 {
		return
	}
	if fn != nil {
		fn(RawEvent{Kind: EventStringDelta, Path: p.pathBuf, Value: p.strBuf})
	}
	p.strBuf = p.strBuf[:0]
}

func isHex(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func hexDigit(v byte) byte {
	const digits = "0123456789abcdef"
	return digits[v&0xF]
}

func parseHex4(h [4]byte) rune {
	var v rune
	for _, c := range h {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= rune(c - '0')
		case c >= 'a' && c <= 'f':
			v |= rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v |= rune(c-'A') + 10
		}
	}
	return v
}

func isCompleteNumber(b []byte) bool {
	n := len(b)
	if n == 0 {
		return false
	}
	if n == 1 {
		return b[0] >= '0' && b[0] <= '9'
	}
	last := b[n-1]
	if last < '0' || last > '9' {
		return false
	}
	i := 0
	if b[i] == '-' {
		i++
		if i >= n {
			return false
		}
	}
	if b[i] == '0' {
		i++
	} else if b[i] >= '1' && b[i] <= '9' {
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	} else {
		return false
	}
	if i < n && b[i] == '.' {
		i++
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		i++
		if i < n && (b[i] == '+' || b[i] == '-') {
			i++
		}
		if i >= n || b[i] < '0' || b[i] > '9' {
			return false
		}
		for i < n && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	}
	return i == n
}

func isValidLiteralPrefix(b []byte) bool {
	if len(b) == 0 {
		return false
	}
	var lit string
	switch b[0] {
	case 't':
		lit = "true"
	case 'f':
		lit = "false"
	case 'n':
		lit = "null"
	default:
		return false
	}
	if len(b) > len(lit) {
		return false
	}
	for i := 1; i < len(b); i++ {
		if b[i] != lit[i] {
			return false
		}
	}
	return true
}
