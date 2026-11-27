// Package pjson provides a zero-dependency, pure-Go O(N) incremental streaming
// partial JSON parser and path-delta engine designed for LLM structured outputs,
// SSE proxies, and AI gateways.
package pjson

import (
	"errors"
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

var (
	ErrMaxDepth      = errors.New("pjson: maximum nesting depth exceeded")
	ErrInvalidSyntax = errors.New("pjson: invalid JSON syntax")
)

const defaultMaxDepth = 64

var smallRootArrayPaths = [64]string{
	"[0]", "[1]", "[2]", "[3]", "[4]", "[5]", "[6]", "[7]",
	"[8]", "[9]", "[10]", "[11]", "[12]", "[13]", "[14]", "[15]",
	"[16]", "[17]", "[18]", "[19]", "[20]", "[21]", "[22]", "[23]",
	"[24]", "[25]", "[26]", "[27]", "[28]", "[29]", "[30]", "[31]",
	"[32]", "[33]", "[34]", "[35]", "[36]", "[37]", "[38]", "[39]",
	"[40]", "[41]", "[42]", "[43]", "[44]", "[45]", "[46]", "[47]",
	"[48]", "[49]", "[50]", "[51]", "[52]", "[53]", "[54]", "[55]",
	"[56]", "[57]", "[58]", "[59]", "[60]", "[61]", "[62]", "[63]",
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

type containerKind uint8

const (
	containerObject containerKind = iota + 1
	containerArray
)

type frame struct {
	kind       containerKind
	parentPath string
	path       string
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
	maxDepth   int
	stripFence bool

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

	// Reusable output slice & path scratch buffer
	events  []Event
	pathBuf []byte
}

// New creates a new streaming partial JSON parser.
func New(opts ...Option) *Parser {
	p := &Parser{
		maxDepth:      defaultMaxDepth,
		stack:         make([]frame, 0, 16),
		strBuf:        make([]byte, 0, 256),
		keyBuf:        make([]byte, 0, 64),
		litBuf:        make([]byte, 0, 32),
		rawBuf:        make([]byte, 0, 512),
		pendingKeyPos: -1,
		events:        make([]Event, 0, 32),
		pathBuf:       make([]byte, 0, 64),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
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
}

// Feed consumes the next chunk of bytes in O(len(chunk)) time and returns
// any newly emitted incremental events. The returned slice is owned by the
// Parser and overwritten on the next Feed call; copy it if you need to retain it.
func (p *Parser) Feed(chunk []byte) ([]Event, error) {
	p.events = p.events[:0]
	err := p.feed(chunk, nil, true)
	return p.events, err
}

// FeedFunc consumes the next chunk of bytes in O(len(chunk)) time and invokes
// fn for each newly emitted incremental event without allocating a return slice.
// If fn is nil, the parser still advances state and updates CompleteJSON().
func (p *Parser) FeedFunc(chunk []byte, fn func(Event)) error {
	return p.feed(chunk, fn, false)
}

func (p *Parser) feed(chunk []byte, fn func(Event), collect bool) error {
	if len(chunk) == 0 || p.state == stateDone {
		return nil
	}

	i := 0
	if !p.started {
		for i < len(chunk) {
			i += skipWSFast(chunk[i:])
			if i >= len(chunk) {
				break
			}
			b := chunk[i]
			if p.stripFence && b != '{' && b != '[' {
				i++
				continue
			}
			p.started = true
			break
		}
		if !p.started {
			return nil
		}
	}

	for i < len(chunk) {
		switch p.state {
		case stateDone:
			return nil

		case stateValue:
			if ws := skipWSFast(chunk[i:]); ws > 0 {
				i += ws
				if i >= len(chunk) {
					break
				}
			}
			if err := p.stepValue(chunk[i], fn, collect); err != nil {
				return err
			}
			i++

		case stateString:
			if n := scanStringFast(chunk[i:]); n > 0 {
				if p.utf8Len > 0 {
					p.flushPendingUTF8()
				}
				if p.highSurr != 0 {
					p.flushPendingSurrogate()
				}
				seg := chunk[i : i+n]
				p.rawBuf = append(p.rawBuf, seg...)
				if p.inKey {
					p.keyBuf = append(p.keyBuf, seg...)
				} else {
					p.strBuf = append(p.strBuf, seg...)
					p.safeRawLen = len(p.rawBuf)
				}
				i += n
				if i >= len(chunk) {
					break
				}
			}
			b := chunk[i]
			if b == '"' {
				p.flushPendingUTF8()
				p.flushPendingSurrogate()
				p.rawBuf = append(p.rawBuf, '"')
				if p.inKey {
					top := &p.stack[len(p.stack)-1]
					p.setObjectKey(top)
					top.expectKey = false
					top.expectCol = true
					p.keyBuf = p.keyBuf[:0]
					p.inKey = false
				} else {
					p.flushStringDelta(fn, collect)
					p.emit(EventStringEnd, "", fn, collect)
					p.finishValue()
					p.safeRawLen = len(p.rawBuf)
				}
				if p.state != stateDone {
					p.state = stateValue
				}
				i++
			} else if b == '\\' {
				p.flushPendingUTF8()
				p.rawBuf = append(p.rawBuf, '\\')
				p.state = stateStringEsc
				i++
			} else if b < 0x20 {
				// Escape raw control chars (common LLM glitch: literal newline inside string)
				p.flushPendingUTF8()
				p.flushPendingSurrogate()
				p.appendDecodedByte(b)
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
				i++
			} else {
				p.flushPendingSurrogate()
				p.rawBuf = append(p.rawBuf, b)
				p.feedStringByte(b)
				if !p.inKey && p.utf8Len == 0 {
					p.safeRawLen = len(p.rawBuf)
				}
				i++
			}

		case stateStringEsc:
			b := chunk[i]
			p.rawBuf = append(p.rawBuf, b)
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
			if !p.inKey && p.state == stateString {
				p.safeRawLen = len(p.rawBuf)
			}
			i++

		case stateStringUni:
			b := chunk[i]
			if !isHex(b) {
				return ErrInvalidSyntax
			}
			p.rawBuf = append(p.rawBuf, b)
			p.uniHex[p.uniLen] = b
			p.uniLen++
			if p.uniLen == 4 {
				r := parseHex4(p.uniHex)
				p.handleUnicodeEscape(r)
				p.state = stateString
				if !p.inKey && p.highSurr == 0 {
					p.safeRawLen = len(p.rawBuf)
				}
			}
			i++

		case stateNumber:
			b := chunk[i]
			if isNumChar(b) {
				p.litBuf = append(p.litBuf, b)
				p.rawBuf = append(p.rawBuf, b)
				if isCompleteNumber(p.litBuf) {
					p.safeRawLen = len(p.rawBuf)
				}
				i++
			} else {
				if !isCompleteNumber(p.litBuf) {
					return ErrInvalidSyntax
				}
				if collect || fn != nil {
					p.emit(EventNumber, string(p.litBuf), fn, collect)
				}
				p.litBuf = p.litBuf[:0]
				p.finishValue()
				if p.state != stateDone {
					p.state = stateValue
				}
				// Re-process delimiter byte `b` in stateValue!
			}

		case stateLiteral:
			b := chunk[i]
			if b >= 'a' && b <= 'z' {
				p.litBuf = append(p.litBuf, b)
				p.rawBuf = append(p.rawBuf, b)
				i++
				if len(p.litBuf) == 4 && string(p.litBuf) == "true" {
					p.emit(EventBool, "true", fn, collect)
					p.litBuf = p.litBuf[:0]
					p.finishValue()
					p.safeRawLen = len(p.rawBuf)
					if p.state != stateDone {
						p.state = stateValue
					}
				} else if len(p.litBuf) == 4 && string(p.litBuf) == "null" {
					p.emit(EventNull, "null", fn, collect)
					p.litBuf = p.litBuf[:0]
					p.finishValue()
					p.safeRawLen = len(p.rawBuf)
					if p.state != stateDone {
						p.state = stateValue
					}
				} else if len(p.litBuf) == 5 && string(p.litBuf) == "false" {
					p.emit(EventBool, "false", fn, collect)
					p.litBuf = p.litBuf[:0]
					p.finishValue()
					p.safeRawLen = len(p.rawBuf)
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
// has started yet, dst is returned unchanged.
func (p *Parser) CompleteJSONAppend(dst []byte) []byte {
	if !p.started || p.safeRawLen == 0 {
		return dst
	}
	base := p.rawBuf[:p.safeRawLen]
	need := len(base) + len(p.stack) + 1
	if cap(dst)-len(dst) < need {
		grown := make([]byte, len(dst), len(dst)+need)
		copy(grown, dst)
		dst = grown
	}
	dst = append(dst, base...)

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
// arrays, and objects. Returns nil if no JSON root has started yet.
func (p *Parser) CompleteJSON() []byte {
	return p.CompleteJSONAppend(nil)
}

func (p *Parser) stepValue(b byte, fn func(Event), collect bool) error {
	if len(p.stack) > 0 {
		top := &p.stack[len(p.stack)-1]
		if top.kind == containerObject {
			if top.expectKey {
				if b == '}' && !top.hasAnyItem {
					p.rawBuf = append(p.rawBuf, '}')
					p.emit(EventObjectEnd, "", fn, collect)
					p.stack = p.stack[:len(p.stack)-1]
					p.finishValue()
					p.safeRawLen = len(p.rawBuf)
					return nil
				}
				if b != '"' {
					return ErrInvalidSyntax
				}
				p.inKey = true
				p.keyBuf = p.keyBuf[:0]
				p.rawBuf = append(p.rawBuf, '"')
				p.state = stateString
				return nil
			}
			if top.expectCol {
				if b != ':' {
					return ErrInvalidSyntax
				}
				top.expectCol = false
				top.expectVal = true
				p.rawBuf = append(p.rawBuf, ':')
				return nil
			}
			if top.afterVal {
				if b == ',' {
					top.afterVal = false
					top.expectKey = true
					p.pendingKeyPos = len(p.rawBuf)
					p.rawBuf = append(p.rawBuf, ',')
					return nil
				}
				if b == '}' {
					p.rawBuf = append(p.rawBuf, '}')
					p.emit(EventObjectEnd, "", fn, collect)
					p.stack = p.stack[:len(p.stack)-1]
					p.finishValue()
					p.safeRawLen = len(p.rawBuf)
					return nil
				}
				return ErrInvalidSyntax
			}
		} else {
			// containerArray
			if top.expectVal && !top.hasAnyItem && b == ']' {
				p.rawBuf = append(p.rawBuf, ']')
				p.emit(EventArrayEnd, "", fn, collect)
				p.stack = p.stack[:len(p.stack)-1]
				p.finishValue()
				p.safeRawLen = len(p.rawBuf)
				return nil
			}
			if top.afterVal {
				if b == ',' {
					top.afterVal = false
					top.expectVal = true
					top.index++
					top.path = p.formatArrayPath(top.parentPath, top.index)
					p.rawBuf = append(p.rawBuf, ',')
					return nil
				}
				if b == ']' {
					p.rawBuf = append(p.rawBuf, ']')
					p.emit(EventArrayEnd, "", fn, collect)
					p.stack = p.stack[:len(p.stack)-1]
					p.finishValue()
					p.safeRawLen = len(p.rawBuf)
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
		parentPath := p.currentPath()
		p.rawBuf = append(p.rawBuf, '{')
		p.emit(EventObjectStart, "", fn, collect)
		p.stack = append(p.stack, frame{
			kind:       containerObject,
			parentPath: parentPath,
			path:       parentPath,
			expectKey:  true,
		})
		p.safeRawLen = len(p.rawBuf)
		return nil

	case '[':
		if len(p.stack) >= p.maxDepth {
			return ErrMaxDepth
		}
		parentPath := p.currentPath()
		p.rawBuf = append(p.rawBuf, '[')
		p.emit(EventArrayStart, "", fn, collect)
		p.stack = append(p.stack, frame{
			kind:       containerArray,
			parentPath: parentPath,
			path:       p.formatArrayPath(parentPath, 0),
			expectVal:  true,
			index:      0,
		})
		p.safeRawLen = len(p.rawBuf)
		return nil

	case '"':
		p.inKey = false
		p.strBuf = p.strBuf[:0]
		p.rawBuf = append(p.rawBuf, '"')
		p.safeRawLen = len(p.rawBuf)
		p.state = stateString
		return nil

	case 't', 'f', 'n':
		p.litBuf = append(p.litBuf[:0], b)
		p.rawBuf = append(p.rawBuf, b)
		p.state = stateLiteral
		return nil

	default:
		if b == '-' || (b >= '0' && b <= '9') {
			p.litBuf = append(p.litBuf[:0], b)
			p.rawBuf = append(p.rawBuf, b)
			if b != '-' {
				p.safeRawLen = len(p.rawBuf)
			}
			p.state = stateNumber
			return nil
		}
		return ErrInvalidSyntax
	}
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

func (p *Parser) emit(kind EventKind, val string, fn func(Event), collect bool) {
	if collect {
		p.events = append(p.events, Event{
			Kind:  kind,
			Path:  p.currentPath(),
			Value: val,
		})
	} else if fn != nil {
		fn(Event{
			Kind:  kind,
			Path:  p.currentPath(),
			Value: val,
		})
	}
}

func (p *Parser) currentPath() string {
	if len(p.stack) == 0 {
		return ""
	}
	return p.stack[len(p.stack)-1].path
}

func (p *Parser) setObjectKey(top *frame) {
	if len(p.keyBuf) == 0 {
		top.path = top.parentPath
		return
	}
	if top.parentPath == "" {
		top.path = string(p.keyBuf)
		return
	}
	p.pathBuf = append(p.pathBuf[:0], top.parentPath...)
	p.pathBuf = append(p.pathBuf, '.')
	p.pathBuf = append(p.pathBuf, p.keyBuf...)
	top.path = string(p.pathBuf)
}

func (p *Parser) formatArrayPath(parent string, idx int) string {
	if parent == "" && idx >= 0 && idx < len(smallRootArrayPaths) {
		return smallRootArrayPaths[idx]
	}
	p.pathBuf = append(p.pathBuf[:0], parent...)
	p.pathBuf = append(p.pathBuf, '[')
	p.pathBuf = strconv.AppendInt(p.pathBuf, int64(idx), 10)
	p.pathBuf = append(p.pathBuf, ']')
	return string(p.pathBuf)
}

func (p *Parser) appendDecodedByte(b byte) {
	if p.inKey {
		p.keyBuf = append(p.keyBuf, b)
	} else {
		p.strBuf = append(p.strBuf, b)
	}
}

func (p *Parser) appendDecodedRune(r rune) {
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
	if p.utf8Len > 0 {
		for p.utf8Len > 0 {
			r, size := utf8.DecodeRune(p.utf8Pending[:p.utf8Len])
			p.appendDecodedRune(r)
			rem := p.utf8Len - size
			copy(p.utf8Pending[:rem], p.utf8Pending[size:p.utf8Len])
			p.utf8Len = rem
		}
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

func isNumChar(b byte) bool {
	return (b >= '0' && b <= '9') || b == '-' || b == '+' || b == '.' || b == 'e' || b == 'E'
}

func isCompleteNumber(b []byte) bool {
	n := len(b)
	if n == 0 {
		return false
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
