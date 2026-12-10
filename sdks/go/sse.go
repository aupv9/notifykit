package notifykit

import (
	"bytes"
	"strconv"
	"strings"
)

// sseFrame is one Server-Sent Events frame (the fields up to a blank line).
// Unlike EventSource, every frame is reported, including those without
// data: NotifyKit's first frame carries only retry and id, the stream's
// starting position.
type sseFrame struct {
	event    string
	hasEvent bool
	data     string
	hasData  bool
	id       string
	hasID    bool
	retry    int // milliseconds
	hasRetry bool
}

var bom = []byte{0xEF, 0xBB, 0xBF}

// sseParser is an incremental parser following the WHATWG HTML "event
// stream interpretation": LF, CRLF or CR line endings, a leading BOM, data
// lines joined by "\n", comments and unknown fields ignored, and a frame
// not ended by a blank line discarded. It works on bytes, so chunks may
// split UTF-8 sequences anywhere.
type sseParser struct {
	pending []byte
	atStart bool
	afterCR bool
	frame   sseFrame
	data    []string
	fields  int
}

func newSSEParser() *sseParser { return &sseParser{atStart: true} }

// push parses chunk and calls emit for every frame it completes. emit
// returns false to stop; the rest of the chunk is then dropped.
func (p *sseParser) push(chunk []byte, emit func(sseFrame) bool) bool {
	text := append(p.pending, chunk...)
	p.pending = nil
	if p.atStart {
		if len(text) < len(bom) && bytes.HasPrefix(bom, text) {
			p.pending = text // maybe the start of a BOM
			return true
		}
		p.atStart = false
		text = bytes.TrimPrefix(text, bom)
	}
	start := 0
	// A CR ending the previous chunk may be the first half of CRLF.
	if p.afterCR {
		p.afterCR = false
		if len(text) > 0 && text[0] == '\n' {
			start = 1
		}
	}
	for i := start; i < len(text); i++ {
		c := text[i]
		if c != '\n' && c != '\r' {
			continue
		}
		if !p.line(text[start:i], emit) {
			return false
		}
		if c == '\r' {
			if i+1 == len(text) {
				p.afterCR = true
			} else if text[i+1] == '\n' {
				i++
			}
		}
		start = i + 1
	}
	p.pending = append([]byte(nil), text[start:]...)
	return true
}

func (p *sseParser) line(line []byte, emit func(sseFrame) bool) bool {
	if len(line) == 0 {
		return p.dispatch(emit)
	}
	if line[0] == ':' {
		return true // comment (heartbeats)
	}
	field, value, _ := bytes.Cut(line, []byte(":"))
	value = bytes.TrimPrefix(value, []byte(" "))
	switch string(field) {
	case "data":
		p.data = append(p.data, string(value))
	case "event":
		p.frame.event, p.frame.hasEvent = string(value), true
	case "id":
		if bytes.IndexByte(value, 0) >= 0 {
			return true
		}
		p.frame.id, p.frame.hasID = string(value), true
	case "retry":
		if len(value) == 0 || strings.Trim(string(value), "0123456789") != "" {
			return true
		}
		retry, err := strconv.Atoi(string(value))
		if err != nil {
			return true
		}
		p.frame.retry, p.frame.hasRetry = retry, true
	default:
		return true
	}
	p.fields++
	return true
}

func (p *sseParser) dispatch(emit func(sseFrame) bool) bool {
	if p.fields == 0 {
		return true
	}
	frame := p.frame
	if p.data != nil {
		frame.data, frame.hasData = strings.Join(p.data, "\n"), true
	}
	p.frame, p.data, p.fields = sseFrame{}, nil, 0
	return emit(frame)
}
