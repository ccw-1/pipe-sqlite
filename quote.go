package pipesqlite

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"io"
	"strconv"
	"strings"
)

// readQuoteRow reads one logical row from quote mode output.
// Quote mode uses comma as separator, '...' for text ('' escaped), X'...' for blob, NULL bare.
// Text may contain embedded newlines, so a logical row may span multiple physical lines.
func readQuoteRow(r *bufio.Reader) (string, error) {
	// Pool the buffer for stage 4: reuse across rows to avoid allocation.
	b := quoteBufferPool.Get().(*bytes.Buffer)
	b.Reset()
	defer quoteBufferPool.Put(b)
	var buf = b
	inQuote := false
	// Track whether we are inside a single-quoted string.
	// X'...' also uses quotes but starts with X.
	for {
		line, err := r.ReadString('\n')
		if err != nil && err != io.EOF {
			return "", err
		}
		if len(line) == 0 && err == io.EOF {
			if buf.Len() == 0 {
				return "", io.EOF
			}
			break
		}
		buf.WriteString(line)
		// Determine if we are still inside a quoted string at end of buf.
		s := buf.String()
		inQuote = false
		for i := 0; i < len(s); {
			if s[i] == '\'' {
				// Check for escaped '' inside quote.
				if inQuote {
					if i+1 < len(s) && s[i+1] == '\'' {
						i += 2
						continue
					}
					inQuote = false
					i++
					continue
				}
				// Opening quote, but check if this is X' (blob) - still counts as quote.
				// Find if previous char is X and not inside quote (already handled).
				inQuote = true
				i++
				continue
			}
			i++
		}
		if !inQuote {
			// Row complete if ends with \n or EOF.
			break
		}
		if err == io.EOF {
			break
		}
	}
	s := buf.String()
	// Trim trailing \r\n and \n
	s = strings.TrimRight(s, "\r\n")
	if s == "" {
		return "", io.EOF
	}
	return s, nil
}

// parseQuoteRow splits a quote mode row into raw tokens.
// Returns slice of raw token strings (e.g. "1", "'a''b'", "X'0102'", "NULL").
func parseQuoteRow(line string) []string {
	var toks []string
	b := jsonBufferPool.Get().(*bytes.Buffer)
	b.Reset()
	defer jsonBufferPool.Put(b)
	var cur = b
	inQuote := false
	for i := 0; i < len(line); {
		c := line[i]
		if c == '\'' {
			// Inside or entering quote.
			cur.WriteByte(c)
			if inQuote {
				// Check for escaped ''.
				if i+1 < len(line) && line[i+1] == '\'' {
					cur.WriteByte('\'')
					i += 2
					continue
				}
				inQuote = false
			} else {
				inQuote = true
			}
			i++
			continue
		}
		if c == ',' && !inQuote {
			toks = append(toks, strings.TrimSpace(cur.String()))
			cur.Reset()
			i++
			continue
		}
		cur.WriteByte(c)
		i++
	}
	toks = append(toks, strings.TrimSpace(cur.String()))
	return toks
}

// tokenToValue converts a quote mode token to Go value.
func tokenToValue(tok string) any {
	if tok == "NULL" {
		return nil
	}
	if strings.HasPrefix(tok, "X'") && strings.HasSuffix(tok, "'") {
		hexStr := tok[2 : len(tok)-1]
		if hexStr == "" {
			return []byte{}
		}
		b, err := hex.DecodeString(hexStr)
		if err == nil {
			return b
		}
		return tok
	}
	if len(tok) >= 2 && tok[0] == '\'' && tok[len(tok)-1] == '\'' {
		inner := tok[1 : len(tok)-1]
		inner = strings.ReplaceAll(inner, "''", "'")
		return inner
	}
	// Numeric: try int64 then float64
	if i, err := strconv.ParseInt(tok, 10, 64); err == nil {
		return i
	}
	if f, err := strconv.ParseFloat(tok, 64); err == nil {
		return f
	}
	return tok
}
