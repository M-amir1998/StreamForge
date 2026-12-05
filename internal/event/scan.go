package event

import (
	"encoding/json"
	"strings"
)

// checkKeys enforces DecodeStrict's key rules (case-insensitive duplicate
// keys at any depth, exact top-level names, MaxJSONDepth) with one pass over
// the bytes and no allocation for well-formed documents whose keys are plain
// lowercase ASCII. Keys with escapes, non-ASCII bytes or capitals are decoded
// and lowered exactly as encoding/json's token stream would give them. Any
// syntax error defers to checkKeysTokens, which reports it as before; so the
// two functions return the same error for every input (FuzzCheckKeysMatches).
func checkKeys(data []byte, topLevel map[string]bool) error {
	s := keyScanner{data: data, topLevel: topLevel}
	if err, syntaxOK := s.run(); !syntaxOK {
		return checkKeysTokens(data, topLevel)
	} else if err != nil {
		return err
	}
	return nil
}

// objKeys holds an object's case-folded keys: inline up to 16, then a map.
// Plain keys are slices of the input (no copy).
type objKeys struct {
	small [16][]byte
	n     int
	big   map[string]bool
}

func (k *objKeys) seen(key []byte) bool {
	if k.big != nil {
		return k.big[string(key)]
	}
	for _, x := range k.small[:k.n] {
		if string(x) == string(key) {
			return true
		}
	}
	return false
}

func (k *objKeys) add(key []byte) {
	if k.big == nil && k.n < len(k.small) {
		k.small[k.n] = key
		k.n++
		return
	}
	if k.big == nil {
		k.big = make(map[string]bool, 2*len(k.small))
		for _, x := range k.small[:k.n] {
			k.big[string(x)] = true
		}
	}
	k.big[string(key)] = true
}

type keyScanner struct {
	data     []byte
	i        int
	topLevel map[string]bool
	objects  [MaxJSONDepth]objKeys // keys of open objects by depth
	isObj    [MaxJSONDepth]bool
	depth    int
}

func (s *keyScanner) ws() {
	for s.i < len(s.data) {
		switch s.data[s.i] {
		case ' ', '\t', '\n', '\r':
			s.i++
		default:
			return
		}
	}
}

// run scans every top-level value. syntaxOK is false when the input is not
// valid JSON (as far as scanned); err is a key-rule violation otherwise.
func (s *keyScanner) run() (err error, syntaxOK bool) {
	for {
		s.ws()
		if s.i == len(s.data) {
			return nil, true
		}
		if err, ok := s.value(); !ok || err != nil {
			return err, ok
		}
	}
}

func (s *keyScanner) value() (error, bool) {
	if s.i >= len(s.data) {
		return nil, false
	}
	switch c := s.data[s.i]; {
	case c == '{' || c == '[':
		return s.container(c == '{')
	case c == '"':
		_, _, ok := s.str()
		return nil, ok
	case c == 't':
		return nil, s.lit("true")
	case c == 'f':
		return nil, s.lit("false")
	case c == 'n':
		return nil, s.lit("null")
	default:
		return nil, s.number()
	}
}

func (s *keyScanner) container(object bool) (error, bool) {
	if s.depth >= MaxJSONDepth {
		return Invalid(CodeMalformed, "", "nesting deeper than %d", MaxJSONDepth), true
	}
	d := s.depth
	s.isObj[d] = object
	s.objects[d] = objKeys{}
	s.depth++
	defer func() { s.depth-- }()
	s.i++ // '{' or '['
	s.ws()
	closer := byte(']')
	if object {
		closer = '}'
	}
	if s.i < len(s.data) && s.data[s.i] == closer {
		s.i++
		return nil, true
	}
	for {
		s.ws()
		if object {
			if s.i >= len(s.data) || s.data[s.i] != '"' {
				return nil, false
			}
			raw, plain, ok := s.str()
			if !ok {
				return nil, false
			}
			key, lower, ok := keyOf(raw, plain)
			if !ok {
				return nil, false
			}
			if s.objects[d].seen(lower) {
				return Invalid(CodeMalformed, string(key), "duplicate object key"), true
			}
			s.objects[d].add(lower)
			if d == 0 && s.topLevel != nil && !s.topLevel[string(key)] {
				return Invalid(CodeMalformed, string(key), "unknown field (field names are case-sensitive)"), true
			}
			s.ws()
			if s.i >= len(s.data) || s.data[s.i] != ':' {
				return nil, false
			}
			s.i++
			s.ws()
		}
		if err, ok := s.value(); !ok || err != nil {
			return err, ok
		}
		s.ws()
		if s.i >= len(s.data) {
			return nil, false
		}
		switch s.data[s.i] {
		case ',':
			s.i++
		case closer:
			s.i++
			return nil, true
		default:
			return nil, false
		}
	}
}

// str scans a string starting at '"'. raw is the quoted bytes; plain means
// it has no escapes, no bytes >= 0x80 and no capitals (raw content is then
// already its own lowercase decoded form).
func (s *keyScanner) str() (raw []byte, plain, ok bool) {
	start := s.i
	s.i++
	plain = true
	for s.i < len(s.data) {
		c := s.data[s.i]
		switch {
		case c == '"':
			s.i++
			return s.data[start:s.i], plain, true
		case c == '\\':
			plain = false
			if s.i+1 >= len(s.data) {
				return nil, false, false
			}
			switch s.data[s.i+1] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				s.i += 2
			case 'u':
				if s.i+6 > len(s.data) {
					return nil, false, false
				}
				for _, h := range s.data[s.i+2 : s.i+6] {
					if !isHex(h) {
						return nil, false, false
					}
				}
				s.i += 6
			default:
				return nil, false, false
			}
		case c < 0x20:
			return nil, false, false
		default:
			if c >= 0x80 || 'A' <= c && c <= 'Z' {
				plain = false
			}
			s.i++
		}
	}
	return nil, false, false
}

func isHex(c byte) bool { return '0' <= c && c <= '9' || 'a' <= c && c <= 'f' || 'A' <= c && c <= 'F' }

// keyOf returns a key and its case-folded form as encoding/json's token
// stream and strings.ToLower give them; for plain keys both are slices of raw.
func keyOf(raw []byte, plain bool) (key, lower []byte, ok bool) {
	if plain {
		k := raw[1 : len(raw)-1]
		return k, k, true
	}
	var str string
	if err := json.Unmarshal(raw, &str); err != nil {
		return nil, nil, false
	}
	return []byte(str), []byte(strings.ToLower(str)), true
}

func (s *keyScanner) lit(word string) bool {
	if len(s.data)-s.i < len(word) || string(s.data[s.i:s.i+len(word)]) != word {
		return false
	}
	s.i += len(word)
	return true
}

// number scans a JSON number: -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?
func (s *keyScanner) number() bool {
	d := s.data
	if s.i < len(d) && d[s.i] == '-' {
		s.i++
	}
	switch {
	case s.i < len(d) && d[s.i] == '0':
		s.i++
	case s.i < len(d) && '1' <= d[s.i] && d[s.i] <= '9':
		for s.i < len(d) && '0' <= d[s.i] && d[s.i] <= '9' {
			s.i++
		}
	default:
		return false
	}
	if s.i < len(d) && d[s.i] == '.' {
		s.i++
		if s.i >= len(d) || d[s.i] < '0' || d[s.i] > '9' {
			return false
		}
		for s.i < len(d) && '0' <= d[s.i] && d[s.i] <= '9' {
			s.i++
		}
	}
	if s.i < len(d) && (d[s.i] == 'e' || d[s.i] == 'E') {
		s.i++
		if s.i < len(d) && (d[s.i] == '+' || d[s.i] == '-') {
			s.i++
		}
		if s.i >= len(d) || d[s.i] < '0' || d[s.i] > '9' {
			return false
		}
		for s.i < len(d) && '0' <= d[s.i] && d[s.i] <= '9' {
			s.i++
		}
	}
	return true
}
