package store

// GlobMatch reports whether s matches a Redis glob pattern: * matches any run
// of bytes, ? one byte, [abc] a set, [a-z] a range, [^a] a negated set, and a
// backslash makes the next byte literal.
func GlobMatch(pattern, s string) bool {
	for len(pattern) > 0 {
		switch pattern[0] {
		case '*':
			for len(pattern) > 1 && pattern[1] == '*' {
				pattern = pattern[1:]
			}
			if len(pattern) == 1 {
				return true
			}
			for i := 0; i <= len(s); i++ {
				if GlobMatch(pattern[1:], s[i:]) {
					return true
				}
			}
			return false
		case '?':
			if s == "" {
				return false
			}
			s = s[1:]
			pattern = pattern[1:]
		case '[':
			if s == "" {
				return false
			}
			ok, rest := matchClass(pattern[1:], s[0])
			if !ok {
				return false
			}
			s = s[1:]
			pattern = rest
		default:
			if pattern[0] == '\\' && len(pattern) > 1 {
				pattern = pattern[1:]
			}
			if s == "" || s[0] != pattern[0] {
				return false
			}
			s = s[1:]
			pattern = pattern[1:]
		}
	}
	return s == ""
}

// matchClass matches c against the class that starts just after '[' and
// returns the pattern left after the closing ']'.
func matchClass(p string, c byte) (matched bool, rest string) {
	negate := len(p) > 0 && p[0] == '^'
	if negate {
		p = p[1:]
	}
	for len(p) > 0 {
		switch {
		case p[0] == ']':
			return matched != negate, p[1:]
		case p[0] == '\\' && len(p) > 1:
			if p[1] == c {
				matched = true
			}
			p = p[2:]
		case len(p) >= 3 && p[1] == '-' && p[2] != ']':
			lo, hi := p[0], p[2]
			if lo > hi {
				lo, hi = hi, lo
			}
			if c >= lo && c <= hi {
				matched = true
			}
			p = p[3:]
		default:
			if p[0] == c {
				matched = true
			}
			p = p[1:]
		}
	}
	// An unterminated class ends at the end of the pattern, like Redis.
	return matched != negate, ""
}
