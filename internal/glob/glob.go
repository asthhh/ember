// Package glob implements the pattern syntax of Redis KEYS and PSUBSCRIBE.
package glob

// Match reports whether s matches pattern:
//
//   - any sequence of bytes, including none
//     ?       exactly one byte
//     [abc]   one of the listed bytes; [a-z] is a range, [^a] negates
//     \x      the byte x itself, so \* matches a literal star
//
// path.Match is close but treats '/' specially; Redis keys often look like
// "user:42/profile", so we need our own.
func Match(pattern, s string) bool {
	for len(pattern) > 0 {
		switch pattern[0] {
		case '*':
			for len(pattern) > 1 && pattern[1] == '*' {
				pattern = pattern[1:]
			}
			if len(pattern) == 1 {
				return true // a trailing star matches the rest, whatever it is
			}
			for i := 0; i <= len(s); i++ {
				if Match(pattern[1:], s[i:]) {
					return true
				}
			}
			return false
		case '?':
			if len(s) == 0 {
				return false
			}
		case '[':
			if len(s) == 0 {
				return false
			}
			rest, ok := matchClass(pattern, s[0])
			if !ok {
				return false
			}
			pattern, s = rest, s[1:]
			continue
		case '\\':
			if len(pattern) >= 2 {
				pattern = pattern[1:]
			}
			fallthrough
		default:
			if len(s) == 0 || s[0] != pattern[0] {
				return false
			}
		}
		pattern, s = pattern[1:], s[1:]
	}
	return len(s) == 0
}

// matchClass matches c against the [...] class at the start of p and returns
// the pattern after the closing bracket.
func matchClass(p string, c byte) (rest string, matched bool) {
	i := 1
	negate := false
	if i < len(p) && p[i] == '^' {
		negate = true
		i++
	}
	for i < len(p) {
		switch {
		case p[i] == ']':
			i++
			if negate {
				matched = !matched
			}
			return p[i:], matched
		case p[i] == '\\' && i+1 < len(p):
			if p[i+1] == c {
				matched = true
			}
			i += 2
		case i+2 < len(p) && p[i+1] == '-' && p[i+2] != ']':
			lo, hi := p[i], p[i+2]
			if lo > hi {
				lo, hi = hi, lo
			}
			if lo <= c && c <= hi {
				matched = true
			}
			i += 3
		default:
			if p[i] == c {
				matched = true
			}
			i++
		}
	}
	// Unterminated class: treat it as if it were closed at the end.
	if negate {
		matched = !matched
	}
	return "", matched
}
