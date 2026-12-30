package manifest

import "strings"

// CleanText makes a string from a peer or a file safe to print: it removes
// control characters (C0, DEL, C1) and Unicode direction overrides, which
// could otherwise rewrite the user's terminal or disguise a name, and cuts
// the result to max bytes.
func CleanText(s string, max int) string {
	s = strings.Map(func(r rune) rune {
		if IsUnsafeRune(r) {
			return -1
		}
		return r
	}, strings.ToValidUTF8(s, ""))
	if len(s) > max {
		s = strings.ToValidUTF8(s[:max], "")
	}
	return s
}

// IsUnsafeRune reports control and text-direction characters.
func IsUnsafeRune(r rune) bool {
	switch {
	case r < 0x20, r >= 0x7f && r <= 0x9f:
		return true
	case r >= 0x202a && r <= 0x202e, r >= 0x2066 && r <= 0x2069:
		return true
	case r == 0x200e, r == 0x200f, r == 0x061c, r == 0xfeff, r == 0x2028, r == 0x2029:
		return true
	}
	return false
}

func hasUnsafe(s string) bool {
	return strings.ContainsFunc(s, IsUnsafeRune) || strings.ToValidUTF8(s, "") != s
}
