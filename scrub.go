package ravensight

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

// The device scrub of automatic error text, scrub contract version 8. It is
// a port of the server's reference rules, and testdata/scrub-vectors.json
// (a copy of the platform's shared cases) is binding: every `in` must give
// its `out`, and every timing case must scrub within its limit.
//
// Go's regexp has no lookbehind. The URL passes find where a match can
// start, refuse a start right after a character of the lookbehind's class
// and then match the full pattern anchored there (replaceAfter); the email
// rule checks the character before by hand. For the long run, the mapped
// IPv6 rule and the JWT rule the leftmost match already starts a run or RE2
// finds it in one linear scan, so no check is needed.
// Go's regexp runs in linear time, and so does every check here.
//
// jsSpace is JavaScript's \s, which the server's rules use. Go's \s is
// ASCII only, and Go's (?i) folds the long s and the Kelvin sign into
// ASCII letters where JavaScript does not, so the patterns below spell
// both out to match the server exactly. Go's \b is ASCII, as the contract
// asks everywhere except the URL scheme.
// jsSpaceWide is the part of jsSpace outside ASCII.
const jsSpaceWide = `\x{00a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}`

const jsSpace = `\t\n\v\f\r \x{00a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}`

// ci spells a word case-insensitively with ASCII letters only.
func ci(word string) string {
	var b strings.Builder
	for _, r := range word {
		lower, upper := strings.ToLower(string(r)), strings.ToUpper(string(r))
		if lower != upper {
			b.WriteString("[" + upper + lower + "]")
		} else {
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	return b.String()
}

var (
	// Version 7's URL rule, first: the scheme starts with an ASCII letter
	// that does not follow a letter, digit, `+`, `.` or `-` (checked by hand).
	scrubURLScheme = regexp.MustCompile(`[A-Za-z][A-Za-z0-9+.-]*://`)
	scrubURL       = regexp.MustCompile(`^([A-Za-z][A-Za-z0-9+.-]*://)(?:[^` + jsSpace + `/?#'"<>]*@)?([^` + jsSpace + `?#'"<>]*)(?:[?#][^` + jsSpace + `'"<>]*)?`)
	// Contract version 8's last URL passes, after every other rule: the
	// scheme is the whole word before `://` (ASCII letters, digits, `_`,
	// `+`, `.`, `-` and every character outside ASCII that is not
	// whitespace), possibly empty.
	scrubURLWord     = regexp.MustCompile(`(?:[A-Za-z0-9_+.\-]|[^\x00-\x7f` + jsSpaceWide + `])*://`)
	scrubURLUserinfo = regexp.MustCompile(`^((?:[A-Za-z0-9_+.\-]|[^\x00-\x7f` + jsSpaceWide + `])*://)[^` + jsSpace + `/?#'"<>]*@`)
	scrubURLLast     = regexp.MustCompile(`^((?:[A-Za-z0-9_+.\-]|[^\x00-\x7f` + jsSpaceWide + `])*://)([^` + jsSpace + `?#'"<>]*)(?:[?#][^` + jsSpace + `'"<>]*)?`)
	// A short IPv6 form ending in an IPv4 address, already `:[ip]` here.
	scrubIPv6Mapped = regexp.MustCompile(`[0-9A-Fa-f:]*:\[ip\]`)
	scrubBearer     = regexp.MustCompile(`\b` + ci("Bearer") + `[` + jsSpace + `]+[A-Za-z0-9\-._~+/]+=*`)
	scrubJWT        = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*`)
	scrubKey        = regexp.MustCompile(`\bgt_[A-Za-z0-9_]+`)
	scrubEmail      = regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`)
	scrubEmailAt    = regexp.MustCompile(`^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}`)
	scrubHomeUnix   = regexp.MustCompile(`/(?:Users|home)/[^/\\'"<>:\r\n]*`)
	scrubHomeWin    = regexp.MustCompile(`[A-Za-z]:[\\/](?:` + ci("Users") + `|` + ci("Documents and Settings") + `)[\\/][^/\\'"<>:\r\n]*`)
	scrubIPv4       = regexp.MustCompile(`\b(?:\d{1,3}\.){3}\d{1,3}\b`)
	scrubIPv6Full   = regexp.MustCompile(`\b(?:[0-9a-fA-F]{1,4}:){7}[0-9a-fA-F]{1,4}\b`)
	scrubIPv6Short  = regexp.MustCompile(`(?:\b[0-9a-fA-F]{1,4}(?::[0-9a-fA-F]{1,4}){0,6})?::(?:[0-9a-fA-F]{1,4}(?::[0-9a-fA-F]{1,4}){0,6}\b)?`)
	scrubLongRun    = regexp.MustCompile(`[A-Za-z0-9+/=_-]{32,}`)
	hasDigit        = regexp.MustCompile(`[0-9]`)
)

// scrub applies the shared rules to text, in the contract's order: URL,
// Bearer, JWT, gt_ keys, email, home folders, IPv4, IPv6, long runs last.
func scrub(text string) string {
	if text == "" {
		return text
	}
	text = replaceAfter(scrubURLScheme, scrubURL, text, isScheme7, "$1$2")
	text = scrubBearer.ReplaceAllString(text, "[token]")
	text = scrubJWT.ReplaceAllString(text, "[token]")
	text = scrubKey.ReplaceAllString(text, "[token]")
	text = replaceEmails(text)
	text = scrubHomeWin.ReplaceAllString(text, "~")
	text = scrubHomeUnix.ReplaceAllString(text, "~")
	text = scrubIPv4.ReplaceAllString(text, "[ip]")
	text = scrubIPv6Full.ReplaceAllString(text, "[ip]")
	text = scrubIPv6Short.ReplaceAllStringFunc(text, func(match string) string {
		if hasDigit.MatchString(match) {
			return "[ip]"
		}
		return match
	})
	text = replaceLongRuns(text)
	text = replaceGluedEmails(text)
	// After the long runs, so it never starts inside a run. The leftmost
	// match of a class-prefixed pattern starts its run, so the mapped rule
	// needs no check of the character before.
	text = scrubIPv6Mapped.ReplaceAllStringFunc(text, func(match string) string {
		if strings.Contains(match, "::") {
			return "[ip]"
		}
		return match
	})
	text = replaceAfter(scrubURLWord, scrubURLUserinfo, text, isScheme8, "$1")
	return replaceAfter(scrubURLWord, scrubURLLast, text, isScheme8, "$1$2")
}

// isScheme7 is version 7's lookbehind class [A-Za-z0-9+.-].
func isScheme7(r rune) bool {
	return r < 0x80 && (isASCIIAlnum(byte(r)) || r == '+' || r == '.' || r == '-')
}

// isScheme8 is version 8's word class: [A-Za-z0-9_+.-] and every character
// outside ASCII that is not whitespace in the server's set.
func isScheme8(r rune) bool {
	if r >= 0x80 {
		return !isJSSpaceWide(r)
	}
	return isScheme7(r) || r == '_'
}

func isJSSpaceWide(r rune) bool {
	return r == 0x00a0 || r == 0x1680 || r >= 0x2000 && r <= 0x200a || r == 0x2028 || r == 0x2029 ||
		r == 0x202f || r == 0x205f || r == 0x3000 || r == 0xfeff
}

// replaceAfter emulates the reference's lookbehind: a match may not start
// right after a byte of the class. The scheme pattern finds where a match
// can start (the full pattern's prefix, cheap to find); a start after a
// class byte is refused, as the reference refuses every position inside such
// a run, and the search resumes past the run. The full pattern, anchored,
// then runs only at an accepted start, so a refused start never scans the
// rest of the text and the whole pass stays linear.
func replaceAfter(scheme, full *regexp.Regexp, text string, inClass func(rune) bool, template string) string {
	var b strings.Builder
	pos, copied := 0, 0
	for pos < len(text) {
		loc := scheme.FindStringIndex(text[pos:])
		if loc == nil {
			break
		}
		start := pos + loc[0]
		prev, _ := utf8.DecodeLastRuneInString(text[:start])
		if start == 0 || !inClass(prev) {
			if m := full.FindStringSubmatchIndex(text[start:]); m != nil {
				b.WriteString(text[copied:start])
				b.Write(full.ExpandString(nil, template, text[start:], m))
				copied = start + m[1]
				pos = copied
				continue
			}
		}
		_, width := utf8.DecodeRuneInString(text[start:])
		pos = start + width
		for pos < len(text) {
			r, w := utf8.DecodeRuneInString(text[pos:])
			if !inClass(r) {
				break
			}
			pos += w
		}
	}
	if copied == 0 {
		return text
	}
	b.WriteString(text[copied:])
	return b.String()
}

func isEmailLocal(c byte) bool {
	return isASCIIAlnum(c) || c == '.' || c == '_' || c == '%' || c == '+' || c == '-'
}

func isASCIIAlnum(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// isRunByte is the long run alphabet [A-Za-z0-9+/=_-].
func isRunByte(c byte) bool {
	return isASCIIAlnum(c) || c == '+' || c == '/' || c == '=' || c == '_' || c == '-'
}

// replaceEmails is the reference's email rule with its lookbehind: a match
// may not start right after a local part character (version 7's rule). Such a start lies inside
// a run the reference already tried, so the search resumes past that run.
func replaceEmails(text string) string {
	var b strings.Builder
	pos, copied := 0, 0
	for pos < len(text) {
		loc := scrubEmail.FindStringIndex(text[pos:])
		if loc == nil {
			break
		}
		start, end := pos+loc[0], pos+loc[1]
		if start > 0 && isEmailLocal(text[start-1]) {
			pos = start
			for pos < len(text) && isEmailLocal(text[pos]) {
				pos++
			}
			continue
		}
		b.WriteString(text[copied:start])
		b.WriteString("[email]")
		copied, pos = end, end
	}
	if copied == 0 {
		return text
	}
	b.WriteString(text[copied:])
	return b.String()
}

// replaceGluedEmails runs after the long runs (contract version 8): an
// address that starts right where an `[email]` ends becomes `[email]` too,
// as many times in a row as one is found (`a@b.com_c@d.com`). It starts only
// at an `[email]`, so it is linear.
func replaceGluedEmails(text string) string {
	const mark = "[email]"
	var b strings.Builder
	copied, at := 0, 0
	for {
		i := strings.Index(text[at:], mark)
		if i < 0 {
			break
		}
		start := at + i
		end := start + len(mark)
		glued := 0
		for {
			m := scrubEmailAt.FindStringIndex(text[end:])
			if m == nil {
				break
			}
			glued++
			end += m[1]
		}
		if glued > 0 {
			b.WriteString(text[copied:start])
			b.WriteString(strings.Repeat(mark, glued+1))
			copied = end
		}
		at = end
	}
	if copied == 0 {
		return text
	}
	b.WriteString(text[copied:])
	return b.String()
}

// replaceLongRuns turns a run of 32 or more run characters into [token]
// unless it is a name or a path (contract version 7, unchanged in 8). The
// leftmost match always starts a run and takes all of it, as the
// reference's lookbehind does.
func replaceLongRuns(text string) string {
	locs := scrubLongRun.FindAllStringIndex(text, -1)
	if locs == nil {
		return text
	}
	var b strings.Builder
	copied := 0
	for _, loc := range locs {
		run := text[loc[0]:loc[1]]
		b.WriteString(text[copied:loc[0]])
		if isName(run, text[:loc[0]], text[loc[1]:]) || isPath(run, text[loc[1]:]) {
			b.WriteString(run)
		} else {
			b.WriteString("[token]")
		}
		copied = loc[1]
	}
	b.WriteString(text[copied:])
	return b.String()
}

const maxWord = 32

var (
	wordLower   = regexp.MustCompile(`^[a-z0-9]+$`)
	wordCamel   = regexp.MustCompile(`^[A-Z][a-z0-9]*(?:[A-Z][a-z0-9]+)*$`)
	wordAcronym = regexp.MustCompile(`^[A-Z0-9]{1,6}$`)
	wordNumber  = regexp.MustCompile(`^[^0-9]*[0-9]{0,4}$`)
	hasUpper    = regexp.MustCompile(`[A-Z]`)
	wordJoiner  = regexp.MustCompile(`[_-]`)
)

// isWordPart: lowercase, CamelCase or an acronym of 1 to 6 capitals or
// digits, under 32 characters, its digits one run of at most 4 at its end,
// and an acronym with a capital and a digit at most 3 characters.
func isWordPart(part string) bool {
	if len(part) >= maxWord || !wordNumber.MatchString(part) {
		return false
	}
	acronym := wordAcronym.MatchString(part)
	if !acronym && !wordLower.MatchString(part) && !wordCamel.MatchString(part) {
		return false
	}
	return !(acronym && hasUpper.MatchString(part) && hasDigit.MatchString(part) && len(part) > 3)
}

// isWords: every `_` or `-` part is empty or a word part.
func isWords(text string) bool {
	for _, part := range wordJoiner.Split(text, -1) {
		if part != "" && !isWordPart(part) {
			return false
		}
	}
	return true
}

// isPathWords: every part is a word part, none empty.
func isPathWords(text string) bool {
	for _, part := range wordJoiner.Split(text, -1) {
		if !isWordPart(part) {
			return false
		}
	}
	return true
}

// isCombiningMark is the reference's fail-closed set of combining marks.
func isCombiningMark(r rune) bool {
	return r >= 0x0300 && r <= 0x036F || r >= 0x1AB0 && r <= 0x1AFF || r >= 0x1DC0 && r <= 0x1DFF ||
		r >= 0x20D0 && r <= 0x20FF || r >= 0xFE20 && r <= 0xFE2F
}

// callAfter: after[at] is `(` and the character after it is not a
// combining mark. Only ASCII is tested at `at`, so byte offsets are safe.
func callAfter(after string, at int) bool {
	if len(after) <= at || after[at] != '(' {
		return false
	}
	r, _ := utf8.DecodeRuneInString(after[at+1:])
	return !isCombiningMark(r)
}

// readsAsCode: a call or a stack frame after the run (`(` or ` (`), or a
// member access right before it (`.` or `::`, nothing in between).
func readsAsCode(before, after string) bool {
	return callAfter(after, 0) || (strings.HasPrefix(after, " ") && callAfter(after, 1)) ||
		strings.HasSuffix(before, ".") || strings.HasSuffix(before, "::")
}

func isName(run, before, after string) bool {
	return !strings.ContainsAny(run, "0123456789/") && isWords(run) && readsAsCode(before, after)
}

// hasExtension: `.`, then 1 to 6 ASCII letters or digits, then the end or a
// character outside the run alphabet.
func hasExtension(after string) bool {
	if !strings.HasPrefix(after, ".") {
		return false
	}
	n := 1
	for n < len(after) && isASCIIAlnum(after[n]) {
		n++
	}
	k := n - 1
	if k < 1 || k > 6 {
		return false
	}
	return n == len(after) || !isRunByte(after[n])
}

// isPath: a `/`, evidence (a leading `/` or a real extension right after),
// and every `/` piece empty or under 32 characters made of words with no
// empty part.
func isPath(run, after string) bool {
	if !strings.Contains(run, "/") || !(strings.HasPrefix(run, "/") || hasExtension(after)) {
		return false
	}
	for _, piece := range strings.Split(run, "/") {
		if piece != "" && (len(piece) >= maxWord || !isPathWords(piece)) {
			return false
		}
	}
	return true
}

// scrubField cuts text to four times its limit, scrubs it and cuts it to the
// limit, so a huge line never costs more than a bounded scrub.
func scrubField(text string, limit int) string {
	return cutUnits(scrub(cutUnits(text, 4*limit)), limit)
}

// utf16Len counts text the way the server does: UTF-16 code units, so a
// character outside the Basic Multilingual Plane counts two.
func utf16Len(text string) int {
	n := 0
	for _, r := range text {
		if r >= 0x10000 {
			n += 2
		} else {
			n++
		}
	}
	return n
}

// cutUnits keeps at most limit UTF-16 code units of text, never splitting a
// character.
func cutUnits(text string, limit int) string {
	if limit <= 0 {
		return ""
	}
	if len(text) <= limit {
		return text // every byte is at most one unit
	}
	n := 0
	for i, r := range text {
		w := 1
		if r >= 0x10000 {
			w = 2
		}
		if n+w > limit {
			return text[:i]
		}
		n += w
	}
	return text
}

// validUTF8 replaces invalid bytes so the text survives JSON as written.
func validUTF8(text string) string {
	if utf8.ValidString(text) {
		return text
	}
	return strings.ToValidUTF8(text, "�")
}

var (
	templateUUID   = regexp.MustCompile(`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`)
	templateURL    = regexp.MustCompile(`\b[a-zA-Z][a-zA-Z0-9+.-]*://\S+`)
	templateQuoted = regexp.MustCompile(`"[^"]*"|'[^']*'`)
	templateHex    = regexp.MustCompile(`\b[0-9a-fA-F]{8,}\b`)
	templateNumber = regexp.MustCompile(`\d+(\.\d+)?`)
)

// messageTemplate turns ids, URLs, quoted text and numbers into
// placeholders, for the local dedupe key.
func messageTemplate(message string) string {
	out := templateUUID.ReplaceAllString(message, "<uuid>")
	out = templateURL.ReplaceAllString(out, "<url>")
	out = templateQuoted.ReplaceAllString(out, "<str>")
	out = templateHex.ReplaceAllString(out, "<hex>")
	return templateNumber.ReplaceAllString(out, "<n>")
}
