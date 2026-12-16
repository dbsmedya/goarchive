// Package witness is what an environment-matrix row's witness tests share with the judge (tests/envmatrix/judge). A
// witness must pass on its row, and the judge accepts a failing test whose own output cites one of its row's refusal
// codes, so a witness that fails prints what it saw through Redact.
package witness

import "strings"

// Redact returns text with no refusal code the judge reads. Every code a row expects ends in _CHECK, and the judge
// finds a code by its exact bytes, so Redact writes each _CHECK as _check: PAD_CHAR_KEY_check still names the check to
// a reader.
func Redact(text string) string {
	return strings.ReplaceAll(text, "_CHECK", "_check")
}
