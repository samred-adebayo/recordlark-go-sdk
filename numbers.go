package recordlark

import (
	"bytes"
	"encoding/json/jsontext"
	"io"
	"strconv"
	"strings"
)

// This file copies the service's rule for numbers, because the SDK cannot import
// the service. testdata/numbers/table.json is read by the tests of both and
// keeps them in step. A change to the rule is a change to all three.

// inexactNumber is the reason for a number that would not be kept as it is, in
// the words of the service.
const inexactNumber = "is a number that cannot be kept exactly; send it as a string"

// inexactNumbers returns the dotted name of every number in data whose
// canonical form (RFC 8785) has a different value. data is the JSON to send.
func inexactNumbers(data []byte) ([]string, error) {
	var names []string
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	for {
		tok, err := dec.ReadToken()
		if err == io.EOF {
			return names, nil
		}
		if err != nil {
			return nil, err
		}
		if tok.Kind() == jsontext.KindNumber && !isExact(tok) {
			names = append(names, dottedName(dec.StackPointer()))
		}
	}
}

// isExact reports whether the canonical form of the number tok has the same
// value as its text.
func isExact(tok jsontext.Token) bool {
	digits, power, ok := splitNumber(tok.String())
	// Zero is zero whatever its exponent says.
	if digits == "" {
		return true
	}
	if !ok {
		return false
	}
	// A number too big gives an error, and one too small gives 0. The library's
	// error repeats the number, so it is dropped.
	f, err := tok.Float()
	if err != nil || f == 0 {
		return false
	}
	// The comparison uses the exponent as written, because the parser stops
	// reading a very long one and can return an ordinary number.
	canonicalDigits, canonicalPower, ok := splitNumber(jsontext.Float(f).String())
	return ok && digits == canonicalDigits && power == canonicalPower
}

// splitNumber splits the text of a JSON number, without its sign, into digits
// with no zero at either end and the power of ten to multiply them by. Zero has
// no digits. ok is false if the exponent is outside the range of an int32, and
// then power means nothing.
func splitNumber(text string) (digits string, power int64, ok bool) {
	mantissa, exponent := strings.TrimPrefix(text, "-"), "0"
	if i := strings.IndexAny(mantissa, "eE"); i >= 0 {
		mantissa, exponent = mantissa[:i], mantissa[i+1:]
	}
	whole, fraction, _ := strings.Cut(mantissa, ".")
	all := strings.TrimLeft(whole+fraction, "0")
	digits = strings.TrimRight(all, "0")

	power, err := strconv.ParseInt(exponent, 10, 32)
	power += int64(len(all)-len(digits)) - int64(len(fraction))
	return digits, power, err == nil
}
