package recordlark

import (
	"bytes"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"unicode"
)

// This file hides the value of every secret-named key inside changes and each
// metadata. It takes two passes. The first runs while the event is encoded, so
// that a hidden value is never read: one that cannot be written as JSON does not
// get the event refused. The second reads the JSON just written, which also
// holds what the first cannot see inside, such as a jsontext.Value or what an
// app's own MarshalJSON returns.

// redactedValue is what is sent in place of a hidden value.
const redactedValue = "[redacted]"

// builtInNames are always hidden. No setting removes one.
var builtInNames = []string{"password", "token", "secret", "pin", "bvn", "nin"}

// secretNames returns the built-in names and the added ones. Spaces around an
// added name are dropped, and so is a blank name.
func secretNames(added []string) []string {
	names := slices.Clone(builtInNames)
	for _, name := range added {
		if name = strings.TrimSpace(name); name != "" {
			names = append(names, name)
		}
	}
	return names
}

// isSecretKey reports whether key, or one of its words, is one of names,
// ignoring capitals. A name that is only part of a word does not count.
func isSecretKey(key string, names []string) bool {
	words := append(splitWords(key), key)
	return slices.ContainsFunc(words, func(word string) bool {
		return slices.ContainsFunc(names, func(name string) bool {
			return strings.EqualFold(word, name)
		})
	})
}

// splitWords returns the words of key. A word is an unbroken run of letters. A
// new one also starts at a capital that follows a small letter, as in
// accessToken, and at the last of several capitals when a small letter follows
// it, as in APIToken.
func splitWords(key string) []string {
	var words []string
	var word []rune
	end := func() {
		if len(word) > 0 {
			words = append(words, string(word))
			word = word[:0]
		}
	}
	runes := []rune(key)
	for i, r := range runes {
		if !unicode.IsLetter(r) {
			end()
			continue
		}
		if len(word) > 0 && unicode.IsUpper(r) {
			last := word[len(word)-1]
			if unicode.IsLower(last) ||
				unicode.IsUpper(last) && i+1 < len(runes) && unicode.IsLower(runes[i+1]) {
				end()
			}
		}
		word = append(word, r)
	}
	end()
	return words
}

// inFreePart reports whether pointer is a key, at any depth, inside changes or a
// metadata. No other key of an event is ever hidden.
func inFreePart(pointer jsontext.Pointer) bool {
	tokens := slices.Collect(pointer.Tokens())
	switch {
	case len(tokens) > 1 && (tokens[0] == "changes" || tokens[0] == "metadata"):
		return true
	case len(tokens) > 2 && tokens[0] == "actor" && tokens[1] == "metadata":
		return true
	default:
		return len(tokens) > 3 && tokens[0] == "targets" && tokens[2] == "metadata"
	}
}

// hideWhileEncoding is the first pass. It writes redactedValue in place of each
// value under a secret key, before the value is encoded.
func hideWhileEncoding(names []string) *json.Marshalers {
	return json.MarshalToFunc(func(enc *jsontext.Encoder, value any) error {
		// The function is called for names too. Inside an object a value is
		// next only after an odd number of names and values.
		kind, length := enc.StackIndex(enc.StackDepth())
		if kind != jsontext.KindBeginObject || length%2 == 0 {
			return errors.ErrUnsupported
		}
		pointer := enc.StackPointer()
		if !inFreePart(pointer) || !isSecretKey(pointer.LastToken(), names) || isEmpty(value) {
			return errors.ErrUnsupported
		}
		return enc.WriteToken(jsontext.String(redactedValue))
	})
}

// isEmpty reports whether value is one that omitempty leaves out: nil, or an
// empty text, list or map. Such a value is left to the second pass, so that a
// field that is not sent is not listed as hidden.
func isEmpty(value any) bool {
	v := reflect.ValueOf(value)
	for v.Kind() == reflect.Pointer || v.Kind() == reflect.Interface {
		v = v.Elem()
	}
	switch v.Kind() {
	case reflect.Invalid:
		return true
	case reflect.String, reflect.Slice, reflect.Map:
		return v.Len() == 0
	default:
		return false
	}
}

// hideInJSON is the second pass. It returns data with the value of every secret
// key replaced, and the dotted names of those keys, sorted and each once. The
// rest of data is kept byte for byte.
func hideInJSON(data []byte, names []string) ([]byte, []string, error) {
	var out []byte
	var paths []string
	copied := 0
	dec := jsontext.NewDecoder(bytes.NewReader(data))
	for {
		tok, err := dec.ReadToken()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, nil, err
		}
		// A text is a name when it leaves its object with an odd number of
		// names and values.
		kind, length := dec.StackIndex(dec.StackDepth())
		if tok.Kind() != jsontext.KindString || kind != jsontext.KindBeginObject || length%2 == 0 {
			continue
		}
		pointer := dec.StackPointer()
		if !inFreePart(pointer) || !isSecretKey(pointer.LastToken(), names) {
			continue
		}
		value, err := dec.ReadValue()
		if err != nil {
			return nil, nil, err
		}
		end := int(dec.InputOffset())
		out = append(out, data[copied:end-len(value)]...)
		out = append(out, `"`+redactedValue+`"`...)
		copied = end
		paths = append(paths, dottedName(pointer))
	}
	slices.Sort(paths)
	return append(out, data[copied:]...), slices.Compact(paths), nil
}

// redact hides the secrets in data, the JSON of an event, and adds the list of
// what was hidden as its redacted field.
func redact(data []byte, names []string) ([]byte, error) {
	data, paths, err := hideInJSON(data, names)
	if err != nil || len(paths) == 0 {
		return data, err
	}
	list, err := json.Marshal(paths)
	if err != nil {
		return nil, err
	}
	// data is an object with at least one member, the actor.
	data = append(data[:len(data)-1], `,"redacted":`...)
	data = append(data, list...)
	return append(data, '}'), nil
}
