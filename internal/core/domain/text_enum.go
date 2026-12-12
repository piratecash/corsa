package domain

import "fmt"

// textEnum is the text form of an enumeration whose zero value is "unset".
// The enumerations of layered delivery are stored in metadata and returned
// over RPC, so each needs the same encoder pair: a value that is not one of
// them is never written, and text that names none of them is never read as
// some default. Keeping the pair here means a new enumeration cannot get one
// half of it right and the other half wrong.
type textEnum[T comparable] map[T]string

// marshal returns the text of value, or invalid for a value the enumeration
// does not name — the zero value included.
func (e textEnum[T]) marshal(value T, invalid error) ([]byte, error) {
	text, ok := e[value]
	if !ok {
		return nil, fmt.Errorf("%w: %v", invalid, value)
	}
	return []byte(text), nil
}

// unmarshal returns the value whose text is exactly text.
func (e textEnum[T]) unmarshal(text []byte, invalid error) (T, error) {
	for value, name := range e {
		if name == string(text) {
			return value, nil
		}
	}
	var zero T
	return zero, fmt.Errorf("%w: %q", invalid, text)
}

// name returns the text of value, or "unset" for a value it does not name.
func (e textEnum[T]) name(value T) string {
	if text, ok := e[value]; ok {
		return text
	}
	return "unset"
}

// valid reports whether the enumeration names value.
func (e textEnum[T]) valid(value T) bool {
	_, ok := e[value]
	return ok
}
