package domain

// Optional is a value that may be absent, with the absence visible in the
// type. It is the generic form of OptionalTime: a zero seq, generation or
// count is a legal value, so a zero standing in for "not known" would be a
// business signal nobody can see.
type Optional[T any] struct {
	value   T
	present bool
}

// Some states a present value — zero included.
func Some[T any](value T) Optional[T] {
	return Optional[T]{value: value, present: true}
}

// None states an absent value. It equals the zero Optional.
func None[T any]() Optional[T] {
	return Optional[T]{}
}

// Get returns the value and whether it is present. The value is the zero T
// when it is not.
func (o Optional[T]) Get() (T, bool) {
	return o.value, o.present
}

// Present reports whether the value is present.
func (o Optional[T]) Present() bool {
	return o.present
}
