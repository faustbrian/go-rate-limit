package ratelimitauthentication

import (
	"fmt"
	"reflect"

	ratelimit "github.com/faustbrian/go-rate-limit/v3"
)

// Principal is the narrow identity contract required for key derivation.
type Principal interface {
	// Subject returns an identity whose authenticity the caller has established.
	Subject() string
}

// Key rejects nil/typed-nil principals and reads Subject once to derive a
// bounded SHA-256 key. It does not authenticate the principal or contain Subject
// panics; callers own identity trust and concurrency. Hashing is not encryption.
func Key(principal Principal) (ratelimit.Key, error) {
	if nilInterface(principal) {
		return ratelimit.Key{}, fmt.Errorf("%w: principal is required", ratelimit.ErrInvalidPolicy)
	}
	subject := principal.Subject() //nolint:nilaway // nilInterface rejected nil and typed-nil principals above.
	if subject == "" {
		return ratelimit.Key{}, fmt.Errorf("%w: authenticated principal is required", ratelimit.ErrInvalidKey)
	}
	return ratelimit.NewKey(ratelimit.KeySpec{Namespace: "auth", Version: "v1", Subject: ratelimit.Subject{Kind: "principal", Value: subject}, Hash: true})
}

func nilInterface(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return v.IsNil()
	case reflect.Invalid, reflect.Bool, reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128, reflect.Array, reflect.String,
		reflect.Struct, reflect.UnsafePointer:
		fallthrough
	default:
		return false
	}
}
