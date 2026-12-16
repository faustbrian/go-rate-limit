package valkey_test

import (
	"context"
	"time"

	ratelimit "github.com/faustbrian/go-rate-limit/v4"
	ratelimitvalkey "github.com/faustbrian/go-rate-limit/valkey/v4"
	valkeygo "github.com/valkey-io/valkey-go"
)

// OpenStrict verifies the caller-owned client and returns a backend for the
// strict service. The example needs a running Valkey 9 server, so it only
// compiles.
func ExampleOpenStrict() {
	ctx := context.Background()
	client, err := valkeygo.NewClient(valkeygo.ClientOption{InitAddress: []string{"127.0.0.1:6379"}})
	if err != nil {
		return
	}
	defer client.Close()
	backend, err := ratelimitvalkey.OpenStrict(ctx, client, ratelimitvalkey.Options{
		Prefix:  "my-service-rate-limit",
		Timeout: 100 * time.Millisecond,
		Clock:   ratelimitvalkey.ServerClock,
	})
	if err != nil {
		return
	}
	if _, err := ratelimit.NewStrictService(backend); err != nil {
		return
	}
}
