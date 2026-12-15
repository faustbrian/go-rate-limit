package ratelimithttp_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"time"

	ratelimit "github.com/faustbrian/go-rate-limit/v3"
	ratelimithttp "github.com/faustbrian/go-rate-limit/v3/adapters/http"
	"github.com/faustbrian/go-rate-limit/v3/memory"
)

func ExampleNew() {
	policy, err := ratelimit.PerMinute("api", 2)
	if err != nil {
		fmt.Println(err)
		return
	}
	backend, err := memory.New(memory.Options{MaxKeys: 100_000, Shards: 64})
	if err != nil {
		fmt.Println(err)
		return
	}
	limiter, err := ratelimit.NewStrictService(backend)
	if err != nil {
		fmt.Println(err)
		return
	}
	middleware, err := ratelimithttp.New(ratelimithttp.Options{
		Service: limiter,
		Policy:  policy,
		Now:     func() time.Time { return time.Unix(1_000, 0) },
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	handler, err := middleware.Wrap(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(writer, "hello")
	}))
	if err != nil {
		fmt.Println(err)
		return
	}

	for range 3 {
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/", nil))
		fmt.Println(response.Code, response.Header().Get("RateLimit-Remaining"))
	}

	// Output:
	// 200 1
	// 200 0
	// 429 0
}
