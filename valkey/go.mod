module github.com/faustbrian/go-rate-limit/valkey/v4

go 1.27.0

require (
	github.com/faustbrian/go-rate-limit/v4 v4.0.0
	github.com/valkey-io/valkey-go v1.0.80
)

require golang.org/x/sys v0.51.0 // indirect

replace github.com/faustbrian/go-rate-limit/v4 => ../
