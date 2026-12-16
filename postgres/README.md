# rate-limit PostgreSQL

`postgres` is the independently releasable PostgreSQL backend for
`github.com/faustbrian/go-rate-limit/v4`. Installing the root module does
not add pgx and go-migrations; only an application that imports this module pulls them.

## Install

```sh
go get github.com/faustbrian/go-rate-limit/postgres/v4
```

Releases use `postgres/v4.x.y` tags. Use root `/v4` types with this module.

## Documentation

- [PostgreSQL backend guide](../docs/backends.md)
- [Compatibility and v3 migration](../docs/compatibility.md)
- [Go API reference](https://pkg.go.dev/github.com/faustbrian/go-rate-limit/postgres/v4)
- [Parent package documentation](../docs/README.md)

## Compatibility and support

This module follows Semantic Versioning. Report vulnerabilities through the
[parent security policy](../SECURITY.md).

## License

MIT. See [LICENSE](../LICENSE).
