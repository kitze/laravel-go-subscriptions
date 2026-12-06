# laravel-go-subscriptions

[![Go Reference](https://pkg.go.dev/badge/github.com/kitze/laravel-go-subscriptions.svg)](https://pkg.go.dev/github.com/kitze/laravel-go-subscriptions)
[![Go](https://img.shields.io/badge/Go-1.27+-00ADD8?logo=go&logoColor=white)](https://go.dev)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

Resilient SaaS subscription entitlements for Laravel for Go: plan tiers, checkout reservations, outage grace periods, customer sync, and atomic quotas.

Built for [Laravel for Go (`go.laravel.com`)](https://go.laravel.com).

## Installation

```bash
go get github.com/kitze/laravel-go-subscriptions
```

## Key Features

- Ranked plan catalog (`free`, `pro`, `lifetime`, `enterprise`) with deterministic entitlement resolution.
- Checkout reservation TTLs and billing-outage grace periods preventing false downgrades.
- Shared-organization customer synchronization (`CustomerSyncGateway`) and atomic multi-window quotas.
- Ready-to-use entitlement enforcement middleware for Laravel for Go route groups.

## Quick Start

Register the package in your Laravel for Go `bootstrap/app.go`:

```go
package bootstrap

import (
	"github.com/kitze/laravel-go-subscriptions"
	laravel "go.laravel.com"
)

func Options() laravel.Options {
	return laravel.Options{
		Packages: []laravel.Package{
			subscriptions.New(),
		},
	}
}

// Retrieve inside any handler:
// subs := subscriptions.From(r)
```

## Verification

```bash
go vet ./...
go test -race -count=1 ./...
```

## License

MIT — see [LICENSE](LICENSE).
