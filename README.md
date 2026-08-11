# MMT API Go Client Library

Unofficial Go client library for the [MMT](https://mmt.gg) real-time and historical cryptocurrency market data API.
Provides both REST and WebSocket clients with support for market data, orderbook heatmaps, liquidations, volume delta, and more.

## Requirements

Requires Go 1.26+.

The MMT API is a paid service and requires an API key from [https://mmt.gg](https://mmt.gg).
Set it as an environment variable:

```bash
export MMT_API_KEY="your-api-key-here"
```

## Installation

```bash
go get github.com/spaceturtleship/mmt-client-go
```

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    "log"
    "os"
    "time"

    "github.com/spaceturtleship/mmt-client-go"
)

func main() {
    apiKey := os.Getenv("MMT_API_KEY")
    client := mmt.NewRestClient(apiKey, mmt.DefaultRestClientConfig())

    ctx := context.Background()
    now := time.Now().Unix()
    oneHourAgo := now - 3600

    resp, err := client.GetCandles(ctx, "binance", "btc/usd", mmt.Timeframe1h, oneHourAgo, now)
    if err != nil {
        log.Fatal(err)
    }
    fmt.Printf("Got %d candles\n", len(resp.Data))
}
```

## REST Client

```go
client := mmt.NewRestClient(apiKey, mmt.DefaultRestClientConfig())

// Historical candles
resp, err := client.GetCandles(ctx, "binance", "btc/usd", mmt.Timeframe1h, start, end)

// Aggregated stats across exchanges
resp, err := client.GetAggregatedStats(ctx, []string{"binance", "coinbase"}, "btc/usd", mmt.Timeframe1h, start, end)

// Real-time orderbook
resp, err := client.GetOrderbook(ctx, "binance", "btc/usd", mmt.WithLevels(mmt.OrderbookLevelsFull))
```

See [`examples/rest_basic/`](examples/rest_basic/) for a complete example
including error handling.

## WebSocket Client

```go
config := mmt.DefaultWSClientConfig()
config.OnConnect = func() { fmt.Println("Connected") }
config.OnError = func(err error) { log.Println("Error:", err) }

client := mmt.NewWSClient(apiKey, config)
if err := client.Connect(ctx); err != nil {
    log.Fatal(err)
}
defer client.Close()

// Subscribe with typed callbacks
err := client.SubscribeCandles("binance", "btc/usd", mmt.Timeframe1m, mmt.SubscriptionCallbacks{
    OnMessageFunc: func(msg interface{}) {
        if m, ok := msg.(mmt.WSCandleMessage); ok {
            fmt.Printf("Candle: O=%.2f H=%.2f\n", m.Data.O, m.Data.H)
        }
    },
})
```

See [`examples/websocket_basic/`](examples/websocket_basic/) for a complete
example with multiple subscriptions and graceful shutdown.

## Documentation

- [Go Reference](https://pkg.go.dev/github.com/spaceturtleship/mmt-client-go/)
- [MMT API Docs](https://docs.mmt.gg/api)

## License

MIT — see [LICENSE](LICENSE)
