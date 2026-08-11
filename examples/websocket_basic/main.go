package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	mmt "github.com/spaceturtleship/mmt-client-go"
)

// fatalDone closes the done channel exactly once.
func fatalDone(done chan struct{}, once *sync.Once) {
	once.Do(func() { close(done) })
}

// isFatalWSError returns true for errors that should abort the entire example.
// Subscription-level rejections (e.g. tier restrictions, already subscribed,
// invalid symbol) are NOT fatal — other subscriptions can still work.
func isFatalWSError(err error) bool {
	var mmtErr mmt.MMTError
	if !errors.As(err, &mmtErr) {
		// Unknown errors are treated as fatal in this example
		return true
	}
	// Retryable errors are transient, not fatal
	if mmtErr.IsRetryable() {
		return false
	}
	// Subscription-level and validation errors should not kill the connection
	switch mmtErr.Code() {
	case mmt.ErrCodeAggNotAllowed,
		mmt.ErrCodeAlreadySubscribed,
		mmt.ErrCodeNotSubscribed,
		mmt.ErrCodeMaxSubsExceeded,
		mmt.ErrCodeInvalidSymbol,
		mmt.ErrCodeInvalidExchange,
		mmt.ErrCodeInvalidTimeframe,
		mmt.ErrCodeInvalidStream,
		mmt.ErrCodeInvalidBucket,
		mmt.ErrCodeInvalidParams,
		mmt.ErrCodeMaxPointsExceeded:
		return false
	default:
		return true
	}
}

// handleSubscriptionError inspects a subscription error and logs it.
// Subscription-level errors are always non-fatal — other subscriptions
// can still work, so this function never aborts.
func handleSubscriptionError(op string, err error) {
	if err == nil {
		return
	}

	var mmtErr mmt.MMTError
	if !errors.As(err, &mmtErr) {
		log.Fatalf("[%s] Unexpected non-MMT error: %v", op, err)
	}

	code := mmtErr.Code()
	switch code {
	case mmt.ErrCodeAlreadySubscribed:
		log.Printf("[%s] Already subscribed — continuing", op)

	case mmt.ErrCodeMaxSubsExceeded:
		var ms *mmt.MaxSubsExceededError
		if errors.As(err, &ms) {
			log.Printf("[%s] Max subscriptions exceeded: %d/%d — skipping", op, ms.Current, ms.Max)
		} else {
			log.Printf("[%s] Max subscriptions exceeded — skipping", op)
		}

	case mmt.ErrCodeRateLimited:
		log.Printf("[%s] Rate limited! retry_after=%v — skipping", op, mmtErr.RetryAfter())

	case mmt.ErrCodeInvalidSymbol:
		var symErr *mmt.InvalidSymbolError
		if errors.As(err, &symErr) {
			log.Printf("[%s] Invalid symbol: %s — skipping", op, symErr.Symbol)
		} else {
			log.Printf("[%s] Invalid symbol — skipping", op)
		}

	case mmt.ErrCodeInvalidExchange:
		var exErr *mmt.InvalidExchangeError
		if errors.As(err, &exErr) {
			log.Printf("[%s] Invalid exchange: %q — skipping", op, exErr.Exchange)
		} else {
			log.Printf("[%s] Invalid exchange — skipping", op)
		}

	case mmt.ErrCodeAggNotAllowed:
		log.Printf("[%s] Aggregation not allowed on your tier — skipping", op)

	default:
		if mmtErr.IsRetryable() {
			log.Printf("[%s] Transient error (%s): %s — skipping", op, code, mmtErr.Error())
		} else {
			log.Printf("[%s] Non-retryable error (%s): %s — skipping", op, code, mmtErr.Error())
		}
	}
}

func main() {
	apiKey := os.Getenv("MMT_API_KEY")
	if apiKey == "" {
		log.Fatal("MMT_API_KEY environment variable not set. Get your API key at https://mmt.gg")
	}

	// done signals fatal errors so we can exit early instead of waiting
	done := make(chan struct{})
	var closeOnce sync.Once

	// Create WebSocket client configuration
	config := mmt.DefaultWSClientConfig()
	config.MaxReconnectAttempts = 0 // Don't retry on error — we want to exit cleanly on fatal errors
	config.OnConnect = func() {
		fmt.Println("Connected to MMT WebSocket")
	}
	config.OnDisconnect = func() {
		fmt.Println("Disconnected from MMT WebSocket")
	}
	config.OnError = func(err error) {
		if isFatalWSError(err) {
			var mmtErr mmt.MMTError
			if errors.As(err, &mmtErr) {
				log.Printf("[WS] Fatal error (%s): %s", mmtErr.Code(), mmtErr.Error())
			} else {
				log.Printf("[WS] Fatal error: %v", err)
			}
			fatalDone(done, &closeOnce)
		} else {
			var mmtErr mmt.MMTError
			if errors.As(err, &mmtErr) {
				if mmtErr.IsRetryable() {
					log.Printf("[WS] Transient error (%s): %s — will retry/reconnect", mmtErr.Code(), mmtErr.Error())
				} else {
					log.Printf("[WS] Non-retryable error (%s): %s — skipping", mmtErr.Code(), mmtErr.Error())
				}
			} else {
				log.Printf("[WS] Non-retryable error: %v — skipping", err)
			}
		}
	}

	client := mmt.NewWSClient(apiKey, config)

	// Connect to WebSocket
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := client.Connect(ctx); err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer client.Close()

	// Example 1: Subscribe to candles
	fmt.Println("\n=== Subscribing to Candles ===")
	var candleSub *mmt.ActiveSubscription
	err := client.SubscribeCandles("binance", "btc/usd", mmt.Timeframe1m, mmt.SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {
			if candleMsg, ok := msg.(mmt.WSCandleMessage); ok {
				c := candleMsg.Data
				fmt.Printf("[Candle] %s O:%.2f H:%.2f L:%.2f C:%.2f Vb:%.4f Vs:%.4f\n",
					time.Unix(c.T, 0).Format("15:04:05"),
					c.O, c.H, c.L, c.C, c.Vb, c.Vs)
			}
		},
		OnSubscribedFunc: func(sub *mmt.ActiveSubscription) {
			candleSub = sub
			fmt.Printf("Subscribed: %s %s %s %s\n", sub.Channel, sub.Exchange, sub.Symbol, sub.Tf)
		},
	})
	handleSubscriptionError("SubscribeCandles", err)

	// Example 2: Subscribe to trades
	fmt.Println("\n=== Subscribing to Trades ===")
	var tradeSub *mmt.ActiveSubscription
	err = client.SubscribeTrades("binance", "btc/usd", mmt.SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {
			if tradeMsg, ok := msg.(mmt.WSTradeMessage); ok {
				t := tradeMsg.Data
				side := "SELL"
				if t.B {
					side = "BUY"
				}
				fmt.Printf("[Trade] %s %s Price:%.2f Qty:%.4f\n",
					time.UnixMilli(t.T).Format("15:04:05"), side, t.P, t.Q)
			}
		},
		OnSubscribedFunc: func(sub *mmt.ActiveSubscription) {
			tradeSub = sub
			fmt.Printf("Subscribed: %s %s %s %s\n", sub.Channel, sub.Exchange, sub.Symbol, sub.Tf)
		},
	})
	handleSubscriptionError("SubscribeTrades", err)

	// Example 3: Subscribe to aggregated stats across exchanges
	fmt.Println("\n=== Subscribing to Aggregated Stats ===")
	var statsSub *mmt.ActiveSubscription
	err = client.SubscribeAggregatedStats([]string{"binance", "coinbase", "kraken"}, "btc/usd", mmt.Timeframe1m, mmt.SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {
			if statsMsg, ok := msg.(mmt.WSStatMessage); ok {
				s := statsMsg.Data
				fmt.Printf("[Stats] MP:%.2f Vb:%.4f Vs:%.4f Tb:%d Ts:%d\n",
					s.Mp, s.Vb, s.Vs, s.Tb, s.Ts)
			}
		},
		OnSubscribedFunc: func(sub *mmt.ActiveSubscription) {
			statsSub = sub
			fmt.Printf("Subscribed: %s %s %s %s\n", sub.Channel, sub.Exchange, sub.Symbol, sub.Tf)
		},
	})
	handleSubscriptionError("SubscribeAggregatedStats", err)

	// Example 4: Subscribe to orderbook
	fmt.Println("\n=== Subscribing to Orderbook ===")
	var obSub *mmt.ActiveSubscription
	err = client.SubscribeOrderbook("binance", "btc/usd", mmt.SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {
			if obMsg, ok := msg.(mmt.WSOrderbookMessage); ok {
				fmt.Printf("[Orderbook] Bids:%d Asks:%d\n",
					len(obMsg.Data.B), len(obMsg.Data.A))
			}
		},
		OnSubscribedFunc: func(sub *mmt.ActiveSubscription) {
			obSub = sub
			fmt.Printf("Subscribed: %s %s %s %s\n", sub.Channel, sub.Exchange, sub.Symbol, sub.Tf)
		},
	})
	handleSubscriptionError("SubscribeOrderbook", err)

	// Example 5: Subscribe to flat heatmap (standard density)
	fmt.Println("\n=== Subscribing to Flat Heatmap SD ===")
	var flatHeatmapSub *mmt.ActiveSubscription
	err = client.SubscribeFlatHeatmapSD("binance", "btc/usd", mmt.Timeframe5m, mmt.SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {
			if fhMsg, ok := msg.(mmt.WSFlatHeatmapMessage); ok {
				fmt.Printf("[Flat Heatmap SD] Timestamp:%d Pg:%.2f Levels:%d\n",
					fhMsg.Data.T, fhMsg.Data.Pg, len(fhMsg.Data.S))
			}
		},
		OnSubscribedFunc: func(sub *mmt.ActiveSubscription) {
			flatHeatmapSub = sub
			fmt.Printf("Subscribed: %s %s %s %s\n", sub.Channel, sub.Exchange, sub.Symbol, sub.Tf)
		},
	})
	handleSubscriptionError("SubscribeFlatHeatmapSD", err)

	// Wait for messages, or exit immediately on fatal error
	fmt.Println("\nListening for messages...")
	select {
	case <-done:
		fmt.Println("Exiting early due to fatal error.")
	case <-time.After(5 * time.Second):
		fmt.Println("Done listening.")
	}

	// Cleanup
	fmt.Println("\nCleaning up...")
	if candleSub != nil {
		client.Unsubscribe(candleSub)
	}
	if tradeSub != nil {
		client.Unsubscribe(tradeSub)
	}
	if statsSub != nil {
		client.Unsubscribe(statsSub)
	}
	if obSub != nil {
		client.Unsubscribe(obSub)
	}
	if flatHeatmapSub != nil {
		client.Unsubscribe(flatHeatmapSub)
	}

	fmt.Println("Done.")
}
