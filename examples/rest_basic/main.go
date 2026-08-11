package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	mmt "github.com/spaceturtleship/mmt-client-go"
)

// handleMMTError inspects an error and prints rich diagnostic information.
// It returns true if the error is retryable (transient), false if it is
// permanent or nil.
func handleMMTError(op string, err error) bool {
	if err == nil {
		return false
	}

	var mmtErr mmt.MMTError
	if !errors.As(err, &mmtErr) {
		log.Printf("[%s] Unexpected non-MMT error: %v", op, err)
		return false
	}

	code := mmtErr.Code()
	retryable := mmtErr.IsRetryable()

	switch code {
	case mmt.ErrCodeRateLimited:
		log.Printf("[%s] Rate limited! retry_after=%v", op, mmtErr.RetryAfter())
		log.Printf("  -> Consider backing off before the next request")

	case mmt.ErrCodeInvalidAPIKey:
		log.Fatalf("[%s] Invalid API key — permanent failure. Check MMT_API_KEY", op)

	case mmt.ErrCodeInvalidSymbol:
		var symErr *mmt.InvalidSymbolError
		if errors.As(err, &symErr) {
			log.Printf("[%s] Invalid symbol: %s", op, symErr.Symbol)
		} else {
			log.Printf("[%s] Invalid symbol", op)
		}

	case mmt.ErrCodeInvalidExchange:
		var exErr *mmt.InvalidExchangeError
		if errors.As(err, &exErr) {
			log.Printf("[%s] Invalid exchange: %q", op, exErr.Exchange)
			if len(exErr.ValidExchanges) > 0 {
				log.Printf("  -> Valid exchanges: %v", exErr.ValidExchanges)
			}
		} else {
			log.Printf("[%s] Invalid exchange", op)
		}

	case mmt.ErrCodeInvalidTimeframe:
		var tfErr *mmt.InvalidTimeframeError
		if errors.As(err, &tfErr) {
			log.Printf("[%s] Invalid timeframe: %q", op, tfErr.Timeframe)
		} else {
			log.Printf("[%s] Invalid timeframe", op)
		}

	case mmt.ErrCodeInvalidBucket:
		var bktErr *mmt.InvalidBucketError
		if errors.As(err, &bktErr) {
			log.Printf("[%s] Invalid bucket: %d", op, bktErr.Bucket)
			if len(bktErr.ValidBuckets) > 0 {
				log.Printf("  -> Valid buckets: %v", bktErr.ValidBuckets)
			}
		} else {
			log.Printf("[%s] Invalid bucket", op)
		}

	case mmt.ErrCodeTierRestricted:
		var tierErr *mmt.TierRestrictedError
		if errors.As(err, &tierErr) {
			log.Printf("[%s] Tier restricted: max_history_days=%d earliest_allowed=%d",
				op, tierErr.MaxHistoryDays, tierErr.EarliestAllowed)
		} else {
			log.Printf("[%s] Tier restricted: %s", op, mmtErr.Error())
		}

	case mmt.ErrCodeAggNotAllowed:
		log.Printf("[%s] Aggregation not allowed on your tier — upgrade required", op)

	case mmt.ErrCodeMaxPointsExceeded:
		var mpErr *mmt.MaxPointsExceededError
		if errors.As(err, &mpErr) {
			log.Printf("[%s] Max points exceeded: requested=%d max=%d", op, mpErr.Requested, mpErr.Max)
		} else {
			log.Printf("[%s] Max points exceeded", op)
		}

	case mmt.ErrCodeTimeout:
		var toErr *mmt.TimeoutError
		if errors.As(err, &toErr) {
			log.Printf("[%s] Request timeout (id=%s) — retryable", op, toErr.RequestID)
		} else {
			log.Printf("[%s] Request timeout — retryable", op)
		}

	case mmt.ErrCodeInternalError:
		var intErr *mmt.InternalError
		if errors.As(err, &intErr) {
			log.Printf("[%s] Internal server error (id=%s) — retryable", op, intErr.RequestID)
		} else {
			log.Printf("[%s] Internal server error — retryable", op)
		}

	case mmt.ErrCodeServiceUnavailable:
		log.Printf("[%s] Service unavailable — retry after %v", op, mmtErr.RetryAfter())

	default:
		if retryable {
			log.Printf("[%s] Transient error (%s): %s — retry after %v",
				op, code, mmtErr.Error(), mmtErr.RetryAfter())
		} else {
			log.Printf("[%s] MMT error (%s): %s", op, code, mmtErr.Error())
		}
	}

	return retryable
}

func main() {
	apiKey := os.Getenv("MMT_API_KEY")
	if apiKey == "" {
		log.Fatal("MMT_API_KEY environment variable not set. Get your API key at https://mmt.gg")
	}

	// Create a configured REST client with all defaults
	client := mmt.NewRestClient(apiKey, mmt.DefaultRestClientConfig())

	ctx := context.Background()
	now := time.Now().Unix()
	oneHourAgo := now - 3600

	// Example 1: Get candles for a single exchange
	fmt.Println("=== Get Candles ===")
	candlesResp, err := client.GetCandles(ctx, "binance", "btc/usd", mmt.Timeframe1h, oneHourAgo, now)
	if handleMMTError("GetCandles", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Retrieved %d candles\n", len(candlesResp.Data))
		if len(candlesResp.Data) > 0 {
			c := candlesResp.Data[0]
			fmt.Printf("Latest candle: Open=%.2f High=%.2f Low=%.2f Close=%.2f\n",
				c.O, c.H, c.L, c.C)
		}
	}

	// Example 2: Get market stats
	fmt.Println("\n=== Get Stats ===")
	statsResp, err := client.GetStats(ctx, "binance", "btc/usd", mmt.Timeframe1h, oneHourAgo, now)
	if handleMMTError("GetStats", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Stats: %d stat entries\n", len(statsResp.Data))
		if len(statsResp.Data) > 0 {
			s := statsResp.Data[0]
			fmt.Printf("Latest: MarkPrice=%.2f, Volume Buy=%.4f, Volume Sell=%.4f\n",
				s.Mp, s.Vb, s.Vs)
		}
	}

	// Example 3: Get aggregated stats
	fmt.Println("\n=== Get Aggregated Stats ===")
	aggStatsResp, err := client.GetAggregatedStats(ctx, []string{"binance", "coinbase", "kraken"}, "btc/usd", mmt.Timeframe1h, oneHourAgo, now)
	if handleMMTError("GetAggregatedStats", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Aggregated Stats: %d entries\n", len(aggStatsResp.Data))
	}

	// Example 4: Get Open Interest
	fmt.Println("\n=== Get Open Interest ===")
	oiResp, err := client.GetOI(ctx, "binance", "btc/usd", mmt.Timeframe1h, oneHourAgo, now)
	if handleMMTError("GetOI", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Open Interest: %d entries\n", len(oiResp.Data))
		if len(oiResp.Data) > 0 {
			fmt.Printf("Latest OI: Open=%.2f Close=%.2f\n", oiResp.Data[0].O, oiResp.Data[0].C)
		}
	}

	// Example 5: Get Volume Delta (VD)
	fmt.Println("\n=== Get Volume Delta ===")
	vdResp, err := client.GetVD(ctx, "binance", "btc/usd", mmt.Timeframe1h, mmt.VDBucketAll, oneHourAgo, now)
	if handleMMTError("GetVD", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Volume Delta (bucket %d): %d entries\n", vdResp.Bucket, len(vdResp.Data))
	}

	// Example 6: Get Volume Distribution
	fmt.Println("\n=== Get Volume Distribution ===")
	volResp, err := client.GetVolumes(ctx, "binance", "btc/usd", mmt.Timeframe1h, oneHourAgo, now)
	if handleMMTError("GetVolumes", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Volume Distribution: %d entries\n", len(volResp.Data))
	}

	// Example 7: Get Heatmap (Standard Density)
	fmt.Println("\n=== Get Heatmap (SD) ===")
	heatmapResp, err := client.GetHeatmapSD(ctx, "binance", "btc/usd", mmt.Timeframe1h, oneHourAgo, now)
	if handleMMTError("GetHeatmapSD", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Heatmap: %d entries\n", len(heatmapResp.Data))
	}

	// Example 8: Get Liquidation Heatmap (hyperliquid only)
	fmt.Println("\n=== Get Liquidation Heatmap ===")
	liqHeatmapResp, err := client.GetLiquidationHeatmap(ctx, "hyperliquid", "btc/usd", mmt.Timeframe1h, oneHourAgo, now)
	if handleMMTError("GetLiquidationHeatmap", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Liquidation Heatmap: %d entries\n", len(liqHeatmapResp.Data))
	}

	// Example 9: Get Stop Heatmap (hyperliquid only)
	fmt.Println("\n=== Get Stop Heatmap ===")
	stopHeatmapResp, err := client.GetStopHeatmap(ctx, "hyperliquid", "btc/usd", mmt.Timeframe1h, oneHourAgo, now)
	if handleMMTError("GetStopHeatmap", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Stop Heatmap: %d entries\n", len(stopHeatmapResp.Data))
	}

	// Example 10: Get TP Heatmap (hyperliquid only)
	fmt.Println("\n=== Get TP Heatmap ===")
	tpHeatmapResp, err := client.GetTPHeatmap(ctx, "hyperliquid", "btc/usd", mmt.Timeframe1h, oneHourAgo, now)
	if handleMMTError("GetTPHeatmap", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("TP Heatmap: %d entries\n", len(tpHeatmapResp.Data))
	}

	// Example 11: Get Orderbook
	fmt.Println("\n=== Get Orderbook ===")
	obResp, err := client.GetOrderbook(ctx, "binance", "btc/usd", mmt.WithLevels(mmt.OrderbookLevelsFull))
	if handleMMTError("GetOrderbook", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Orderbook: %d bids, %d asks\n", len(obResp.B), len(obResp.A))
		if len(obResp.B) > 0 {
			fmt.Printf("Best bid: Price=%.2f, Size=%.4f\n",
				obResp.B[0][0], obResp.B[0][1])
		}
	}

	// Example 12: Get available markets
	fmt.Println("\n=== Get Markets ===")
	marketsResp, err := client.GetMarkets(ctx)
	if handleMMTError("GetMarkets", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("Available exchanges: %d\n", len(marketsResp.Exchanges))
		if len(marketsResp.Exchanges) > 0 {
			ex := marketsResp.Exchanges[0]
			fmt.Printf("  First exchange: %s (%d symbols)\n", ex.ID, len(ex.Symbols))
		}
	}

	// Example 13: Get API usage
	fmt.Println("\n=== Get Usage ===")
	usageResp, err := client.GetUsage(ctx)
	if handleMMTError("GetUsage", err) {
		fmt.Println("  -> This was retryable; a production app should wait and retry.")
	} else if err == nil {
		fmt.Printf("API Usage: Weight=%d/%d, Remaining=%d\n",
			usageResp.Used, usageResp.Limit, usageResp.Remaining)
	}
}
