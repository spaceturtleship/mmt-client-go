// Package mmt provides a complete Go client for the MMT Market Data API.
// It includes support for all REST endpoints, WebSocket streaming, CBOR encoding,
// rate limit management, and automatic retry with exponential backoff.
package mmt

import (
	"time"
)

// EncodingType represents the content encoding type for WebSocket and REST traffic.
// CBOR is the default — it is more bandwidth-efficient than JSON.
type EncodingType string

const (
	// EncodingCBOR uses CBOR encoding (default, recommended)
	EncodingCBOR EncodingType = "cbor"
	// EncodingJSON uses JSON encoding
	EncodingJSON EncodingType = "json"
)

type Timeframe string

// Timeframes available at the time of writing. If support for new timeframes is added
// to the MMT API, they can be created manually with Timeframe("value").
const (
	Timeframe1s  Timeframe = "1s"
	Timeframe5s  Timeframe = "5s"
	Timeframe10s Timeframe = "10s"
	Timeframe15s Timeframe = "15s"
	Timeframe30s Timeframe = "30s"
	Timeframe1m  Timeframe = "1m"
	Timeframe3m  Timeframe = "3m"
	Timeframe5m  Timeframe = "5m"
	Timeframe15m Timeframe = "15m"
	Timeframe30m Timeframe = "30m"
	Timeframe1h  Timeframe = "1h"
	Timeframe2h  Timeframe = "2h"
	Timeframe4h  Timeframe = "4h"
	Timeframe6h  Timeframe = "6h"
	Timeframe8h  Timeframe = "8h"
	Timeframe12h Timeframe = "12h"
	Timeframe1d  Timeframe = "1d"
	Timeframe3d  Timeframe = "3d"
	Timeframe1W  Timeframe = "1W"
	Timeframe1M  Timeframe = "1M"
)

// Candle represents OHLCVT candle data (returned by candles endpoint/channel)
type Candle struct {
	T  int64   `json:"t" cbor:"t"`   // Timestamp (Unix seconds)
	O  float64 `json:"o" cbor:"o"`   // Open price
	H  float64 `json:"h" cbor:"h"`   // High price
	L  float64 `json:"l" cbor:"l"`   // Low price
	C  float64 `json:"c" cbor:"c"`   // Close price
	Vb float64 `json:"vb" cbor:"vb"` // Buy volume (USD)
	Vs float64 `json:"vs" cbor:"vs"` // Sell volume (USD)
	Tb int64   `json:"tb" cbor:"tb"` // Buy trade count
	Ts int64   `json:"ts" cbor:"ts"` // Sell trade count
}

// Timestamp returns the candle timestamp as time.Time (Unix seconds).
func (c Candle) Timestamp() time.Time {
	return time.Unix(c.T, 0)
}

// OICandle represents OHLC candle for Open Interest (returned by oi endpoint/channel)
type OICandle struct {
	T int64   `json:"t" cbor:"t"` // Timestamp (Unix seconds)
	O float64 `json:"o" cbor:"o"` // Open
	H float64 `json:"h" cbor:"h"` // High
	L float64 `json:"l" cbor:"l"` // Low
	C float64 `json:"c" cbor:"c"` // Close
	N int64   `json:"n" cbor:"n"` // Count (number of samples)
}

// VDCandle represents OHLC candle for Volume Delta (returned by vd endpoint/channel)
// Same structure as OICandle
type VDCandle = OICandle

// Trade represents a real-time trade (returned by trades WebSocket channel)
type Trade struct {
	ID string  `json:"id" cbor:"id"` // Trade ID
	T  int64   `json:"t" cbor:"t"`   // Timestamp (Unix milliseconds)
	P  float64 `json:"p" cbor:"p"`   // Price
	Q  float64 `json:"q" cbor:"q"`   // Quantity (base)
	B  bool    `json:"b" cbor:"b"`   // true = buy side, false = sell side
}

// Timestamp returns the trade timestamp as time.Time (Unix milliseconds).
func (t Trade) Timestamp() time.Time {
	return time.UnixMilli(t.T)
}

// Side returns "buy" if B is true, "sell" otherwise
func (t Trade) Side() string {
	if t.B {
		return "buy"
	}
	return "sell"
}

// Volume represents price-level volume distribution (returned by volumes endpoint/channel)
type Volume struct {
	T  int64     `json:"t" cbor:"t"`   // Timestamp (Unix seconds)
	P  []float64 `json:"p" cbor:"p"`   // Price levels
	B  []float64 `json:"b" cbor:"b"`   // Buy volume at each level
	S  []float64 `json:"s" cbor:"s"`   // Sell volume at each level
	Pg float64   `json:"pg" cbor:"pg"` // Price granularity
}

// Stat represents comprehensive market statistics (returned by stats endpoint/channel)
type Stat struct {
	T   int64     `json:"t" cbor:"t"`     // Timestamp (Unix seconds)
	Mp  float64   `json:"mp" cbor:"mp"`   // Mark price
	Lp  float64   `json:"lp" cbor:"lp"`   // Last price
	Fr  float64   `json:"fr" cbor:"fr"`   // Funding rate
	Lb  float64   `json:"lb" cbor:"lb"`   // Liquidation buy volume
	Ls  float64   `json:"ls" cbor:"ls"`   // Liquidation sell volume
	Tlb int64     `json:"tlb" cbor:"tlb"` // Total liquidation buy count
	Tls int64     `json:"tls" cbor:"tls"` // Total liquidation sell count
	Vb  float64   `json:"vb" cbor:"vb"`   // Buy volume
	Vs  float64   `json:"vs" cbor:"vs"`   // Sell volume
	Tb  int64     `json:"tb" cbor:"tb"`   // Buy trade count
	Ts  int64     `json:"ts" cbor:"ts"`   // Sell trade count
	Sk  []float64 `json:"sk" cbor:"sk"`   // Skew data
	As  []float64 `json:"as" cbor:"as"`   // Ask sizes
	Bs  []float64 `json:"bs" cbor:"bs"`   // Bid sizes
	Mxt int64     `json:"mxt" cbor:"mxt"` // Max TPS in period
	Mnt int64     `json:"mnt" cbor:"mnt"` // Min TPS in period
	Avt float64   `json:"avt" cbor:"avt"` // Average trade size
	It  int64     `json:"it" cbor:"it"`   // Instant TPS
}

// Heatmap represents orderbook heatmap with explicit price array
// (returned by heatmap_sd and heatmap_hd REST endpoints and WebSocket channels)
type Heatmap struct {
	T    int64     `json:"t" cbor:"t"`       // Timestamp (Unix seconds)
	Pg   float64   `json:"pg" cbor:"pg"`     // Price granularity
	P    []float64 `json:"p" cbor:"p"`       // Price levels
	S    []float64 `json:"s" cbor:"s"`       // Sizes at each price level
	Si   int64     `json:"si" cbor:"si"`     // Split index (bids/asks boundary)
	Lp   float64   `json:"lp" cbor:"lp"`     // Last price
	Minp float64   `json:"minp" cbor:"minp"` // Minimum price
	Maxp float64   `json:"maxp" cbor:"maxp"` // Maximum price
	Mins float64   `json:"mins" cbor:"mins"` // Minimum size
	Maxs float64   `json:"maxs" cbor:"maxs"` // Maximum size
}

// FlatHeatmap represents orderbook heatmap with dense size array
// (returned by flat_heatmap_sd, flat_heatmap_hd, stop_heatmap, tp_heatmap,
// and liquidation_heatmap REST endpoints and WebSocket channels)
type FlatHeatmap struct {
	T    int64     `json:"t" cbor:"t"`       // Timestamp (Unix seconds)
	Pg   float64   `json:"pg" cbor:"pg"`     // Price granularity
	S    []float64 `json:"s" cbor:"s"`       // Sizes (ordered from minp to maxp)
	Lp   float64   `json:"lp" cbor:"lp"`     // Last price
	Si   int64     `json:"si" cbor:"si"`     // Split index (bids/asks boundary)
	Minp float64   `json:"minp" cbor:"minp"` // Minimum price
	Maxp float64   `json:"maxp" cbor:"maxp"` // Maximum price
	Mins float64   `json:"mins" cbor:"mins"` // Minimum size
	Maxs float64   `json:"maxs" cbor:"maxs"` // Maximum size
}

// PriceAt returns the price at a given index in the flat heatmap
// Price at index i = minp + (i * pg)
func (fh FlatHeatmap) PriceAt(index int) float64 {
	return fh.Minp + float64(index)*fh.Pg
}

// Liquidation represents a liquidation event
// (returned by liquidations WebSocket channel)
type Liquidation struct {
	T int64   `json:"t" cbor:"t"` // Timestamp (Unix seconds)
	P float64 `json:"p" cbor:"p"` // Liquidation price
	Q float64 `json:"q" cbor:"q"` // Quantity
	S string  `json:"s" cbor:"s"` // Side ("buy" or "sell")
}

// Market represents market overview data (returned by markets WebSocket channel)
type Market struct {
	T    int64   `json:"t" cbor:"t"`       // Timestamp
	P    float64 `json:"p" cbor:"p"`       // Current price
	P24  float64 `json:"p24" cbor:"p24"`   // Price 24h ago
	Pc   float64 `json:"pc" cbor:"pc"`     // Price change (24h %)
	Vb24 float64 `json:"vb24" cbor:"vb24"` // Buy volume (24h)
	Vs24 float64 `json:"vs24" cbor:"vs24"` // Sell volume (24h)
	Tb24 float64 `json:"tb24" cbor:"tb24"` // Buy trades (24h)
	Ts24 float64 `json:"ts24" cbor:"ts24"` // Sell trades (24h)
	Mc   float64 `json:"mc" cbor:"mc"`     // Market cap
	Fdv  float64 `json:"fdv" cbor:"fdv"`   // Fully diluted valuation
	Cs   float64 `json:"cs" cbor:"cs"`     // Circulating supply
	Ts   float64 `json:"ts" cbor:"ts"`     // Total supply
	Ms   float64 `json:"ms" cbor:"ms"`     // Max supply
}

// OrderbookLevel represents a single price level in the orderbook
type OrderbookLevel [2]float64 // [price, size]

// OrderbookLevels represents the number of price levels to request for an orderbook.
// Use the predefined constants: OrderbookLevelsFull, OrderbookLevels100, etc.
type OrderbookLevels string

const (
	OrderbookLevelsFull OrderbookLevels = "full"
	OrderbookLevels100  OrderbookLevels = "100"
	OrderbookLevels1000 OrderbookLevels = "1000"
	OrderbookLevels5000 OrderbookLevels = "5000"
)

// Orderbook represents an orderbook snapshot/update
// (returned by GET /orderbook and orderbook WebSocket channel)
type Orderbook struct {
	T        int64            `json:"t" cbor:"t"`               // Timestamp (Unix milliseconds)
	A        []OrderbookLevel `json:"a" cbor:"a"`               // Asks [price, size] pairs (ascending)
	B        []OrderbookLevel `json:"b" cbor:"b"`               // Bids [price, size] pairs (descending)
	Lp       float64          `json:"lp" cbor:"lp"`             // Last price
	Snapshot bool             `json:"snapshot" cbor:"snapshot"` // Is full snapshot
	Seq      int64            `json:"seq" cbor:"seq"`           // Sequence number
}

// Symbol represents a trading pair on an exchange.
// When calling API methods, ALWAYS use the Symbol field (e.g., "btc/usd"),
// NOT the ExchangeTicker field (e.g., "BTCUSDT").
type Symbol struct {
	// Symbol is the MMT-normalized format REQUIRED for ALL API calls (e.g., "btc/usd", "eth/usd")
	// Use this field when calling GetCandles, GetStats, SubscribeCandles, etc.
	Symbol string `json:"symbol" cbor:"symbol"`

	// ExchangeTicker is the exchange's native format (e.g., "BTCUSDT", "ETHUSDT")
	// This is for reference/display ONLY - DO NOT use for API calls.
	ExchangeTicker  string  `json:"exchange_ticker" cbor:"exchange_ticker"`
	Base            string  `json:"base" cbor:"base"`                         // Base asset (e.g., "BTC")
	Quote           string  `json:"quote" cbor:"quote"`                       // Quote asset (e.g., "USDT")
	NormalisedBase  string  `json:"normalised_base" cbor:"normalised_base"`   // Normalized base (e.g., "btc")
	NormalisedQuote string  `json:"normalised_quote" cbor:"normalised_quote"` // Normalized quote (e.g., "usd")
	TickSize        float64 `json:"tick_size" cbor:"tick_size"`               // Minimum price increment
	StepSize        float64 `json:"step_size" cbor:"step_size"`               // Minimum quantity increment
}

// Exchange represents an exchange with its available symbols
type Exchange struct {
	ID      string   `json:"id" cbor:"id"`           // Exchange ID (e.g., "binancef")
	Symbols []Symbol `json:"symbols" cbor:"symbols"` // Available symbols
}

// StreamInfo represents a data stream with rate limit and availability info
type StreamInfo struct {
	ID             string `json:"id" cbor:"id"`                           // Stream identifier
	Name           string `json:"name" cbor:"name"`                       // Stream display name
	MaxPoints      int64  `json:"max_points" cbor:"max_points"`           // Maximum data points per request (0 = realtime only)
	CostMultiplier int    `json:"cost_multiplier" cbor:"cost_multiplier"` // Rate limit cost multiplier
	Available      bool   `json:"available" cbor:"available"`             // Whether stream is available for your tier
}

// BucketGroupInfo represents a volume delta bucket group definition
type BucketGroupInfo struct {
	ID          int    `json:"id" cbor:"id"`                   // Bucket group ID (1-11)
	Name        string `json:"name" cbor:"name"`               // Short name (e.g., "1K-10K")
	Description string `json:"description" cbor:"description"` // Full description
}

// TierInfo represents API tier limits and quotas
type TierInfo struct {
	Name                 string `json:"name" cbor:"name"`                                         // Tier name (basic, pro)
	MaxHistoryDays       int    `json:"max_history_days" cbor:"max_history_days"`                 // Maximum historical data access in days (0 = unlimited)
	WeightPerMin         int    `json:"weight_per_min,omitempty" cbor:"weight_per_min,omitempty"` // Rate limit weight per minute
	MaxWSConnections     int    `json:"max_ws_connections" cbor:"max_ws_connections"`             // Maximum concurrent WebSocket connections
	MaxSubsPerConnection int    `json:"max_subs_per_connection" cbor:"max_subs_per_connection"`   // Maximum subscriptions per WebSocket connection
	AllowedBuckets       []int  `json:"allowed_buckets" cbor:"allowed_buckets"`                   // VD bucket group IDs available for your tier
}

// MarketsResponse represents the response from GET /markets
type MarketsResponse struct {
	Exchanges    []Exchange        `json:"exchanges" cbor:"exchanges"`         // Available exchanges and symbols
	Streams      []StreamInfo      `json:"streams" cbor:"streams"`             // Available data streams
	BucketGroups []BucketGroupInfo `json:"bucket_groups" cbor:"bucket_groups"` // Volume delta bucket group definitions
	Tier         TierInfo          `json:"tier" cbor:"tier"`                   // Your API key's tier information
}

// UsageResponse represents the response from GET /usage
type UsageResponse struct {
	Limit         int64 `json:"limit" cbor:"limit"`                   // Max weight per minute
	Remaining     int64 `json:"remaining" cbor:"remaining"`           // Remaining weight
	Used          int64 `json:"used" cbor:"used"`                     // Weight consumed
	Reset         int64 `json:"reset" cbor:"reset"`                   // Window reset timestamp
	WindowSeconds int64 `json:"window_seconds" cbor:"window_seconds"` // Window duration
}

// ResetTime returns the reset time as time.Time
func (u UsageResponse) ResetTime() time.Time {
	return time.Unix(u.Reset, 0)
}

// REST Response Types

// CandlesResponse represents the response from GET /candles
type CandlesResponse struct {
	Data     []Candle  `json:"data" cbor:"data"`         // Array of candles
	Exchange string    `json:"exchange" cbor:"exchange"` // Exchange ID
	Symbol   string    `json:"symbol" cbor:"symbol"`     // Trading pair
	Tf       Timeframe `json:"tf" cbor:"tf"`             // Timeframe
	From     int64     `json:"from" cbor:"from"`         // Start timestamp
	To       int64     `json:"to" cbor:"to"`             // End timestamp
	Points   int       `json:"points" cbor:"points"`     // Number of data points
}

// StatsResponse represents the response from GET /stats
type StatsResponse struct {
	Data     []Stat    `json:"data" cbor:"data"`         // Array of stats
	Exchange string    `json:"exchange" cbor:"exchange"` // Exchange ID (or aggregated)
	Symbol   string    `json:"symbol" cbor:"symbol"`     // Trading pair
	Tf       Timeframe `json:"tf" cbor:"tf"`             // Timeframe
	From     int64     `json:"from" cbor:"from"`         // Start timestamp
	To       int64     `json:"to" cbor:"to"`             // End timestamp
	Points   int       `json:"points" cbor:"points"`     // Number of data points
}

// OIResponse represents the response from GET /oi
type OIResponse struct {
	Data     []OICandle `json:"data" cbor:"data"`         // Array of OI candles
	Exchange string     `json:"exchange" cbor:"exchange"` // Exchange ID (or aggregated)
	Symbol   string     `json:"symbol" cbor:"symbol"`     // Trading pair
	Tf       Timeframe  `json:"tf" cbor:"tf"`             // Timeframe
	From     int64      `json:"from" cbor:"from"`         // Start timestamp
	To       int64      `json:"to" cbor:"to"`             // End timestamp
	Points   int        `json:"points" cbor:"points"`     // Number of data points
}

// VDResponse represents the response from GET /vd
type VDResponse struct {
	Data     []VDCandle `json:"data" cbor:"data"`                         // Array of VD candles
	Exchange string     `json:"exchange" cbor:"exchange"`                 // Exchange ID (or aggregated)
	Symbol   string     `json:"symbol" cbor:"symbol"`                     // Trading pair
	Tf       Timeframe  `json:"tf" cbor:"tf"`                             // Timeframe
	From     int64      `json:"from" cbor:"from"`                         // Start timestamp
	To       int64      `json:"to" cbor:"to"`                             // End timestamp
	Points   int        `json:"points" cbor:"points"`                     // Number of data points
	Bucket   VDBucket   `json:"bucket,omitempty" cbor:"bucket,omitempty"` // Bucket group used
}

// VolumesResponse represents the response from GET /volumes
type VolumesResponse struct {
	Data     []Volume  `json:"data" cbor:"data"`         // Array of volume profiles
	Exchange string    `json:"exchange" cbor:"exchange"` // Exchange ID (or aggregated)
	Symbol   string    `json:"symbol" cbor:"symbol"`     // Trading pair
	Tf       Timeframe `json:"tf" cbor:"tf"`             // Timeframe
	From     int64     `json:"from" cbor:"from"`         // Start timestamp
	To       int64     `json:"to" cbor:"to"`             // End timestamp
	Points   int       `json:"points" cbor:"points"`     // Number of data points
}

// HeatmapSDResponse represents the response from GET /heatmap_sd
type HeatmapSDResponse struct {
	Data     []Heatmap `json:"data" cbor:"data"`         // Array of heatmaps (with explicit P price array)
	Exchange string    `json:"exchange" cbor:"exchange"` // Exchange ID (or aggregated)
	Symbol   string    `json:"symbol" cbor:"symbol"`     // Trading pair
	Tf       Timeframe `json:"tf" cbor:"tf"`             // Timeframe
	From     int64     `json:"from" cbor:"from"`         // Start timestamp
	To       int64     `json:"to" cbor:"to"`             // End timestamp
	Points   int       `json:"points" cbor:"points"`     // Number of data points
}

// HeatmapHDResponse represents the response from GET /heatmap_hd
type HeatmapHDResponse = HeatmapSDResponse

// FlatHeatmapSDResponse represents the response from GET /flat_heatmap_sd
type FlatHeatmapSDResponse struct {
	Data     []FlatHeatmap `json:"data" cbor:"data"`         // Array of flat heatmaps (dense S array, no P)
	Exchange string        `json:"exchange" cbor:"exchange"` // Exchange ID (or aggregated)
	Symbol   string        `json:"symbol" cbor:"symbol"`     // Trading pair
	Tf       Timeframe     `json:"tf" cbor:"tf"`             // Timeframe
	From     int64         `json:"from" cbor:"from"`         // Start timestamp
	To       int64         `json:"to" cbor:"to"`             // End timestamp
	Points   int           `json:"points" cbor:"points"`     // Number of data points
}

// FlatHeatmapHDResponse represents the response from GET /flat_heatmap_hd
type FlatHeatmapHDResponse = FlatHeatmapSDResponse

// LiquidationHeatmapResponse represents the response from GET /liquidation_heatmap
type LiquidationHeatmapResponse struct {
	Data     []FlatHeatmap `json:"data" cbor:"data"`         // Array of flat heatmaps
	Exchange string        `json:"exchange" cbor:"exchange"` // Exchange ID
	Symbol   string        `json:"symbol" cbor:"symbol"`     // Trading pair
	Tf       Timeframe     `json:"tf" cbor:"tf"`             // Timeframe
	From     int64         `json:"from" cbor:"from"`         // Start timestamp
	To       int64         `json:"to" cbor:"to"`             // End timestamp
	Points   int           `json:"points" cbor:"points"`     // Number of data points
}

// StopHeatmapResponse represents the response from GET /stop_heatmap
type StopHeatmapResponse = LiquidationHeatmapResponse

// TPHeatmapResponse represents the response from GET /tp_heatmap
type TPHeatmapResponse = LiquidationHeatmapResponse

// OrderbookResponse represents the response from GET /orderbook
type OrderbookResponse = Orderbook

// WebSocket Message Types

// WSMessageType represents the type of WebSocket message
type WSMessageType string

const (
	WSMessageTypeData          WSMessageType = "data"
	WSMessageTypeError         WSMessageType = "error"
	WSMessageTypeConnected     WSMessageType = "connected"
	WSMessageTypeSubscribed    WSMessageType = "subscribed"
	WSMessageTypeUnsubscribed  WSMessageType = "unsubscribed"
	WSMessageTypeSubscriptions WSMessageType = "subscriptions"
	WSMessageTypeDisconnecting WSMessageType = "disconnecting"
)

// WSChannel represents a WebSocket data channel
type WSChannel string

// String returns the string representation of the channel.
func (ch WSChannel) String() string { return string(ch) }

const (
	WSChannelCandles            WSChannel = "candles"
	WSChannelTrades             WSChannel = "trades"
	WSChannelStats              WSChannel = "stats"
	WSChannelOI                 WSChannel = "oi"
	WSChannelVD                 WSChannel = "vd"
	WSChannelVolumes            WSChannel = "volumes"
	WSChannelHeatmapSD          WSChannel = "heatmap_sd"
	WSChannelHeatmapHD          WSChannel = "heatmap_hd"
	WSChannelFlatHeatmapSD      WSChannel = "flat_heatmap_sd"
	WSChannelFlatHeatmapHD      WSChannel = "flat_heatmap_hd"
	WSChannelOrderbook          WSChannel = "depth" // WebSocket channel name is "depth", REST endpoint is /orderbook
	WSChannelMarkets            WSChannel = "markets"
	WSChannelLiquidations       WSChannel = "liquidations"
	WSChannelLiquidationHeatmap WSChannel = "liquidation_heatmap"
	WSChannelStopHeatmap        WSChannel = "stop_heatmap"
	WSChannelTPHeatmap          WSChannel = "tp_heatmap"
)

// WSMessageBase contains the common fields present in every data message.
// It is embedded in all concrete message types (WSCandleMessage, etc.)
// and is also decoded alone for one-shot routing of incoming messages.
type WSMessageBase struct {
	Type     WSMessageType `json:"type" cbor:"type"`
	Channel  WSChannel     `json:"channel" cbor:"channel"`
	Exchange string        `json:"exchange" cbor:"exchange"`
	Symbol   string        `json:"symbol" cbor:"symbol"`
	Tf       Timeframe     `json:"tf,omitempty" cbor:"tf,omitempty"`
	ID       string        `json:"id" cbor:"id"`
	Bucket   VDBucket      `json:"bucket,omitempty" cbor:"bucket,omitempty"`
}

// WSCandleMessage represents a candle data message from WebSocket
type WSCandleMessage struct {
	WSMessageBase
	Tf   Timeframe `json:"tf" cbor:"tf"`
	Data Candle    `json:"data" cbor:"data"`
}

// WSTradeMessage represents a trade data message from WebSocket
type WSTradeMessage struct {
	WSMessageBase
	Data Trade `json:"data" cbor:"data"`
}

// WSStatMessage represents a stat data message from WebSocket
type WSStatMessage struct {
	WSMessageBase
	Tf   Timeframe `json:"tf" cbor:"tf"`
	Data Stat      `json:"data" cbor:"data"`
}

// WSOIMessage represents an OI data message from WebSocket
type WSOIMessage struct {
	WSMessageBase
	Tf   Timeframe `json:"tf" cbor:"tf"`
	Data OICandle  `json:"data" cbor:"data"`
}

// WSVDMessage represents a VD data message from WebSocket
type WSVDMessage struct {
	WSMessageBase
	Tf   Timeframe `json:"tf" cbor:"tf"`
	Data VDCandle  `json:"data" cbor:"data"`
}

// WSVolumesMessage represents a volumes data message from WebSocket
type WSVolumesMessage struct {
	WSMessageBase
	Tf   Timeframe `json:"tf" cbor:"tf"`
	Data Volume    `json:"data" cbor:"data"`
}

// WSHeatmapMessage represents a heatmap data message from WebSocket
type WSHeatmapMessage struct {
	WSMessageBase
	Tf   Timeframe `json:"tf" cbor:"tf"`
	Data Heatmap   `json:"data" cbor:"data"`
}

// WSFlatHeatmapMessage represents a flat heatmap data message from WebSocket
type WSFlatHeatmapMessage struct {
	WSMessageBase
	Tf   Timeframe   `json:"tf" cbor:"tf"`
	Data FlatHeatmap `json:"data" cbor:"data"`
}

// WSOrderbookMessage represents an orderbook data message from WebSocket
type WSOrderbookMessage struct {
	WSMessageBase
	Data Orderbook `json:"data" cbor:"data"`
}

// WSLiquidationMessage represents a liquidation data message from WebSocket
type WSLiquidationMessage struct {
	WSMessageBase
	Data Liquidation `json:"data" cbor:"data"`
}

// WSMarketMessage represents a market data message from WebSocket
type WSMarketMessage struct {
	WSMessageBase
	Data Market `json:"data" cbor:"data"`
}

// WebSocket Control Messages

// WSConnectedMessage represents the connected message from WebSocket
type WSConnectedMessage struct {
	Type             WSMessageType `json:"type" cbor:"type"`                           // "connected"
	Tier             string        `json:"tier" cbor:"tier"`                           // Your tier
	MaxSubscriptions int           `json:"max_subscriptions" cbor:"max_subscriptions"` // Max subscriptions allowed
	Format           string        `json:"format" cbor:"format"`                       // "json" or "cbor"
}

// WSSubscribedMessage represents the subscribed confirmation from WebSocket
type WSSubscribedMessage struct {
	Type     WSMessageType `json:"type" cbor:"type"`                         // "subscribed"
	ID       string        `json:"id" cbor:"id"`                             // Subscription ID
	Channel  WSChannel     `json:"channel" cbor:"channel"`                   // Channel name
	Exchange string        `json:"exchange" cbor:"exchange"`                 // Exchange ID
	Symbol   string        `json:"symbol" cbor:"symbol"`                     // Trading pair
	Tf       Timeframe     `json:"tf,omitempty" cbor:"tf,omitempty"`         // Timeframe
	Bucket   VDBucket      `json:"bucket,omitempty" cbor:"bucket,omitempty"` // Bucket number
}

// WSUnsubscribedMessage represents the unsubscribed confirmation from WebSocket
type WSUnsubscribedMessage struct {
	Type     WSMessageType `json:"type" cbor:"type"`                         // "unsubscribed"
	ID       string        `json:"id" cbor:"id"`                             // Subscription ID
	Channel  WSChannel     `json:"channel" cbor:"channel"`                   // Channel name
	Exchange string        `json:"exchange" cbor:"exchange"`                 // Exchange ID
	Symbol   string        `json:"symbol" cbor:"symbol"`                     // Trading pair
	Tf       Timeframe     `json:"tf,omitempty" cbor:"tf,omitempty"`         // Timeframe
	Bucket   VDBucket      `json:"bucket,omitempty" cbor:"bucket,omitempty"` // Bucket number
}

// WSSubscriptionsMessage represents the subscriptions list from WebSocket
type WSSubscriptionsMessage struct {
	Type          WSMessageType  `json:"type" cbor:"type"`                   // "subscriptions"
	Count         int            `json:"count" cbor:"count"`                 // Current subscription count
	Max           int            `json:"max" cbor:"max"`                     // Max allowed
	Subscriptions []Subscription `json:"subscriptions" cbor:"subscriptions"` // Active subscriptions
}

// WSDisconnectingMessage represents the disconnecting message from WebSocket
type WSDisconnectingMessage struct {
	Type   WSMessageType `json:"type" cbor:"type"`     // "disconnecting"
	Reason string        `json:"reason" cbor:"reason"` // Reason: "backpressure", "timeout", "server_shutdown", "normal"
}

// WSErrorMessage represents an error message from WebSocket
type WSErrorMessage struct {
	Type    WSMessageType          `json:"type" cbor:"type"`                           // "error"
	Code    string                 `json:"code" cbor:"code"`                           // Error code
	Message string                 `json:"message" cbor:"message"`                     // Error message
	ID      string                 `json:"id,omitempty" cbor:"id,omitempty"`           // Subscription UUID (if server includes it)
	Details map[string]interface{} `json:"details,omitempty" cbor:"details,omitempty"` // Additional error details
}

// Subscription represents a WebSocket subscription
type Subscription struct {
	Channel  WSChannel `json:"channel" cbor:"channel"`                   // Channel name
	Exchange string    `json:"exchange" cbor:"exchange"`                 // Exchange ID
	Symbol   string    `json:"symbol" cbor:"symbol"`                     // Trading pair
	Tf       Timeframe `json:"tf,omitempty" cbor:"tf,omitempty"`         // Timeframe (if applicable)
	Bucket   VDBucket  `json:"bucket,omitempty" cbor:"bucket,omitempty"` // Bucket for VD (if applicable)
}

// SubscribeMessage represents a subscribe request to WebSocket.
// Note: control messages are always encoded as JSON regardless of the
// configured encoding. CBOR tags are omitted on all fields because
// the JSON encoder is used for all control messages.
type SubscribeMessage struct {
	Type     string    `json:"type"`             // "subscribe"
	ID       string    `json:"id,omitempty"`     // client-generated UUID for correlation
	Channel  string    `json:"channel"`          // Channel name
	Exchange string    `json:"exchange"`         // Exchange ID
	Symbol   string    `json:"symbol"`           // Trading pair
	Tf       Timeframe `json:"tf,omitempty"`     // Timeframe (if applicable)
	Bucket   VDBucket  `json:"bucket,omitempty"` // Bucket for VD (if applicable)
}

// UnsubscribeMessage represents an unsubscribe request to WebSocket.
// Note: control messages are always encoded as JSON regardless of the
// configured encoding. CBOR tags are omitted on all fields because
// the JSON encoder is used for all control messages.
type UnsubscribeMessage struct {
	Type     string    `json:"type"`             // "unsubscribe"
	Channel  string    `json:"channel"`          // Channel name
	Exchange string    `json:"exchange"`         // Exchange ID
	Symbol   string    `json:"symbol"`           // Trading pair
	Tf       Timeframe `json:"tf,omitempty"`     // Timeframe (if applicable)
	Bucket   VDBucket  `json:"bucket,omitempty"` // Bucket for VD (if applicable)
}

// ListSubscriptionsMessage represents a list subscriptions request to WebSocket
type ListSubscriptionsMessage struct {
	Type string `json:"type" cbor:"type"` // "list_subscriptions"
}

// ErrorResponse represents an error response from REST API
type ErrorResponse struct {
	Error ErrorDetail `json:"error" cbor:"error"`
}

// ErrorDetail represents the error details
type ErrorDetail struct {
	Code    string                 `json:"code" cbor:"code"`
	Message string                 `json:"message" cbor:"message"`
	Details map[string]interface{} `json:"details,omitempty" cbor:"details,omitempty"`
}

// VD Buckets

// VDBucket represents a volume delta bucket group
type VDBucket int

const (
	VDBucketAll        VDBucket = 1  // All trades
	VDBucket1To1K      VDBucket = 2  // $1 - $1,000
	VDBucket1KTo10K    VDBucket = 3  // $1,000 - $10,000
	VDBucket10KTo25K   VDBucket = 4  // $10,000 - $25,000
	VDBucket25KTo50K   VDBucket = 5  // $25,000 - $50,000
	VDBucket50KTo100K  VDBucket = 6  // $50,000 - $100,000
	VDBucket100KTo250K VDBucket = 7  // $100,000 - $250,000
	VDBucket250KTo500K VDBucket = 8  // $250,000 - $500,000
	VDBucket500KTo1M   VDBucket = 9  // $500,000 - $1,000,000
	VDBucket1MTo5M     VDBucket = 10 // $1,000,000 - $5,000,000
	VDBucket5MPlus     VDBucket = 11 // $5,000,000+
)

// VDBucketInfo returns information about a bucket
type VDBucketInfo struct {
	ID          VDBucket
	Name        string
	Description string
}

// VDBucketInfos contains all bucket information
var VDBucketInfos = []VDBucketInfo{
	{VDBucketAll, "all", "All trades"},
	{VDBucket1To1K, "1-1K", "$1 - $1,000"},
	{VDBucket1KTo10K, "1K-10K", "$1,000 - $10,000"},
	{VDBucket10KTo25K, "10K-25K", "$10,000 - $25,000"},
	{VDBucket25KTo50K, "25K-50K", "$25,000 - $50,000"},
	{VDBucket50KTo100K, "50K-100K", "$50,000 - $100,000"},
	{VDBucket100KTo250K, "100K-250K", "$100,000 - $250,000"},
	{VDBucket250KTo500K, "250K-500K", "$250,000 - $500,000"},
	{VDBucket500KTo1M, "500K-1M", "$500,000 - $1,000,000"},
	{VDBucket1MTo5M, "1M-5M", "$1,000,000 - $5,000,000"},
	{VDBucket5MPlus, "5M+", "$5,000,000+"},
}

// IsValidVDBucket checks if a bucket is valid
func IsValidVDBucket(bucket VDBucket) bool {
	return bucket >= 1 && bucket <= 11
}

// GetVDBucketInfo returns information about a bucket
func GetVDBucketInfo(bucket VDBucket) (VDBucketInfo, bool) {
	if !IsValidVDBucket(bucket) {
		return VDBucketInfo{}, false
	}
	return VDBucketInfos[bucket-1], true
}

// ActiveSubscription represents an active subscription with additional metadata.
// The ID is server-assigned and only populated after the first data message arrives.
type ActiveSubscription struct {
	ID        string // server-generated ID (learned from first data message)
	Channel   WSChannel
	Exchange  string
	Symbol    string
	Tf        Timeframe
	Bucket    VDBucket
	CreatedAt time.Time
}
