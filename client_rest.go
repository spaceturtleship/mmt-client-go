package mmt

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/fxamacker/cbor/v2"
)

const (
	DefaultRestURL               = "https://eu-central-1.mmt.gg/api/v1"
	DefaultRestEncoding          = EncodingCBOR
	DefaultRestTimeout           = 30 * time.Second
	DefaultRestMaxRetries        = 2
	DefaultRestRetryInitialDelay = 500 * time.Millisecond
	DefaultRestMaxDelay          = 5 * time.Second
)

// RestClientConfig configures the MMT API REST client.
// HTTPClient must not be nil — use DefaultRestClientConfig() to get a valid one.
type RestClientConfig struct {
	// RestURL is the API base URL (defaults to the MMT production REST URL)
	RestURL string
	// Encoding is the content encoding (defaults to CBOR)
	Encoding EncodingType
	// HTTPClient is the HTTP client to use (defaults to http.DefaultClient with 30s timeout)
	HTTPClient *http.Client
	// MaxRetries is the maximum number of retries for transient failures (defaults to 2)
	MaxRetries int
	// RetryInitialDelay is the initial delay between retries (defaults to 500ms)
	RetryInitialDelay time.Duration
	// RetryMaxDelay is the maximum delay between retries (defaults to 5s)
	RetryMaxDelay time.Duration
}

func DefaultRestClientConfig() RestClientConfig {
	return RestClientConfig{
		RestURL:           DefaultRestURL,
		HTTPClient:        &http.Client{Timeout: DefaultRestTimeout},
		Encoding:          DefaultRestEncoding,
		MaxRetries:        DefaultRestMaxRetries,
		RetryInitialDelay: DefaultRestRetryInitialDelay,
		RetryMaxDelay:     DefaultRestMaxDelay,
	}
}

// RestClient is the MMT API REST client.
// It is safe for concurrent use.
type RestClient struct {
	config     RestClientConfig
	apiKey     string
	httpClient *http.Client
	baseURL    *url.URL
}

// Config returns the client's configuration.
func (c *RestClient) Config() RestClientConfig { return c.config }

// HTTPClient returns the underlying HTTP client.
func (c *RestClient) HTTPClient() *http.Client { return c.httpClient }

// NewRestClient creates a new REST client with the given API key and configuration.
// Panics if apiKey is empty or the configuration is invalid.
// Use DefaultRestClientConfig() to get a valid default configuration.
func NewRestClient(apiKey string, config RestClientConfig) *RestClient {
	if apiKey == "" {
		panic("apiKey is required")
	}
	if config.HTTPClient == nil {
		panic("HTTPClient is required: use DefaultRestClientConfig() to get a valid configuration")
	}
	baseURL, err := url.Parse(config.RestURL)
	if err != nil {
		panic(fmt.Sprintf("invalid REST URL %q: %v", config.RestURL, err))
	}
	return &RestClient{
		config:     config,
		apiKey:     apiKey,
		httpClient: config.HTTPClient,
		baseURL:    baseURL,
	}
}

// OrderbookOption configures an orderbook request.
type OrderbookOption func(*orderbookParams)

type orderbookParams struct {
	levels OrderbookLevels
}

// WithLevels sets the number of price levels to return.
// Valid values: OrderbookLevels100, OrderbookLevels1000, OrderbookLevels5000.
// Omit this option to use the server default (full orderbook).
func WithLevels(levels OrderbookLevels) OrderbookOption {
	return func(p *orderbookParams) {
		p.levels = levels
	}
}

// GetCandles returns historical OHLCVT candle data for a single exchange.
// This endpoint does not support aggregation — use a single exchange ID.
func (c *RestClient) GetCandles(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*CandlesResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[CandlesResponse](c, ctx, "/candles", params)
}

// GetStats returns market statistics for a single exchange including funding rate,
// liquidations, orderbook depth, and TPS metrics.
func (c *RestClient) GetStats(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*StatsResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[StatsResponse](c, ctx, "/stats", params)
}

// GetAggregatedStats returns aggregated market statistics across multiple exchanges.
// Note: mark price (mp) and funding rate (fr) are 0 for aggregated requests.
func (c *RestClient) GetAggregatedStats(ctx context.Context, exchanges []string, symbol string, timeframe Timeframe, from, to int64) (*StatsResponse, error) {
	params := map[string]string{
		"exchange": strings.Join(exchanges, ":"),
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[StatsResponse](c, ctx, "/stats", params)
}

// GetOI returns historical open interest data as OHLC candles for a single exchange.
func (c *RestClient) GetOI(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*OIResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[OIResponse](c, ctx, "/oi", params)
}

// GetAggregatedOI returns aggregated open interest data across multiple exchanges.
func (c *RestClient) GetAggregatedOI(ctx context.Context, exchanges []string, symbol string, timeframe Timeframe, from, to int64) (*OIResponse, error) {
	params := map[string]string{
		"exchange": strings.Join(exchanges, ":"),
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[OIResponse](c, ctx, "/oi", params)
}

// GetVD returns volume delta (buy minus sell volume) as OHLC candles filtered by
// trade size bucket for a single exchange. The bucket must be 1-11 (see VDBucket constants).
func (c *RestClient) GetVD(ctx context.Context, exchange string, symbol string, timeframe Timeframe, bucket VDBucket, from, to int64) (*VDResponse, error) {
	if !IsValidVDBucket(bucket) {
		return nil, NewInvalidBucketError("invalid volume delta bucket", bucket, []VDBucket{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11})
	}
	return getEndpoint[VDResponse](c, ctx, "/vd", map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"bucket":   strconv.FormatInt(int64(bucket), 10),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	})
}

// GetAggregatedVD returns aggregated volume delta across multiple exchanges filtered by trade size bucket.
func (c *RestClient) GetAggregatedVD(ctx context.Context, exchanges []string, symbol string, timeframe Timeframe, bucket VDBucket, from, to int64) (*VDResponse, error) {
	if !IsValidVDBucket(bucket) {
		return nil, NewInvalidBucketError("invalid volume delta bucket", bucket, []VDBucket{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11})
	}
	return getEndpoint[VDResponse](c, ctx, "/vd", map[string]string{
		"exchange": strings.Join(exchanges, ":"),
		"symbol":   symbol,
		"tf":       string(timeframe),
		"bucket":   strconv.FormatInt(int64(bucket), 10),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	})
}

// GetVolumes returns volume profile data showing buy and sell volumes distributed
// across price levels for a single exchange.
func (c *RestClient) GetVolumes(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*VolumesResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[VolumesResponse](c, ctx, "/volumes", params)
}

// GetAggregatedVolumes returns aggregated volume profile data across multiple exchanges.
func (c *RestClient) GetAggregatedVolumes(ctx context.Context, exchanges []string, symbol string, timeframe Timeframe, from, to int64) (*VolumesResponse, error) {
	params := map[string]string{
		"exchange": strings.Join(exchanges, ":"),
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[VolumesResponse](c, ctx, "/volumes", params)
}

// GetHeatmapSD returns orderbook heatmap data at standard density (wider price grouping)
// for a single exchange. Consider using GetFlatHeatmapSD for new integrations.
func (c *RestClient) GetHeatmapSD(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*HeatmapSDResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[HeatmapSDResponse](c, ctx, "/heatmap_sd", params)
}

// GetAggregatedHeatmapSD returns aggregated standard density heatmap data across multiple exchanges.
func (c *RestClient) GetAggregatedHeatmapSD(ctx context.Context, exchanges []string, symbol string, timeframe Timeframe, from, to int64) (*HeatmapSDResponse, error) {
	params := map[string]string{
		"exchange": strings.Join(exchanges, ":"),
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[HeatmapSDResponse](c, ctx, "/heatmap_sd", params)
}

// GetHeatmapHD returns orderbook heatmap data at high density (finer price grouping)
// for a single exchange. Consider using GetFlatHeatmapHD for new integrations.
func (c *RestClient) GetHeatmapHD(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*HeatmapHDResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[HeatmapHDResponse](c, ctx, "/heatmap_hd", params)
}

// GetAggregatedHeatmapHD returns aggregated high density heatmap data across multiple exchanges.
func (c *RestClient) GetAggregatedHeatmapHD(ctx context.Context, exchanges []string, symbol string, timeframe Timeframe, from, to int64) (*HeatmapHDResponse, error) {
	params := map[string]string{
		"exchange": strings.Join(exchanges, ":"),
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[HeatmapHDResponse](c, ctx, "/heatmap_hd", params)
}

// GetFlatHeatmapSD returns standard density heatmap data in flat format optimized for rendering.
// Recommended for new integrations.
func (c *RestClient) GetFlatHeatmapSD(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*FlatHeatmapSDResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[FlatHeatmapSDResponse](c, ctx, "/flat_heatmap_sd", params)
}

// GetAggregatedFlatHeatmapSD returns aggregated standard density heatmap data in flat format across multiple exchanges.
func (c *RestClient) GetAggregatedFlatHeatmapSD(ctx context.Context, exchanges []string, symbol string, timeframe Timeframe, from, to int64) (*FlatHeatmapSDResponse, error) {
	params := map[string]string{
		"exchange": strings.Join(exchanges, ":"),
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[FlatHeatmapSDResponse](c, ctx, "/flat_heatmap_sd", params)
}

// GetFlatHeatmapHD returns high density heatmap data in flat format optimized for rendering.
// Recommended for new integrations.
func (c *RestClient) GetFlatHeatmapHD(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*FlatHeatmapHDResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[FlatHeatmapHDResponse](c, ctx, "/flat_heatmap_hd", params)
}

// GetAggregatedFlatHeatmapHD returns aggregated high density heatmap data in flat format across multiple exchanges.
func (c *RestClient) GetAggregatedFlatHeatmapHD(ctx context.Context, exchanges []string, symbol string, timeframe Timeframe, from, to int64) (*FlatHeatmapHDResponse, error) {
	params := map[string]string{
		"exchange": strings.Join(exchanges, ":"),
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[FlatHeatmapHDResponse](c, ctx, "/flat_heatmap_hd", params)
}

// GetLiquidationHeatmap returns liquidation heatmap data in flat format.
// Available only for hyperliquid and hyperliquid-xyz. This endpoint does not support aggregation.
func (c *RestClient) GetLiquidationHeatmap(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*LiquidationHeatmapResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[LiquidationHeatmapResponse](c, ctx, "/liquidation_heatmap", params)
}

// GetStopHeatmap returns stop heatmap data in flat format.
// Available only for hyperliquid and hyperliquid-xyz. This endpoint does not support aggregation.
func (c *RestClient) GetStopHeatmap(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*StopHeatmapResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[StopHeatmapResponse](c, ctx, "/stop_heatmap", params)
}

// GetTPHeatmap returns take-profit heatmap data in flat format.
// Available only for hyperliquid and hyperliquid-xyz. This endpoint does not support aggregation.
func (c *RestClient) GetTPHeatmap(ctx context.Context, exchange string, symbol string, timeframe Timeframe, from, to int64) (*TPHeatmapResponse, error) {
	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
		"tf":       string(timeframe),
		"from":     strconv.FormatInt(from, 10),
		"to":       strconv.FormatInt(to, 10),
	}
	return getEndpoint[TPHeatmapResponse](c, ctx, "/tp_heatmap", params)
}

// GetOrderbook returns a real-time orderbook snapshot for a single exchange.
// Omitting WithLevels returns the full orderbook (server default). Use
// WithLevels(OrderbookLevels100) or similar to limit price levels.
func (c *RestClient) GetOrderbook(ctx context.Context, exchange string, symbol string, opts ...OrderbookOption) (*OrderbookResponse, error) {
	p := &orderbookParams{}
	for _, opt := range opts {
		opt(p)
	}

	params := map[string]string{
		"exchange": exchange,
		"symbol":   symbol,
	}
	if p.levels != "" {
		params["levels"] = string(p.levels)
	}

	return getEndpoint[OrderbookResponse](c, ctx, "/orderbook", params)
}

// GetMarkets returns available exchanges, symbols, data streams, bucket group definitions,
// and your API tier information. This endpoint has no rate limit cost.
func (c *RestClient) GetMarkets(ctx context.Context) (*MarketsResponse, error) {
	return getEndpoint[MarketsResponse](c, ctx, "/markets", nil)
}

// GetUsage returns your current rate limit quota status without consuming any weight.
// Use this to monitor quota before making requests.
func (c *RestClient) GetUsage(ctx context.Context) (*UsageResponse, error) {
	return getEndpoint[UsageResponse](c, ctx, "/usage", nil)
}

func buildQuery(params map[string]string) url.Values {
	query := url.Values{}
	for key, value := range params {
		if value != "" {
			query.Set(key, value)
		}
	}
	return query
}

func (c *RestClient) get(ctx context.Context, path string, params map[string]string, result interface{}) error {
	var query url.Values
	if params != nil {
		query = buildQuery(params)
	}
	resp, err := c.doRequest(ctx, http.MethodGet, path, query, nil)
	if err != nil {
		return err
	}
	return c.decodeResponse(resp, result)
}

func getEndpoint[T any](c *RestClient, ctx context.Context, path string, params map[string]string) (*T, error) {
	var result T
	if err := c.get(ctx, path, params, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

// doRequest performs an HTTP request with retry logic for transient failures.
func (c *RestClient) doRequest(ctx context.Context, method, path string, query url.Values, body io.Reader) (*http.Response, error) {
	u := c.baseURL.JoinPath(path)
	if query != nil {
		u.RawQuery = query.Encode()
	}

	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("X-API-Key", c.apiKey)
	req.Header.Set("Accept", c.ContentType())
	req.Header.Set("User-Agent", userAgent())
	if body != nil {
		req.Header.Set("Content-Type", c.ContentType())
	}

	backoff := newBackoff(c.config.RetryInitialDelay, c.config.RetryMaxDelay)
	var lastErr error

	for attempt := 0; attempt <= c.config.MaxRetries; attempt++ {
		if attempt > 0 {
			delay := backoff.Next()
			// If the server told us how long to wait, use that instead.
			var mmtErr MMTError
			if errors.As(lastErr, &mmtErr) && mmtErr.RetryAfter() > 0 {
				delay = mmtErr.RetryAfter()
			}
			t := time.NewTimer(delay)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				return nil, newNetworkError("request aborted", ctx.Err())
			}
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			if resp != nil && resp.Body != nil {
				resp.Body.Close()
			}
			lastErr = newNetworkError("request failed", err)
			if !IsRetryable(lastErr) {
				return nil, lastErr
			}
			continue
		}

		// Success range — return immediately.
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			return resp, nil
		}

		// Error status — parse body, close response, decide whether to retry.
		bodyBytes, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			lastErr = &BaseError{
				code:    ErrCodeReadFailed,
				message: fmt.Sprintf("failed to read error response body (HTTP %d): %v", resp.StatusCode, readErr),
				cause:   readErr,
				details: map[string]interface{}{
					"http_status":    resp.StatusCode,
					"original_error": readErr.Error(),
				},
			}
		} else {
			lastErr = c.parseErrorResponse(resp, bodyBytes)
		}

		if !IsRetryable(lastErr) {
			return nil, lastErr
		}
	}

	return nil, lastErr
}

func (c *RestClient) ContentType() string {
	switch c.config.Encoding {
	case EncodingJSON:
		return "application/json"
	default:
		return "application/cbor"
	}
}

func (c *RestClient) decodeResponse(resp *http.Response, v interface{}) error {
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return newNetworkError("failed to read response body", err)
	}

	contentType := resp.Header.Get("Content-Type")
	if strings.Contains(contentType, "application/json") || c.config.Encoding == EncodingJSON {
		return json.Unmarshal(body, v)
	}

	return cbor.Unmarshal(body, v)
}

func (c *RestClient) parseErrorResponse(resp *http.Response, body []byte) error {
	retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"))

	var errResp ErrorResponse
	contentType := resp.Header.Get("Content-Type")
	if strings.Contains(contentType, "application/json") || c.config.Encoding == EncodingJSON {
		if err := json.Unmarshal(body, &errResp); err != nil {
			return errorFromHTTPStatus(resp.StatusCode, string(body), retryAfter, nil)
		}
	} else {
		if err := cbor.Unmarshal(body, &errResp); err != nil {
			return errorFromHTTPStatus(resp.StatusCode, string(body), retryAfter, nil)
		}
	}

	return ParseError(errResp, retryAfter)
}

// errorFromHTTPStatus creates a typed MMTError from an HTTP status code when
// the response body cannot be parsed. This ensures callers can still use
// errors.As with MMTError even on malformed error responses.
func errorFromHTTPStatus(statusCode int, body string, retryAfter time.Duration, originalErr error) MMTError {
	msg := body
	if msg == "" && originalErr != nil {
		msg = originalErr.Error()
	}
	switch statusCode {
	case http.StatusUnauthorized:
		return NewInvalidAPIKeyError(msg)
	case http.StatusForbidden:
		return &BaseError{
			code:    ErrCodeForbidden,
			message: msg,
			details: map[string]interface{}{"http_status": statusCode},
		}
	case http.StatusNotFound:
		return &BaseError{
			code:    ErrCodeNotFound,
			message: msg,
			details: map[string]interface{}{"http_status": statusCode},
		}
	case http.StatusTooManyRequests:
		return NewRateLimitError(msg, retryAfter, 0, 0, 0, 0)
	case http.StatusBadRequest:
		return NewInvalidParamsError(msg, "")
	case http.StatusServiceUnavailable:
		return NewServiceUnavailableError(msg, retryAfter)
	case http.StatusInternalServerError:
		return NewInternalError(msg, "")
	default:
		if statusCode >= 500 {
			return NewInternalError(msg, "")
		}
		return &BaseError{
			code:    ErrCodeUnexpectedHTTP,
			message: msg,
			cause:   originalErr,
			details: map[string]interface{}{"http_status": statusCode},
		}
	}
}

func parseRetryAfter(header string) time.Duration {
	if header == "" {
		return 0
	}

	if seconds, err := strconv.Atoi(header); err == nil {
		return time.Duration(seconds) * time.Second
	}

	if t, err := http.ParseTime(header); err == nil {
		d := time.Until(t)
		if d < 0 {
			return 0
		}
		return d
	}

	return 0
}

// userAgent returns the User-Agent string for HTTP requests.
// When the library is used as a module dependency, the version is read from
// build info (derived from the git tag). During local development it falls
// back to "mmt-client-go" with no version suffix.
func userAgent() string {
	const name = "mmt-client-go"
	if info, ok := debug.ReadBuildInfo(); ok {
		if v := info.Main.Version; v != "" && v != "(devel)" {
			return name + "/" + v
		}
	}
	return name
}
