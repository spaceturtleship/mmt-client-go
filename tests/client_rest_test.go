package mmt_test

import (
	. "github.com/spaceturtleship/mmt-client-go"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setupTestServer creates a mock HTTP server for testing
func setupTestServer(handler http.HandlerFunc) (*httptest.Server, *RestClient) {
	server := httptest.NewServer(handler)
	config := DefaultRestClientConfig()
	config.RestURL = server.URL
	client := NewRestClient("test-api-key", config)
	return server, client
}

// setupTestServerWithEncoding creates a mock server with specific encoding
func setupTestServerWithEncoding(handler http.HandlerFunc, encoding EncodingType) (*httptest.Server, *RestClient) {
	server := httptest.NewServer(handler)
	config := DefaultRestClientConfig()
	config.RestURL = server.URL
	config.Encoding = encoding
	client := NewRestClient("test-api-key", config)
	return server, client
}

func TestNewRestClient_NilHTTPClient(t *testing.T) {
	t.Parallel()
	config := DefaultRestClientConfig()
	config.HTTPClient = nil

	assert.Panics(t, func() {
		NewRestClient("test-key", config)
	})
}

// Test GetCandles

func TestClient_GetCandles_Success(t *testing.T) {
	t.Parallel()
	expectedResponse := CandlesResponse{
		Data: []Candle{
			{T: 1609459200, O: 100.0, H: 105.0, L: 98.0, C: 102.0, Vb: 1000.0, Vs: 500.0, Tb: 10, Ts: 5},
		},
		Exchange: "binancef",
		Symbol:   "btc/usd",
		Tf:       Timeframe1h,
		From:     1609459200,
		To:       1609462800,
		Points:   1,
	}

	server, client := setupTestServer(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "test-api-key", r.Header.Get("X-API-Key"))
		assert.Equal(t, "application/cbor", r.Header.Get("Accept"))
		assert.Equal(t, "mmt-client-go", r.Header.Get("User-Agent"))
		assert.Equal(t, "/candles", r.URL.Path)
		assert.Equal(t, "binancef", r.URL.Query().Get("exchange"))
		assert.Equal(t, "btc/usd", r.URL.Query().Get("symbol"))
		assert.Equal(t, "1h", r.URL.Query().Get("tf"))
		assert.Equal(t, "1609459200", r.URL.Query().Get("from"))
		assert.Equal(t, "1609462800", r.URL.Query().Get("to"))

		w.Header().Set("Content-Type", "application/cbor")
		data, _ := cbor.Marshal(expectedResponse)
		w.Write(data)
	})
	defer server.Close()

	ctx := context.Background()
	resp, err := client.GetCandles(ctx, "binancef", "btc/usd", Timeframe1h, 1609459200, 1609462800)

	require.NoError(t, err)
	assert.Equal(t, expectedResponse.Exchange, resp.Exchange)
	assert.Equal(t, expectedResponse.Symbol, resp.Symbol)
	assert.Len(t, resp.Data, 1)
	assert.Equal(t, expectedResponse.Data[0].O, resp.Data[0].O)
}

// Test GetOrderbook

func TestClient_GetOrderbook_Success(t *testing.T) {
	t.Parallel()
	expectedResponse := OrderbookResponse{
		T:        1609459200000,
		A:        []OrderbookLevel{{50001.0, 1.5}, {50002.0, 2.0}},
		B:        []OrderbookLevel{{49999.0, 1.0}, {49998.0, 2.5}},
		Lp:       50000.0,
		Snapshot: true,
		Seq:      12345,
	}

	server, client := setupTestServer(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/orderbook", r.URL.Path)
		assert.Equal(t, "binancef", r.URL.Query().Get("exchange"))
		assert.Equal(t, "btc/usd", r.URL.Query().Get("symbol"))
		assert.Equal(t, "100", r.URL.Query().Get("levels"))
		w.Header().Set("Content-Type", "application/cbor")
		data, _ := cbor.Marshal(expectedResponse)
		w.Write(data)
	})
	defer server.Close()

	ctx := context.Background()
	resp, err := client.GetOrderbook(ctx, "binancef", "btc/usd", WithLevels(OrderbookLevels100))

	require.NoError(t, err)
	assert.Equal(t, expectedResponse.Lp, resp.Lp)
	assert.Len(t, resp.A, 2)
	assert.Len(t, resp.B, 2)
}

func TestClient_GetMarkets_Success(t *testing.T) {
	t.Parallel()
	expectedResponse := MarketsResponse{
		Exchanges: []Exchange{
			{
				ID: "binancef",
				Symbols: []Symbol{
					{Symbol: "btc/usd", ExchangeTicker: "BTCUSDT", Base: "BTC", Quote: "USDT"},
				},
			},
		},
		Tier: TierInfo{
			Name:           "standard",
			MaxHistoryDays: 30,
		},
	}

	server, client := setupTestServer(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/markets", r.URL.Path)
		w.Header().Set("Content-Type", "application/cbor")
		data, _ := cbor.Marshal(expectedResponse)
		w.Write(data)
	})
	defer server.Close()

	ctx := context.Background()
	resp, err := client.GetMarkets(ctx)

	require.NoError(t, err)
	assert.Len(t, resp.Exchanges, 1)
	assert.Equal(t, expectedResponse.Tier, resp.Tier)
}

func TestClient_JSONEncoding(t *testing.T) {
	t.Parallel()
	expectedResponse := CandlesResponse{
		Data: []Candle{
			{T: 1609459200, O: 100.0, H: 105.0, L: 98.0, C: 102.0, Vb: 1000.0, Vs: 500.0, Tb: 10, Ts: 5},
		},
		Exchange: "binancef",
		Symbol:   "btc/usd",
		Tf:       Timeframe1h,
		From:     1609459200,
		To:       1609462800,
		Points:   1,
	}

	server, client := setupTestServerWithEncoding(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "application/json", r.Header.Get("Accept"))
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(expectedResponse)
	}, EncodingJSON)
	defer server.Close()

	ctx := context.Background()
	resp, err := client.GetCandles(ctx, "binancef", "btc/usd", Timeframe1h, 1609459200, 1609462800)

	require.NoError(t, err)
	assert.Equal(t, expectedResponse.Exchange, resp.Exchange)
}

// Test Error Handling

func TestClient_HTTPErrorResponses(t *testing.T) {
	testCases := []struct {
		name       string
		statusCode int
		errorCode  string
		message    string
	}{
		{"BadRequest", http.StatusBadRequest, "INVALID_PARAMS", "Invalid request parameters"},
		{"Unauthorized", http.StatusUnauthorized, "INVALID_API_KEY", "Invalid API key"},
		{"Forbidden", http.StatusForbidden, "TIER_RESTRICTED", "Feature not available on your tier"},
		{"NotFound", http.StatusNotFound, "INVALID_SYMBOL", "Symbol not found"},
		{"RateLimited", http.StatusTooManyRequests, "RATE_LIMITED", "Rate limit exceeded"},
		{"ServerError", http.StatusInternalServerError, "INTERNAL_ERROR", "Internal server error"},
		{"ServiceUnavailable", http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "Service temporarily unavailable"},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server, client := setupTestServer(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.statusCode)
				json.NewEncoder(w).Encode(ErrorResponse{
					Error: ErrorDetail{
						Code:    tc.errorCode,
						Message: tc.message,
					},
				})
			})
			defer server.Close()

			ctx := context.Background()
			_, err := client.GetMarkets(ctx)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tc.errorCode)
		})
	}
}

func TestClient_NetworkError(t *testing.T) {
	// Create a server and close it immediately to simulate network error
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	server.Close()

	config := DefaultRestClientConfig()
	config.RestURL = server.URL
	client := NewRestClient("test-api-key", config)

	ctx := context.Background()
	_, err := client.GetMarkets(ctx)
	require.Error(t, err)
}

func TestClient_ContextCancellation(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow test in short mode")
	}
	server, client := setupTestServer(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	})
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Millisecond)
	defer cancel()

	_, err := client.GetMarkets(ctx)
	require.Error(t, err)
}

// Test Retry-After header parsing
func TestClient_RetryAfterHeader(t *testing.T) {
	testCases := []struct {
		name         string
		retryAfter   string
		expectedDur  time.Duration
		expectedCode ErrorCode
	}{
		{
			name:         "seconds",
			retryAfter:   "5",
			expectedDur:  5 * time.Second,
			expectedCode: ErrCodeRateLimited,
		},
		{
			name:         "http_date",
			retryAfter:   time.Now().UTC().Add(10 * time.Second).Format("Mon, 02 Jan 2006 15:04:05 GMT"),
			expectedDur:  10 * time.Second,
			expectedCode: ErrCodeRateLimited,
		},
		{
			name:         "service_unavailable",
			retryAfter:   "30",
			expectedDur:  30 * time.Second,
			expectedCode: ErrCodeServiceUnavailable,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Retry-After", tc.retryAfter)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				json.NewEncoder(w).Encode(ErrorResponse{
					Error: ErrorDetail{
						Code:    string(tc.expectedCode),
						Message: "Rate limit exceeded",
					},
				})
			}))
			defer server.Close()

			// Disable retries so we get the error immediately
			config := DefaultRestClientConfig()
			config.RestURL = server.URL
			config.MaxRetries = 0
			client := NewRestClient("test-api-key", config)

			ctx := context.Background()
			_, err := client.GetMarkets(ctx)
			require.Error(t, err)

			mmtErr, ok := err.(MMTError)
			if !ok {
				t.Fatalf("expected MMTError, got %T", err)
			}

			// Allow small tolerance for HTTP date parsing (clock skew)
			actualDur := mmtErr.RetryAfter()
			diff := actualDur - tc.expectedDur
			if diff < 0 {
				diff = -diff
			}
			if diff > 2*time.Second {
				t.Errorf("expected RetryAfter ~%v, got %v", tc.expectedDur, actualDur)
			}
		})
	}
}
