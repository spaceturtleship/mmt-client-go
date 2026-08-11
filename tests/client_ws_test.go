package mmt_test

import (
	. "github.com/spaceturtleship/mmt-client-go"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/gorilla/websocket"
)

// generateMockServerID generates a server-format subscription ID for tests
func generateMockServerID(channel WSChannel, exchange string, symbol string, tf Timeframe, bucket int) string {
	tfSeconds := map[string]int{
		"1s": 1, "5s": 5, "15s": 15, "30s": 30,
		"1m": 60, "5m": 300, "15m": 900, "30m": 1800,
		"1h": 3600, "4h": 14400, "12h": 43200, "1d": 86400, "1W": 604800,
	}
	tfSec := tfSeconds[string(tf)]
	if channel == "vd" {
		return fmt.Sprintf("vd_candles.%s.%s.%d.bg_%d", exchange, symbol, tfSec, bucket)
	}
	if channel == "oi" {
		return fmt.Sprintf("oi_candles.%s.%s.%d", exchange, symbol, tfSec)
	}
	if channel == "candles" {
		return fmt.Sprintf("candles.%s.%s.%d", exchange, symbol, tfSec)
	}
	if channel == "stats" {
		return fmt.Sprintf("stats.%s.%s.%d", exchange, symbol, tfSec)
	}
	if channel == "volumes" {
		return fmt.Sprintf("volumes.%s.%s.%d", exchange, symbol, tfSec)
	}
	if channel == "liquidations" {
		return fmt.Sprintf("liquidations.%s.%s", exchange, symbol)
	}
	if channel == "liquidation_heatmap" {
		return fmt.Sprintf("liquidation_heatmap.%s.%s", exchange, symbol)
	}
	if channel == "stop_heatmap" {
		return fmt.Sprintf("stop_heatmap.%s.%s", exchange, symbol)
	}
	if channel == "tp_heatmap" {
		return fmt.Sprintf("tp_heatmap.%s.%s", exchange, symbol)
	}
	if channel == "heatmap_sd" || channel == "heatmap_hd" {
		return fmt.Sprintf("%s.%s.%s", channel, exchange, symbol)
	}
	if channel == "depth" {
		return fmt.Sprintf("depth.%s.%s", exchange, symbol)
	}
	if channel == "trades" {
		return fmt.Sprintf("trades.%s.%s", exchange, symbol)
	}
	return fmt.Sprintf("%s.%s.%s", channel, exchange, symbol)
}

func mockWSServer(t *testing.T) (*httptest.Server, chan []byte, chan []byte, *atomic.Bool) {
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	receivedMessages := make(chan []byte, 100)
	sendMessages := make(chan []byte, 100)
	connected := &atomic.Bool{}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify API key in query parameter
		apiKey := r.URL.Query().Get("api_key")
		if apiKey == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Logf("upgrade error: %v", err)
			return
		}
		defer conn.Close()
		connected.Store(true)
		defer connected.Store(false)

		// Send connected message
		connectedMsg := WSConnectedMessage{
			Type:             WSMessageTypeConnected,
			Tier:             "standard",
			MaxSubscriptions: 15,
			Format:           "json",
		}
		if err := conn.WriteJSON(connectedMsg); err != nil {
			t.Logf("write connected msg error: %v", err)
			return
		}

		// Goroutine to handle outgoing messages
		go func() {
			for msg := range sendMessages {
				if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
					t.Logf("write message error: %v", err)
					return
				}
			}
		}()

		// Read messages
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					t.Logf("read error: %v", err)
				}
				return
			}
			receivedMessages <- data

			// Parse and respond to control messages
			var baseMsg struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal(data, &baseMsg); err == nil {
				switch baseMsg.Type {
				case "subscribe":
					var subMsg SubscribeMessage
					if err := json.Unmarshal(data, &subMsg); err == nil {
						response := WSSubscribedMessage{
							Type:     WSMessageTypeSubscribed,
							ID:       subMsg.ID,
							Channel:  WSChannel(subMsg.Channel),
							Exchange: subMsg.Exchange,
							Symbol:   subMsg.Symbol,
							Tf:       subMsg.Tf,
							Bucket:   subMsg.Bucket,
						}
						responseData, _ := json.Marshal(response)
						sendMessages <- responseData
					}
				case "unsubscribe":
					var unsubMsg UnsubscribeMessage
					if err := json.Unmarshal(data, &unsubMsg); err == nil {
						response := WSUnsubscribedMessage{
							Type:     WSMessageTypeUnsubscribed,
							Channel:  WSChannel(unsubMsg.Channel),
							Exchange: unsubMsg.Exchange,
							Symbol:   unsubMsg.Symbol,
							Tf:       unsubMsg.Tf,
						}
						responseData, _ := json.Marshal(response)
						sendMessages <- responseData
					}
				case "list_subscriptions":
					response := WSSubscriptionsMessage{
						Type:          WSMessageTypeSubscriptions,
						Count:         0,
						Max:           100,
						Subscriptions: []Subscription{},
					}
					responseData, _ := json.Marshal(response)
					sendMessages <- responseData
				}
			}
		}
	}))

	return server, receivedMessages, sendMessages, connected
}

// mockWSServerWithCBOR creates a test WebSocket server using CBOR encoding
func mockWSServerWithCBOR(t *testing.T) (*httptest.Server, chan []byte, chan []byte, *atomic.Bool) {
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	receivedMessages := make(chan []byte, 100)
	sendMessages := make(chan []byte, 100)
	connected := &atomic.Bool{}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify API key in query parameter
		apiKey := r.URL.Query().Get("api_key")
		if apiKey == "" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Logf("upgrade error: %v", err)
			return
		}
		defer conn.Close()
		connected.Store(true)
		defer connected.Store(false)

		// Send connected message
		connectedMsg := WSConnectedMessage{
			Type:             WSMessageTypeConnected,
			Tier:             "standard",
			MaxSubscriptions: 15,
			Format:           "cbor",
		}
		data, _ := cbor.Marshal(connectedMsg)
		if err := conn.WriteMessage(websocket.BinaryMessage, data); err != nil {
			t.Logf("write connected msg error: %v", err)
			return
		}

		// Goroutine to handle outgoing messages
		go func() {
			for msg := range sendMessages {
				if err := conn.WriteMessage(websocket.BinaryMessage, msg); err != nil {
					t.Logf("write message error: %v", err)
					return
				}
			}
		}()

		// Read messages
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseAbnormalClosure) {
					t.Logf("read error: %v", err)
				}
				return
			}
			receivedMessages <- data

			// MMT API sends control messages as JSON even when CBOR encoding is enabled
			// Try JSON first, then fall back to CBOR
			var baseMsgJSON struct {
				Type string `json:"type"`
			}
			var baseMsgCBOR struct {
				Type string `cbor:"type"`
			}

			if err := json.Unmarshal(data, &baseMsgJSON); err == nil && baseMsgJSON.Type != "" {
				switch baseMsgJSON.Type {
				case "subscribe":
					var subMsg SubscribeMessage
					if err := json.Unmarshal(data, &subMsg); err == nil {
						response := WSSubscribedMessage{
							Type:     WSMessageTypeSubscribed,
							ID:       subMsg.ID,
							Channel:  WSChannel(subMsg.Channel),
							Exchange: subMsg.Exchange,
							Symbol:   subMsg.Symbol,
							Tf:       subMsg.Tf,
							Bucket:   subMsg.Bucket,
						}
						responseData, _ := cbor.Marshal(response)
						sendMessages <- responseData
					}
				case "unsubscribe":
					var unsubMsg UnsubscribeMessage
					if err := json.Unmarshal(data, &unsubMsg); err == nil {
						response := WSUnsubscribedMessage{
							Type:     WSMessageTypeUnsubscribed,
							Channel:  WSChannel(unsubMsg.Channel),
							Exchange: unsubMsg.Exchange,
							Symbol:   unsubMsg.Symbol,
							Tf:       unsubMsg.Tf,
						}
						responseData, _ := cbor.Marshal(response)
						sendMessages <- responseData
					}
				}
			} else if err := cbor.Unmarshal(data, &baseMsgCBOR); err == nil {
				switch baseMsgCBOR.Type {
				case "subscribe":
					var subMsg SubscribeMessage
					if err := cbor.Unmarshal(data, &subMsg); err == nil {
						response := WSSubscribedMessage{
							Type:     WSMessageTypeSubscribed,
							ID:       subMsg.ID,
							Channel:  WSChannel(subMsg.Channel),
							Exchange: subMsg.Exchange,
							Symbol:   subMsg.Symbol,
							Tf:       subMsg.Tf,
							Bucket:   subMsg.Bucket,
						}
						responseData, _ := cbor.Marshal(response)
						sendMessages <- responseData
					}
				case "unsubscribe":
					var unsubMsg UnsubscribeMessage
					if err := json.Unmarshal(data, &unsubMsg); err == nil {
						response := WSUnsubscribedMessage{
							Type:     WSMessageTypeUnsubscribed,
							Channel:  WSChannel(unsubMsg.Channel),
							Exchange: unsubMsg.Exchange,
							Symbol:   unsubMsg.Symbol,
							Tf:       unsubMsg.Tf,
						}
						responseData, _ := cbor.Marshal(response)
						sendMessages <- responseData
					}
				}
			}
		}
	}))

	return server, receivedMessages, sendMessages, connected
}

// waitForSubscription wraps a handler and returns a channel that receives
// the ActiveSubscription when OnSubscribed fires.
func waitForSubscription(handler SubscriptionHandler) (SubscriptionHandler, chan *ActiveSubscription) {
	subCh := make(chan *ActiveSubscription, 1)
	return SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {
			if h, ok := handler.(SubscriptionCallbacks); ok && h.OnMessageFunc != nil {
				h.OnMessageFunc(msg)
			}
		},
		OnSubscribedFunc: func(sub *ActiveSubscription) {
			subCh <- sub
			if h, ok := handler.(SubscriptionCallbacks); ok && h.OnSubscribedFunc != nil {
				h.OnSubscribedFunc(sub)
			}
		},
		OnUnsubscribedFunc: func(sub *ActiveSubscription) {
			if h, ok := handler.(SubscriptionCallbacks); ok && h.OnUnsubscribedFunc != nil {
				h.OnUnsubscribedFunc(sub)
			}
		},
	}, subCh
}

// Test Connect - successful connection
func TestWSClientConnect(t *testing.T) {
	t.Parallel()
	server, _, _, connected := mockWSServer(t)
	defer server.Close()

	// Convert http:// to ws://
	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if !client.IsConnected() {
		t.Error("expected client to be connected")
	}

	if !connected.Load() {
		t.Error("expected server to report connected")
	}

	// Clean disconnect
	if err := client.Close(); err != nil {
		t.Errorf("expected no error on disconnect, got %v", err)
	}
}

// Test Connect - connection failure (invalid URL)
func TestWSClientConnectFailure(t *testing.T) {
	t.Parallel()
	config := DefaultWSClientConfig()
	config.WsURL = "ws://invalid.url.that.does.not.exist:12345"
	config.Timeout = 100 * time.Millisecond

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err == nil {
		t.Error("expected an error for invalid URL")
	}

	if client.IsConnected() {
		t.Error("expected client to not be connected")
	}
}

// Test Subscribe
func TestWSClientSubscribe(t *testing.T) {
	t.Parallel()
	server, _, sendChan, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	// Drain connected message

	messageReceived := make(chan interface{}, 1)
	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {
			messageReceived <- msg
		},
	}

	wrappedHandler, subCh := waitForSubscription(handler)
	err = client.Subscribe(WSChannelCandles, "binancef", "btc/usd", Timeframe1m, wrappedHandler)
	if err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}

	var sub *ActiveSubscription
	select {
	case sub = <-subCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for subscription confirmation")
	}

	if sub == nil {
		t.Fatal("expected subscription to not be nil")
	}

	// sub.ID is empty after OnSubscribed; it gets populated from the first data message
	if sub.ID != "" {
		t.Errorf("expected subscription ID to be empty after OnSubscribed, got %q", sub.ID)
	}

	if sub.Channel != WSChannelCandles {
		t.Errorf("expected channel %q, got %q", WSChannelCandles, sub.Channel)
	}

	if sub.Exchange != "binancef" {
		t.Errorf("expected exchange 'binancef', got %q", sub.Exchange)
	}

	if sub.Symbol != "btc/usd" {
		t.Errorf("expected symbol 'btc/usd', got %q", sub.Symbol)
	}

	if sub.Tf != Timeframe1m {
		t.Errorf("expected timeframe Timeframe1m, got %q", sub.Tf)
	}

	// Send a candle message with server-generated ID
	serverID := generateMockServerID(WSChannelCandles, "binancef", "btc/usd", Timeframe1m, 0)
	candleMsg := WSCandleMessage{
		WSMessageBase: WSMessageBase{
			Type:     WSMessageTypeData,
			Channel:  WSChannelCandles,
			Exchange: "binancef",
			Symbol:   "btc/usd",
			ID:       serverID,
		},
		Tf: Timeframe1m,
		Data: Candle{
			T:  time.Now().Unix(),
			O:  50000,
			H:  51000,
			L:  49000,
			C:  50500,
			Vb: 1000000,
			Vs: 800000,
			Tb: 100,
			Ts: 80,
		},
	}
	data, _ := json.Marshal(candleMsg)
	sendChan <- data

	// Wait for message
	select {
	case msg := <-messageReceived:
		candle, ok := msg.(WSCandleMessage)
		if !ok {
			t.Errorf("expected WSCandleMessage, got %T", msg)
		}
		if candle.Data.O != 50000 {
			t.Errorf("expected open price 50000, got %f", candle.Data.O)
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for message")
	}

	// Now sub.ID should be populated from the data message
	if sub.ID != serverID {
		t.Errorf("expected subscription ID %q after data message, got %q", serverID, sub.ID)
	}
}

// Test Subscribe - already subscribed error
func TestWSClientSubscribeAlreadySubscribed(t *testing.T) {
	t.Parallel()
	server, _, _, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {},
	}

	// First subscribe - wait for confirmation
	wrappedHandler, subCh := waitForSubscription(handler)
	err = client.Subscribe(WSChannelCandles, "binancef", "btc/usd", Timeframe1m, wrappedHandler)
	if err != nil {
		t.Fatalf("first subscribe failed: %v", err)
	}

	var firstSub *ActiveSubscription
	select {
	case firstSub = <-subCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for first subscription confirmation")
	}

	// firstSub.ID is empty after OnSubscribed (server ID learned from data messages)
	_ = firstSub

	// Second subscribe to same channel should error
	err = client.Subscribe(WSChannelCandles, "binancef", "btc/usd", Timeframe1m, handler)
	if err == nil {
		t.Error("expected error for duplicate subscription")
	}

	alreadySubscribedErr, ok := err.(*AlreadySubscribedError)
	if !ok {
		t.Errorf("expected AlreadySubscribedError, got %T", err)
	}

	// ID is empty because the server ID is learned from data messages, not the subscribed response
	if alreadySubscribedErr != nil && alreadySubscribedErr.ID != "" {
		t.Errorf("expected error ID to be empty, got %q", alreadySubscribedErr.ID)
	}
}

// Test Subscribe with unknown channel returns error immediately
func TestWSClientSubscribeUnknownChannel(t *testing.T) {
	t.Parallel()
	server, receivedMsgs, _, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {},
	}

	// Subscribe with unknown channel should return error immediately
	err = client.Subscribe("unknown_channel", "binancef", "btc/usd", Timeframe1m, handler)
	if err == nil {
		t.Fatal("expected error for unknown channel")
	}

	// Verify it's an InvalidParamsError
	invalidParamsErr, ok := err.(*InvalidParamsError)
	if !ok {
		t.Errorf("expected InvalidParamsError, got %T", err)
	}
	if invalidParamsErr != nil && !strings.Contains(invalidParamsErr.Message(), "unknown channel") {
		t.Errorf("expected error message to contain 'unknown channel', got: %v", invalidParamsErr)
	}

	// Verify no message was sent to server
	select {
	case data := <-receivedMsgs:
		var msg struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(data, &msg); err == nil {
			t.Errorf("expected no message sent to server for unknown channel, got: %s", msg.Type)
		}
	default:
		// Good — no message sent
	}
}

// Test Unsubscribe
func TestWSClientUnsubscribe(t *testing.T) {
	t.Parallel()
	server, _, _, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {},
	}

	wrappedHandler, subCh := waitForSubscription(handler)
	err = client.Subscribe(WSChannelCandles, "binancef", "btc/usd", Timeframe1m, wrappedHandler)
	if err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}

	var sub *ActiveSubscription
	select {
	case sub = <-subCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for subscription confirmation")
	}

	if client.GetSubscriptionCount() != 1 {
		t.Errorf("expected 1 subscription, got %d", client.GetSubscriptionCount())
	}

	err = client.Unsubscribe(sub)
	if err != nil {
		t.Errorf("unsubscribe failed: %v", err)
	}

	if client.GetSubscriptionCount() != 0 {
		t.Errorf("expected 0 subscriptions, got %d", client.GetSubscriptionCount())
	}
}

// Test Close cleans up subscriptions and fires OnUnsubscribed
func TestWSClientCloseCleanShutdown(t *testing.T) {
	t.Parallel()
	server, receivedMsgs, _, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	unsubscribedCount := &atomic.Int32{}
	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}

	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {},
		OnUnsubscribedFunc: func(sub *ActiveSubscription) {
			unsubscribedCount.Add(1)
		},
	}

	// Subscribe to 2 channels
	wrappedHandler1, subCh1 := waitForSubscription(handler)
	err = client.Subscribe(WSChannelCandles, "binancef", "btc/usd", Timeframe1m, wrappedHandler1)
	if err != nil {
		t.Fatalf("subscribe 1 failed: %v", err)
	}

	wrappedHandler2, subCh2 := waitForSubscription(handler)
	err = client.Subscribe(WSChannelTrades, "binancef", "btc/usd", Timeframe1m, wrappedHandler2)
	if err != nil {
		t.Fatalf("subscribe 2 failed: %v", err)
	}

	// Wait for both subscriptions to confirm
	select {
	case <-subCh1:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for subscription 1 confirmation")
	}
	select {
	case <-subCh2:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for subscription 2 confirmation")
	}

	if client.GetSubscriptionCount() != 2 {
		t.Fatalf("expected 2 subscriptions before close, got %d", client.GetSubscriptionCount())
	}

	// Close should clean up
	client.Close()

	// Verify OnUnsubscribed fired for both subscriptions
	if unsubscribedCount.Load() != 2 {
		t.Errorf("expected OnUnsubscribed to fire 2 times, got %d", unsubscribedCount.Load())
	}

	// Verify local state is cleared
	if client.GetSubscriptionCount() != 0 {
		t.Errorf("expected 0 subscriptions after close, got %d", client.GetSubscriptionCount())
	}

	// Verify server received unsubscribe messages (best-effort)
	var unsubCount int
drain:
	for {
		select {
		case data := <-receivedMsgs:
			var msg struct {
				Type string `json:"type"`
			}
			if err := json.Unmarshal(data, &msg); err == nil && msg.Type == "unsubscribe" {
				unsubCount++
			}
		default:
			break drain
		}
	}
	// Note: sendUnsubscribes is best-effort; messages may not arrive if
	// writeLoop exits before processing them. The important behavior is
	// that local state is cleared and OnUnsubscribed fires.
	if unsubCount > 2 {
		t.Errorf("expected at most 2 unsubscribe messages, got %d", unsubCount)
	}
}

// Test Unsubscribe - not subscribed error
func TestWSClientUnsubscribeNotSubscribed(t *testing.T) {
	t.Parallel()
	server, _, _, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	err = client.Unsubscribe(&ActiveSubscription{ID: "non-existent-id"})
	if err == nil {
		t.Error("expected error for unsubscribing from non-existent subscription")
	}

	notSubscribedErr, ok := err.(*NotSubscribedError)
	if !ok {
		t.Errorf("expected NotSubscribedError, got %T", err)
	}

	if notSubscribedErr != nil && notSubscribedErr.ID != "non-existent-id" {
		t.Errorf("expected error ID 'non-existent-id', got %q", notSubscribedErr.ID)
	}
}

// Test GetSubscriptions
func TestWSClientGetSubscriptions(t *testing.T) {
	t.Parallel()
	server, _, _, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {},
	}

	// Subscribe to multiple channels and wait for confirmation
	wrappedHandler, subCh1 := waitForSubscription(handler)
	err = client.Subscribe(WSChannelCandles, "binancef", "btc/usd", Timeframe1m, wrappedHandler)
	if err != nil {
		t.Fatalf("subscribe 1 failed: %v", err)
	}
	wrappedHandler, subCh2 := waitForSubscription(handler)
	err = client.Subscribe(WSChannelTrades, "binancef", "btc/usd", "", wrappedHandler)
	if err != nil {
		t.Fatalf("subscribe 2 failed: %v", err)
	}
	wrappedHandler, subCh3 := waitForSubscription(handler)
	err = client.Subscribe(WSChannelStats, "binancef", "btc/usd", "1h", wrappedHandler)
	if err != nil {
		t.Fatalf("subscribe 3 failed: %v", err)
	}

	// Wait for all confirmations
	for i, ch := range []chan *ActiveSubscription{subCh1, subCh2, subCh3} {
		select {
		case <-ch:
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("timeout waiting for subscription %d confirmation", i+1)
		}
	}

	subs := client.GetSubscriptions()
	if len(subs) != 3 {
		t.Errorf("expected 3 subscriptions, got %d", len(subs))
	}

	// Check subscription params (IDs are empty until data messages arrive)
	found := make(map[string]bool)
	for _, sub := range subs {
		key := string(sub.Channel) + ":" + sub.Exchange + ":" + string(sub.Symbol) + ":" + string(sub.Tf)
		found[key] = true
	}

	if !found["candles:binancef:btc/usd:1m"] {
		t.Error("missing candles subscription")
	}
	if !found["trades:binancef:btc/usd:"] {
		t.Error("missing trades subscription")
	}
	if !found["stats:binancef:btc/usd:1h"] {
		t.Error("missing stats subscription")
	}
}

// Test ListSubscriptions
func TestWSClientListSubscriptions(t *testing.T) {
	t.Parallel()
	server, _, _, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	err = client.ListSubscriptions()
	if err != nil {
		t.Errorf("list subscriptions failed: %v", err)
	}
}

// Test ListSubscriptions - not connected
func TestWSClientListSubscriptionsNotConnected(t *testing.T) {
	t.Parallel()
	config := DefaultWSClientConfig()
	client := NewWSClient("test-key", config)

	err := client.ListSubscriptions()
	if err == nil {
		t.Error("expected error when not connected")
	}
}

// Test convenience methods

func TestWSClientHandleTrades(t *testing.T) {
	t.Parallel()
	server, _, sendChan, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	messageReceived := make(chan interface{}, 1)
	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {
			messageReceived <- msg
		},
	}

	wrappedHandler, subCh := waitForSubscription(handler)
	err = client.SubscribeTrades("binancef", "btc/usd", wrappedHandler)
	if err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}

	var sub *ActiveSubscription
	select {
	case sub = <-subCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for subscription confirmation")
	}

	// Send trade message
	tradeMsg := WSTradeMessage{
		WSMessageBase: WSMessageBase{
			Type:     WSMessageTypeData,
			Channel:  WSChannelTrades,
			Exchange: "binancef",
			Symbol:   "btc/usd",
			ID:       sub.ID,
		},
		Data: Trade{
			ID: "trade-1",
			T:  time.Now().UnixMilli(),
			P:  50000,
			Q:  1.5,
			B:  true,
		},
	}
	data, _ := json.Marshal(tradeMsg)
	sendChan <- data

	select {
	case msg := <-messageReceived:
		trade, ok := msg.(WSTradeMessage)
		if !ok {
			t.Errorf("expected WSTradeMessage, got %T", msg)
		}
		if trade.Data.P != 50000 {
			t.Errorf("expected price 50000, got %f", trade.Data.P)
		}
		if !trade.Data.B {
			t.Error("expected B (buyer maker) to be true")
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for trade message")
	}
}

// Test message handling - stats

func TestWSClientHandleErrorMessage(t *testing.T) {
	t.Parallel()
	server, _, sendChan, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	errorReceived := make(chan error, 1)
	config := WSClientConfig{
		WsURL:    wsURL,
		Encoding: EncodingJSON,
		Timeout:  DefaultWSTimeout,

		OnError: func(err error) {
			select {
			case errorReceived <- err:
			default:
			}
		},
	}

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	// Send error message
	errorMsg := WSErrorMessage{
		Type:    WSMessageTypeError,
		Code:    "TEST_ERROR",
		Message: "Test error message",
	}
	data, _ := json.Marshal(errorMsg)
	sendChan <- data

	select {
	case err := <-errorReceived:
		if err == nil {
			t.Error("expected non-nil error")
		}
		if !strings.Contains(err.Error(), "TEST_ERROR") {
			t.Errorf("expected error to contain 'TEST_ERROR', got: %v", err)
		}
		if !strings.Contains(err.Error(), "Test error message") {
			t.Errorf("expected error to contain 'Test error message', got: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for error")
	}
}

// Test readLoop resilience against malformed data
func TestWSClientMalformedDataResilience(t *testing.T) {
	t.Parallel()
	server, _, sendChan, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	errorReceived := make(chan error, 5)
	messageReceived := make(chan interface{}, 1)
	config := WSClientConfig{
		WsURL:    wsURL,
		Encoding: EncodingJSON,
		Timeout:  DefaultWSTimeout,
		OnError: func(err error) {
			select {
			case errorReceived <- err:
			default:
			}
		},
	}

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {
			messageReceived <- msg
		},
	}

	wrappedHandler, subCh := waitForSubscription(handler)
	err = client.SubscribeTrades("binancef", "btc/usd", wrappedHandler)
	if err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}

	select {
	case <-subCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for subscription confirmation")
	}

	// Send malformed JSON that can't be decoded
	sendChan <- []byte(`{invalid json`)

	// Wait for decode error
	var decodeErr error
	select {
	case decodeErr = <-errorReceived:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for decode error")
	}
	if decodeErr == nil {
		t.Error("expected non-nil decode error")
	}

	// Send valid trade message — connection should still work
	tradeMsg := WSTradeMessage{
		WSMessageBase: WSMessageBase{
			Type:     WSMessageTypeData,
			Channel:  WSChannelTrades,
			Exchange: "binancef",
			Symbol:   "btc/usd",
		},
		Data: Trade{
			ID: "trade-1",
			T:  time.Now().UnixMilli(),
			P:  50000,
			Q:  1.5,
			B:  true,
		},
	}
	data, _ := json.Marshal(tradeMsg)
	sendChan <- data

	// Verify valid message still processed after decode error
	select {
	case msg := <-messageReceived:
		trade, ok := msg.(WSTradeMessage)
		if !ok {
			t.Errorf("expected WSTradeMessage after decode error, got %T", msg)
		}
		if trade.Data.P != 50000 {
			t.Errorf("expected price 50000 after decode error recovery, got %f", trade.Data.P)
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for valid message after decode error — connection may have closed")
	}
}

// Test disconnecting message handling
func TestWSClientHandleDisconnectingMessage(t *testing.T) {
	t.Parallel()
	server, _, sendChan, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	errorReceived := make(chan error, 1)
	config := WSClientConfig{
		WsURL:    wsURL,
		Encoding: EncodingJSON,
		Timeout:  DefaultWSTimeout,

		OnError: func(err error) {
			select {
			case errorReceived <- err:
			default:
			}
		},
	}

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	// Send disconnecting message
	disconnectingMsg := WSDisconnectingMessage{
		Type:   WSMessageTypeDisconnecting,
		Reason: "server_shutdown",
	}
	data, _ := json.Marshal(disconnectingMsg)
	sendChan <- data

	select {
	case err := <-errorReceived:
		if err == nil {
			t.Error("expected non-nil error")
		}
		if !strings.Contains(err.Error(), "server_shutdown") {
			t.Errorf("expected error to contain 'server_shutdown', got: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for error")
	}
}

// Test policy violation close code with auth failure does not reconnect
func TestWSClientPolicyViolationNoReconnect(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow test in short mode")
	}
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	connectCount := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		connectCount.Add(1)

		// Send connected message
		connectedMsg := WSConnectedMessage{
			Type:             WSMessageTypeConnected,
			Tier:             "standard",
			MaxSubscriptions: 15,
			Format:           "json",
		}
		if err := conn.WriteJSON(connectedMsg); err != nil {
			return
		}

		// Close with policy violation containing "invalid api key"
		// This should NOT trigger reconnection
		time.Sleep(50 * time.Millisecond)
		conn.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.ClosePolicyViolation, "invalid api key"),
			time.Now().Add(time.Second))
	}))
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	errorReceived := make(chan error, 5)
	config := WSClientConfig{
		WsURL:                wsURL,
		Encoding:             EncodingJSON,
		Timeout:              100 * time.Millisecond,
		ReconnectDelay:       50 * time.Millisecond,
		MaxReconnectDelay:    50 * time.Millisecond,
		MaxReconnectAttempts: 10,
		OnError: func(err error) {
			select {
			case errorReceived <- err:
			default:
			}
		},
	}

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Connect succeeds initially
	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("expected initial connect to succeed, got: %v", err)
	}

	// Wait for server to close connection + potential reconnect attempts
	time.Sleep(300 * time.Millisecond)

	// Should have connected exactly once (no reconnection for auth failure)
	if connectCount.Load() != 1 {
		t.Errorf("expected 1 connection attempt (no retry for auth failure), got %d", connectCount.Load())
	}

	// Should have received an error about the close
	var closeErr error
	select {
	case closeErr = <-errorReceived:
	case <-time.After(100 * time.Millisecond):
		t.Error("expected OnError to fire with close error")
	}
	if closeErr != nil {
		if !strings.Contains(closeErr.Error(), "invalid api key") {
			t.Errorf("expected error to mention 'invalid api key', got: %v", closeErr)
		}
	}

	client.Close()
}

// Test auto-reconnect
func TestWSClientAutoReconnect(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow test in short mode")
	}
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	connectCount := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Logf("upgrade error: %v", err)
			return
		}
		defer conn.Close()

		connectCount.Add(1)

		// Send connected message
		connectedMsg := WSConnectedMessage{
			Type:             WSMessageTypeConnected,
			Tier:             "standard",
			MaxSubscriptions: 15,
			Format:           "json",
		}
		if err := conn.WriteJSON(connectedMsg); err != nil {
			t.Logf("write connected msg error: %v", err)
			return
		}

		// Close connection after a short delay (simulate disconnect)
		time.Sleep(200 * time.Millisecond)
	}))
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := WSClientConfig{
		WsURL:                wsURL,
		Encoding:             EncodingJSON,
		Timeout:              5 * time.Second,
		ReconnectDelay:       100 * time.Millisecond,
		MaxReconnectDelay:    1 * time.Second,
		MaxReconnectAttempts: 10,
	}

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}

	// Wait for reconnect to happen
	time.Sleep(600 * time.Millisecond)

	// Should have reconnected at least once
	if connectCount.Load() < 2 {
		t.Errorf("expected at least 2 connections (initial + reconnect), got %d", connectCount.Load())
	}

	client.Close()
}

// Test reconnect stops on permanent errors (e.g., invalid API key)
func TestWSClientReconnectPermanentError(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow test in short mode")
	}

	connectCount := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Always reject the WebSocket upgrade with 401 Unauthorized
		w.WriteHeader(http.StatusUnauthorized)
		w.Write([]byte(`{"error":{"code":"INVALID_API_KEY","message":"Invalid API key"}}`))
		connectCount.Add(1)
	}))
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	errorReceived := make(chan error, 10)
	config := WSClientConfig{
		WsURL:                wsURL,
		Encoding:             EncodingJSON,
		Timeout:              100 * time.Millisecond,
		ReconnectDelay:       50 * time.Millisecond,
		MaxReconnectDelay:    50 * time.Millisecond,
		MaxReconnectAttempts: 10,
		OnError: func(err error) {
			select {
			case errorReceived <- err:
			default:
			}
		},
	}

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Connect will fail immediately (401)
	err := client.Connect(ctx)
	if err == nil {
		t.Fatal("expected connect to fail with 401")
	}

	// Verify the error is non-retryable (invalid API key)
	if IsRetryable(err) {
		t.Errorf("expected non-retryable error for invalid API key, got retryable: %v", err)
	}

	// Wait briefly to see if any reconnection attempts happen
	time.Sleep(300 * time.Millisecond)

	// Should have attempted connection exactly once (no retries for permanent errors)
	if connectCount.Load() != 1 {
		t.Errorf("expected 1 connection attempt (no retry for permanent error), got %d", connectCount.Load())
	}

	// OnError should NOT have fired (Connect returns errors directly)
	select {
	case <-errorReceived:
		t.Error("expected OnError NOT to fire for Connect() errors — they are returned directly")
	case <-time.After(100 * time.Millisecond):
		// Good — no OnError for synchronous Connect failures
	}

	client.Close()
}

// Test reconnect gives up after MaxReconnectAttempts
func TestWSClientReconnectMaxAttempts(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow test in short mode")
	}
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	connectCount := &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// After initial connection, always reject with 503
		if connectCount.Load() >= 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			w.Write([]byte(`{"error":{"code":"SERVICE_UNAVAILABLE","message":"Server temporarily unavailable"}}`))
			connectCount.Add(1)
			return
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		connectCount.Add(1)

		// Send connected message
		connectedMsg := WSConnectedMessage{
			Type:             WSMessageTypeConnected,
			Tier:             "standard",
			MaxSubscriptions: 15,
			Format:           "json",
		}
		if err := conn.WriteJSON(connectedMsg); err != nil {
			return
		}

		// Close immediately to trigger reconnect
		time.Sleep(50 * time.Millisecond)
	}))
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	errorReceived := make(chan error, 10)
	config := WSClientConfig{
		WsURL:                wsURL,
		Encoding:             EncodingJSON,
		Timeout:              100 * time.Millisecond,
		ReconnectDelay:       50 * time.Millisecond,
		MaxReconnectDelay:    50 * time.Millisecond,
		MaxReconnectAttempts: 3,
		OnError: func(err error) {
			select {
			case errorReceived <- err:
			default:
			}
		},
	}

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// Initial connect succeeds
	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("expected initial connect to succeed, got: %v", err)
	}

	// Wait for disconnect + all reconnection attempts to complete
	// Disconnect + 3 retries with 50ms delay each = ~200ms total
	time.Sleep(400 * time.Millisecond)

	// Should have attempted: 1 initial + 3 reconnect attempts
	expected := int32(4)
	if connectCount.Load() != expected {
		t.Errorf("expected %d connection attempts (initial + %d retries), got %d", expected, config.MaxReconnectAttempts, connectCount.Load())
	}

	// Should have received final "gave up" error
	var finalErr error
	for {
		select {
		case err := <-errorReceived:
			finalErr = err
		default:
			goto done
		}
	}
done:
	if finalErr == nil {
		t.Error("expected final error after max reconnect attempts exceeded")
	} else {
		// Verify error mentions max attempts
		errStr := finalErr.Error()
		if !strings.Contains(errStr, "reconnection failed") && !strings.Contains(errStr, "3") {
			t.Errorf("expected error to mention reconnection failure and attempt count, got: %v", finalErr)
		}
	}

	client.Close()
}

// Test auto-reconnect with resubscription
func TestWSClientAutoReconnectResubscribe(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow test in short mode")
	}
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	connectCount := &atomic.Int32{}
	subscriptionReceived := make(chan string, 10)
	var subMu sync.Mutex
	subCount := 0

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Logf("upgrade error: %v", err)
			return
		}
		defer conn.Close()

		connectCount.Add(1)

		// Send connected message
		connectedMsg := WSConnectedMessage{
			Type:             WSMessageTypeConnected,
			Tier:             "standard",
			MaxSubscriptions: 15,
			Format:           "json",
		}
		if err := conn.WriteJSON(connectedMsg); err != nil {
			t.Logf("write connected msg error: %v", err)
			return
		}

		// Handle messages
		go func() {
			for {
				_, data, err := conn.ReadMessage()
				if err != nil {
					return
				}
				var msg struct {
					Type string `json:"type"`
					ID   string `json:"id"`
				}
				if err := json.Unmarshal(data, &msg); err == nil && msg.Type == "subscribe" {
					subMu.Lock()
					subCount++
					subMu.Unlock()
					select {
					case subscriptionReceived <- msg.ID:
					default:
					}
				}
			}
		}()

		// Keep connection open briefly then close to trigger reconnect
		time.Sleep(200 * time.Millisecond)
		return
	}))
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := WSClientConfig{
		WsURL:                wsURL,
		Encoding:             EncodingJSON,
		Timeout:              5 * time.Second,
		ReconnectDelay:       100 * time.Millisecond,
		MaxReconnectDelay:    1 * time.Second,
		MaxReconnectAttempts: 10,
	}

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}

	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {},
	}

	// Subscribe before disconnect
	err = client.Subscribe(WSChannelCandles, "binancef", "btc/usd", Timeframe1m, handler)
	if err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}

	// Wait for reconnect to happen and resubscription
	time.Sleep(600 * time.Millisecond)

	// Should have received subscription after reconnect
	subMu.Lock()
	finalCount := subCount
	subMu.Unlock()

	if finalCount < 2 {
		t.Errorf("expected at least 2 subscription messages (initial + reconnect), got %d", finalCount)
	}

	client.Close()
}

// Test CBOR encoding
func TestWSClientCBOREncoding(t *testing.T) {
	t.Parallel()
	server, receivedMsgs, sendMsgs, _ := mockWSServerWithCBOR(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingCBOR

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	messageReceived := make(chan interface{}, 1)
	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {
			messageReceived <- msg
		},
	}

	wrappedHandler, subCh := waitForSubscription(handler)
	err = client.Subscribe(WSChannelCandles, "binancef", "btc/usd", Timeframe1m, wrappedHandler)
	if err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}

	var sub *ActiveSubscription
	select {
	case sub = <-subCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for subscription confirmation")
	}

	// Verify subscribe message was sent as JSON (control messages are always JSON)
	select {
	case data := <-receivedMsgs:
		// Control messages are always JSON, even with CBOR encoding
		var msg struct {
			Type string `json:"type"`
		}
		if err := json.Unmarshal(data, &msg); err != nil {
			t.Errorf("failed to decode JSON message: %v", err)
		}
		if msg.Type != "subscribe" {
			t.Errorf("expected type 'subscribe', got %q", msg.Type)
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for received message")
	}

	// Send CBOR candle message
	candleMsg := WSCandleMessage{
		WSMessageBase: WSMessageBase{
			Type:     WSMessageTypeData,
			Channel:  WSChannelCandles,
			Exchange: "binancef",
			Symbol:   "btc/usd",
			ID:       sub.ID,
		},
		Tf: Timeframe1m,
		Data: Candle{
			T: time.Now().Unix(),
			O: 50000,
			H: 51000,
			L: 49000,
			C: 50500,
		},
	}
	data, _ := cbor.Marshal(candleMsg)
	sendMsgs <- data

	select {
	case msg := <-messageReceived:
		candle, ok := msg.(WSCandleMessage)
		if !ok {
			t.Errorf("expected WSCandleMessage, got %T", msg)
		}
		if candle.Data.O != 50000 {
			t.Errorf("expected open price 50000, got %f", candle.Data.O)
		}
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for CBOR message")
	}
}

// Test OnConnect callback
func TestWSClientOnConnectCallback(t *testing.T) {
	t.Parallel()
	server, _, _, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	connectedCalled := make(chan bool, 1)
	config := WSClientConfig{
		WsURL:    wsURL,
		Encoding: EncodingJSON,
		Timeout:  DefaultWSTimeout,

		OnConnect: func() {
			connectedCalled <- true
		},
	}

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	select {
	case <-connectedCalled:
		// Success
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for OnConnect callback")
	}
}

// Test OnDisconnect callback
func TestWSClientOnDisconnectCallback(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping slow test in short mode")
	}
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}
	disconnectedCalled := make(chan bool, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Logf("upgrade error: %v", err)
			return
		}

		// Send connected message
		connectedMsg := WSConnectedMessage{
			Type:             WSMessageTypeConnected,
			Tier:             "standard",
			MaxSubscriptions: 15,
			Format:           "json",
		}
		if err := conn.WriteJSON(connectedMsg); err != nil {
			t.Logf("write connected msg error: %v", err)
			return
		}

		// Close connection abruptly to trigger OnDisconnect

		conn.Close()
	}))
	defer server.Close()
	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)
	config := WSClientConfig{
		WsURL:    wsURL,
		Encoding: EncodingJSON,
		Timeout:  DefaultWSTimeout,

		OnDisconnect: func() {
			disconnectedCalled <- true
		},
	}

	client := NewWSClient("test-key", config)
	// Connect client
	err := client.Connect(context.Background())
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}

	// Wait for server to close connection
	select {
	case <-disconnectedCalled:
		// Success
	case <-time.After(500 * time.Millisecond):
		t.Error("timeout waiting for OnDisconnect callback")
	}
	client.Close()
}

// Test OnMessage callback fires for incoming messages
func TestWSClientOnMessageCallback(t *testing.T) {
	t.Parallel()
	server, _, sendChan, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	var receivedType WSMessageType
	var receivedChannel WSChannel
	var receivedData []byte
	var receivedMu sync.Mutex

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON
	config.OnMessage = func(msgType WSMessageType, channel WSChannel, data []byte) {
		receivedMu.Lock()
		receivedType = msgType
		receivedChannel = channel
		receivedData = append([]byte(nil), data...)
		receivedMu.Unlock()
	}

	client := NewWSClient("test-key", config)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {},
	}

	wrappedHandler, subCh := waitForSubscription(handler)
	err = client.SubscribeCandles("binancef", "btc/usd", Timeframe1m, wrappedHandler)
	if err != nil {
		t.Fatalf("subscribe failed: %v", err)
	}

	var sub *ActiveSubscription
	select {
	case sub = <-subCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for subscription confirmation")
	}

	// Send a candle message
	candleMsg := WSCandleMessage{
		WSMessageBase: WSMessageBase{
			Type:     WSMessageTypeData,
			Channel:  WSChannelCandles,
			Exchange: "binancef",
			Symbol:   "btc/usd",
			ID:       sub.ID,
		},
		Tf: "1m",
		Data: Candle{
			T:  time.Now().UnixMilli(),
			O:  50000,
			H:  51000,
			L:  49000,
			C:  50500,
			Vb: 50,
			Vs: 50,
			Tb: 10,
			Ts: 10,
		},
	}
	data, _ := json.Marshal(candleMsg)
	sendChan <- data

	// Wait for callback
	select {
	case <-time.After(500 * time.Millisecond):
		// Verify callback fired
		receivedMu.Lock()
		rt := receivedType
		receivedMu.Unlock()
		if rt != WSMessageTypeData {
			t.Fatal("timeout waiting for OnMessage callback")
		}
	}

	receivedMu.Lock()
	defer receivedMu.Unlock()
	if receivedType != WSMessageTypeData {
		t.Errorf("expected type %s, got %s", WSMessageTypeData, receivedType)
	}
	if receivedChannel != WSChannelCandles {
		t.Errorf("expected channel %s, got %s", WSChannelCandles, receivedChannel)
	}
	if len(receivedData) == 0 {
		t.Error("expected non-empty data")
	}
}

// Test subscribe before connect
func TestWSClientSubscribeBeforeConnect(t *testing.T) {
	server, _, _, _ := mockWSServer(t)
	defer server.Close()

	wsURL := strings.Replace(server.URL, "http://", "ws://", 1)

	config := DefaultWSClientConfig()
	config.WsURL = wsURL
	config.Encoding = EncodingJSON

	client := NewWSClient("test-key", config)

	handler := SubscriptionCallbacks{
		OnMessageFunc: func(msg interface{}) {},
	}

	// Subscribe before connecting
	wrappedHandler, subCh := waitForSubscription(handler)
	err := client.Subscribe(WSChannelCandles, "binancef", "btc/usd", "1m", wrappedHandler)
	if err != nil {
		t.Fatalf("subscribe before connect failed: %v", err)
	}

	// Subscription should be pending (not yet active)
	if client.GetSubscriptionCount() != 0 {
		t.Errorf("expected 0 active subscriptions before connect, got %d", client.GetSubscriptionCount())
	}

	// Now connect - should send queued subscription and receive confirmation
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err = client.Connect(ctx)
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer client.Close()

	// Wait for confirmation after connect
	var sub *ActiveSubscription
	select {
	case sub = <-subCh:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("timeout waiting for subscription confirmation")
	}

	if client.GetSubscriptionCount() != 1 {
		t.Errorf("expected 1 subscription, got %d", client.GetSubscriptionCount())
	}

	// Subscription should still be tracked
	subs := client.GetSubscriptions()
	found := false
	for _, s := range subs {
		if s.ID == sub.ID {
			found = true
			break
		}
	}
	if !found {
		t.Error("subscription not found after connect")
	}
}
