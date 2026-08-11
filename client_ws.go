package mmt

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/url"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/gorilla/websocket"
)

const (
	DefaultWSURL                  = "wss://eu-central-1.mmt.gg/api/v1/ws"
	DefaultWSEncoding             = EncodingCBOR
	DefaultWSTimeout              = 10 * time.Second
	DefaultWSReconnectDelay       = 1 * time.Second
	DefaultWSMaxReconnectDelay    = 30 * time.Second
	DefaultWSSubscribeTimeout     = 5 * time.Second
	DefaultWSMaxReconnectAttempts = 10
	defaultSendChanBuffer         = 500              // matches top-tier subscription limit
	defaultMaxMessageSize         = 1024 * 1024      // 1MB safety limit for incoming frames
	defaultReadTimeout            = 60 * time.Second // client-side timeout if no message received
)

// WSClientConfig configures the WebSocket client.
// All callbacks are called from the client's internal goroutines — keep them
// short or spawn your own goroutine for heavy work.
type WSClientConfig struct {
	// WsURL is the WebSocket URL (defaults to DefaultWSURL)
	WsURL string
	// Encoding is the content encoding (defaults to CBOR)
	Encoding EncodingType
	// Timeout is the read/write timeout (defaults to 10s)
	Timeout time.Duration
	// SubscribeTimeout is the timeout for subscribe/unsubscribe operations (defaults to 5s)
	SubscribeTimeout time.Duration
	// ReconnectDelay is the initial reconnect delay (defaults to 1s)
	ReconnectDelay time.Duration
	// MaxReconnectDelay is the maximum reconnect delay (defaults to 30s)
	MaxReconnectDelay time.Duration
	// MaxReconnectAttempts is the maximum number of reconnection attempts after
	// a disconnect. 0 disables auto-reconnection.
	MaxReconnectAttempts int
	// SendChanBuffer is the buffer size for outgoing messages before writeLoop
	// consumes them. Defaults to 500, which matches the top-tier subscription limit.
	SendChanBuffer int
	// OnConnect is called when the connection is established, after stored
	// subscriptions have been automatically resubscribed.
	OnConnect func()
	// OnDisconnect is called when the connection drops unexpectedly.
	// It is NOT called when Close() is invoked explicitly.
	OnDisconnect func()
	// OnError is called on errors. May be invoked concurrently from multiple
	// goroutines.
	OnError func(error)
	// OnMessage is called for every incoming WebSocket message after routing.
	// For data messages, plus subscribed/unsubscribed control messages, channel
	// is populated; for other control messages, it is not.
	OnMessage func(msgType WSMessageType, channel WSChannel, data []byte)
	// OnSubscriptionsListed is called when the server sends a subscriptions list
	// in response to ListSubscriptions or on its own initiative.
	OnSubscriptionsListed func([]Subscription)
}

// DefaultWSClientConfig returns a default WebSocket client configuration
func DefaultWSClientConfig() WSClientConfig {
	return WSClientConfig{
		WsURL:                DefaultWSURL,
		Encoding:             DefaultWSEncoding,
		Timeout:              DefaultWSTimeout,
		SubscribeTimeout:     DefaultWSSubscribeTimeout,
		ReconnectDelay:       DefaultWSReconnectDelay,
		MaxReconnectDelay:    DefaultWSMaxReconnectDelay,
		MaxReconnectAttempts: DefaultWSMaxReconnectAttempts,
		SendChanBuffer:       defaultSendChanBuffer,
	}
}

// SubscriptionHandler handles messages for a subscription
type SubscriptionHandler interface {
	OnMessage(msg interface{})
	OnSubscribed(sub *ActiveSubscription)
	OnUnsubscribed(sub *ActiveSubscription)
}

// SubscriptionCallbacks is a convenience struct that implements SubscriptionHandler
// by calling the provided callback functions. Any nil callback is a no-op.
type SubscriptionCallbacks struct {
	OnMessageFunc      func(msg interface{})
	OnSubscribedFunc   func(sub *ActiveSubscription)
	OnUnsubscribedFunc func(sub *ActiveSubscription)
}

// OnMessage implements SubscriptionHandler. Delegates to OnMessageFunc if set.
func (f SubscriptionCallbacks) OnMessage(msg interface{}) {
	if f.OnMessageFunc != nil {
		f.OnMessageFunc(msg)
	}
}

// OnSubscribed implements SubscriptionHandler. Delegates to OnSubscribedFunc if set.
func (f SubscriptionCallbacks) OnSubscribed(sub *ActiveSubscription) {
	if f.OnSubscribedFunc != nil {
		f.OnSubscribedFunc(sub)
	}
}

// OnUnsubscribed implements SubscriptionHandler. Delegates to OnUnsubscribedFunc if set.
func (f SubscriptionCallbacks) OnUnsubscribed(sub *ActiveSubscription) {
	if f.OnUnsubscribedFunc != nil {
		f.OnUnsubscribedFunc(sub)
	}
}

// SubscribeOption is an optional parameter for Subscribe.
type SubscribeOption func(*subscribeConfig)

type subscribeConfig struct {
	bucket VDBucket
}

// WithBucket sets the volume delta bucket for a subscription.
// Only applies to volume delta (VD) channels.
func WithBucket(bucket VDBucket) SubscribeOption {
	return func(cfg *subscribeConfig) {
		cfg.bucket = bucket
	}
}

// subscriptionState represents the lifecycle state of a subscription
type subscriptionState int

const (
	subscriptionPending subscriptionState = iota
	subscriptionActive
	subscriptionUnsubscribed
	subscriptionError
)

// managedSubscription encapsulates one subscription's entire lifecycle.
type managedSubscription struct {
	active  *ActiveSubscription
	deliver func(*WSClient, []byte, *managedSubscription)
	handler SubscriptionHandler
	state   subscriptionState
	timer   *time.Timer
	mu      sync.Mutex
}

// setState transitions the subscription to a new state. Returns true if the state changed.
func (s *managedSubscription) setState(st subscriptionState) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.state == st {
		return false
	}
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
	s.state = st
	return true
}

// State returns the current subscription state.
func (s *managedSubscription) State() subscriptionState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state
}

// stopTimer stops the pending confirmation timer.
func (s *managedSubscription) stopTimer() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
	}
}

// subKey returns a composite key for a subscription's parameters.
func subKey(channel WSChannel, exchange string, symbol string, tf Timeframe, bucket VDBucket) string {
	return fmt.Sprintf("%s|%s|%s|%s|%d", channel, exchange, symbol, tf, bucket)
}

// WSClient is the MMT API WebSocket client.
// It is safe for concurrent use. After Close(), the client cannot be reused;
// create a new instance instead.
type WSClient struct {
	config WSClientConfig
	apiKey string

	// Connection state
	conn        *websocket.Conn
	connMu      sync.Mutex
	writeMu     sync.Mutex
	isConnected atomic.Bool

	// Subscription state
	subMu sync.RWMutex
	subs  map[string]*managedSubscription // key: composite params
	ids   map[string]*managedSubscription // key: server-assigned ID

	// Control
	ctx     context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
	backoff *backoff

	// Message channels
	sendChan chan interface{}

	// Server-reported connection metadata
	tier    atomic.Value // string
	maxSubs atomic.Int32
	closed  atomic.Bool

	// pendingErrors tracks how many subscription errors have been received while
	// multiple subscriptions were pending. The server does not include identifying
	// fields (channel, exchange, symbol) in control error messages, so we cannot
	// match an error to a specific subscription. Instead, we count errors and
	// suppress an equal number of pending timeouts to avoid spurious timeout noise.
	pendingErrors atomic.Int32
}

// Config returns the WebSocket client configuration.
func (c *WSClient) Config() WSClientConfig { return c.config }

// Tier returns the server-reported tier, or empty string if not yet connected.
func (c *WSClient) Tier() string {
	v, _ := c.tier.Load().(string)
	return v
}

// MaxSubscriptions returns the server-reported subscription limit, or 0 if not yet connected.
func (c *WSClient) MaxSubscriptions() int {
	return int(c.maxSubs.Load())
}

// NewWSClient creates a new WebSocket client with the given API key and configuration.
// Panics if apiKey is empty or the WebSocket URL is invalid.
// Use DefaultWSClientConfig() to get a valid default configuration.
func NewWSClient(apiKey string, config WSClientConfig) *WSClient {
	if apiKey == "" {
		panic("apiKey is required")
	}
	if _, err := url.Parse(config.WsURL); err != nil {
		panic(fmt.Sprintf("invalid WebSocket URL %q: %v", config.WsURL, err))
	}

	ctx, cancel := context.WithCancel(context.Background())

	client := &WSClient{
		config:   config,
		apiKey:   apiKey,
		ctx:      ctx,
		cancel:   cancel,
		sendChan: make(chan interface{}, config.SendChanBuffer),
		backoff:  newBackoff(config.ReconnectDelay, config.MaxReconnectDelay),
		subs:     make(map[string]*managedSubscription),
		ids:      make(map[string]*managedSubscription),
	}

	return client
}

// Connect establishes the WebSocket connection.
// It is safe to call multiple times — returns nil if already connected.
// On success, stored subscriptions are automatically resubscribed.
func (c *WSClient) Connect(ctx context.Context) error {
	if c.closed.Load() {
		return NewNotConnectedError("client is closed")
	}
	if c.isConnected.Load() {
		return nil
	}

	// Wait for any previous goroutines to exit before we recreate shared
	// state (c.ctx, c.conn) that they may be reading. This must happen
	// outside connMu to avoid deadlock with handleDisconnect.
	c.wg.Wait()

	c.connMu.Lock()
	defer c.connMu.Unlock()

	// Double-check in case another goroutine connected while we waited
	if c.isConnected.Load() {
		return nil
	}

	// Recreate context if it was cancelled by a previous disconnect
	if c.ctx.Err() != nil {
		c.ctx, c.cancel = context.WithCancel(context.Background())
	}

	if c.config.WsURL == "" {
		return NewInvalidParamsError("WebSocket URL is empty", "")
	}
	u, err := url.Parse(c.config.WsURL)
	if err != nil {
		return fmt.Errorf("invalid WebSocket URL: %w", err)
	}
	if u.Scheme != "ws" && u.Scheme != "wss" {
		return NewInvalidParamsError("WebSocket URL scheme must be ws or wss", c.config.WsURL)
	}
	if u.Host == "" {
		return NewInvalidParamsError("WebSocket URL must have a host", c.config.WsURL)
	}
	q := u.Query()
	if c.apiKey != "" {
		q.Set("api_key", c.apiKey)
	}
	q.Set("format", string(c.config.Encoding))
	u.RawQuery = q.Encode()
	wsURL := u.String()

	dialer := websocket.Dialer{
		HandshakeTimeout:  c.config.Timeout,
		EnableCompression: true,
	}

	conn, resp, err := dialer.DialContext(ctx, wsURL, nil)
	if err != nil {
		if resp != nil {
			defer resp.Body.Close()

			// Limit body read to 8KB to prevent memory exhaustion from huge error pages
			limited := io.LimitReader(resp.Body, 8192)
			body, readErr := io.ReadAll(limited)

			bodyStr := string(body)
			if readErr != nil && readErr != io.EOF {
				bodyStr = fmt.Sprintf("(error reading response body: %v)", readErr)
			}

			return errorFromHTTPStatus(resp.StatusCode, bodyStr, 0, err)
		}
		return newNetworkError("websocket connection failed", err)
	}

	c.conn = conn
	c.isConnected.Store(true)

	// Limit maximum message size to prevent memory exhaustion from malicious server
	conn.SetReadLimit(defaultMaxMessageSize)

	// Start goroutines
	// Drain any stale messages left over from a previous connection
	// before starting the new writeLoop. Without this, a message sent
	// just before a disconnect sits in the buffer and gets written
	// by the new writeLoop, causing the server to see duplicate
	// subscribes (the stale one plus the ones from resubscribeAll).
	func() {
		for {
			select {
			case <-c.sendChan:
			default:
				return
			}
		}
	}()

	c.wg.Add(2)
	go c.readLoop(conn)
	go c.writeLoop(conn)

	if c.config.OnConnect != nil {
		c.safeCall("OnConnect", c.config.OnConnect)
	}

	c.resubscribeAll()

	// Reset backoff so future disconnects start from the initial delay
	c.backoff.Reset()

	return nil
}

// Close disconnects the WebSocket and releases resources.
// Returns any error from closing the underlying connection.
// After Close, the client cannot be reused.
func (c *WSClient) Close() error {
	c.closed.Store(true)
	wasConnected := c.isConnected.CompareAndSwap(true, false)

	// Best-effort: tell the server to stop sending data for subscriptions
	// that are about to be torn down.
	c.sendUnsubscribes()

	closeErr := c.closeConn()

	// Drain send channel so pending messages don't trigger writes after disconnect
drain:
	for {
		select {
		case <-c.sendChan:
		default:
			break drain
		}
	}

	c.wg.Wait()

	// Clear local subscription state and notify handlers
	subs := c.snapshotSubs()
	c.subMu.Lock()
	c.subs = make(map[string]*managedSubscription)
	c.ids = make(map[string]*managedSubscription)
	c.subMu.Unlock()
	for _, sub := range subs {
		if sub.setState(subscriptionUnsubscribed) {
			c.safeCall("OnUnsubscribed", func() { sub.handler.OnUnsubscribed(sub.active) })
		}
	}

	if wasConnected && c.config.OnDisconnect != nil {
		c.safeCall("OnDisconnect", c.config.OnDisconnect)
	}

	c.backoff.Reset()
	return closeErr
}

// IsConnected returns whether the client is connected
func (c *WSClient) IsConnected() bool {
	return c.isConnected.Load()
}

// Subscribe subscribes to a channel.
// The subscription is stored and automatically resubscribed after reconnection.
// Returns AlreadySubscribedError if the same channel+exchange+symbol+timeframe+bucket
// combination is already active. Use OnSubscribed to know when the server has
// confirmed the subscription.
func (c *WSClient) Subscribe(channel WSChannel, exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler, opts ...SubscribeOption) error {
	if handler == nil {
		return NewInvalidParamsError("handler is nil", "")
	}

	cfg := &subscribeConfig{}
	for _, opt := range opts {
		opt(cfg)
	}

	key := subKey(channel, exchange, symbol, timeframe, cfg.bucket)
	var deliver func(*WSClient, []byte, *managedSubscription)
	switch channel {
	case WSChannelCandles:
		deliver = deliverCandles
	case WSChannelTrades:
		deliver = deliverTrades
	case WSChannelStats:
		deliver = deliverStats
	case WSChannelOI:
		deliver = deliverOI
	case WSChannelVD:
		deliver = deliverVD
	case WSChannelVolumes:
		deliver = deliverVolumes
	case WSChannelHeatmapSD, WSChannelHeatmapHD:
		deliver = deliverHeatmap
	case WSChannelFlatHeatmapSD, WSChannelFlatHeatmapHD,
		WSChannelLiquidationHeatmap, WSChannelStopHeatmap, WSChannelTPHeatmap:
		deliver = deliverFlatHeatmap
	case WSChannelLiquidations:
		deliver = deliverLiquidations
	case WSChannelOrderbook:
		deliver = deliverOrderbook
	case WSChannelMarkets:
		deliver = deliverMarkets
	default:
		return NewInvalidParamsError("unknown channel", string(channel))
	}

	managed := &managedSubscription{
		active: &ActiveSubscription{
			Channel:   channel,
			Exchange:  exchange,
			Symbol:    symbol,
			Tf:        timeframe,
			Bucket:    cfg.bucket,
			CreatedAt: time.Now(),
		},
		deliver: deliver,
		handler: handler,
		state:   subscriptionPending,
	}
	c.startConfirmTimer(managed, fmt.Sprintf("subscription %s %s@%s timeout", channel, symbol, exchange))

	c.subMu.Lock()
	if _, exists := c.subs[key]; exists {
		c.subMu.Unlock()
		return NewAlreadySubscribedError("already subscribed to this channel", "")
	}
	c.subs[key] = managed
	c.subMu.Unlock()

	if c.isConnected.Load() {
		msg := SubscribeMessage{
			Type:     "subscribe",
			Channel:  string(channel),
			Exchange: exchange,
			Symbol:   symbol,
			Tf:       timeframe,
			Bucket:   cfg.bucket,
		}
		select {
		case c.sendChan <- msg:
		case <-c.ctx.Done():
		}
	}

	return nil
}

// Unsubscribe unsubscribes from a channel.
// Returns NotSubscribedError if the subscription is not currently active.
// Calls OnUnsubscribed on the handler before returning.
func (c *WSClient) Unsubscribe(sub *ActiveSubscription) error {
	if sub == nil {
		return NewInvalidParamsError("subscription is nil", "")
	}

	key := subKey(sub.Channel, sub.Exchange, sub.Symbol, sub.Tf, sub.Bucket)
	c.subMu.Lock()
	managed, ok := c.subs[key]
	if ok {
		delete(c.subs, key)
		if managed.active.ID != "" {
			delete(c.ids, managed.active.ID)
		}
	}
	c.subMu.Unlock()
	if !ok {
		return NewNotSubscribedError("not subscribed to this channel", sub.ID)
	}

	managed.setState(subscriptionUnsubscribed)

	if c.isConnected.Load() {
		msg := UnsubscribeMessage{
			Type:     "unsubscribe",
			Channel:  string(sub.Channel),
			Exchange: sub.Exchange,
			Symbol:   string(sub.Symbol),
			Tf:       sub.Tf,
			Bucket:   sub.Bucket,
		}
		select {
		case c.sendChan <- msg:
		case <-c.ctx.Done():
		}
	}

	c.safeCall("OnUnsubscribed", func() { managed.handler.OnUnsubscribed(managed.active) })
	return nil
}

// GetSubscriptions returns all active (server-confirmed) subscriptions.
// Pending subscriptions are not included.
func (c *WSClient) GetSubscriptions() []*ActiveSubscription {
	c.subMu.RLock()
	defer c.subMu.RUnlock()
	subs := make([]*ActiveSubscription, 0, len(c.subs))
	for _, sub := range c.subs {
		if sub.State() == subscriptionActive {
			subs = append(subs, sub.active)
		}
	}
	return subs
}

// GetSubscriptionCount returns the number of active (server-confirmed) subscriptions.
// Pending subscriptions are not included.
func (c *WSClient) GetSubscriptionCount() int {
	return len(c.GetSubscriptions())
}

// ListSubscriptions sends a list_subscriptions message to the server
// This queries the server for current subscriptions (useful for syncing state)
func (c *WSClient) ListSubscriptions() error {
	if !c.isConnected.Load() {
		return NewNotConnectedError("not connected")
	}

	msg := ListSubscriptionsMessage{
		Type: "list_subscriptions",
	}
	select {
	case c.sendChan <- msg:
	case <-c.ctx.Done():
	}
	return nil
}

// decode unmarshals data into T using the client's configured encoding (JSON or CBOR).
func decode[T any](c *WSClient, data []byte) (T, error) {
	var msg T
	if c.config.Encoding == EncodingJSON {
		return msg, json.Unmarshal(data, &msg)
	}
	return msg, cbor.Unmarshal(data, &msg)
}

// decodeAndHandleData unmarshals data into T and delivers it to the subscription's
// OnMessage callback. Decode errors are wrapped with subscription context and routed
// to OnError.
func decodeAndHandleData[T any](c *WSClient, data []byte, sub *managedSubscription) {
	msg, err := decode[T](c, data)
	if err != nil {
		c.handleError(fmt.Errorf("%s %s@%s: %w", sub.active.Channel, sub.active.Symbol, sub.active.Exchange, err))
		return
	}
	c.safeCall("OnMessage", func() { sub.handler.OnMessage(msg) })
}

func deliverCandles(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSCandleMessage](c, data, sub)
}

func deliverTrades(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSTradeMessage](c, data, sub)
}

func deliverStats(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSStatMessage](c, data, sub)
}

func deliverOI(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSOIMessage](c, data, sub)
}

func deliverVD(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSVDMessage](c, data, sub)
}

func deliverVolumes(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSVolumesMessage](c, data, sub)
}

func deliverHeatmap(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSHeatmapMessage](c, data, sub)
}

func deliverFlatHeatmap(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSFlatHeatmapMessage](c, data, sub)
}

func deliverLiquidations(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSLiquidationMessage](c, data, sub)
}

func deliverOrderbook(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSOrderbookMessage](c, data, sub)
}

func deliverMarkets(c *WSClient, data []byte, sub *managedSubscription) {
	decodeAndHandleData[WSMarketMessage](c, data, sub)
}

func (c *WSClient) routeError(msg WSErrorMessage) {
	err := ParseWSError(msg)

	// If there's exactly one pending subscription, attribute the error to it
	// so its timer is stopped and it doesn't produce a spurious timeout later.
	// When multiple subscriptions are pending we can't identify which one failed
	// (the server omits identifying fields from control error messages), so we
	// increment a counter instead and let the timer callback suppress the timeout.
	c.subMu.RLock()
	pendingCount := 0
	var pendingSub *managedSubscription
	for _, sub := range c.subs {
		if sub.State() == subscriptionPending {
			pendingCount++
			pendingSub = sub
			if pendingCount > 1 {
				break
			}
		}
	}
	c.subMu.RUnlock()
	if pendingCount == 1 {
		pendingSub.setState(subscriptionError)
	} else if pendingCount > 1 {
		c.pendingErrors.Add(1)
	}

	c.handleError(err)
}

func (c *WSClient) routeUnsubscribed(msg WSUnsubscribedMessage) {
	key := subKey(msg.Channel, msg.Exchange, msg.Symbol, Timeframe(msg.Tf), msg.Bucket)
	c.subMu.Lock()
	sub, ok := c.subs[key]
	if ok {
		delete(c.subs, key)
		if sub.active.ID != "" {
			delete(c.ids, sub.active.ID)
		}
	}
	c.subMu.Unlock()
	if ok && sub.setState(subscriptionUnsubscribed) {
		c.safeCall("OnUnsubscribed", func() { sub.handler.OnUnsubscribed(sub.active) })
	}
}

// routeData routes an incoming data message to the correct subscription.
// It uses a fast path O(1) lookup by server-assigned ID; on the first message
// (or if ID is missing) it falls back to a composite key lookup and caches
// the ID for future fast-path lookups.
func (c *WSClient) routeData(base WSMessageBase, data []byte) {
	var sub *managedSubscription
	var ok bool

	// Fast path: O(1) lookup by server-assigned ID (avoids subKey computation)
	if base.ID != "" {
		c.subMu.RLock()
		sub, ok = c.ids[base.ID]
		c.subMu.RUnlock()
	}

	// Fallback: composite key lookup for first message or messages without ID
	if !ok {
		key := subKey(base.Channel, base.Exchange, base.Symbol, base.Tf, base.Bucket)
		c.subMu.RLock()
		sub, ok = c.subs[key]
		c.subMu.RUnlock()
		if !ok {
			return
		}
		// Cache the ID for future fast-path lookups
		if base.ID != "" {
			c.subMu.Lock()
			if sub.active.ID == "" {
				sub.active.ID = base.ID
				c.ids[base.ID] = sub
			}
			c.subMu.Unlock()
		}
	}

	// Decode full message based on channel
	sub.deliver(c, data, sub)
}

// Control message dispatchers

func dispatchConnected(c *WSClient, base WSMessageBase, data []byte) {
	msg, err := decode[WSConnectedMessage](c, data)
	if err != nil {
		c.handleError(fmt.Errorf("connected message: %w", err))
		return
	}
	c.tier.Store(msg.Tier)
	c.maxSubs.Store(int32(msg.MaxSubscriptions))
}

func dispatchSubscribed(c *WSClient, base WSMessageBase, data []byte) {
	msg, err := decode[WSSubscribedMessage](c, data)
	if err != nil {
		c.handleError(fmt.Errorf("subscribed message: %w", err))
		return
	}
	key := subKey(msg.Channel, msg.Exchange, msg.Symbol, Timeframe(msg.Tf), msg.Bucket)
	c.subMu.RLock()
	sub, ok := c.subs[key]
	c.subMu.RUnlock()
	if ok && sub.setState(subscriptionActive) {
		c.safeCall("OnSubscribed", func() { sub.handler.OnSubscribed(sub.active) })
	}
}

func dispatchUnsubscribed(c *WSClient, base WSMessageBase, data []byte) {
	msg, err := decode[WSUnsubscribedMessage](c, data)
	if err != nil {
		c.handleError(fmt.Errorf("unsubscribed message: %w", err))
		return
	}
	c.routeUnsubscribed(msg)
}

func dispatchSubscriptions(c *WSClient, base WSMessageBase, data []byte) {
	msg, err := decode[WSSubscriptionsMessage](c, data)
	if err != nil {
		c.handleError(fmt.Errorf("subscriptions message: %w", err))
		return
	}
	if c.config.OnSubscriptionsListed != nil {
		c.safeCall("OnSubscriptionsListed", func() { c.config.OnSubscriptionsListed(msg.Subscriptions) })
	}
}

func dispatchDisconnecting(c *WSClient, base WSMessageBase, data []byte) {
	msg, err := decode[WSDisconnectingMessage](c, data)
	if err != nil {
		c.handleError(fmt.Errorf("disconnecting message: %w", err))
		return
	}
	c.handleError(NewServiceUnavailableError(fmt.Sprintf("server disconnecting: %s", msg.Reason), c.config.ReconnectDelay))
}

func dispatchError(c *WSClient, base WSMessageBase, data []byte) {
	msg, err := decode[WSErrorMessage](c, data)
	if err != nil {
		c.handleError(fmt.Errorf("error message: %w", err))
		return
	}
	c.routeError(msg)
}

func dispatchData(c *WSClient, base WSMessageBase, data []byte) {
	c.routeData(base, data)
}

var wsDispatchers = map[WSMessageType]func(*WSClient, WSMessageBase, []byte){
	WSMessageTypeConnected:     dispatchConnected,
	WSMessageTypeSubscribed:    dispatchSubscribed,
	WSMessageTypeUnsubscribed:  dispatchUnsubscribed,
	WSMessageTypeSubscriptions: dispatchSubscriptions,
	WSMessageTypeDisconnecting: dispatchDisconnecting,
	WSMessageTypeError:         dispatchError,
	WSMessageTypeData:          dispatchData,
}

// closeConn performs the mechanical teardown of the WebSocket connection:
// sends a close frame, closes the underlying conn, cancels the context,
// and stops all subscription timers. It is safe to call multiple times.
func (c *WSClient) closeConn() error {
	var closeErr error

	c.connMu.Lock()
	if c.conn != nil {
		c.cancel()
		// Send graceful close frame before closing underlying connection
		deadline := time.Now().Add(time.Second)
		msg := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
		if err := c.conn.WriteControl(websocket.CloseMessage, msg, deadline); err != nil && err != websocket.ErrCloseSent {
			closeErr = err
		}
		if err := c.conn.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
		c.conn = nil
	}
	c.connMu.Unlock()

	// Stop all timers but keep subscriptions for reconnection
	c.subMu.RLock()
	for _, sub := range c.subs {
		sub.stopTimer()
	}
	c.subMu.RUnlock()

	return closeErr
}

// snapshotSubs returns a snapshot of all current subscriptions under RLock.
func (c *WSClient) snapshotSubs() []*managedSubscription {
	c.subMu.RLock()
	defer c.subMu.RUnlock()
	subs := make([]*managedSubscription, 0, len(c.subs))
	for _, sub := range c.subs {
		subs = append(subs, sub)
	}
	return subs
}

// startConfirmTimer starts the pending confirmation timer for a subscription.
func (c *WSClient) startConfirmTimer(managed *managedSubscription, reason string) {
	timeout := c.config.SubscribeTimeout
	if timeout == 0 {
		timeout = DefaultWSSubscribeTimeout
	}
	managed.timer = time.AfterFunc(timeout, func() {
		// If an error was received while multiple subscriptions were pending,
		// we can't tell which subscription the error belongs to (the server
		// doesn't include identifying fields in control error messages).
		// Suppress the timeout to avoid spurious noise — the real error has
		// already been reported.
		if c.pendingErrors.Load() > 0 {
			c.pendingErrors.Add(-1)
			return
		}
		if managed.setState(subscriptionError) {
			c.handleError(NewTimeoutError(reason, ""))
		}
	})
}

// sendUnsubscribes queues unsubscribe messages for all active subscriptions.
// Non-blocking: if sendChan is full, remaining unsubscribes are skipped.
func (c *WSClient) sendUnsubscribes() {
	for _, sub := range c.snapshotSubs() {
		if sub.State() != subscriptionActive {
			continue
		}
		msg := UnsubscribeMessage{
			Type:     "unsubscribe",
			Channel:  string(sub.active.Channel),
			Exchange: sub.active.Exchange,
			Symbol:   string(sub.active.Symbol),
			Tf:       sub.active.Tf,
			Bucket:   sub.active.Bucket,
		}
		select {
		case c.sendChan <- msg:
		default:
			return // channel full, close frame will signal disconnect
		}
	}
}

// resubscribeAll resubscribes to all stored subscriptions after reconnection.
// Subscriptions are reset in-place to avoid a visibility gap between clear()
// and re-add.
func (c *WSClient) resubscribeAll() {
	if c.ctx.Err() != nil {
		return
	}

	c.subMu.Lock()
	if len(c.subs) == 0 {
		c.subMu.Unlock()
		return
	}
	// Snapshot under lock, then release before calling setState (which
	// acquires managed.mu) to avoid holding nested mutexes.
	subs := make([]*managedSubscription, 0, len(c.subs))
	for _, managed := range c.subs {
		managed.active.ID = ""
		subs = append(subs, managed)
	}
	c.ids = make(map[string]*managedSubscription)
	c.subMu.Unlock()

	for _, managed := range subs {
		managed.setState(subscriptionPending)
	}

	for _, managed := range subs {
		c.startConfirmTimer(managed, fmt.Sprintf("resubscribe %s %s@%s timeout", managed.active.Channel, managed.active.Symbol, managed.active.Exchange))

		if c.ctx.Err() != nil {
			return
		}
		msg := SubscribeMessage{
			Type:     "subscribe",
			Channel:  string(managed.active.Channel),
			Exchange: managed.active.Exchange,
			Symbol:   string(managed.active.Symbol),
			Tf:       managed.active.Tf,
			Bucket:   managed.active.Bucket,
		}
		select {
		case c.sendChan <- msg:
		case <-c.ctx.Done():
			return
		}
	}
}

// readLoop reads messages from the WebSocket
func (c *WSClient) readLoop(conn *websocket.Conn) {
	defer c.wg.Done()

	for {
		select {
		case <-c.ctx.Done():
			return
		default:
		}

		if err := conn.SetReadDeadline(time.Now().Add(defaultReadTimeout)); err != nil {
			c.handleError(newNetworkError("failed to set read deadline", err))
			c.handleDisconnect(true)
			return
		}

		msgType, data, err := conn.ReadMessage()
		if err != nil {
			// If context is cancelled, this is an intentional shutdown — don't report as error.
			if c.ctx.Err() != nil {
				return
			}

			code, reason, ok := wsCloseReason(err)
			shouldReconnect := !ok || wsShouldReconnect(code, reason)
			if ok && !shouldReconnect {
				c.handleError(newNetworkError("websocket closed", err))
			} else if ok {
				c.handleError(newNetworkError("websocket closed unexpectedly", err))
			} else {
				c.handleError(newNetworkError("websocket read error", err))
			}
			c.handleDisconnect(shouldReconnect)
			return
		}

		if msgType == websocket.BinaryMessage || msgType == websocket.TextMessage {
			base, err := decode[WSMessageBase](c, data)
			if err != nil {
				c.handleError(NewBaseError(ErrCodeDecodeFailed,
					fmt.Sprintf("failed to decode message: %v", err), 0,
					map[string]interface{}{"original_error": err.Error()}))
				continue
			}

			// Fire callback if configured
			if c.config.OnMessage != nil {
				c.safeCall("OnMessage", func() { c.config.OnMessage(base.Type, base.Channel, data) })
			}

			if disp, ok := wsDispatchers[base.Type]; ok {
				disp(c, base, data)
			}
		}
	}
}

// writeLoop writes messages to the WebSocket
func (c *WSClient) writeLoop(conn *websocket.Conn) {
	defer c.wg.Done()

	for {
		select {
		case <-c.ctx.Done():
			return
		case msg := <-c.sendChan:
			// MMT API requires control messages (subscribe/unsubscribe) to be JSON
			// even when CBOR encoding is enabled for data messages.
			var isControlMessage bool
			switch msg.(type) {
			case SubscribeMessage, UnsubscribeMessage, ListSubscriptionsMessage:
				isControlMessage = true
			}

			var data []byte
			var err error

			if c.config.Encoding == EncodingJSON || isControlMessage {
				data, err = json.Marshal(msg)
			} else {
				data, err = cbor.Marshal(msg)
			}

			if err != nil {
				c.handleError(NewBaseError(ErrCodeInternalError,
					fmt.Sprintf("failed to encode message: %v", err), 0,
					map[string]interface{}{"original_error": err.Error()}))
				continue
			}

			c.writeMu.Lock()
			if err := conn.SetWriteDeadline(time.Now().Add(c.config.Timeout)); err != nil {
				c.writeMu.Unlock()
				c.handleError(newNetworkError("failed to set write deadline", err))
				c.handleDisconnect(true)
				return
			}

			var msgType int
			if c.config.Encoding == EncodingJSON || isControlMessage {
				msgType = websocket.TextMessage
			} else {
				msgType = websocket.BinaryMessage
			}

			err = conn.WriteMessage(msgType, data)
			c.writeMu.Unlock()
			if err != nil {
				if c.ctx.Err() != nil {
					return // Intentional shutdown, suppress
				}
				c.handleError(newNetworkError("websocket write error", err))
				c.handleDisconnect(true)
				return
			}
		}
	}
}

// handleDisconnect handles disconnection and triggers reconnection if enabled
// and shouldReconnect is true.
func (c *WSClient) handleDisconnect(shouldReconnect bool) {
	if !c.isConnected.CompareAndSwap(true, false) {
		return
	}

	if err := c.closeConn(); err != nil {
		c.handleError(newNetworkError("websocket close error", err))
	}

	if c.config.OnDisconnect != nil {
		c.safeCall("OnDisconnect", c.config.OnDisconnect)
	}

	// Trigger reconnection if enabled and the close warrants it
	if shouldReconnect && c.config.MaxReconnectAttempts > 0 {
		go c.reconnect()
	}
}

// reconnect attempts to reconnect with exponential backoff.
// Uses a single goroutine that loops until success or a non-retryable error.
// Retryable errors are capped by MaxReconnectAttempts.
func (c *WSClient) reconnect() {
	for attempt := 1; ; attempt++ {
		if attempt > 1 {
			select {
			case <-time.After(c.backoff.Next()):
			case <-c.ctx.Done():
				return
			}
		}

		if c.closed.Load() || c.isConnected.Load() {
			return
		}

		ctx, cancel := context.WithTimeout(context.Background(), c.config.Timeout)
		err := c.Connect(ctx)
		cancel()

		if err == nil {
			return
		}

		// Permanent errors fail fast — retrying won't help
		if !IsRetryable(err) {
			c.handleError(err)
			return
		}

		// Cap retryable errors
		if max := c.config.MaxReconnectAttempts; attempt >= max {
			c.handleError(NewBaseError(ErrCodeNotConnected,
				fmt.Sprintf("reconnection failed after %d attempts: %v", max, err),
				0, nil))
			return
		}

		c.handleError(newNetworkError("reconnection failed", err))
	}
}

func (c *WSClient) handleError(err error) {
	if c.config.OnError != nil {
		c.safeCall("OnError", func() { c.config.OnError(err) })
	}
}

// safeCall invokes fn and recovers from any panic, logging the stack trace.
// This isolates buggy user callbacks from the client's internal goroutines.
func (c *WSClient) safeCall(name string, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("[mmt-client-go] panic in %s callback: %v\n%s", name, r, debug.Stack())
		}
	}()
	fn()
}

// SubscribeCandles subscribes to real-time OHLCVT candle updates.
func (c *WSClient) SubscribeCandles(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelCandles, exchange, symbol, timeframe, handler)
}

// SubscribeTrades subscribes to individual trade events as they occur.
func (c *WSClient) SubscribeTrades(exchange string, symbol string, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelTrades, exchange, symbol, "", handler)
}

// SubscribeStats subscribes to real-time market statistics updates.
func (c *WSClient) SubscribeStats(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelStats, exchange, symbol, timeframe, handler)
}

// SubscribeOI subscribes to real-time open interest updates.
func (c *WSClient) SubscribeOI(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelOI, exchange, symbol, timeframe, handler)
}

// SubscribeVD subscribes to real-time volume delta updates filtered by trade size bucket.
func (c *WSClient) SubscribeVD(exchange string, symbol string, timeframe Timeframe, bucket VDBucket, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelVD, exchange, symbol, timeframe, handler, WithBucket(bucket))
}

// SubscribeHeatmapSD subscribes to standard density orderbook heatmap updates.
func (c *WSClient) SubscribeHeatmapSD(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelHeatmapSD, exchange, symbol, timeframe, handler)
}

// SubscribeHeatmapHD subscribes to high density orderbook heatmap updates.
func (c *WSClient) SubscribeHeatmapHD(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelHeatmapHD, exchange, symbol, timeframe, handler)
}

// SubscribeOrderbook subscribes to real-time orderbook depth updates.
func (c *WSClient) SubscribeOrderbook(exchange string, symbol string, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelOrderbook, exchange, symbol, "", handler)
}

// SubscribeVolumes subscribes to real-time volume profile updates.
func (c *WSClient) SubscribeVolumes(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelVolumes, exchange, symbol, timeframe, handler)
}

// SubscribeLiquidations subscribes to liquidation events.
func (c *WSClient) SubscribeLiquidations(exchange string, symbol string, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelLiquidations, exchange, symbol, "", handler)
}

func (c *WSClient) subscribeAggregated(channel WSChannel, exchanges []string, symbol string, tf Timeframe, handler SubscriptionHandler, opts ...SubscribeOption) error {
	exchangeList := strings.Join(exchanges, ":")
	return c.Subscribe(channel, exchangeList, symbol, tf, handler, opts...)
}

// SubscribeAggregatedStats subscribes to aggregated market statistics across multiple exchanges.
func (c *WSClient) SubscribeAggregatedStats(exchanges []string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.subscribeAggregated(WSChannelStats, exchanges, symbol, timeframe, handler)
}

// SubscribeAggregatedOI subscribes to aggregated open interest across multiple exchanges.
func (c *WSClient) SubscribeAggregatedOI(exchanges []string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.subscribeAggregated(WSChannelOI, exchanges, symbol, timeframe, handler)
}

// SubscribeAggregatedVD subscribes to aggregated volume delta across multiple exchanges.
func (c *WSClient) SubscribeAggregatedVD(exchanges []string, symbol string, timeframe Timeframe, bucket VDBucket, handler SubscriptionHandler) error {
	return c.subscribeAggregated(WSChannelVD, exchanges, symbol, timeframe, handler, WithBucket(bucket))
}

// SubscribeAggregatedHeatmapSD subscribes to aggregated standard density heatmap updates.
func (c *WSClient) SubscribeAggregatedHeatmapSD(exchanges []string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.subscribeAggregated(WSChannelHeatmapSD, exchanges, symbol, timeframe, handler)
}

// SubscribeAggregatedHeatmapHD subscribes to aggregated high density heatmap updates.
func (c *WSClient) SubscribeAggregatedHeatmapHD(exchanges []string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.subscribeAggregated(WSChannelHeatmapHD, exchanges, symbol, timeframe, handler)
}

// SubscribeAggregatedVolumes subscribes to aggregated volume profile updates.
func (c *WSClient) SubscribeAggregatedVolumes(exchanges []string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.subscribeAggregated(WSChannelVolumes, exchanges, symbol, timeframe, handler)
}

// SubscribeAggregatedLiquidations subscribes to aggregated liquidation events.
func (c *WSClient) SubscribeAggregatedLiquidations(exchanges []string, symbol string, handler SubscriptionHandler) error {
	return c.subscribeAggregated(WSChannelLiquidations, exchanges, symbol, "", handler)
}

// SubscribeLiquidationHeatmap subscribes to liquidation heatmap updates.
// Available only for hyperliquid and hyperliquid-xyz.
func (c *WSClient) SubscribeLiquidationHeatmap(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelLiquidationHeatmap, exchange, symbol, timeframe, handler)
}

// SubscribeStopHeatmap subscribes to stop heatmap updates.
// Available only for hyperliquid and hyperliquid-xyz.
func (c *WSClient) SubscribeStopHeatmap(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelStopHeatmap, exchange, symbol, timeframe, handler)
}

// SubscribeTPHeatmap subscribes to take-profit heatmap updates.
// Available only for hyperliquid and hyperliquid-xyz.
func (c *WSClient) SubscribeTPHeatmap(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelTPHeatmap, exchange, symbol, timeframe, handler)
}

// SubscribeFlatHeatmapSD subscribes to standard density flat heatmap updates.
// Recommended for new integrations.
func (c *WSClient) SubscribeFlatHeatmapSD(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelFlatHeatmapSD, exchange, symbol, timeframe, handler)
}

// SubscribeAggregatedFlatHeatmapSD subscribes to aggregated standard density flat heatmap updates.
func (c *WSClient) SubscribeAggregatedFlatHeatmapSD(exchanges []string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.subscribeAggregated(WSChannelFlatHeatmapSD, exchanges, symbol, timeframe, handler)
}

// SubscribeFlatHeatmapHD subscribes to high density flat heatmap updates.
// Recommended for new integrations.
func (c *WSClient) SubscribeFlatHeatmapHD(exchange string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelFlatHeatmapHD, exchange, symbol, timeframe, handler)
}

// SubscribeAggregatedFlatHeatmapHD subscribes to aggregated high density flat heatmap updates.
func (c *WSClient) SubscribeAggregatedFlatHeatmapHD(exchanges []string, symbol string, timeframe Timeframe, handler SubscriptionHandler) error {
	return c.subscribeAggregated(WSChannelFlatHeatmapHD, exchanges, symbol, timeframe, handler)
}

// SubscribeMarkets subscribes to market overview updates (price, 24h change, volume, market cap).
func (c *WSClient) SubscribeMarkets(exchange string, symbol string, handler SubscriptionHandler) error {
	return c.Subscribe(WSChannelMarkets, exchange, symbol, "", handler)
}

// SubscribeAggregatedMarkets subscribes to aggregated market overview updates across multiple exchanges.
func (c *WSClient) SubscribeAggregatedMarkets(exchanges []string, symbol string, handler SubscriptionHandler) error {
	return c.subscribeAggregated(WSChannelMarkets, exchanges, symbol, "", handler)
}
