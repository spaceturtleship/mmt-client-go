package mmt

import (
	"errors"
	"strings"

	"github.com/gorilla/websocket"
)

// WebSocket close codes used by the MMT server.
// See https://docs.mmt.gg/api/websocket/lifecycle for semantics.
const (
	wsCloseNormalClosure   = websocket.CloseNormalClosure     // 1000 – clean shutdown, no error
	wsCloseGoingAway       = websocket.CloseGoingAway         // 1001 – server shutting down or restarting
	wsClosePolicyViolation = websocket.ClosePolicyViolation   // 1008 – auth failure, limit exceeded, backpressure
	wsCloseInternalError   = websocket.CloseInternalServerErr // 1011 – unexpected server error
)

// wsCloseReason extracts the close code and reason from a gorilla/websocket
// close error. If err is not a close error, ok is false.
func wsCloseReason(err error) (code int, reason string, ok bool) {
	var ce *websocket.CloseError
	if errors.As(err, &ce) {
		return ce.Code, ce.Text, true
	}
	return 0, "", false
}

// wsShouldReconnect reports whether the client should attempt to reconnect
// after the server closes the WebSocket with the given code and reason.
//
// MMT semantics:
//   - 1000 (Normal Closure): client-initiated — do not reconnect.
//   - 1001 (Going Away): server restart — reconnect.
//   - 1008 (Policy Violation): check reason. Auth failures should not retry;
//     backpressure / max-connections may resolve on retry.
//   - 1011 (Internal Error): transient server issue — reconnect.
//   - Unknown codes: default to reconnect.
func wsShouldReconnect(code int, reason string) bool {
	switch code {
	case wsCloseNormalClosure:
		return false
	case wsClosePolicyViolation:
		lower := strings.ToLower(reason)
		return !strings.Contains(lower, "invalid") &&
			!strings.Contains(lower, "auth") &&
			!strings.Contains(lower, "api key")
	default:
		return true
	}
}
