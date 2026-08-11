package mmt

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrorCode is a string identifying a specific MMT API error condition.
type ErrorCode string

// String returns the string representation of the error code.
func (e ErrorCode) String() string { return string(e) }

const (
	// Authentication Errors
	ErrCodeInvalidAPIKey ErrorCode = "INVALID_API_KEY"

	// Validation Errors
	ErrCodeInvalidParams     ErrorCode = "INVALID_PARAMS"
	ErrCodeInvalidExchange   ErrorCode = "INVALID_EXCHANGE"
	ErrCodeInvalidSymbol     ErrorCode = "INVALID_SYMBOL"
	ErrCodeInvalidTimeframe  ErrorCode = "INVALID_TIMEFRAME"
	ErrCodeInvalidBucket     ErrorCode = "INVALID_BUCKET"
	ErrCodeInvalidStream     ErrorCode = "INVALID_STREAM"
	ErrCodeMaxPointsExceeded ErrorCode = "MAX_POINTS_EXCEEDED"

	// Tier Restriction Errors
	ErrCodeTierRestricted ErrorCode = "TIER_RESTRICTED"
	ErrCodeAggNotAllowed  ErrorCode = "AGG_NOT_ALLOWED"

	// Rate Limit Errors
	ErrCodeRateLimited ErrorCode = "RATE_LIMITED"

	// WebSocket Errors
	ErrCodeMaxSubsExceeded   ErrorCode = "MAX_SUBS_EXCEEDED"
	ErrCodeMaxConnsExceeded  ErrorCode = "MAX_CONNS_EXCEEDED"
	ErrCodeInvalidMessage    ErrorCode = "INVALID_MESSAGE"
	ErrCodeUnknownChannel    ErrorCode = "UNKNOWN_CHANNEL"
	ErrCodeAlreadySubscribed ErrorCode = "ALREADY_SUBSCRIBED"
	ErrCodeNotSubscribed     ErrorCode = "NOT_SUBSCRIBED"
	ErrCodeInvalidJSON       ErrorCode = "INVALID_JSON"
	ErrCodeUnknownType       ErrorCode = "UNKNOWN_TYPE"

	// Server Errors
	ErrCodeTimeout            ErrorCode = "TIMEOUT"
	ErrCodeInternalError      ErrorCode = "INTERNAL_ERROR"
	ErrCodeServiceUnavailable ErrorCode = "SERVICE_UNAVAILABLE"
	ErrCodeNotFound           ErrorCode = "NOT_FOUND"
	ErrCodeForbidden          ErrorCode = "FORBIDDEN"
	ErrCodeUnexpectedHTTP     ErrorCode = "UNEXPECTED_HTTP"

	// Client-side Errors (transport, I/O, state)
	ErrCodeNetworkUnavailable ErrorCode = "NETWORK_UNAVAILABLE"
	ErrCodeReadFailed         ErrorCode = "READ_FAILED"
	ErrCodeDecodeFailed       ErrorCode = "DECODE_FAILED"
	ErrCodeNotConnected       ErrorCode = "NOT_CONNECTED"
)

// MMTError is the interface implemented by all MMT API errors.
// Use errors.As to access typed error data. All concrete error types embed
// BaseError, so errors.As(err, &baseError) always works.
type MMTError interface {
	error
	Code() ErrorCode
	IsRetryable() bool
	RetryAfter() time.Duration
	Details() map[string]interface{}
}

// newNetworkError creates a BaseError for network/transport failures.
func newNetworkError(op string, err error) *BaseError {
	return &BaseError{
		code:    ErrCodeNetworkUnavailable,
		message: fmt.Sprintf("%s: %v", op, err),
		cause:   err,
		details: map[string]interface{}{"original_error": err.Error()},
	}
}

// BaseError provides the core fields shared by all MMT error types: code, message, retry timing, and structured details.
type BaseError struct {
	code       ErrorCode
	message    string
	retryAfter time.Duration
	details    map[string]interface{}
	cause      error // underlying error for errors.Is/As traversal
}

// Message returns the error message
func (e *BaseError) Message() string {
	return e.message
}

// NewBaseError constructs a generic MMT error. Prefer the typed constructors (NewRateLimitError, etc.) for specific error codes.
func NewBaseError(code ErrorCode, message string, retryAfter time.Duration, details map[string]interface{}) *BaseError {
	return &BaseError{
		code:       code,
		message:    message,
		retryAfter: retryAfter,
		details:    details,
	}
}

// Error implements the error interface
func (e *BaseError) Error() string {
	if e.message != "" {
		return fmt.Sprintf("%s: %s", e.code, e.message)
	}
	return string(e.code)
}

// Code returns the MMT error code (e.g., ErrCodeRateLimited).
func (e *BaseError) Code() ErrorCode {
	return e.code
}

// IsRetryable reports whether the caller should retry the request after this error.
func (e *BaseError) IsRetryable() bool {
	return IsRetryableError(e.code)
}

// RetryAfter returns the duration to wait before retrying.
func (e *BaseError) RetryAfter() time.Duration {
	return e.retryAfter
}

// Details returns additional error details.
// The returned map is a copy — modifying it does not affect the error.
func (e *BaseError) Details() map[string]interface{} {
	if e.details == nil {
		return make(map[string]interface{})
	}
	copy := make(map[string]interface{}, len(e.details))
	for k, v := range e.details {
		copy[k] = v
	}
	return copy
}

// Unwrap returns the underlying error for errors.Is/As traversal.
func (e *BaseError) Unwrap() error {
	return e.cause
}

// RateLimitError is returned when the API rate limit is exceeded. Check RetryAfter for the recommended wait duration.
type RateLimitError struct {
	BaseError
	Limit     int64
	Remaining int64
	Reset     int64
	Used      int64
}

// NewRateLimitError constructs a RateLimitError with quota details.
func NewRateLimitError(message string, retryAfter time.Duration, limit, remaining, reset, used int64) *RateLimitError {
	return &RateLimitError{
		BaseError: BaseError{
			code:       ErrCodeRateLimited,
			message:    message,
			retryAfter: retryAfter,
		},
		Limit:     limit,
		Remaining: remaining,
		Reset:     reset,
		Used:      used,
	}
}

// TierRestrictedError is returned when a request exceeds the API key's plan limits. MaxHistoryDays indicates how far back data is accessible.
type TierRestrictedError struct {
	BaseError
	MaxHistoryDays  int
	EarliestAllowed int64
}

// NewTierRestrictedError constructs a TierRestrictedError with plan limit details.
func NewTierRestrictedError(message string, maxHistoryDays int, earliestAllowed int64) *TierRestrictedError {
	return &TierRestrictedError{
		BaseError: BaseError{
			code:    ErrCodeTierRestricted,
			message: message,
			details: map[string]interface{}{
				"max_history_days": maxHistoryDays,
				"earliest_allowed": earliestAllowed,
			},
		},
		MaxHistoryDays:  maxHistoryDays,
		EarliestAllowed: earliestAllowed,
	}
}

// InvalidParamsError is returned when a request has missing or malformed parameters. Field indicates which parameter failed validation.
type InvalidParamsError struct {
	BaseError
	Field string
}

// NewInvalidParamsError constructs an InvalidParamsError identifying which field failed validation.
func NewInvalidParamsError(message string, field string) *InvalidParamsError {
	return &InvalidParamsError{
		BaseError: BaseError{
			code:    ErrCodeInvalidParams,
			message: message,
			details: map[string]interface{}{
				"field": field,
			},
		},
		Field: field,
	}
}

// InvalidExchangeError is returned when the exchange ID is unknown or the aggregate string is malformed. ValidExchanges lists supported IDs.
type InvalidExchangeError struct {
	BaseError
	Exchange       string
	ValidExchanges []string
}

// NewInvalidExchangeError constructs an InvalidExchangeError with the rejected ID and supported alternatives.
func NewInvalidExchangeError(message string, exchange string, validExchanges []string) *InvalidExchangeError {
	return &InvalidExchangeError{
		BaseError: BaseError{
			code:    ErrCodeInvalidExchange,
			message: message,
			details: map[string]interface{}{
				"exchange":        exchange,
				"valid_exchanges": validExchanges,
			},
		},
		Exchange:       exchange,
		ValidExchanges: validExchanges,
	}
}

// InvalidSymbolError is returned when the trading pair symbol is not recognized by the exchange.
type InvalidSymbolError struct {
	BaseError
	Symbol string
}

// NewInvalidSymbolError constructs an InvalidSymbolError with the rejected symbol.
func NewInvalidSymbolError(message string, symbol string) *InvalidSymbolError {
	return &InvalidSymbolError{
		BaseError: BaseError{
			code:    ErrCodeInvalidSymbol,
			message: message,
			details: map[string]interface{}{
				"symbol": symbol,
			},
		},
		Symbol: symbol,
	}
}

// InvalidTimeframeError is returned when the timeframe string is not supported or outside the allowed range.
type InvalidTimeframeError struct {
	BaseError
	Timeframe Timeframe
}

// NewInvalidTimeframeError constructs an InvalidTimeframeError with the rejected timeframe value.
func NewInvalidTimeframeError(message string, timeframe Timeframe) *InvalidTimeframeError {
	return &InvalidTimeframeError{
		BaseError: BaseError{
			code:    ErrCodeInvalidTimeframe,
			message: message,
			details: map[string]interface{}{
				"timeframe": string(timeframe),
			},
		},
		Timeframe: timeframe,
	}
}

// InvalidBucketError is returned when the volume delta bucket is outside the 1-11 range or not allowed by the current plan.
type InvalidBucketError struct {
	BaseError
	Bucket       VDBucket
	ValidBuckets []VDBucket
}

// NewInvalidBucketError constructs an InvalidBucketError with the rejected bucket and valid range.
func NewInvalidBucketError(message string, bucket VDBucket, validBuckets []VDBucket) *InvalidBucketError {
	return &InvalidBucketError{
		BaseError: BaseError{
			code:    ErrCodeInvalidBucket,
			message: message,
			details: map[string]interface{}{
				"bucket":        bucket,
				"valid_buckets": validBuckets,
			},
		},
		Bucket:       bucket,
		ValidBuckets: validBuckets,
	}
}

// MaxPointsExceededError is returned when a request asks for more data points than the endpoint allows.
type MaxPointsExceededError struct {
	BaseError
	Requested int
	Max       int
}

// NewMaxPointsExceededError constructs a MaxPointsExceededError with the requested and maximum allowed points.
func NewMaxPointsExceededError(message string, requested, max int) *MaxPointsExceededError {
	return &MaxPointsExceededError{
		BaseError: BaseError{
			code:    ErrCodeMaxPointsExceeded,
			message: message,
			details: map[string]interface{}{
				"requested": requested,
				"max":       max,
			},
		},
		Requested: requested,
		Max:       max,
	}
}

// TimeoutError is returned when the server does not respond within the configured deadline.
type TimeoutError struct {
	BaseError
	RequestID string
}

// NewTimeoutError constructs a TimeoutError with an optional request ID for server-side correlation.
func NewTimeoutError(message string, requestID string) *TimeoutError {
	return &TimeoutError{
		BaseError: BaseError{
			code:       ErrCodeTimeout,
			message:    message,
			retryAfter: 0,
			details: map[string]interface{}{
				"request_id": requestID,
			},
		},
		RequestID: requestID,
	}
}

// InternalError is returned when the server encounters an unexpected problem. These are typically retryable.
type InternalError struct {
	BaseError
	RequestID string
}

// NewInternalError constructs an InternalError with an optional request ID for server-side correlation.
func NewInternalError(message string, requestID string) *InternalError {
	return &InternalError{
		BaseError: BaseError{
			code:       ErrCodeInternalError,
			message:    message,
			retryAfter: 0,
			details: map[string]interface{}{
				"request_id": requestID,
			},
		},
		RequestID: requestID,
	}
}

// ServiceUnavailableError is returned when the server is temporarily unable to handle requests. RetryAfter suggests when to retry.
type ServiceUnavailableError struct {
	BaseError
}

// NewServiceUnavailableError constructs a ServiceUnavailableError with a suggested retry duration.
func NewServiceUnavailableError(message string, retryAfter time.Duration) *ServiceUnavailableError {
	return &ServiceUnavailableError{
		BaseError: BaseError{
			code:       ErrCodeServiceUnavailable,
			message:    message,
			retryAfter: retryAfter,
		},
	}
}

// InvalidAPIKeyError is returned when the API key is missing, expired, or not recognized. This is not retryable.
type InvalidAPIKeyError struct {
	BaseError
}

// NewInvalidAPIKeyError constructs an InvalidAPIKeyError. This is a permanent error — the caller must obtain a valid key.
func NewInvalidAPIKeyError(message string) *InvalidAPIKeyError {
	return &InvalidAPIKeyError{
		BaseError: BaseError{
			code:    ErrCodeInvalidAPIKey,
			message: message,
		},
	}
}

// AggNotAllowedError is returned when the current plan does not support multi-exchange aggregated requests.
type AggNotAllowedError struct {
	BaseError
}

// NewAggNotAllowedError constructs an AggNotAllowedError. The caller must upgrade their plan or use single-exchange requests.
func NewAggNotAllowedError(message string) *AggNotAllowedError {
	return &AggNotAllowedError{
		BaseError: BaseError{
			code:    ErrCodeAggNotAllowed,
			message: message,
		},
	}
}

// MaxSubsExceededError is returned when a WebSocket connection has reached its subscription limit.
type MaxSubsExceededError struct {
	BaseError
	Current int
	Max     int
}

// NewMaxSubsExceededError constructs a MaxSubsExceededError with current and maximum subscription counts.
func NewMaxSubsExceededError(message string, current, max int) *MaxSubsExceededError {
	return &MaxSubsExceededError{
		BaseError: BaseError{
			code:    ErrCodeMaxSubsExceeded,
			message: message,
			details: map[string]interface{}{
				"current": current,
				"max":     max,
			},
		},
		Current: current,
		Max:     max,
	}
}

// MaxConnsExceededError is returned when too many concurrent WebSocket connections are open for this API key.
type MaxConnsExceededError struct {
	BaseError
}

// NewMaxConnsExceededError constructs a MaxConnsExceededError. The caller should close unused connections before retrying.
func NewMaxConnsExceededError(message string) *MaxConnsExceededError {
	return &MaxConnsExceededError{
		BaseError: BaseError{
			code:       ErrCodeMaxConnsExceeded,
			message:    message,
			retryAfter: 30 * time.Second,
		},
	}
}

// AlreadySubscribedError is returned when attempting to subscribe to a stream that is already active.
type AlreadySubscribedError struct {
	BaseError
	ID string
}

// NewAlreadySubscribedError constructs an AlreadySubscribedError with the subscription ID that caused the conflict.
func NewAlreadySubscribedError(message string, id string) *AlreadySubscribedError {
	return &AlreadySubscribedError{
		BaseError: BaseError{
			code:    ErrCodeAlreadySubscribed,
			message: message,
			details: map[string]interface{}{
				"id": id,
			},
		},
		ID: id,
	}
}

// NotSubscribedError is returned when attempting to unsubscribe from a stream that is not currently active.
type NotSubscribedError struct {
	BaseError
	ID string
}

// NewNotSubscribedError constructs a NotSubscribedError with the subscription ID that was not found.
func NewNotSubscribedError(message string, id string) *NotSubscribedError {
	return &NotSubscribedError{
		BaseError: BaseError{
			code:    ErrCodeNotSubscribed,
			message: message,
			details: map[string]interface{}{
				"id": id,
			},
		},
		ID: id,
	}
}

// InvalidJSONError is returned when a WebSocket message is not valid JSON.
type InvalidJSONError struct {
	BaseError
}

// NewInvalidJSONError constructs an InvalidJSONError for malformed WebSocket messages.
func NewInvalidJSONError(message string) *InvalidJSONError {
	return &InvalidJSONError{
		BaseError: BaseError{
			code:    ErrCodeInvalidJSON,
			message: message,
		},
	}
}

// UnknownTypeError is returned when a WebSocket message has an unrecognized type field.
type UnknownTypeError struct {
	BaseError
}

// NewUnknownTypeError constructs an UnknownTypeError for WebSocket messages with unrecognized type fields.
func NewUnknownTypeError(message string) *UnknownTypeError {
	return &UnknownTypeError{
		BaseError: BaseError{
			code:    ErrCodeUnknownType,
			message: message,
		},
	}
}

// NotConnectedError is returned when an operation requires an active connection but the client is disconnected.
type NotConnectedError struct {
	BaseError
}

// NewNotConnectedError constructs a NotConnectedError. The caller should establish a connection before retrying the operation.
func NewNotConnectedError(message string) *NotConnectedError {
	return &NotConnectedError{
		BaseError: BaseError{
			code:    ErrCodeNotConnected,
			message: message,
		},
	}
}

// IsRetryableError returns whether an error code is retryable
// Based on MMT API best practices
func IsRetryableError(code ErrorCode) bool {
	switch code {
	case ErrCodeRateLimited,
		ErrCodeTimeout,
		ErrCodeInternalError,
		ErrCodeServiceUnavailable,
		ErrCodeMaxConnsExceeded,
		ErrCodeNetworkUnavailable,
		ErrCodeReadFailed,
		ErrCodeNotConnected:
		return true
	default:
		return false
	}
}

// IsRetryable reports whether an error warrants a retry.
// Context cancellation and non-MMT errors are not retryable.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var mmtErr MMTError
	if errors.As(err, &mmtErr) {
		return mmtErr.IsRetryable()
	}
	return false
}

// detail helpers extract typed values from JSON-unmarshaled maps.
// JSON numbers unmarshal as float64, so int fields need conversion.

func detailInt(d map[string]interface{}, key string) int {
	if v, ok := d[key].(float64); ok {
		return int(v)
	}
	return 0
}

func detailInt64(d map[string]interface{}, key string) int64 {
	if v, ok := d[key].(float64); ok {
		return int64(v)
	}
	return 0
}

func detailString(d map[string]interface{}, key string) string {
	if v, ok := d[key].(string); ok {
		return v
	}
	return ""
}

func detailIntSlice(d map[string]interface{}, key string) []int {
	if arr, ok := d[key].([]interface{}); ok {
		out := make([]int, 0, len(arr))
		for _, v := range arr {
			if f, ok := v.(float64); ok {
				out = append(out, int(f))
			}
		}
		return out
	}
	return nil
}

func detailStringSlice(d map[string]interface{}, key string) []string {
	if arr, ok := d[key].([]interface{}); ok {
		out := make([]string, 0, len(arr))
		for _, v := range arr {
			if s, ok := v.(string); ok {
				out = append(out, s)
			}
		}
		return out
	}
	return nil
}

func toVDBucketSlice(ints []int) []VDBucket {
	if ints == nil {
		return nil
	}
	out := make([]VDBucket, len(ints))
	for i, v := range ints {
		out[i] = VDBucket(v)
	}
	return out
}

// ParseWSError parses a WebSocket error message into the appropriate error type.
func ParseWSError(msg WSErrorMessage) MMTError {
	return ParseError(ErrorResponse{
		Error: ErrorDetail{
			Code:    msg.Code,
			Message: msg.Message,
			Details: msg.Details,
		},
	}, 0)
}

// ParseError parses an error response into the appropriate error type
func ParseError(resp ErrorResponse, retryAfter time.Duration) MMTError {
	errDetail := resp.Error
	code := ErrorCode(errDetail.Code)
	d := errDetail.Details

	switch code {
	case ErrCodeRateLimited:
		return NewRateLimitError(errDetail.Message, retryAfter, 0, 0, 0, 0)
	case ErrCodeTierRestricted:
		return NewTierRestrictedError(
			errDetail.Message,
			detailInt(d, "max_history_days"),
			detailInt64(d, "earliest_allowed"),
		)
	case ErrCodeInvalidParams:
		return NewInvalidParamsError(errDetail.Message, detailString(d, "field"))
	case ErrCodeInvalidExchange:
		return NewInvalidExchangeError(
			errDetail.Message,
			detailString(d, "exchange"),
			detailStringSlice(d, "valid_exchanges"),
		)
	case ErrCodeInvalidSymbol:
		return NewInvalidSymbolError(errDetail.Message, detailString(d, "symbol"))
	case ErrCodeInvalidTimeframe:
		return NewInvalidTimeframeError(errDetail.Message, Timeframe(detailString(d, "timeframe")))
	case ErrCodeInvalidBucket:
		return NewInvalidBucketError(
			errDetail.Message,
			VDBucket(detailInt(d, "bucket")),
			toVDBucketSlice(detailIntSlice(d, "valid_buckets")),
		)
	case ErrCodeMaxPointsExceeded:
		return NewMaxPointsExceededError(
			errDetail.Message,
			detailInt(d, "requested"),
			detailInt(d, "max"),
		)
	case ErrCodeTimeout:
		return NewTimeoutError(errDetail.Message, detailString(d, "request_id"))
	case ErrCodeInternalError:
		return NewInternalError(errDetail.Message, detailString(d, "request_id"))
	case ErrCodeServiceUnavailable:
		return NewServiceUnavailableError(errDetail.Message, retryAfter)
	case ErrCodeInvalidAPIKey:
		return NewInvalidAPIKeyError(errDetail.Message)
	case ErrCodeAggNotAllowed:
		return NewAggNotAllowedError(errDetail.Message)
	case ErrCodeMaxSubsExceeded:
		return NewMaxSubsExceededError(
			errDetail.Message,
			detailInt(d, "current"),
			detailInt(d, "max"),
		)
	case ErrCodeMaxConnsExceeded:
		return NewMaxConnsExceededError(errDetail.Message)
	case ErrCodeAlreadySubscribed:
		return NewAlreadySubscribedError(errDetail.Message, detailString(d, "id"))
	case ErrCodeNotSubscribed:
		return NewNotSubscribedError(errDetail.Message, detailString(d, "id"))
	case ErrCodeInvalidJSON:
		return NewInvalidJSONError(errDetail.Message)
	case ErrCodeUnknownType:
		return NewUnknownTypeError(errDetail.Message)
	default:
		return &BaseError{
			code:    code,
			message: errDetail.Message,
			details: d,
		}
	}
}
