package mmt_test

import (
	. "github.com/spaceturtleship/mmt-client-go"
	"encoding/json"
	"testing"
	"time"
)

func TestParseErrorRateLimit(t *testing.T) {
	t.Parallel()
	retryAfter := 5 * time.Second

	resp := ErrorResponse{
		Error: ErrorDetail{
			Code:    "RATE_LIMITED",
			Message: "Rate limit exceeded",
			Details: map[string]interface{}{
				"limit":     float64(100),
				"remaining": float64(0),
			},
		},
	}

	err := ParseError(resp, retryAfter)

	rateLimitErr, ok := err.(*RateLimitError)
	if !ok {
		t.Fatalf("expected RateLimitError, got %T", err)
	}
	if rateLimitErr.Code() != ErrCodeRateLimited {
		t.Errorf("expected code %q, got %q", ErrCodeRateLimited, rateLimitErr.Code())
	}
	if rateLimitErr.Message() != "Rate limit exceeded" {
		t.Errorf("expected message %q, got %q", "Rate limit exceeded", rateLimitErr.Message())
	}
	if !rateLimitErr.IsRetryable() {
		t.Error("expected RateLimitError to be retryable")
	}
	if rateLimitErr.RetryAfter() != retryAfter {
		t.Errorf("expected retryAfter %v, got %v", retryAfter, rateLimitErr.RetryAfter())
	}
	if rateLimitErr.Details() == nil {
		t.Error("expected Details to not be nil")
	}
}

func TestParseErrorInvalidParams(t *testing.T) {
	t.Parallel()
	resp := ErrorResponse{
		Error: ErrorDetail{
			Code:    "INVALID_PARAMS",
			Message: "Invalid parameter: symbol",
			Details: map[string]interface{}{
				"field": "symbol",
			},
		},
	}

	err := ParseError(resp, 0)

	paramsErr, ok := err.(*InvalidParamsError)
	if !ok {
		t.Fatalf("expected InvalidParamsError, got %T", err)
	}
	if paramsErr.Code() != ErrCodeInvalidParams {
		t.Errorf("expected code %q, got %q", ErrCodeInvalidParams, paramsErr.Code())
	}
	if paramsErr.Message() != "Invalid parameter: symbol" {
		t.Errorf("expected message %q, got %q", "Invalid parameter: symbol", paramsErr.Message())
	}
	if paramsErr.IsRetryable() {
		t.Error("expected InvalidParamsError to not be retryable")
	}
	if paramsErr.Field != "symbol" {
		t.Errorf("expected field %q, got %q", "symbol", paramsErr.Field)
	}
	if paramsErr.Details()["field"] != "symbol" {
		t.Errorf("expected details field %q, got %v", "symbol", paramsErr.Details()["field"])
	}
}

// TestParseWSError tests that ParseWSError creates typed errors from WebSocket messages.
func TestParseWSError(t *testing.T) {
	t.Parallel()
	msg := WSErrorMessage{
		Type:    WSMessageTypeError,
		Code:    "MAX_SUBS_EXCEEDED",
		Message: "Maximum subscriptions exceeded",
		Details: map[string]interface{}{
			"current": float64(15),
			"max":     float64(15),
		},
	}

	err := ParseWSError(msg)

	subsErr, ok := err.(*MaxSubsExceededError)
	if !ok {
		t.Fatalf("expected MaxSubsExceededError, got %T", err)
	}
	if subsErr.Code() != ErrCodeMaxSubsExceeded {
		t.Errorf("expected code %q, got %q", ErrCodeMaxSubsExceeded, subsErr.Code())
	}
	if subsErr.Current != 15 {
		t.Errorf("expected current %d, got %d", 15, subsErr.Current)
	}
	if subsErr.Max != 15 {
		t.Errorf("expected max %d, got %d", 15, subsErr.Max)
	}
}

func TestParseErrorUnknownCode(t *testing.T) {
	t.Parallel()
	resp := ErrorResponse{
		Error: ErrorDetail{
			Code:    "UNKNOWN_ERROR_CODE",
			Message: "Something went wrong",
			Details: map[string]interface{}{
				"extra": "info",
			},
		},
	}

	err := ParseError(resp, 0)

	baseErr, ok := err.(*BaseError)
	if !ok {
		t.Fatalf("expected BaseError for unknown code, got %T", err)
	}
	if baseErr.Code() != ErrorCode("UNKNOWN_ERROR_CODE") {
		t.Errorf("expected code %q, got %q", "UNKNOWN_ERROR_CODE", baseErr.Code())
	}
	if baseErr.Message() != "Something went wrong" {
		t.Errorf("expected message %q, got %q", "Something went wrong", baseErr.Message())
	}
	if baseErr.Details()["extra"] != "info" {
		t.Errorf("expected details extra %q, got %v", "info", baseErr.Details()["extra"])
	}
}

// TestParseErrorFromJSON tests parsing error responses from JSON
func TestParseErrorFromJSON(t *testing.T) {
	t.Parallel()
	jsonData := `{
		"error": {
			"code": "RATE_LIMITED",
			"message": "Rate limit exceeded",
			"details": {
				"limit": 100,
				"remaining": 0
			}
		}
	}`

	var resp ErrorResponse
	if err := json.Unmarshal([]byte(jsonData), &resp); err != nil {
		t.Fatalf("failed to unmarshal JSON: %v", err)
	}

	mmtErr := ParseError(resp, 5*time.Second)
	rateLimitErr, ok := mmtErr.(*RateLimitError)
	if !ok {
		t.Fatalf("expected RateLimitError, got %T", mmtErr)
	}
	if rateLimitErr.Message() != "Rate limit exceeded" {
		t.Errorf("expected message %q, got %q", "Rate limit exceeded", rateLimitErr.Message())
	}
}
