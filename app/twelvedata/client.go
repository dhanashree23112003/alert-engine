// Package twelvedata talks to the Twelve Data API. It is the only place that spends credits.
package twelvedata

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// creditsPerMinute leaves a few of the plan's 610 credits unused, because the API's minute is not exactly ours.
const creditsPerMinute = 600

const (
	maxResponse = 32 << 20
	maxAttempts = 4
)

// APIError is an error reported by the API.
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("twelve data error %d: %s", e.Code, e.Message) }

// NoData reports whether the API has nothing for this symbol, as opposed to failing.
func NoData(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && apiErr.Code == http.StatusNotFound
}

// Refused reports whether the API will never answer this request, because of its parameters or the plan.
func Refused(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && (apiErr.Code == http.StatusBadRequest || apiErr.Code == http.StatusForbidden)
}

// Client calls the REST API within the credit limit.
type Client struct {
	base    string
	key     string
	http    *http.Client
	limiter *limiter
}

// NewClient returns a client for the API at base.
func NewClient(base, key string) *Client {
	return &Client{base: base, key: key, http: &http.Client{Timeout: 30 * time.Second}, limiter: newLimiter(creditsPerMinute)}
}

// Get calls an endpoint for one symbol, which costs one credit. After a 429 it waits for the next minute,
// after a temporary failure it tries again a little later.
func (c *Client) Get(ctx context.Context, p Priority, endpoint string, params url.Values) ([]byte, error) {
	if c.key == "" {
		return nil, errors.New("TWELVEDATA_API_KEY is not set")
	}
	var err error
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		if err := c.limiter.acquire(ctx, p); err != nil {
			return nil, err
		}
		var body []byte
		if body, err = c.do(ctx, endpoint, params); err == nil {
			return body, nil
		}
		var apiErr *APIError
		isAPI := errors.As(err, &apiErr)
		switch {
		case isAPI && apiErr.Code == http.StatusTooManyRequests:
			slog.Warn("out of API credits, waiting for the next minute", "endpoint", endpoint)
			c.limiter.exhausted()
			continue // acquire waits
		case isAPI && apiErr.Code < http.StatusInternalServerError:
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(attempt) * 500 * time.Millisecond):
		}
	}
	return nil, err
}

func (c *Client) do(ctx context.Context, endpoint string, params url.Values) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+"/"+endpoint+"?"+params.Encode(), nil)
	if err != nil {
		return nil, fmt.Errorf("build request: %w", err)
	}
	// In a header the key cannot end up in an error message or a log.
	req.Header.Set("Authorization", "apikey "+c.key)
	res, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("call %s: %w", endpoint, err)
	}
	defer func() { _ = res.Body.Close() }()
	if used, err := strconv.Atoi(res.Header.Get("Api-Credits-Used")); err == nil {
		c.limiter.atLeast(used)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxResponse))
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", endpoint, err)
	}
	// Errors can come with status 200 and the code in the body.
	var status struct {
		Status  string `json:"status"`
		Code    int    `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &status); err != nil && res.StatusCode == http.StatusOK {
		return nil, fmt.Errorf("decode %s: %w", endpoint, err)
	}
	if status.Status == "error" || res.StatusCode != http.StatusOK {
		code := status.Code
		if code == 0 {
			code = res.StatusCode
		}
		return nil, &APIError{Code: code, Message: status.Message}
	}
	return body, nil
}
