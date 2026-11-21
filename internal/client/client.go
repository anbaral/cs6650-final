// Package client is the SkyReroute booking client used by the load generator
// and the rebooking engine. Every request carries an idempotency key, and
// retries use capped exponential backoff with full jitter.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"skyreroute/internal/shard"
)

type Stats struct {
	Requests, Retries, R429, R503, R502, Timeouts atomic.Int64
}

type Client struct {
	Base        string
	HTTP        *http.Client
	MaxAttempts int
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
	Stats       *Stats
}

func New(base string, timeout time.Duration, maxAttempts int) *Client {
	return &Client{
		Base:        base,
		HTTP:        &http.Client{Timeout: timeout, Transport: &http.Transport{MaxIdleConns: 8192, MaxIdleConnsPerHost: 8192}},
		MaxAttempts: maxAttempts,
		BaseBackoff: 50 * time.Millisecond,
		MaxBackoff:  1 * time.Second,
		Stats:       &Stats{},
	}
}

func (c *Client) backoff(attempt int) {
	d := c.BaseBackoff << attempt
	if d > c.MaxBackoff || d <= 0 {
		d = c.MaxBackoff
	}
	time.Sleep(time.Duration(rand.Int64N(int64(d)) + 1))
}

// call returns the decoded result, or ok=false if all attempts failed.
func (c *Client) call(ctx context.Context, route string, body any, prio int, retryOn func(*shard.Result) bool) (shard.Result, bool) {
	payload, _ := json.Marshal(body)
	var res shard.Result
	for a := 0; a < c.MaxAttempts; a++ {
		if a > 0 {
			c.Stats.Retries.Add(1)
			c.backoff(a)
		}
		if ctx.Err() != nil {
			return res, false
		}
		req, _ := http.NewRequestWithContext(ctx, "POST", c.Base+"/"+route, bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Priority", strconv.Itoa(prio))
		c.Stats.Requests.Add(1)
		resp, err := c.HTTP.Do(req)
		if err != nil {
			c.Stats.Timeouts.Add(1)
			continue
		}
		switch resp.StatusCode {
		case 200:
			res = shard.Result{}
			_ = json.NewDecoder(resp.Body).Decode(&res)
			resp.Body.Close()
			if retryOn != nil && retryOn(&res) {
				continue
			}
			return res, true
		case 429:
			c.Stats.R429.Add(1)
		case 503:
			c.Stats.R503.Add(1)
		default:
			c.Stats.R502.Add(1)
		}
		resp.Body.Close()
	}
	return res, false
}

type Outcome string

const (
	Booked    Outcome = "booked"
	SoldOut   Outcome = "sold_out"
	GaveUp    Outcome = "gave_up"
	Expired   Outcome = "hold_expired"
	Abandoned Outcome = "abandoned"
)

type Booking struct {
	Flight    string
	Seat      int
	Passenger string
	HoldID    string
}

// Book performs hold + confirm. If abandon is true the passenger walks away
// after the hold (it should expire and the seat return to inventory).
func (c *Client) Book(ctx context.Context, passenger, flight string, prio int, abandon bool) (Booking, Outcome) {
	h, ok := c.call(ctx, "hold", map[string]string{
		"flight": flight, "passenger": passenger, "idem_key": passenger + "|" + flight + "|hold",
	}, prio, nil)
	if !ok {
		return Booking{}, GaveUp
	}
	if !h.OK {
		return Booking{}, SoldOut
	}
	if abandon {
		return Booking{Flight: flight, Seat: h.Seat, Passenger: passenger, HoldID: h.HoldID}, Abandoned
	}
	cf, ok := c.call(ctx, "confirm", map[string]string{
		"flight": flight, "hold_id": h.HoldID, "passenger": passenger, "idem_key": passenger + "|" + flight + "|confirm",
	}, prio, func(r *shard.Result) bool { return r.Status == "unknown_hold" })
	if !ok {
		return Booking{}, GaveUp
	}
	if !cf.OK {
		return Booking{}, Expired
	}
	return Booking{Flight: flight, Seat: cf.Seat, Passenger: passenger, HoldID: h.HoldID}, Booked
}
