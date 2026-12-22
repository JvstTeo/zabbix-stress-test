// Package zbxapi provides the JSON-RPC calls needed to provision hosts and trapper items.
package zbxapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type Client struct {
	url   string
	token string
	http  *http.Client
	id    int

	// MinInterval and BatchSize limit request frequency and item.create request size.
	MinInterval time.Duration
	BatchSize   int
	last        time.Time
	Log         func(string, ...any)
}

func New(url string) *Client {
	return &Client{url: url, http: &http.Client{Timeout: 120 * time.Second}, BatchSize: 1000, Log: func(string, ...any) {}}
}

func retryable(code int) bool {
	return code == 429 || code == 502 || code == 503 || code == 504
}

func (c *Client) pace() {
	if wait := c.MinInterval - time.Since(c.last); wait > 0 {
		time.Sleep(wait)
	}
	c.last = time.Now()
}

func (c *Client) Call(method string, params any, out any) error {
	c.id++
	body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": params, "id": c.id})
	backoff := time.Second
	const attempts = 10
	for try := 1; ; try++ {
		c.pace()
		req, err := http.NewRequest("POST", c.url, bytes.NewReader(body))
		if err != nil {
			return fmt.Errorf("%s: create request: %w", method, err)
		}
		req.Header.Set("Content-Type", "application/json-rpc")
		if c.token != "" {
			req.Header.Set("Authorization", "Bearer "+c.token)
		}
		resp, err := c.http.Do(req)
		var raw []byte
		var code int
		var retryAfter time.Duration
		if err == nil {
			code = resp.StatusCode
			raw, _ = io.ReadAll(resp.Body)
			resp.Body.Close()
			if s, e := strconv.Atoi(resp.Header.Get("Retry-After")); e == nil {
				retryAfter = time.Duration(s) * time.Second
			}
		}
		if err != nil || retryable(code) {
			if try == attempts {
				if err != nil {
					return fmt.Errorf("%s: %w", method, err)
				}
				return fmt.Errorf("%s: HTTP %d after %d attempts (rate limited? reduce -api-rate)", method, code, attempts)
			}
			wait := max(backoff, retryAfter)
			// Reduce the request rate after throttling.
			c.MinInterval = min(max(c.MinInterval*2, 200*time.Millisecond), 5*time.Second)
			c.Log("%s: HTTP %d, waiting %v; request interval is now %v (attempt %d/%d)", method, code, wait, c.MinInterval, try, attempts)
			time.Sleep(wait)
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		return c.decode(method, code, raw, out)
	}
}

func (c *Client) decode(method string, code int, raw []byte, out any) error {
	var env struct {
		Result json.RawMessage `json:"result"`
		Error  *struct {
			Message string `json:"message"`
			Data    string `json:"data"`
		} `json:"error"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return fmt.Errorf("%s: bad response (HTTP %d): %.200s", method, code, raw)
	}
	if env.Error != nil {
		return fmt.Errorf("%s: %s %s", method, env.Error.Message, env.Error.Data)
	}
	if out != nil {
		return json.Unmarshal(env.Result, out)
	}
	return nil
}

func (c *Client) Login(user, pass string) error {
	var tok string
	if err := c.Call("user.login", map[string]string{"username": user, "password": pass}, &tok); err != nil {
		return err
	}
	c.token = tok
	return nil
}

// Provision creates a host group, hosts, and floating-point trapper items.
// Existing resources in the target group are reused; hosts outside it are left unchanged.
func (c *Client) Provision(group string, hostNames, keys []string, log func(string, ...any)) error {
	var g struct {
		GroupIDs []string `json:"groupids"`
	}
	var groups []struct {
		GroupID string `json:"groupid"`
	}
	if err := c.Call("hostgroup.get", map[string]any{"filter": map[string]any{"name": []string{group}}}, &groups); err != nil {
		return err
	}
	if len(groups) == 0 {
		if err := c.Call("hostgroup.create", map[string]string{"name": group}, &g); err != nil {
			return err
		}
	} else {
		g.GroupIDs = []string{groups[0].GroupID}
	}

	var existing []struct {
		HostID string `json:"hostid"`
		Host   string `json:"host"`
		Groups []struct {
			GroupID string `json:"groupid"`
		} `json:"groups"`
	}
	if err := c.Call("host.get", map[string]any{
		"filter": map[string]any{"host": hostNames}, "output": []string{"hostid", "host"},
		"selectHostGroups": []string{"groupid"},
	}, &existing); err != nil {
		return err
	}
	ids := map[string]string{}
	for _, h := range existing {
		inGroup := false
		for _, hostGroup := range h.Groups {
			if hostGroup.GroupID == g.GroupIDs[0] {
				inGroup = true
				break
			}
		}
		if !inGroup {
			return fmt.Errorf("host %q already exists outside group %q", h.Host, group)
		}
		ids[h.Host] = h.HostID
	}
	for _, h := range hostNames {
		if _, ok := ids[h]; ok {
			continue
		}
		var res struct {
			HostIDs []string `json:"hostids"`
		}
		err := c.Call("host.create", map[string]any{"host": h, "groups": []map[string]string{{"groupid": g.GroupIDs[0]}}}, &res)
		if err != nil {
			return err
		}
		ids[h] = res.HostIDs[0]
	}
	log("hosts ready: %d", len(ids))

	created := 0
	for _, h := range hostNames {
		var have []struct {
			Key string `json:"key_"`
		}
		if err := c.Call("item.get", map[string]any{"hostids": ids[h], "output": []string{"key_"}, "search": map[string]string{"key_": "stress.test."}}, &have); err != nil {
			return err
		}
		set := make(map[string]bool, len(have))
		for _, i := range have {
			set[i.Key] = true
		}
		var batch []map[string]any
		flush := func() error {
			if len(batch) == 0 {
				return nil
			}
			created += len(batch)
			err := c.Call("item.create", batch, nil)
			batch = batch[:0]
			return err
		}
		for _, k := range keys {
			if set[k] {
				continue
			}
			batch = append(batch, map[string]any{"hostid": ids[h], "name": k, "key_": k, "type": 2, "value_type": 0})
			if len(batch) >= c.BatchSize {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		if err := flush(); err != nil {
			return err
		}
	}
	log("items created: %d (total on the test bench: %d)", created, len(hostNames)*len(keys))
	return nil
}

// Sample counts the given host/key pairs whose lastclock is at least since.
func (c *Client) Sample(host string, keys []string, since int64) (have int, err error) {
	var items []struct {
		LastClock string `json:"lastclock"`
	}
	err = c.Call("item.get", map[string]any{
		"host": host, "output": []string{"lastclock"},
		"filter": map[string]any{"key_": keys},
	}, &items)
	for _, i := range items {
		var t int64
		fmt.Sscan(strings.TrimSpace(i.LastClock), &t)
		if t >= since {
			have++
		}
	}
	return
}
