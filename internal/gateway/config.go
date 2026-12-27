// Package gateway implements a single-node, local chat inference gateway.
package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"time"
)

type Backend struct {
	Name  string `json:"name"`
	URL   string `json:"url"`
	Slots int    `json:"slots"`
}
type Tenant struct {
	Name       string `json:"name"`
	KeyEnv     string `json:"key_env"`
	RPM        int    `json:"requests_per_minute"`
	Units      int    `json:"units_per_minute"`
	Concurrent int    `json:"concurrent"`
}
type Config struct {
	Listen          string    `json:"listen"`
	Model           string    `json:"model"`
	Revision        string    `json:"revision"`
	DeadlineSeconds int       `json:"deadline_seconds"`
	FailureLimit    int       `json:"failure_limit"`
	CooldownSeconds int       `json:"cooldown_seconds"`
	CacheEntries    int       `json:"cache_entries"`
	TTLSeconds      int       `json:"ttl_seconds"`
	PublicPrompts   []string  `json:"public_prompts"`
	Backends        []Backend `json:"backends"`
	Tenants         []Tenant  `json:"tenants"`
}

func decode(r io.Reader, dest any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(dest); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return errors.New("expected one JSON object")
	}
	return nil
}
func ReadConfig(path string) (Config, error) {
	var cfg Config
	f, err := os.Open(path)
	if err != nil {
		return cfg, err
	}
	defer f.Close()
	if err = decode(f, &cfg); err != nil {
		return cfg, err
	}
	return cfg, cfg.validate()
}
func local(address string) bool {
	host, port, err := net.SplitHostPort(address)
	return err == nil && port != "" && net.ParseIP(host).IsLoopback()
}
func (c Config) validate() error {
	if !local(c.Listen) || strings.TrimSpace(c.Model) == "" || strings.TrimSpace(c.Revision) == "" {
		return errors.New("provide loopback IP:port, model and revision")
	}
	if c.DeadlineSeconds < 1 || c.DeadlineSeconds > 600 || c.FailureLimit < 1 || c.CooldownSeconds < 1 || c.CooldownSeconds > 600 {
		return errors.New("invalid timeout or breaker settings")
	}
	if c.CacheEntries < 0 || c.CacheEntries > 1024 || c.TTLSeconds < 0 || c.TTLSeconds > 3600 || (c.CacheEntries > 0 && c.TTLSeconds == 0) {
		return errors.New("invalid cache capacity or TTL")
	}
	if len(c.Backends) == 0 || len(c.Backends) > 16 || len(c.Tenants) == 0 {
		return errors.New("expected 1–16 backends and at least one tenant")
	}
	names, urls := map[string]bool{}, map[string]bool{}
	for _, b := range c.Backends {
		u, e := url.Parse(b.URL)
		if e != nil || u.Scheme != "http" || !local(u.Host) || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "/v1/chat/completions" || urls[b.URL] || names[b.Name] || b.Name == "" || b.Slots < 1 || b.Slots > 1024 {
			return fmt.Errorf("invalid or duplicate local backend %q", b.Name)
		}
		names[b.Name] = true
		urls[b.URL] = true
	}
	names = map[string]bool{}
	for _, t := range c.Tenants {
		if t.Name == "" || t.KeyEnv == "" || names[t.Name] || t.RPM < 1 || t.RPM > 10000000 || t.Units > 10000000 || t.Units < 1 || t.Concurrent < 1 || t.Concurrent > 4096 {
			return fmt.Errorf("invalid tenant %q", t.Name)
		}
		names[t.Name] = true
	}
	return nil
}
func seconds(s int) time.Duration { return time.Duration(s) * time.Second }
