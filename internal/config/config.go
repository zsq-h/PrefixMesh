package config

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Listen                  string
	Admin                   string
	ToolURL                 string `yaml:"tool_url"`
	Redis                   string
	Database                string
	Policy                  string
	Path                    string
	Hash                    string
	Nodes                   []string
	IndexCapacity           int           `yaml:"index_capacity"`
	IndexTTL                time.Duration `yaml:"index_ttl"`
	Alpha, Beta, Gamma      float64
	Soft, Hard, OverloadGap int `yaml:"-"`
	RPM, TPM                int
	CacheTTL                time.Duration `yaml:"cache_ttl"`
	TTFT                    time.Duration
	UpstreamTimeout         time.Duration `yaml:"upstream_timeout"`
	ScrapeInterval          time.Duration `yaml:"scrape_interval"`
}

func Load() (Config, error) {
	path := os.Getenv("PREFIXMESH_CONFIG")
	if path == "" {
		path = "configs/gateway.yaml"
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg struct {
		Config `yaml:",inline"`
		Soft   int
		Hard   int
		Gap    int `yaml:"overload_gap"`
	}
	d := yaml.NewDecoder(strings.NewReader(string(data)))
	d.KnownFields(true)
	if err = d.Decode(&cfg); err != nil {
		return Config{}, err
	}
	c := cfg.Config
	c.Soft, c.Hard, c.OverloadGap = cfg.Soft, cfg.Hard, cfg.Gap
	for _, entry := range []struct {
		name   string
		target *string
	}{
		{"LISTEN", &c.Listen}, {"ADMIN", &c.Admin}, {"REDIS", &c.Redis}, {"DATABASE", &c.Database},
		{"TOOL_URL", &c.ToolURL}, {"POLICY", &c.Policy}, {"PATH", &c.Path}, {"HASH", &c.Hash},
	} {
		if value, ok := os.LookupEnv("PREFIXMESH_" + entry.name); ok {
			*entry.target = value
		}
	}
	for _, entry := range []struct {
		name   string
		target *int
	}{{"RPM", &c.RPM}, {"TPM", &c.TPM}} {
		if value, ok := os.LookupEnv("PREFIXMESH_" + entry.name); ok {
			*entry.target, err = strconv.Atoi(value)
			if err != nil {
				return c, fmt.Errorf("%s: %w", entry.name, err)
			}
		}
	}
	if value := os.Getenv("PREFIXMESH_NODES"); value != "" {
		c.Nodes = strings.Split(value, ",")
	}
	if c.IndexCapacity < 256 || c.IndexTTL <= 0 || c.Soft <= 0 || c.Hard < c.Soft || c.OverloadGap < 1 ||
		c.RPM <= 0 || c.TPM <= 0 || c.CacheTTL <= 0 || c.TTFT <= 0 || c.UpstreamTimeout < c.TTFT ||
		c.ScrapeInterval <= 0 || len(c.Nodes) == 0 || c.Listen == "" || c.Admin == "" {
		return c, errors.New("invalid capacity, timing, quota or endpoint settings")
	}
	if c.Path != "v0_naive" && c.Path != "v1_optimized" {
		return c, errors.New("invalid proxy path")
	}
	if c.Hash != "approx_bytes" && c.Hash != "exact_tokens" {
		return c, errors.New("invalid hash mode")
	}
	seen := map[string]bool{}
	for i, node := range c.Nodes {
		node = strings.TrimRight(node, "/")
		parsed, err := url.Parse(node)
		if err != nil || parsed.Host == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || seen[node] {
			return c, fmt.Errorf("invalid or repeated upstream %q", node)
		}
		seen[node] = true
		c.Nodes[i] = node
	}
	return c, nil
}
