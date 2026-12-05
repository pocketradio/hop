package crawler

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

var (
	errRobotsBlocked = errors.New("robots.txt disallows URL")
	errSSRFBlocked   = errors.New("resolved address is not safe to fetch")
	errDNSFailure    = errors.New("DNS lookup failed")
)

type dnsResolver interface {
	LookupIPAddr(context.Context, string) ([]net.IPAddr, error)
}

type dnsCacheEntry struct {
	ips     []net.IP
	expires time.Time
	err     error
}

type safeTransport struct {
	resolver       dnsResolver
	cache          *dnsCache
	allowPrivateIP bool
	transport      *http.Transport
}

type dnsCache struct {
	mu      sync.Mutex
	entries map[string]dnsCacheEntry
	ttl     time.Duration
}

func newSafeTransport(ttl time.Duration, allowPrivateIP bool) *safeTransport {
	if ttl <= 0 {
		ttl = time.Minute
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	safe := &safeTransport{
		resolver:       net.DefaultResolver,
		cache:          &dnsCache{entries: make(map[string]dnsCacheEntry), ttl: ttl},
		allowPrivateIP: allowPrivateIP,
	}
	transport.DialContext = safe.dialContext
	safe.transport = transport
	return safe
}

func (t *safeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return t.transport.RoundTrip(req)
}

func (t *safeTransport) dialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, fmt.Errorf("split address %q: %w", address, err)
	}
	ips, err := t.lookup(ctx, host)
	if err != nil {
		return nil, err
	}
	if !t.allowPrivateIP {
		for _, ip := range ips {
			if blockedIP(ip) {
				return nil, fmt.Errorf("%w: %s", errSSRFBlocked, ip)
			}
		}
	}

	dialer := net.Dialer{}
	for _, ip := range ips {
		conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
		if err == nil {
			return conn, nil
		}
	}
	return nil, fmt.Errorf("dial %s: %w", host, errDNSFailure)
}

func (t *safeTransport) lookup(ctx context.Context, host string) ([]net.IP, error) {
	if ip := net.ParseIP(host); ip != nil {
		return []net.IP{ip}, nil
	}
	if ips := hostsFileIPs(host); len(ips) > 0 {
		return ips, nil
	}
	if gateway := os.Getenv("HOP_HOST_GATEWAY"); gateway != "" && strings.HasSuffix(host, ".127.0.0.1.nip.io") {
		if ip := net.ParseIP(gateway); ip != nil {
			return []net.IP{ip}, nil
		}
	}
	now := time.Now()
	t.cache.mu.Lock()
	entry, ok := t.cache.entries[host]
	if ok && now.Before(entry.expires) {
		t.cache.mu.Unlock()
		return entry.ips, entry.err
	}
	t.cache.mu.Unlock()

	addresses, err := t.resolver.LookupIPAddr(ctx, host)
	ips := make([]net.IP, 0, len(addresses))
	for _, address := range addresses {
		ips = append(ips, address.IP)
	}
	if err != nil {
		err = fmt.Errorf("%w: %v", errDNSFailure, err)
	}
	entry = dnsCacheEntry{ips: ips, expires: now.Add(t.cache.ttl), err: err}
	t.cache.mu.Lock()
	t.cache.entries[host] = entry
	t.cache.mu.Unlock()
	return ips, err
}

func hostsFileIPs(host string) []net.IP {
	body, err := os.ReadFile("/etc/hosts")
	if err != nil {
		return nil
	}
	var ips []net.IP
	for _, line := range strings.Split(string(body), "\n") {
		fields := strings.Fields(strings.SplitN(line, "#", 2)[0])
		if len(fields) < 2 {
			continue
		}
		for _, name := range fields[1:] {
			if name == host {
				if ip := net.ParseIP(fields[0]); ip != nil {
					ips = append(ips, ip)
				}
				break
			}
		}
	}
	return ips
}

func blockedIP(ip net.IP) bool {
	return ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
		ip.IsUnspecified() || ip.IsMulticast() || isSharedAddress(ip)
}

func isSharedAddress(ip net.IP) bool {
	shared := &net.IPNet{IP: net.ParseIP("100.64.0.0").To4(), Mask: net.CIDRMask(10, 32)}
	return ip.To4() != nil && shared.Contains(ip.To4())
}

type robotsChecker struct {
	client *http.Client
	agent  string
	ttl    time.Duration
	mu     sync.Mutex
	cache  map[string]robotsEntry
}

type robotsEntry struct {
	rules   robotsRules
	expires time.Time
	err     error
}

type robotsRules struct {
	groups []robotsGroup
}

type robotsGroup struct {
	agents []string
	rules  []robotsRule
}

type robotsRule struct {
	allow  bool
	path   string
	length int
}

func newRobotsChecker(client *http.Client, agent string, ttl time.Duration) *robotsChecker {
	if ttl <= 0 {
		ttl = 10 * time.Minute
	}
	return &robotsChecker{client: client, agent: agent, ttl: ttl, cache: make(map[string]robotsEntry)}
}

func (r *robotsChecker) Allowed(ctx context.Context, target *url.URL) (bool, error) {
	key := target.Scheme + "://" + target.Host
	now := time.Now()
	r.mu.Lock()
	entry, ok := r.cache[key]
	if ok && now.Before(entry.expires) {
		r.mu.Unlock()
		return entry.rules.allowed(target.Path, r.agent), entry.err
	}
	r.mu.Unlock()

	robotsURL := *target
	robotsURL.Path = "/robots.txt"
	robotsURL.RawPath = ""
	robotsURL.RawQuery = ""
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, robotsURL.String(), nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("User-Agent", r.agent)
	resp, err := r.client.Do(req)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	var rules robotsRules
	if resp.StatusCode == http.StatusNotFound {
		rules = robotsRules{}
	} else if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		err = fmt.Errorf("robots.txt returned %s", resp.Status)
	} else {
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		if readErr != nil {
			err = readErr
		} else {
			rules = parseRobots(string(body))
		}
	}

	entry = robotsEntry{rules: rules, expires: now.Add(r.ttl), err: err}
	r.mu.Lock()
	r.cache[key] = entry
	r.mu.Unlock()
	if err != nil {
		return false, err
	}
	return rules.allowed(target.Path, r.agent), nil
}

func (r robotsRules) allowed(path, agent string) bool {
	if path == "" {
		path = "/"
	}
	agent = strings.ToLower(agent)
	var selected *robotsGroup
	for i := range r.groups {
		for _, name := range r.groups[i].agents {
			if name == "*" || strings.Contains(agent, name) {
				selected = &r.groups[i]
				break
			}
		}
		if selected != nil {
			break
		}
	}
	if selected == nil {
		return true
	}
	best := robotsRule{}
	for _, rule := range selected.rules {
		if strings.HasPrefix(path, rule.path) && rule.length >= best.length {
			best = rule
		}
	}
	return best.length == 0 || best.allow
}

func parseRobots(body string) robotsRules {
	var rules robotsRules
	var current *robotsGroup
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(strings.SplitN(line, "#", 2)[0])
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}
		field, value := strings.ToLower(strings.TrimSpace(parts[0])), strings.TrimSpace(parts[1])
		switch field {
		case "user-agent":
			if current == nil || len(current.rules) > 0 {
				rules.groups = append(rules.groups, robotsGroup{})
				current = &rules.groups[len(rules.groups)-1]
			}
			current.agents = append(current.agents, strings.ToLower(value))
		case "allow", "disallow":
			if current == nil || value == "" {
				continue
			}
			current.rules = append(current.rules, robotsRule{allow: field == "allow", path: value, length: len(value)})
		}
	}
	return rules
}

func retryAfter(header string) time.Duration {
	if seconds, err := strconv.Atoi(strings.TrimSpace(header)); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second
	}
	if parsed, err := http.ParseTime(header); err == nil {
		if delay := time.Until(parsed); delay > 0 {
			return delay
		}
	}
	return 0
}
