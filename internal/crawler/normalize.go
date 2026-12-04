package crawler

import (
	"errors"
	"net/url"
	"strings"
)

var ErrUnsupportedURL = errors.New("unsupported URL")

var trackingParams = map[string]struct{}{
	"fbclid": {}, "gclid": {}, "msclkid": {}, "mc_cid": {}, "mc_eid": {},
}

func Normalize(raw string, base *url.URL) (*url.URL, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, err
	}
	if base != nil {
		u = base.ResolveReference(u)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, ErrUnsupportedURL
	}
	if u.Hostname() == "" || u.User != nil {
		return nil, ErrUnsupportedURL
	}

	u.Scheme = strings.ToLower(u.Scheme)
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	port := u.Port()
	if (u.Scheme == "http" && port == "80") || (u.Scheme == "https" && port == "443") {
		port = ""
	}
	if port == "" {
		u.Host = host
	} else {
		u.Host = host + ":" + port
	}
	u.Fragment = ""
	if u.Path == "" {
		u.Path = "/"
	}

	query := u.Query()
	for key := range query {
		lower := strings.ToLower(key)
		if strings.HasPrefix(lower, "utm_") {
			query.Del(key)
		}
		if _, ok := trackingParams[lower]; ok {
			query.Del(key)
		}
	}
	u.RawQuery = query.Encode()
	return u, nil
}
