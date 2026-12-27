package config

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/url"
	"os"
	"slices"
	"strings"
)

// Load reads a JSON bundle from path. Use Validate to check whether it can be published.
func Load(path string) (*Bundle, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var bundle *Bundle
	if err := json.Unmarshal(data, &bundle); err != nil {
		return nil, fmt.Errorf("decode config: %w", err)
	}
	if bundle == nil {
		return nil, errors.New("decode config: expected a bundle object")
	}
	return bundle, nil
}

// Export marshals a bundle without mutating it. Secrets are redacted by default.
func (b Bundle) Export(redactSecrets ...bool) ([]byte, error) {
	if len(redactSecrets) > 1 {
		return nil, errors.New("export config: expected at most one redaction option")
	}
	if len(redactSecrets) == 0 || redactSecrets[0] {
		b.extra = nil // Unknown fields have no redaction policy.
		b.ForwardTargets = slices.Clone(b.ForwardTargets)
		for i := range b.ForwardTargets {
			target := &b.ForwardTargets[i]
			if target.MQTT != nil {
				mqtt := *target.MQTT
				if mqtt.Password != "" {
					mqtt.Password = "***"
				}
				mqtt.Broker = redactURLPassword(mqtt.Broker)
				target.MQTT = &mqtt
			}
			if target.HTTP != nil {
				http := *target.HTTP
				http.URL = redactURLPassword(http.URL)
				http.Headers = maps.Clone(http.Headers)
				for name := range http.Headers {
					if strings.EqualFold(name, "Authorization") || strings.EqualFold(name, "Proxy-Authorization") || strings.EqualFold(name, "Cookie") || strings.EqualFold(name, "X-API-Key") {
						http.Headers[name] = "***"
					}
				}
				target.HTTP = &http
			}
		}
	}
	return json.MarshalIndent(b, "", "  ")
}

func redactURLPassword(raw string) string {
	if u, err := url.Parse(raw); err == nil && u.RawQuery != "" {
		q := u.Query()
		for key := range q {
			switch strings.ToLower(key) {
			case "token", "access_token", "key", "api_key", "apikey", "password", "secret", "signature", "auth":
				q.Set(key, "***")
			}
		}
		u.RawQuery = q.Encode()
		raw = u.String()
	}
	// Userinfo is the part preceding the last @ in the authority.
	schemeEnd := strings.Index(raw, "://")
	if schemeEnd < 0 {
		return raw
	}
	start := schemeEnd + 3
	authority := raw[start:]
	if end := strings.IndexAny(authority, "/?#"); end >= 0 {
		authority = authority[:end]
	}
	at := strings.LastIndexByte(authority, '@')
	if at < 0 || !strings.Contains(authority[:at], ":") {
		return raw
	}
	// Keep the URL import/export syntax intact for well-formed values.
	if parsed, err := url.Parse(raw); err == nil && parsed.User != nil {
		parsed.User = url.UserPassword(parsed.User.Username(), "***")
		return parsed.String()
	}
	colon := strings.IndexByte(authority[:at], ':')
	return raw[:start+colon+1] + "***" + raw[start+at:]
}
