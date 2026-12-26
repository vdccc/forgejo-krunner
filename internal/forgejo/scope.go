package forgejo

import (
	"errors"
	"log/slog"
	"net/netip"
	"net/url"
	"regexp"
	"strings"
)

var (
	scopeSegment = regexp.MustCompile(`^[A-Za-z0-9._-]+$`)
	errScope     = errors.New("invalid Forgejo scope: expected admin, user, org:name or repo:owner/name")
	errURL       = errors.New("expected absolute Forgejo HTTP(S) URL without credentials, query or fragment")
	errPlaintext = errors.New("use HTTPS for Forgejo outside private or development endpoints")
)

func validSegment(s string) bool {
	return s != "." && s != ".." && scopeSegment.MatchString(s)
}

func runnerEndpointPath(scope string) (string, error) {
	switch scope {
	case "admin", "user":
		return "/api/v1/" + scope + "/actions/runners", nil
	}

	kind, name, _ := strings.Cut(scope, ":")
	switch kind {
	case "org":
		if validSegment(name) {
			return "/api/v1/orgs/" + name + "/actions/runners", nil
		}
	case "repo":
		owner, repo, _ := strings.Cut(name, "/")
		if validSegment(owner) && validSegment(repo) {
			return "/api/v1/repos/" + owner + "/" + repo + "/actions/runners", nil
		}
	}
	return "", errScope
}

func runnerEndpoint(baseURL, scope string) (string, error) {
	path, err := runnerEndpointPath(scope)
	if err != nil {
		return "", err
	}
	baseURL = strings.TrimSpace(baseURL)
	u, err := url.Parse(baseURL)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(baseURL, "?#") {
		return "", errURL
	}
	switch u.Scheme {
	case "https":
	case "http":
		if !privateHost(u.Hostname()) {
			return "", errPlaintext
		}
		slog.Warn("Forgejo HTTP sends credentials in cleartext; use HTTPS outside isolated networks")
	default:
		return "", errURL
	}
	return strings.TrimRight(u.String(), "/") + path, nil
}

// Don't resolve arbitrary DNS names to decide whether to send plaintext credentials.
func privateHost(host string) bool {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.IsLoopback() || ip.IsPrivate()
	}
	host = strings.TrimSuffix(strings.ToLower(host), ".")
	if !strings.Contains(host, ".") {
		return validSegment(host)
	}
	for _, suffix := range []string{".localhost", ".svc", ".local", ".internal", ".test"} {
		if strings.HasSuffix(host, suffix) {
			return true
		}
	}
	return false
}
