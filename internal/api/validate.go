package api

import (
	"net/netip"
	"net/url"
	"regexp"
	"strings"
	"unicode"

	"github.com/emmansun/execyra/internal/scheduler"
)

const (
	maxRepoURLLength = 2048
	maxInstruction   = 65536
)

var refNameRe = regexp.MustCompile(`^[A-Za-z0-9._/-]{1,200}$`)

// createTaskRequestBody is the POST /v1/tasks body. Pointer fields distinguish
// an absent field from an explicit zero value.
type createTaskRequestBody struct {
	Provider    *string `json:"provider"`
	RepoURL     *string `json:"repo_url"`
	Ref         *string `json:"ref"`
	Instruction *string `json:"instruction"`
	Priority    *int32  `json:"priority"`
	MaxAttempts *int32  `json:"max_attempts"`
}

type validatedCreateTask struct {
	Provider    string
	RepoURL     string
	Ref         string
	Instruction string
	Priority    int32
	MaxAttempts int32
}

// validateCreateTask enforces the management-plane task creation contract
// (tasks 6.3): enabled provider, allowlisted https/ssh repo URL without
// loopback/private targets, git ref rules, instruction size/blank checks,
// priority and max_attempts ranges.
func (s *Server) validateCreateTask(body createTaskRequestBody) (validatedCreateTask, *scheduler.Error) {
	var out validatedCreateTask

	if body.Provider == nil || *body.Provider == "" {
		return out, validationError("provider", "provider is required")
	}
	if _, ok := s.enabledProviders[*body.Provider]; !ok {
		return out, validationError("provider", "provider is not enabled")
	}
	out.Provider = *body.Provider

	if body.RepoURL == nil || *body.RepoURL == "" {
		return out, validationError("repo_url", "repo_url is required")
	}
	if err := validateRepoURL(*body.RepoURL, s.repoAllowlist); err != nil {
		return out, err
	}
	out.RepoURL = *body.RepoURL

	if body.Ref == nil || *body.Ref == "" {
		return out, validationError("ref", "ref is required")
	}
	if err := validateRefName(*body.Ref); err != nil {
		return out, err
	}
	out.Ref = *body.Ref

	if body.Instruction == nil {
		return out, validationError("instruction", "instruction is required")
	}
	if strings.TrimSpace(*body.Instruction) == "" {
		return out, validationError("instruction", "instruction is required")
	}
	if len(*body.Instruction) > maxInstruction {
		return out, validationError("instruction", "instruction must be at most 65536 bytes")
	}
	if strings.IndexByte(*body.Instruction, 0) >= 0 {
		return out, validationError("instruction", "instruction must not contain NUL bytes")
	}
	out.Instruction = *body.Instruction

	if body.Priority != nil {
		if *body.Priority < -100 || *body.Priority > 100 {
			return out, validationError("priority", "priority must be between -100 and 100")
		}
		out.Priority = *body.Priority
	}
	out.MaxAttempts = int32(s.defaultMaxAttempts)
	if body.MaxAttempts != nil {
		if *body.MaxAttempts < 1 || *body.MaxAttempts > 10 {
			return out, validationError("max_attempts", "max_attempts must be between 1 and 10")
		}
		out.MaxAttempts = *body.MaxAttempts
	}
	return out, nil
}

func validateRepoURL(raw string, allowlist map[string]struct{}) *scheduler.Error {
	if len(raw) > maxRepoURLLength {
		return validationError("repo_url", "repo_url is too long")
	}
	for _, r := range raw {
		if unicode.IsControl(r) || unicode.IsSpace(r) || r == '\\' || r == '%' {
			return validationError("repo_url", "repo_url contains an invalid character")
		}
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Opaque != "" {
		return validationError("repo_url", "repo_url must be a valid URL")
	}
	if parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return validationError("repo_url", "repo_url must not contain a query or fragment")
	}
	switch parsed.Scheme {
	case "https":
		if parsed.User != nil {
			return validationError("repo_url", "https repo_url must not contain user info")
		}
	case "ssh":
		if parsed.User == nil || parsed.User.Username() != "git" {
			return validationError("repo_url", "ssh repo_url must use the git user (ssh://git@host/path)")
		}
		if _, hasPassword := parsed.User.Password(); hasPassword {
			return validationError("repo_url", "ssh repo_url must not contain a password")
		}
	default:
		return validationError("repo_url", "repo_url scheme must be https or ssh")
	}

	defaultPort := "443"
	if parsed.Scheme == "ssh" {
		defaultPort = "22"
	}
	if port := parsed.Port(); port != "" && port != defaultPort {
		return validationError("repo_url", "repo_url must use the default port for its scheme")
	}

	host := strings.ToLower(parsed.Hostname())
	if host == "" {
		return validationError("repo_url", "repo_url must include a host")
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if isDisallowedRepoAddr(addr.Unmap()) {
			return validationError("repo_url", "repo_url host is not allowed")
		}
	} else {
		name := strings.TrimSuffix(host, ".")
		if name == "localhost" || strings.HasSuffix(name, ".localhost") {
			return validationError("repo_url", "repo_url host is not allowed")
		}
	}
	if _, ok := allowlist[host]; !ok {
		return validationError("repo_url", "repo_url host is not in the allowlist")
	}

	if parsed.Path == "" || parsed.Path == "/" {
		return validationError("repo_url", "repo_url must include a repository path")
	}
	if !strings.HasPrefix(parsed.Path, "/") {
		return validationError("repo_url", "repo_url must include a repository path")
	}
	for _, seg := range strings.Split(parsed.Path[1:], "/") {
		if seg == "" || seg == "." || seg == ".." {
			return validationError("repo_url", "repo_url contains an invalid path")
		}
	}
	return nil
}

// isDisallowedRepoAddr rejects loopback, private, link-local, multicast,
// unspecified, "this network" and CGNAT address literals.
func isDisallowedRepoAddr(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	if addr.IsLoopback() || addr.IsPrivate() || addr.IsLinkLocalUnicast() ||
		addr.IsLinkLocalMulticast() || addr.IsMulticast() || addr.IsUnspecified() {
		return true
	}
	if addr.Is4() {
		b := addr.As4()
		if b[0] == 0 {
			return true
		}
		if b[0] == 100 && b[1] >= 64 && b[1] <= 127 {
			return true
		}
		if b == [4]byte{255, 255, 255, 255} {
			return true
		}
	}
	return false
}

func validateRefName(ref string) *scheduler.Error {
	if !refNameRe.MatchString(ref) {
		return validationError("ref", "ref contains invalid characters")
	}
	if strings.Contains(ref, "..") || strings.HasPrefix(ref, "/") ||
		strings.HasSuffix(ref, "/") || strings.Contains(ref, "//") {
		return validationError("ref", "ref is not a valid git reference")
	}
	for _, seg := range strings.Split(ref, "/") {
		if seg == "" || seg == "." || strings.HasSuffix(strings.ToLower(seg), ".lock") {
			return validationError("ref", "ref is not a valid git reference")
		}
	}
	return nil
}
