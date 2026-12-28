package scheduler

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

// Lease token format (design D3):
//
//	token = "k" || key_version || "." ||
//	        base64url(HMAC-SHA256(secret[key_version],
//	            "v2|" || key_version || "|" || task_id || "|" ||
//	            attempt_id || "|" || daemon_id || "|" || epoch))
//
// The token is a credential only, never an authorization: every ownership
// decision also verifies the authoritative Lease/Task rows (design D3/D4).
// Verification selects the secret strictly by the recorded key_version and
// compares in constant time; it never guesses versions by trying secrets.

// LeaseTokenManager derives and verifies lease tokens for the configured key
// versions (current plus optional previous for rotation).
type LeaseTokenManager struct {
	secrets        map[int][]byte
	currentVersion int
}

// NewLeaseTokenManager validates the key map and builds a manager. The current
// version must be present in secrets and every key version must be >= 1 with a
// non-empty secret.
func NewLeaseTokenManager(secrets map[int][]byte, currentVersion int) (*LeaseTokenManager, error) {
	if len(secrets) == 0 {
		return nil, errors.New("lease token manager: at least one secret is required")
	}
	if currentVersion < 1 {
		return nil, fmt.Errorf("lease token manager: current key version %d must be >= 1", currentVersion)
	}
	copied := make(map[int][]byte, len(secrets))
	for version, secret := range secrets {
		if version < 1 {
			return nil, fmt.Errorf("lease token manager: key version %d must be >= 1", version)
		}
		if len(secret) == 0 {
			return nil, fmt.Errorf("lease token manager: key version %d has an empty secret", version)
		}
		buf := make([]byte, len(secret))
		copy(buf, secret)
		copied[version] = buf
	}
	if len(copied[currentVersion]) == 0 {
		return nil, fmt.Errorf("lease token manager: current key version %d has no secret", currentVersion)
	}
	return &LeaseTokenManager{secrets: copied, currentVersion: currentVersion}, nil
}

// CurrentKeyVersion returns the configured current key version.
func (m *LeaseTokenManager) CurrentKeyVersion() int {
	return m.currentVersion
}

// HasKeyVersion reports whether a secret is configured for version.
func (m *LeaseTokenManager) HasKeyVersion(version int) bool {
	_, ok := m.secrets[version]
	return ok
}

// leaseTokenMessage is the exact HMAC input for v2 tokens.
func leaseTokenMessage(keyVersion int, taskID, attemptID uuid.UUID, daemonID string, epoch int64) string {
	return "v2|" + strconv.Itoa(keyVersion) + "|" + taskID.String() + "|" + attemptID.String() + "|" + daemonID + "|" + strconv.FormatInt(epoch, 10)
}

// Derive returns the lease token for the given key version and binding.
func (m *LeaseTokenManager) Derive(keyVersion int, taskID, attemptID uuid.UUID, daemonID string, epoch int64) (string, error) {
	if taskID == uuid.Nil || attemptID == uuid.Nil {
		return "", errors.New("lease token: task_id and attempt_id are required")
	}
	if daemonID == "" {
		return "", errors.New("lease token: daemon_id is required")
	}
	if epoch < 0 {
		return "", fmt.Errorf("lease token: epoch %d must be >= 0", epoch)
	}
	secret, ok := m.secrets[keyVersion]
	if !ok || len(secret) == 0 {
		return "", fmt.Errorf("lease token: key version %d is not configured", keyVersion)
	}
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(leaseTokenMessage(keyVersion, taskID, attemptID, daemonID, epoch)))
	signature := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return "k" + strconv.Itoa(keyVersion) + "." + signature, nil
}

// DeriveCurrent derives a token with the current key version and returns the
// token together with the version recorded on the lease/attempt.
func (m *LeaseTokenManager) DeriveCurrent(taskID, attemptID uuid.UUID, daemonID string, epoch int64) (string, int, error) {
	token, err := m.Derive(m.currentVersion, taskID, attemptID, daemonID, epoch)
	if err != nil {
		return "", 0, err
	}
	return token, m.currentVersion, nil
}

// Verify checks token against the given recorded key version in constant time.
// A missing key version or malformed token fails verification without trying
// any other secret.
func (m *LeaseTokenManager) Verify(keyVersion int, token string, taskID, attemptID uuid.UUID, daemonID string, epoch int64) bool {
	version, ok := ParseTokenVersion(token)
	if !ok || version != keyVersion {
		return false
	}
	expected, err := m.Derive(keyVersion, taskID, attemptID, daemonID, epoch)
	if err != nil {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(token), []byte(expected)) == 1
}

// ParseTokenVersion extracts the leading key_version from a token of the form
// "k<version>.<signature>".
func ParseTokenVersion(token string) (int, bool) {
	if !strings.HasPrefix(token, "k") {
		return 0, false
	}
	rest := token[1:]
	versionPart, signature, found := strings.Cut(rest, ".")
	if !found || versionPart == "" || signature == "" {
		return 0, false
	}
	version, err := strconv.Atoi(versionPart)
	if err != nil || version < 1 {
		return 0, false
	}
	return version, true
}

// LeaseTokenHash returns SHA-256(token), the only form stored in
// leases.token_hash and attempts.lease_token_hash.
func LeaseTokenHash(token string) []byte {
	sum := sha256.Sum256([]byte(token))
	return sum[:]
}

// LeaseTokenHashMatches compares a stored SHA-256 token hash with the hash of
// token in constant time.
func LeaseTokenHashMatches(stored []byte, token string) bool {
	if len(stored) != sha256.Size {
		return false
	}
	computed := LeaseTokenHash(token)
	return subtle.ConstantTimeCompare(stored, computed) == 1
}
