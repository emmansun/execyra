package scheduler

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

var (
	testTaskID    = uuid.MustParse("0190a5d0-0000-7000-8000-000000000001")
	testAttemptID = uuid.MustParse("0190a5d0-0000-7000-8000-000000000002")
)

func testManager(t *testing.T, secrets map[int][]byte, current int) *LeaseTokenManager {
	t.Helper()
	m, err := NewLeaseTokenManager(secrets, current)
	if err != nil {
		t.Fatalf("NewLeaseTokenManager: %v", err)
	}
	return m
}

func TestLeaseTokenDeterministicAndVersionPrefixed(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	m := testManager(t, map[int][]byte{1: secret}, 1)

	first, firstVersion, err := m.DeriveCurrent(testTaskID, testAttemptID, "daemon-1", 7)
	if err != nil {
		t.Fatalf("DeriveCurrent: %v", err)
	}
	if firstVersion != 1 {
		t.Fatalf("DeriveCurrent version = %d, want 1", firstVersion)
	}
	second, _, err := m.DeriveCurrent(testTaskID, testAttemptID, "daemon-1", 7)
	if err != nil {
		t.Fatalf("DeriveCurrent second: %v", err)
	}
	if first != second {
		t.Fatalf("token is not deterministic: %q != %q", first, second)
	}
	if !strings.HasPrefix(first, "k1.") {
		t.Fatalf("token = %q, want k1. prefix", first)
	}
	version, ok := ParseTokenVersion(first)
	if !ok || version != 1 {
		t.Fatalf("ParseTokenVersion(%q) = %d, %v; want 1, true", first, version, ok)
	}
	if got := m.CurrentKeyVersion(); got != 1 {
		t.Fatalf("CurrentKeyVersion = %d, want 1", got)
	}
	if !m.Verify(1, first, testTaskID, testAttemptID, "daemon-1", 7) {
		t.Fatal("Verify rejected a freshly derived token")
	}
}

func TestLeaseTokenBindsEveryField(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	m := testManager(t, map[int][]byte{1: secret}, 1)
	base, err := m.Derive(1, testTaskID, testAttemptID, "daemon-1", 7)
	if err != nil {
		t.Fatalf("Derive: %v", err)
	}

	otherTask := uuid.MustParse("0190a5d0-0000-7000-8000-000000000003")
	otherAttempt := uuid.MustParse("0190a5d0-0000-7000-8000-000000000004")
	cases := []struct {
		name      string
		token     string
		daemonID  string
		epoch     int64
		taskID    uuid.UUID
		attemptID uuid.UUID
	}{
		{"different daemon_id", mustDerive(t, m, 1, testTaskID, testAttemptID, "daemon-2", 7), "daemon-2", 7, testTaskID, testAttemptID},
		{"different epoch", mustDerive(t, m, 1, testTaskID, testAttemptID, "daemon-1", 8), "daemon-1", 8, testTaskID, testAttemptID},
		{"different task_id", mustDerive(t, m, 1, otherTask, testAttemptID, "daemon-1", 7), "daemon-1", 7, otherTask, testAttemptID},
		{"different attempt_id", mustDerive(t, m, 1, testTaskID, otherAttempt, "daemon-1", 7), "daemon-1", 7, testTaskID, otherAttempt},
	}
	seen := map[string]bool{base: true}
	for _, tc := range cases {
		if seen[tc.token] {
			t.Fatalf("%s produced the same token as base", tc.name)
		}
		seen[tc.token] = true
		if !m.Verify(1, tc.token, tc.taskID, tc.attemptID, tc.daemonID, tc.epoch) {
			t.Fatalf("%s: valid token rejected", tc.name)
		}
		// The original binding must reject the token of another binding.
		if m.Verify(1, tc.token, testTaskID, testAttemptID, "daemon-1", 7) {
			t.Fatalf("%s: token accepted for original binding", tc.name)
		}
	}
}

func TestLeaseTokenRotationKeepsOldKeyVersionVerifiable(t *testing.T) {
	secretV1 := []byte("11111111111111111111111111111111")
	secretV2 := []byte("22222222222222222222222222222222")

	mV1 := testManager(t, map[int][]byte{1: secretV1}, 1)
	oldToken, _, err := mV1.DeriveCurrent(testTaskID, testAttemptID, "daemon-1", 3)
	if err != nil {
		t.Fatalf("derive v1: %v", err)
	}

	// Rotated deployment: current=2 with previous=1 retained.
	mV2 := testManager(t, map[int][]byte{2: secretV2, 1: secretV1}, 2)
	if !mV2.Verify(1, oldToken, testTaskID, testAttemptID, "daemon-1", 3) {
		t.Fatal("rotated manager rejected a token signed with retained previous key version 1")
	}
	newToken, version, err := mV2.DeriveCurrent(testTaskID, testAttemptID, "daemon-1", 4)
	if err != nil {
		t.Fatalf("derive v2: %v", err)
	}
	if version != 2 || !strings.HasPrefix(newToken, "k2.") {
		t.Fatalf("new token = %q version %d, want k2. prefix version 2", newToken, version)
	}
	if mV2.Verify(1, newToken, testTaskID, testAttemptID, "daemon-1", 4) {
		t.Fatal("v2 token verified under key_version 1")
	}
	if mV2.Verify(2, oldToken, testTaskID, testAttemptID, "daemon-1", 3) {
		t.Fatal("v1 token verified under key_version 2")
	}

	// Removing the previous key makes v1 verification fail; it must not fall
	// back to trying the v2 secret.
	mOnlyV2 := testManager(t, map[int][]byte{2: secretV2}, 2)
	if mOnlyV2.Verify(1, oldToken, testTaskID, testAttemptID, "daemon-1", 3) {
		t.Fatal("token verified after its key version was removed")
	}
	if mOnlyV2.HasKeyVersion(1) || !mOnlyV2.HasKeyVersion(2) {
		t.Fatal("HasKeyVersion does not reflect configured versions")
	}
}

func TestLeaseTokenHashAndParseHelpers(t *testing.T) {
	secret := []byte("0123456789abcdef0123456789abcdef")
	m := testManager(t, map[int][]byte{1: secret}, 1)
	token, err := m.Derive(1, testTaskID, testAttemptID, "daemon-1", 1)
	if err != nil {
		t.Fatalf("Derive: %v", err)
	}
	hash := LeaseTokenHash(token)
	if len(hash) != 32 {
		t.Fatalf("hash length = %d, want 32", len(hash))
	}
	if !LeaseTokenHashMatches(hash, token) {
		t.Fatal("hash does not match its token")
	}
	if LeaseTokenHashMatches(hash, token+"x") {
		t.Fatal("hash matched a modified token")
	}
	if LeaseTokenHashMatches([]byte("short"), token) {
		t.Fatal("short stored hash matched")
	}
	for _, bad := range []string{"", "1.abc", "k.abc", "kx.abc", "k0.abc", "k1", "k1."} {
		if _, ok := ParseTokenVersion(bad); ok {
			t.Fatalf("ParseTokenVersion(%q) accepted malformed token", bad)
		}
	}
}

func TestLeaseTokenManagerValidation(t *testing.T) {
	if _, err := NewLeaseTokenManager(nil, 1); err == nil {
		t.Fatal("empty secrets accepted")
	}
	if _, err := NewLeaseTokenManager(map[int][]byte{0: []byte("x")}, 0); err == nil {
		t.Fatal("invalid key version accepted")
	}
	if _, err := NewLeaseTokenManager(map[int][]byte{1: {}}, 1); err == nil {
		t.Fatal("empty secret accepted")
	}
	if _, err := NewLeaseTokenManager(map[int][]byte{1: []byte("s")}, 2); err == nil {
		t.Fatal("missing current version secret accepted")
	}
	m := testManager(t, map[int][]byte{1: []byte("s")}, 1)
	if _, err := m.Derive(1, uuid.Nil, testAttemptID, "daemon-1", 1); err == nil {
		t.Fatal("nil task id accepted")
	}
	if _, err := m.Derive(9, testTaskID, testAttemptID, "daemon-1", 1); err == nil {
		t.Fatal("unconfigured key version accepted")
	}
	if m.Verify(1, "garbage", testTaskID, testAttemptID, "daemon-1", 1) {
		t.Fatal("garbage token verified")
	}
}

func mustDerive(t *testing.T, m *LeaseTokenManager, version int, taskID, attemptID uuid.UUID, daemonID string, epoch int64) string {
	t.Helper()
	token, err := m.Derive(version, taskID, attemptID, daemonID, epoch)
	if err != nil {
		t.Fatalf("Derive: %v", err)
	}
	return token
}
