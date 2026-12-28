// Package events defines typed, whitelisted audit event payloads and task_seq
// allocation helpers (design D13).
//
// Every server-generated state-transition event is written with Append inside
// the same transaction as the transition itself. The payload is a typed Go
// struct serialized by Marshal, which enforces a per-kind key whitelist so
// instruction text, lease tokens, Authorization headers, secrets, environment
// variables or raw agent output can never be persisted as event payload.
package events
