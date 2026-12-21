// Package app contains the use cases, Actor/Call, validation, fingerprints and
// the idempotent executor (architecture §8). Business logic never reads HTTP
// headers or gRPC metadata: transports build a Call and pass it explicitly.
package app

import (
	"errors"
	"regexp"
	"strings"
)

// ActorKind distinguishes end users from internal services.
type ActorKind uint8

// Actor kinds.
const (
	ActorUser ActorKind = iota + 1
	ActorService
)

// Actor is the authenticated caller. The zero value is invalid. In this
// delivery identities come from the development identity stub (NOT
// production authentication); phase 8 replaces only the transport adapters.
type Actor struct {
	kind ActorKind
	id   string
}

var (
	userIDRe      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	serviceNameRe = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)
	// ErrInvalidActor is returned for identities outside the grammar.
	ErrInvalidActor = errors.New("invalid actor identity")
)

// NewUserActor validates a user id (not "system", case-insensitive).
func NewUserActor(id string) (Actor, error) {
	if !userIDRe.MatchString(id) || strings.EqualFold(id, "system") {
		return Actor{}, ErrInvalidActor
	}
	return Actor{kind: ActorUser, id: id}, nil
}

// NewServiceActor validates a service name.
func NewServiceActor(name string) (Actor, error) {
	if !serviceNameRe.MatchString(name) {
		return Actor{}, ErrInvalidActor
	}
	return Actor{kind: ActorService, id: name}, nil
}

// Kind returns the actor kind (0 for the zero value).
func (a Actor) Kind() ActorKind { return a.kind }

// ID returns the user id or service name.
func (a Actor) ID() string { return a.id }

// Valid reports whether the actor was built by a constructor.
func (a Actor) Valid() bool { return a.kind == ActorUser || a.kind == ActorService }

// IsUser reports whether the actor is an end user.
func (a Actor) IsUser() bool { return a.kind == ActorUser }

// Scope is the canonical idempotency/rate-limit scope: "user:<id>" or "service:<name>".
func (a Actor) Scope() string {
	switch a.kind {
	case ActorUser:
		return "user:" + a.id
	case ActorService:
		return "service:" + a.id
	default:
		return ""
	}
}

// Channel is the entry point of a call.
type Channel string

// Channels.
const (
	ChannelREST Channel = "rest"
	ChannelGRPC Channel = "grpc"
	ChannelCLI  Channel = "cli"
)

// Call carries the explicit per-request context every use case receives.
type Call struct {
	Actor     Actor
	RequestID string
	Channel   Channel
}
