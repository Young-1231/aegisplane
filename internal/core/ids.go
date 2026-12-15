package core

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

type BackendID uint8
type TenantID string
type Seq int64
type Epoch uint64

func MustBackendID(v int) BackendID {
	if v < 0 || v > 1 {
		panic("backend ID must be 0 or 1")
	}
	return BackendID(v)
}

func newUUID() (id [16]byte) {
	rand.Read(id[:])
	id[6] = id[6]&0x0f | 0x40
	id[8] = id[8]&0x3f | 0x80
	return id
}

func formatUUID(id [16]byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

func ParseUUID(s string) ([16]byte, error) {
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return [16]byte{}, errors.New("invalid UUID format")
	}
	b, err := hex.DecodeString(strings.ReplaceAll(s, "-", ""))
	if err != nil || len(b) != 16 {
		return [16]byte{}, errors.New("invalid UUID hex")
	}
	return [16]byte(b), nil
}

func unmarshalUUID(dst *[16]byte, text []byte) error {
	id, err := ParseUUID(string(text))
	if err == nil {
		*dst = id
	}
	return err
}

type ActorUID [16]byte

func NewActorUID() ActorUID                          { return newUUID() }
func (id ActorUID) String() string                   { return formatUUID(id) }
func (id ActorUID) IsZero() bool                     { return id == ActorUID{} }
func (id ActorUID) MarshalText() ([]byte, error)     { return []byte(id.String()), nil }
func (id *ActorUID) UnmarshalText(text []byte) error { return unmarshalUUID((*[16]byte)(id), text) }

type ForkGroupID [16]byte

func NewForkGroupID() ForkGroupID                       { return newUUID() }
func (id ForkGroupID) String() string                   { return formatUUID(id) }
func (id ForkGroupID) IsZero() bool                     { return id == ForkGroupID{} }
func (id ForkGroupID) MarshalText() ([]byte, error)     { return []byte(id.String()), nil }
func (id *ForkGroupID) UnmarshalText(text []byte) error { return unmarshalUUID((*[16]byte)(id), text) }

type ManifestID [16]byte

func NewManifestID() ManifestID                        { return newUUID() }
func (id ManifestID) String() string                   { return formatUUID(id) }
func (id ManifestID) IsZero() bool                     { return id == ManifestID{} }
func (id ManifestID) MarshalText() ([]byte, error)     { return []byte(id.String()), nil }
func (id *ManifestID) UnmarshalText(text []byte) error { return unmarshalUUID((*[16]byte)(id), text) }

type LineageRootID [16]byte

func NewLineageRootID() LineageRootID                 { return newUUID() }
func (id LineageRootID) String() string               { return formatUUID(id) }
func (id LineageRootID) IsZero() bool                 { return id == LineageRootID{} }
func (id LineageRootID) MarshalText() ([]byte, error) { return []byte(id.String()), nil }
func (id *LineageRootID) UnmarshalText(text []byte) error {
	return unmarshalUUID((*[16]byte)(id), text)
}

type BlockID [16]byte

func (id BlockID) String() string                   { return formatUUID(id) }
func (id BlockID) IsZero() bool                     { return id == BlockID{} }
func (id BlockID) MarshalText() ([]byte, error)     { return []byte(id.String()), nil }
func (id *BlockID) UnmarshalText(text []byte) error { return unmarshalUUID((*[16]byte)(id), text) }
