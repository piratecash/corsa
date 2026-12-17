package sessionv2

import (
	"errors"
	"fmt"
)

// Mode is the session state. Only ModeV2Only may start a peer service.
type Mode int

const (
	// Inert and transition states cannot open peer sessions.
	ModeLegacyOnly Mode = iota + 1
	ModeTransition
	// ModeV2Only — v2 only: the listener closes what is not TLS, the dialer
	// never probes and never goes legacy.
	ModeV2Only
)

var modeNames = map[Mode]string{
	ModeLegacyOnly: "legacy_only",
	ModeTransition: "transition",
	ModeV2Only:     "v2_only",
}

func (m Mode) String() string {
	if name, ok := modeNames[m]; ok {
		return name
	}
	return fmt.Sprintf("mode(%d)", int(m))
}

// ErrVersionOrder is a minimum above the protocol version.
var ErrVersionOrder = errors.New("sessionv2: minimum protocol version above the protocol version")

// ModeFor validates the build's protocol range. There is only one transport.
func ModeFor(protocolVersion, minimumProtocolVersion int) (Mode, error) {
	if minimumProtocolVersion > protocolVersion {
		return 0, fmt.Errorf("%w: %d > %d", ErrVersionOrder, minimumProtocolVersion, protocolVersion)
	}
	if minimumProtocolVersion < 32 {
		return 0, fmt.Errorf("sessionv2: unsupported minimum protocol version %d", minimumProtocolVersion)
	}
	return ModeV2Only, nil
}
