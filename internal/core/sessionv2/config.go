package sessionv2

import "crypto/tls"

// config.go builds the TLS parameters of the v2 session
// (docs/protocol/session_v2.md, "TLS parameters"). A config is built per
// handshake and never stored in a field: a stored tls.Config is one print
// away from showing whatever certificate someone later puts into it.

// ALPN is the original v2 protocol, also used by purpose-bound D4 sessions.
const ALPN = "corsa/2"

// Mainnet peers use a distinct ALPN. The nested D4 handshake and
// private networks retain their purpose-bound proof domains.
const mainnetALPN = "corsa/2/mainnet"

func (l Local) alpn() string {
	if l.d4Path != "" {
		return "corsa/2/overlay/mainnet"
	}
	if l.mainnet {
		return mainnetALPN
	}
	return ALPN
}

func (l Local) configureTLS(cfg *tls.Config) *tls.Config {
	cfg.NextProtos = []string{l.alpn()}
	if l.d4Path != "" {
		cfg.NextProtos = append(cfg.NextProtos, ALPN)
	}
	return cfg
}

func listenerConfig(certificates CertificateSource) *tls.Config {
	return &tls.Config{
		MinVersion:                  tls.VersionTLS13,
		MaxVersion:                  tls.VersionTLS13,
		NextProtos:                  []string{ALPN},
		GetCertificate:              certificates.GetCertificate,
		ClientAuth:                  tls.NoClientCert,
		SessionTicketsDisabled:      true,
		DynamicRecordSizingDisabled: true,
	}
}

func dialerConfig() *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		MaxVersion: tls.VersionTLS13,
		NextProtos: []string{ALPN},
		// The certificate proves nothing (certificate.go): identity is
		// proven by session_proof over this session's exporter. Skipping
		// verification is therefore the design, and it is allowed in this
		// package only (a guard test pins that).
		InsecureSkipVerify:          true, //nolint:gosec // identity is proven by session_proof, not by the certificate
		ClientSessionCache:          nil,
		SessionTicketsDisabled:      true,
		DynamicRecordSizingDisabled: true,
	}
}
