package main

import (
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"strings"
)

// tlsPolicy is what the MQTT and WebSocket listeners accept in a handshake: the -tls-min-version,
// -tls-cipher-suites and -tls-curves flags. Its zero value for suites and curves means Go's defaults.
type tlsPolicy struct {
	minVersion uint16
	suites     []uint16
	curves     []tls.CurveID
	insecure   []string // names of the suites Go lists as insecure, for the start-up warning
}

var tlsVersions = map[string]uint16{
	"": tls.VersionTLS12, "1.0": tls.VersionTLS10, "1.1": tls.VersionTLS11, "1.2": tls.VersionTLS12, "1.3": tls.VersionTLS13,
}

// tlsCurves are the names nats-server's curve_preferences takes.
var tlsCurves = map[string]tls.CurveID{
	"CurveP256": tls.CurveP256, "CurveP384": tls.CurveP384, "CurveP521": tls.CurveP521, "X25519": tls.X25519,
	"X25519MLKEM768": tls.X25519MLKEM768, "SecP256r1MLKEM768": tls.SecP256r1MLKEM768, "SecP384r1MLKEM1024": tls.SecP384r1MLKEM1024,
}

func parseTLSPolicy(minVersion, suites string, allowInsecure bool, curves string) (tlsPolicy, error) {
	p := tlsPolicy{}
	var ok bool
	if p.minVersion, ok = tlsVersions[minVersion]; !ok {
		return p, fmt.Errorf("-tls-min-version must be 1.0, 1.1, 1.2 or 1.3, got %q", minVersion)
	}
	if suites != "" {
		if err := p.parseSuites(splitList(suites), allowInsecure); err != nil {
			return p, fmt.Errorf("-tls-cipher-suites: %w", err)
		}
	}
	if curves != "" {
		for _, name := range splitList(curves) {
			id, ok := tlsCurves[name]
			if !ok {
				return p, fmt.Errorf("-tls-curves: unknown curve %q (CurveP256, CurveP384, CurveP521, X25519, X25519MLKEM768, SecP256r1MLKEM768, SecP384r1MLKEM1024)", name)
			}
			p.curves = append(p.curves, id)
		}
		if len(p.curves) == 0 {
			return p, errors.New("-tls-curves names no curve")
		}
	}
	return p, nil
}

func (p *tlsPolicy) parseSuites(names []string, allowInsecure bool) error {
	known := map[string]*tls.CipherSuite{}
	for _, s := range append(tls.CipherSuites(), tls.InsecureCipherSuites()...) {
		known[s.Name] = s
	}
	for _, name := range names {
		// "default" is Go's own list, so that adding one old suite does not drop the current ones.
		if name == "default" {
			for _, s := range tls.CipherSuites() {
				if s.SupportedVersions[0] != tls.VersionTLS13 {
					p.suites = append(p.suites, s.ID)
				}
			}
			continue
		}
		s, ok := known[name]
		switch {
		case !ok:
			return fmt.Errorf("unknown cipher suite %q (use Go's names, such as TLS_RSA_WITH_AES_128_CBC_SHA)", name)
		case len(s.SupportedVersions) == 1 && s.SupportedVersions[0] == tls.VersionTLS13:
			return fmt.Errorf("%s is a TLS 1.3 suite; those cannot be chosen, and stay enabled", name)
		case s.Insecure && !allowInsecure:
			return fmt.Errorf("%s is insecure; add -tls-allow-insecure-cipher-suites to enable it", name)
		case s.Insecure:
			p.insecure = append(p.insecure, name)
		}
		p.suites = append(p.suites, s.ID)
	}
	if len(p.suites) == 0 {
		return errors.New("it names no cipher suite")
	}
	return nil
}

func (p tlsPolicy) apply(c *tls.Config) {
	c.MinVersion = p.minVersion
	c.CipherSuites = p.suites
	c.CurvePreferences = p.curves
}

// warn says at start-up that the listeners accept less than they would by default.
func (p tlsPolicy) warn(logger *slog.Logger) {
	if p.minVersion >= tls.VersionTLS12 && len(p.insecure) == 0 {
		return
	}
	logger.Warn("the listeners accept weaker TLS settings than the default",
		"min_version", tls.VersionName(p.minVersion), "insecure_cipher_suites", strings.Join(p.insecure, ","))
}
