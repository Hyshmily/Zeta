# Security Policy

## Supported Versions

Only the latest released minor version receives security updates:

| Version | Supported          |
| ------- | ------------------ |
| 2.0.x   | :white_check_mark: |
| < 2.0.0 | :x:                |

## Reporting a Vulnerability

**Do not report security vulnerabilities through public GitHub Issues, discussions, or pull requests.**

Please report vulnerabilities privately using one of the following channels:

1. **GitHub Private Vulnerability Reporting (preferred)**: [https://github.com/Hyshmily/Zeta/security/advisories/new](https://github.com/Hyshmily/Zeta/security/advisories/new)
2. **Email**: [cxm8607@outlook.com](mailto:cxm8607@outlook.com)

Include affected versions, reproduction steps or proof-of-concept details, and potential impact.

### Response SLAs

- **Initial acknowledgment**: within 48 hours.
- **Triage and severity assessment**: within 7 days.
- **Fix target**: coordinated disclosure upon patch release, targeting 30 days for critical/high issues and 90 days for moderate/low issues.

## Security Boundaries and Deployment Guidance

- **Cluster transport authentication & encryption**: Configure `zeta.transport.auth-tokens` (dual-active list for zero-downtime rotation, sent via the `x-zeta-auth` header, constant-time verified, failing with `UNAUTHENTICATED`) and PEM-based TLS / optional mTLS or Spring Boot `SslBundles` (`zeta.transport.tls.{enabled,bundle,cert-chain,private-key,trust-cert,reload}`) whenever App and Worker traffic crosses untrusted networks.
- **Diagnostic endpoint protection**: `zeta.monitor.redact-keys` defaults to `true`, rendering business keys as process-local HMAC tokens on Actuator endpoints. Redaction does not replace access control: bind management ports internally (`management.server.port`), enforce Kubernetes `NetworkPolicy`, or protect `/actuator/zeta` with Spring Security.
- **Expression evaluation**: `@ZetaCached`, `@ZetaPut`, and `@ZetaInvalidate` evaluate developer-authored SpEL expressions. Never construct annotation expressions from untrusted runtime input.
- **Deserialization & wire safety**: Control-plane frames use Zeta's bounded binary `WireCodec` (capped by `zeta.transport.max-frame-size`, hard codec limit 64 MiB) rather than Java serialization.
