## Summary

<!-- Describe what changed and why. -->

## Related Issue

<!-- Closes #<issue-number> / Fixes #<issue-number> (if applicable). -->

## Type of Change

- [ ] Bug fix
- [ ] Feature / enhancement
- [ ] Refactor / cleanup
- [ ] Documentation / deployment / CI
- [ ] Breaking change (public API, configuration key, wire protocol, or deployment contract)

## Checklist

- [ ] Narrowest covering Maven tests executed with OpenJDK/Temurin 21.0.8+ or 22+ (target Java 17, NullAway `ERROR`)
- [ ] `npx prettier --check .` passes
- [ ] `python3 -m unittest discover -s scripts -p "test_*.py" -v` passes (when touching scripts, workflows, POMs, metadata, wire fixtures, packaging, or docs)
- [ ] Downlevel gRPC compatibility check passes with `-Dgrpc.version=1.72.0` (if touching `transport-grpc`)
- [ ] Updated `docs/API.md` + `docs/API.zh.md` and/or `docs/EXTENSIONS.md` + `docs/EXTENSIONS.zh.md` (if public APIs, annotations, listeners, policies, customizers, or discovery SPI changed)
- [ ] Updated `META-INF/additional-spring-configuration-metadata.json` and both `docs/CONFIG.md` + `docs/CONFIG.zh.md` (if `@ConfigurationProperties` changed)
- [ ] Updated both `docs/MONITOR.md` + `docs/MONITOR.zh.md` (if endpoints or Micrometer meters changed)
- [ ] Updated `docs/DEPLOY.md` + `docs/DEPLOY.zh.md` and `CHANGELOG.md` (`[Unreleased]`) (if deployment, upgrade, or user-facing behavior changed)
- [ ] Updated `CONTEXT.md` or `docs/design/*.md` (if domain terms or design invariants changed)
- [ ] Commit messages follow the structured format in [AGENTS.md](../AGENTS.md#commit-messages) (Conventional-Commit subject, area-grouped bullet body, closing `Verification:` line)

## Verification

<!-- Paste exact commands run and pass/fail counts. -->
