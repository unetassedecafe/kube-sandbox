# Changelog

All notable changes to the kube-sandbox Hermes terminal backend plugin.
The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/).

## [0.2.3] - 2026-11-28

### Fixed
- Several environment objects of one task share one SandboxClaim. The plugin now counts them, and
  only the last one deletes the claim on cleanup. Before, a short-lived environment deleted the VM
  under the terminal that still used it.
- A command on a pod that is gone (claim deleted, being deleted, or moved to another pod) now claims
  a new pod and runs again if the exec never started. The result carries `environment_recreated`.
  Before, every later command failed at once with exit 1 and no output.
- `create()` no longer reuses a claim that is being deleted. It waits for the deletion to finish,
  then creates a new claim.

## [0.2.2] - 2026-11-24

### Fixed
- Apply the v0.2.1 websocket fix to the packaged `plugin/kubesandbox/` copy as well
  (the deployment installs `plugin/`, not the repo-root package).

## [0.2.1] - 2026-11-24

### Fixed
- exec websocket now negotiates the streaming subprotocol via `Sec-WebSocket-Protocol`
  (v5 preferred) instead of only `X-Stream-Protocol-Version`, and ends stdin with the
  v5 CLOSE frame `[0xFF, channel]`. Previously no subprotocol was negotiated and stdin
  EOF was signalled with a stray unframed byte, so any command reading stdin inside the
  sandbox (e.g. the code-execution tool's `base64 -d` file ship) hung until timeout.
  Requires k8s >= 1.31 for v5.

## [0.2.0] - 2026-11-24

### Added
- CI workflow running the offline protocol tests and compiling all sources on push/PR.
- Renovate config and a release workflow publishing a GitHub Release on `v*` tags.
- This changelog; the plugin manifest version is now released via annotated tags.

### Fixed
- `plugin/__init__.py` now exposes `register(ctx)`, which registers the
  `kube-sandbox` terminal backend. Without it the loader dropped the plugin
  ("no register() function") and `terminal.backend: kube-sandbox` failed with
  "Unknown environment type".

### Changed
- Deployments should pin a release tag (e.g. `v0.2.0`) instead of a commit SHA.

## [0.1.0] - 2026-11-24

### Added
- Initial backend: claim a gVisor micro-VM from the cluster warm pool, run every
  command through the exec websocket stream, opt-in secret files seeded
  file-only (never into the sandbox environment), claim deleted on cleanup.
