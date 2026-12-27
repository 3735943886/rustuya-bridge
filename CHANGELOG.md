# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.7-rc.3] — 2026-12-27

### Fixed
- A v3.4/v3.5 device back from a long outage reconnects within seconds even if its
  first handshake fails while it is still booting; in 0.4.7-rc.2 it could wait
  about a minute (rustuya 0.4.8-rc.3).

## [0.4.7-rc.2] — 2026-12-27

### Added
- **Python:** `await pyrustuyabridge.scan(window_secs=18)` scans the LAN once and
  returns the devices found, without a `PyBridgeServer`, broker or state file.
  Rust: `handlers::scan_lan`.

### Changed
- rustuya 0.4.8-rc.2: discovery probes every attached LAN and follows host address
  changes, and a device that fails the v3.4/v3.5 handshake (usually a wrong key)
  is no longer redialed on every announcement, only on its reconnect backoff.

## [0.4.7-rc.1] — 2026-12-22

### Fixed
- **Python:** `render_command` no longer aborts the interpreter when the request
  is a `dict` subclass that defines `__index__`; such containers (and nested
  ones, which used to become numbers) now convert as containers.
- **Python:** the wheel is built with `panic = "unwind"` (new `release-py`
  profile), so an internal panic raises `PanicException` instead of aborting
  the host Python process. The binary and Docker image still abort.
- Cache mode: a device whose state changed right as the seed phase ended could
  miss its retained snapshot until its next DP change. The seed flag is now
  checked and flipped under the pending-set lock.

### Changed
- rustuya 0.4.8-rc.1.

## [0.4.6] — 2026-11-15

### Added
- A device's `905` message carries a `reason` — `not_located`, `refused`,
  `unreachable`, `dial_timeout`, `handshake_timeout`, `silent`, `closed`,
  `protocol`, or `dial_failed` with the OS error as `detail` — and `914` carries
  the driver's error as `detail` (rustuya 0.4.7's `watch_failure`). `errorCode`
  and `errorMsg` are unchanged.

### Fixed
- A device that rejects the local key no longer ends up reported as `905`
  (unreachable): the auth failure and the dropped link arrive on separate
  watches, and whichever the listener saw last decided the message. The message
  is now computed from the connection state, auth error and failure reason
  together, and published when it changes. A v3.1–v3.3 device with a wrong key
  stays `914` across reconnects instead of flapping through `0`.

### Changed
- **Breaking (Python):** `PyBridgeServer` raises `TypeError` for a keyword argument
  it doesn't know. It used to ignore one silently, so a misspelled option such as
  `mqtt_username` for `mqtt_user` looked accepted and took no effect. Code passing an
  unknown keyword now fails at construction; correct the name or drop it.

## [0.4.5] — 2026-11-04

### Fixed
- `remove`/`clear` no longer clear another device's retained messages. The
  scavenger searched the payload for the removed device's quoted name and cid,
  so a DP key or string value equal to either (`"1"`, `"white"`) matched an
  unrelated device, and with `{id}` in the topic a device sharing the name or cid
  was cleared too. An `{id}` in the topic now decides alone; `{name}`/`{cid}`
  without `{id}` only fall back to the quoted id. A topic with no identifier still
  searches the payload for all three, and can still collide.
- A broker connection loss no longer leaves the root unclaimed. The will clears
  `{root}/bridge/config` on an unclean disconnect and nothing restored it until
  the next registry change, so a second instance started in that gap took over and
  shut the first one down. The bridge now resends its sentinel unchanged after
  reconnecting, unless another instance has taken over in the meantime.
- Device responses now fill `{name}` in `mqtt_message_topic`, matching the device's
  status messages. It rendered empty before (`msg/response//<id>`, or a single
  `msg/response/` shared by every device on a `{name}`-only template), so
  subscribers on those topics need updating. With `{name}` in the template the
  response payload also gains `name`; other templates are unchanged.

### Changed
- Update `pyo3` and `pyo3-async-runtimes` to 0.30, with `pyo3-log` 0.13.5.

### Validation
- 159 Rust tests and workspace Clippy pass.
- 78 MQTT-backed integration tests, the protocol-version matrix and the 1000-device
  fleet test pass. New contract tests pin retain and scavenger behaviour, the wire
  format, command addressing and behaviour across a broker outage. Each regression
  they guard was confirmed caught by breaking the code on purpose.

## [0.4.4] — 2026-10-18

### Fixed
- Require `rustuya` 0.4.6: devices with a missing IP or an automatic protocol
  version wait for discovery to resolve both before TCP connection. This also
  applies to startup restoration and avoids reporting TCP-only success while
  the actual protocol version is still unknown. Retry uses the existing driver
  backoff, with no bridge-level resolution state or retry loop.
- Report a configuration error when discovery is unavailable and either IP or
  protocol version still needs discovery; an explicit IP alone is insufficient.

### Validation
- 155 Rust tests and workspace Clippy pass.
- 26 MQTT-backed integration tests pass, including known-IP/Auto registration
  and cold-start restoration against a reachable device that announces its
  version only after proving no premature TCP connections occurred.

## [0.4.3] — 2026-10-18

### Added
- `bridgectl install/upgrade --version VERSION` selects an exact release, including
  downgrades, with optional `v` prefix and `--version=VERSION` syntax. Existing
  checksum verification and service-state preservation apply to selected releases.

### Changed
- Require `rustuya` 0.4.5. Addressless `add` and startup restoration create a
  device immediately; discovery misses retry through the driver's existing
  connection backoff, and later announcements wake it without re-registration.
- Report first connection/discovery failures as `905`, replaying current state
  when the listener attaches without reporting initial pending as a failure.
  Status queries check actual driver state instead of assuming a registered
  driver is online.

### Validation
- 154 Rust tests, workspace Clippy, and 24 MQTT-backed Python integration tests
  pass, including late discovery and cold-start recovery without a saved address.
- `bridgectl` release-selection tests and ShellCheck pass.

## [0.4.2] — 2026-10-18

### Changed
- Raise the minimum `rustuya` version to `0.4.4`. Refresh compatible dependencies
  before CI and Docker builds; keep generated `Cargo.lock` files out of source control.
- Process MQTT commands through a bounded queue with at most 100 concurrent
  requests, and manage request, scan and retained-cleanup work within each bridge cycle.
- Resolve addressless devices through LAN discovery instead of dialling a
  placeholder IP. Registration waits up to `scan_window_secs` and reports a
  discovery timeout; startup resolves devices concurrently.
- Remove the periodic device-listener idle log timer.

### Fixed
- Abort and await tasks that exceed shutdown deadlines. Abort-on-drop handles
  and cancellation guards also clean up tasks when the server or a running
  future is dropped, including cancellation while joining shutdown tasks.
- Drain accepted MQTT messages and wait for all outstanding QoS1 acknowledgements,
  including the retained configuration clear, before disconnecting.
- Reject malformed broker ports and unsupported URL schemes rather than falling
  back to port 1883; support bracketed IPv6 broker addresses.
- Report final state-save failures and closed MQTT channels. Serialize state
  saves and use RAII temporary files to clean up failed or cancelled writes.

### Validation
- 151 Rust tests and workspace Clippy checks pass.
- Python broker-backed tests cover shutdown, discovery, in-place reconfiguration,
  retained cleanup, and onboarding plus clearing a 1,000-device fleet.

## [0.4.1] — 2026-10-06

### Changed
- Update `rustuya`, `rustuya-core` and `rustuya-tokio` from `0.4.2` to
  `0.4.3`. The minimum dependency version is now `0.4.3`, including for
  source installs and Python builds.
- Include upstream's warning when reconnect backoff reaches its maximum
  during an outage, and its fix for re-registering a device after dropping
  its previous handle.
- Update `rlimit` from `0.10` to `0.11`.

## [0.4.0] — 2026-09-30

First stable release of the `0.4` line, promoting the `0.4.0-dev` …
`0.4.0-dev.2` series (see the entries below for the full history: rustuya's
sans-I/O device layer, in-place `reconfigure` without fleet reconnects, and
`render_command` for clients).

### Changed
- **Depend on `rustuya` `0.4` (stable, resolves to `0.4.2`)**, up from the
  `0.4.0-beta.3` pre-release (`0.4.0`/`0.4.1` are yanked upstream). The
  crate's `src/` is byte-identical to `beta.3` — the promotion only changes
  metadata — so there is no bridge API or behavior change. The full test
  suite (Rust units, and the Python default, version-matrix and fleet-scale
  suites) passes against the stable crate.
- **Minimum Rust for source builds is now 1.89** (`cargo install`), inherited
  from stable `rustuya`, up from 1.88. Release binaries, the Docker image and
  the PyPI wheels are unaffected.

## [0.4.0-dev.2] — 2026-09-27

### Added
- **`render_command` (Rust `payload::render_command`, Python
  `pyrustuyabridge.render_command`)**: the inverse of the bridge's command
  parsing, for clients. A request object and the command topic template in,
  the `(topic, payload)` to publish out. With `{dp}` in the template, a `set`
  of one scalar DP takes the documented single-DP form (`…/set/<id>/<dp>`
  with the bare value, e.g. `false`); a multi-DP `set` stays one request
  object so the device gets one command; other actions are the request object
  too. A placeholder the request has no value for is filled with `-` and that
  field is sent as `null`, so the filler is never read as a target. Every
  result is checked against the bridge's own topic matching and
  `parse_mqtt_payload`; `None` when the request cannot be expressed on the
  template. Clients (rustuya-manager, rustuya-local) used to render only
  `{action}`/`{id}`, leaving a literal `{dp}` in the topic. No bridge
  behavior change.

## [0.4.0-dev.1] — 2026-09-25

> **Pre-release.** `rustuya` upstream is still beta (`0.4.0-beta.3` on
> crates.io as of this tag) — this line will keep moving until it cuts a
> stable `0.4.0`.

### Changed
- **Depend on `rustuya` `0.4.0-beta.3`**, up from `beta.2`. Upstream hardening
  from a security review of the 0.4-sansio branch: discovery no longer trusts
  an unauthenticated announcement's claimed `ip` — the datagram's source
  address must match it by default (`require_source_match`), closing a
  LAN-spoofable redirect of a linked device's reconnect target. Also bounds
  discovery memory (`max_entries`/`max_devices`), validates announced
  id/productKey/ip, zeroizes key material on drop, and fixes an IPv6 dial
  address, local-IP auto-detection on isolated LANs, a poisoned discovery
  mutex, and a pre-1970 clock. No bridge API or behavior change — the bridge
  only uses `rustuya::tokio`'s high-level `Discovery::new()`/`Device`/etc., and
  the full test suite (Rust units, and the Python discovery/version-matrix/
  fleet-scale suites, which exercise the no-IP discovery-registration path
  `require_source_match` gates) passes unchanged.

### Fixed
- **pyrustuyabridge's embedded PyPI readme still described 0.3's reconfigure
  behavior.** It told embedders to wrap `PyBridgeServer` in a recreate loop
  because `start()`/`start_async()` "returns on reconfigure" — true in 0.3,
  false since 0.4's in-place restart (`reconfigure` no longer exits). The
  section now describes the actual behavior: `start()`/`start_async()` return
  only on `stop()`/`close()`/a signal, and a config change costs no reconnects.

## [0.4.0-dev] — 2026-09-07

The 0.4 line. Two themes: the device layer moves to rustuya 0.4 (the sans-I/O
`rustuya-core` FSM plus the `rustuya-tokio` driver), and a config change stops
requiring an operator to restart the process.

> **Pre-release.** `rustuya` upstream is still beta (`0.4.0-beta.2` on
> crates.io as of this tag) — this line will keep moving until it cuts a
> stable `0.4.0`.

### Added
- **In-place restart.** `reconfigure` restarts the bridge *inside its own
  process* instead of exiting and hoping something restarts it. `run()` is now a
  loop over cycles, each owning a context on a per-cycle token that is a child of
  the process-lifetime shutdown token — so a config change ends a cycle without
  touching the token an embedder holds, while an external `stop()` still
  propagates down. When both happen at once, shutdown wins. This has to be
  in-process rather than an `exec`: the bridge also ships as a PyO3 extension,
  where re-executing the binary would take the host interpreter with it.
- **A config change no longer disconnects the fleet.** The restart hands the live
  device connections to the next cycle rather than rebuilding them, so applying a
  topic or retain change to a thousand devices costs zero reconnects. Device
  configuration is orthogonal to bridge configuration — a `reconfigure` changes
  topics, never keys or addresses — so a carried-over connection is by
  construction still the right one. This covers strictly more than per-field hot
  reloading could: the `mqtt_retain` mode flip reshapes the cache and re-runs the
  seed phase, and a broker change opens a new connection.
- **`--scan-window-secs` / `SCAN_WINDOW_SECS`** (default 18) bounds how long a
  `scan` collects results. rustuya 0.4 deliberately has no library-side scan
  cadence, so the choice is the bridge's; the default is tinytuya's `SCANTIME`,
  the reference scanner users compare against.
- **`errorCode 914` (wrong key or version) is now reported proactively.** In 0.3
  it could only surface as the error return of a `request()` call, so a
  misconfigured device stayed silent until someone tried to command it.
- **Bus lag is logged.** rustuya 0.4 surfaces a slow-consumer gap as an
  observable event rather than a silent drop; at fleet scale it is the signal
  that the bridge is falling behind its devices.
- **`set_config` says when a patch cannot take effect.** The six settings it
  manages have no CLI flag or env var, so for the binary the config file always
  governs — but an embedder's `PyBridgeServer(...)` kwargs *are* its command
  line, and those outrank the file. Patching a setting pinned that way used to
  write the file, restart, and change nothing, with a response reporting success.
  It now warns and lists the names in the response as `pinned_elsewhere`.
- **A wire transcript at `RUST_LOG=rustuya_tokio=trace`.** Every frame sent and
  decoded, per device, with non-printable bytes escaped rather than replaced —
  a garbled payload is exactly the case worth reading, and `from_utf8_lossy`
  maps every bad byte to the same character. A peer hang-up is now logged too:
  "the device closed on us" and "we gave up on a silent link" produce the same
  offline state and had the same (empty) log.
- **`devices_updated_at` on the retained `{root}/bridge/config` topic.** A
  millisecond timestamp of the last time a device was added, removed, or
  cleared, so a client can tell the registry changed without subscribing to
  or polling the (paginated, potentially large) `status` response — it can
  just watch this field move and re-pull `status` when it does. Piggybacks on
  the existing `save_debounce_secs` flush that already persists registry
  changes to disk, so a burst of changes republishes once. Resets on
  `reconfigure` (the restart republishes `bridge/config` fresh regardless of
  whether devices changed).

### Changed
- **BREAKING (MQTT): `set`/`get`/`request` are fire-and-forget.** The Tuya LAN
  protocol carries no request/response token, so nothing can correlate a reply to
  a request; 0.3 treated the next frame as "the" reply and 0.4 drops the
  pretence. An `ok` now means *accepted* — the command reached a connected device
  — not *applied*. The resulting state change arrives on the event topic as it
  always did, and an `error` still means the device was not reachable.
- **The device listener is delta-driven.** 0.3 tore down and rebuilt a
  `unified_listener` over the whole fleet whenever any single device changed;
  now three keyed stream maps are updated by typed `DeviceUpdate` deltas. The
  delta carries the `Device` handle rather than an id to look back up, which is
  what makes instance replacement race-free.
- **Connection state is synthesised from watches, not read off the frame
  stream.** 0.4 treats it as state rather than an event. The published payloads
  are unchanged (`0` connected / `905` offline), so MQTT consumers are
  unaffected. Registering a fleet no longer emits a fleet-sized burst of
  spurious "offline" — the watches subscribe with `from_changes`.
- **`scan` is a window on the bridge's shared discovery** rather than a scanner
  spun up per request, so devices already known passively are reported
  immediately.
- **Devices without an `ip` no longer block registration.** Registration takes
  the address discovery already holds for the device, and only when it has never
  been announced does the device dial TEST-NET-1 (RFC 5737, never a real host)
  with discovery linked — the failed dial elicits an active probe and the
  answering announcement rewakes the actor with the real address. That is the
  same path that self-corrects a device whose IP later changes, so "never
  located" and "moved" are one mechanism.
- **The connect-storm cap is an object, not a global.** 0.3's
  `set_connect_concurrency` became a shared `ConnectLimiter`. Same
  `--connect-concurrency` knob and default (128); it now applies to devices built
  after a restart rather than to ones that survived it.
- **`install_panic_logging` / `maximize_fd_limit` moved into the bridge.** They
  were rustuya functions; setting a process's panic hook and rlimits is the
  application's call, not a library's.
- **`BridgeServer` takes the CLI/env layer and applies the config file itself**,
  once per cycle. A restart has to replay the layering to pick up a file edit —
  merging a file into an already-merged config cannot work, since `merge` fills
  only `None` fields. This also settles the precedence question a restart raises:
  CLI/env keeps winning over the file, exactly as at startup.
- **The duplicate-instance probe runs on startup only.** A restart is the one
  case where the retained sentinel found is guaranteed to be our own.

### Fixed
- **A device with no configured `version` never worked properly.** Registering
  by id alone is the point of discovery-backed config, and it had two faults
  underneath it. `Version::Auto` stamped `"aut"` as its 15-byte wire header
  instead of v3.3's (upstream), so a v3.3 device's own status pushes stopped
  being recognised as headered and reached the bridge as raw ciphertext —
  the `Non-UTF8 payload` warnings. And nothing ever *resolved* `Auto`: the core
  does not probe and the discovery rewake carried only an address, so the device
  ran the v3.3 dialect forever. Invisible for a real v3.3 device; for a v3.4 one
  a silent ten-second flap, because v3.4's handshake is exactly what v3.3 lacks
  — the TCP connect alone reads as connected and the device hangs up on the
  first frame outside a session it never negotiated. Registration now resolves
  address *and* version from discovery together (as the library's own examples
  do), and an announcement's version rides the rewake so a cold start resolves
  too.
- **A device added without an `ip` could never connect.** Only a *first*
  sighting carried an address to a registered device, and discovery dedupes
  announcements against a TTL cache that each announcement refreshes — so for a
  device that keeps announcing, the first sighting is the only one there will
  ever be. Since the bridge listens from startup, that sighting had almost always
  already happened by the time an operator ran `add`, leaving the device
  redialling the TEST-NET-1 placeholder forever. Measured against a `tuyamock`
  announcer: 0.3 connected in 0.3s, 0.4 was still down after 150s. Fixed on both
  sides — registration now reads discovery's cache, and upstream a repeat
  announcement carries the cached address rather than waking the device with
  nothing.
- **Upstream: a device linked to `Discovery` never died.** The route registry
  that makes the reconnect fast-path O(1) held a *strong* sender to each device's
  actor, which kept the actor's receiver open forever — so dropping every
  `Device` handle never stopped the driver task, and since the route is only
  pruned when the channel closes, nothing ever removed it either. A `clear` of a
  thousand-device fleet left a thousand actors reconnecting to devices the
  operator had just deregistered. Fixed upstream by storing a `WeakSender`.

### Removed
- **The supervisor requirement for applying config.** `reconfigure` no longer
  exits, so the `INVOCATION_ID`/`JOURNAL_STREAM` supervisor detection and its
  warning are gone. A supervisor is still worth running for boot and crash
  recovery — just not to change a topic.

## [0.3.0] — 2026-07-02

First stable release of the `0.3.0` line, promoting the `0.3.0-rc.1` …
`0.3.0-rc.28` series (see the entries below for the full history). Alongside
the promotion this release pins the stable upstream and fixes three latent
correctness traps found in a pre-release audit.

### Changed
- **Depend on `rustuya` `0.3.0` (stable)**, up from the `0.3.0-rc.9`/`rc.10`
  pre-release. No bridge API change — the bridge's `unified_listener`,
  `Scanner::scan_stream()`, and `install_panic_logging()` entry points are
  unchanged across the promotion, and the full test suite passes against the
  stable crate.

### Fixed
- **State file could be truncated by a save-vs-save race at shutdown.**
  `write_atomic` wrote to a single fixed temp path (`<state>.tmp`). At a busy
  shutdown two saves can run concurrently — the debounce task's cancel-branch
  save and `close()`'s own final save — and share that temp file, interleaving
  truncating writes and then `rename`-ing a torn file over the real state.
  `load_state` treats a parse failure as an empty map, so the next boot could
  come up having silently lost the entire device registry. Each write now uses a
  unique per-call temp name (`<state>.tmp.<pid>.<seq>`), so concurrent saves are
  self-contained and whichever renames last is always a complete file.
- **Retain scavenger's message-topic match was dead code.** The event topic is
  stored `{root}`-substituted but the message topic was stored raw, so the
  scavenger compiled its message-topic regex from a template still containing a
  literal `{root}` (which `compile_topic_regex` escapes rather than expands) —
  the precise topic match for the message/error topic could never fire. It
  worked in practice only via the payload id-injection fallback; a message
  template whose payload didn't embed the identifier would have orphaned its
  retained. The scavenger now substitutes `{root}` before compiling, matching
  the event-topic path.
- **Retain scavenger could drop a target coalesced during its final teardown.**
  A `remove`/`clear` arriving in the small window after the last (dry) pass but
  before the task's `disconnect().await` was accepted into the coalescing
  channel that the exiting task would never read again, orphaning that device's
  retained. The task now retires the coalescing channel under the same lock the
  sender uses: a late target is drained and swept in one more pass, or the
  channel is cleared so the caller spawns a fresh scavenger — closing the race.

### Documentation
- **`docs/internals.md` §3.3 (active vs passive) corrected.** It described the
  classification as "any `dps` field (root or nested under `data`)", which
  contradicts the code (`is_passive = data_dps.is_none()`) and the README: the
  discriminator is the nested `data.dps` **wrapper**, so a root-level `dps`
  (a `DP_QUERY` response) is **passive**, not active.
- §10.7 referenced a non-existent constant `TOPIC_WILDCARD_KEYS`; the actual
  constant is `TOPIC_VARS`.

## [0.3.0-rc.28] — 2026-06-29

### Added
- **`set_config` command (alias `configure`) to change topic/template/retain
  settings over MQTT.** Patches any of `mqtt_command_topic`, `mqtt_event_topic`,
  `mqtt_message_topic`, `mqtt_scanner_topic`, `mqtt_payload_template`, or
  `mqtt_retain` into the config file (atomic write), returning a per-field
  `{from, to}` diff and `reconfigure_required`. Changes apply on the next
  `reconfigure`/restart (the bridge reads these only at startup); pass
  `apply: true` to chain the `reconfigure` automatically. Requires `--config`;
  empty or MQTT-wildcard (`+`/`#`) topics are rejected.

### Changed
- **BREAKING: the six topic/template/retain settings are now
  config-file/`set_config` only — no CLI flag, no env var.**
  `mqtt_command_topic`, `mqtt_event_topic`, `mqtt_message_topic`,
  `mqtt_scanner_topic`, `mqtt_payload_template`, and `mqtt_retain` lost their
  `--mqtt-*` flags and `MQTT_*` environment variables so the config file (and
  `set_config`) is their single source of truth — a runtime `set_config` write
  can no longer be silently overridden by an env var that wins on the next
  restart. If one of these env vars is still set, the bridge ignores it and logs
  a warning at startup. `mqtt_root_topic` and every other setting keep their
  usual CLI/env path. Migrate any `MQTT_EVENT_TOPIC`/`MQTT_RETAIN`/etc. into the
  config file (mount one in Docker).

## [0.3.0-rc.27] — 2026-06-29

### Changed
- **Bumped `rustuya` from `0.3.0-rc.7` to `0.3.0-rc.9`.** This pulls in two
  upstream improvements: device connect now accepts IPv6 literals, link-local
  zone ids, and NAT64-synthesized addresses (the connect path passes
  `(host, port)` as a tuple instead of `format!("{addr}:{port}")`, which
  mangled bracketless IPv6), and the crypto stack moves to `aes-gcm` 0.11.0
  final — clearing the last pre-release dependency from the tree. No bridge
  code change; both are transparent through the dependency.

## [0.3.0-rc.26] — 2026-06-23

### Fixed
- **Mass `clear` / `remove` could strand retained device state on large fleets.**
  The retain scavenger collected retained messages in a single window that ended
  on the first `> scavenger_timeout_secs` idle gap, then cleared only what it had
  seen — with no retry. The broker delivers retained once per `SUBSCRIBE`, so a
  gappy or slow replay (a large fleet on a cold or loaded broker) left most
  retained uncleared, surfacing as intermittent "scavenger left orphans"
  failures. It now sweeps in **repeated passes** — re-subscribe, collect, clear —
  stopping only when a pass clears nothing, so scavenging no longer bets the whole
  sweep on one uninterrupted replay. (The scale tests' orphan check was also
  broadened to assert *every* retained topic under the root is cleared, not just
  `event/state`, so a half-done scavenge can't pass as green.)

### Changed
- **Single-source versioning across the workspace.** The bridge crate and the
  `pyrustuyabridge` wheel now both inherit their version from
  `[workspace.package].version` in the root `Cargo.toml` (via
  `version.workspace = true`); the PyPI package keeps following automatically
  through maturin's `dynamic = ["version"]`. Previously `pyrustuyabridge`
  carried its own `0.2.x` line (an accident of starting later at `0.1`),
  drifting from the bridge's `0.3.x`. The wheel is realigned to the unified
  `0.3.0-rc.25`, so a single edit now bumps every artifact. The
  `[profile.release]` is likewise consolidated at the workspace root (one
  `opt-level = 3` profile); the wheel's separate size-optimized profile is
  dropped (Cargo ignores `[profile.*]` in non-root members anyway).

## [0.3.0-rc.25] — Python 0.2.0-rc.25 — 2026-06-14

### Added
- **Bridge `version` in the retained `{root}/bridge/config` topic.** The
  payload now carries the running bridge version (`CARGO_PKG_VERSION`), so
  dashboards/operators can read which build is live without inspecting the
  deployment. Injected at publish time, not a config field, so it never
  round-trips through the config file.

### Fixed
- **TLS (`mqtts://`) was fully broken.** The transport was built with an empty
  root-certificate store, so every `mqtts://`/`ssl://` handshake failed with
  `NoValidCertInChain` — TLS never connected to any broker. It now loads the
  platform's native root CAs, so `mqtts://` validates against public-CA brokers.
  Plaintext `mqtt://` is unaffected.
- **`add` now accepts `local_key`/`localKey`/`localkey` as aliases for `key`.**
  The README documented `local_key` as an alias, but the `add` command parser
  ignored it (the aliases existed only on the persisted config struct), so an
  `add` using `local_key` silently registered the device with no key.

### Security
- **MQTT credentials no longer published to `{root}/bridge/config`.** `mqtt_user`
  and `mqtt_password` now carry `#[serde(skip_serializing)]`, so they are stripped
  from the retained config snapshot (previously the full running `Cli` — including
  both — was serialized verbatim). Any broker client with read access to the topic
  could otherwise read the bridge's credentials, which matters on brokers with
  per-client accounts/ACLs or hosted brokers. Input via CLI/env/config file is
  unaffected. Credentials embedded inline in the broker URL still serialize — use
  the user/password flags or env vars to keep them off the wire.
- **Bumped PyO3 0.28 → 0.29** (with `pyo3-async-runtimes` 0.29 and `pyo3-log`
  0.13.4) for the `pyrustuyabridge` binding, clearing two Dependabot advisories
  on `pyo3 < 0.29` (GHSA-36hh-v3qg-5jq4 high — OOB read in PyList/PyTuple
  `nth`/`nth_back`; GHSA-chgr-c6px-7xpp moderate — missing `Sync` bound on
  `PyCFunction::new_closure`). Neither vulnerable API is used by the binding;
  the bump removes the alerts. The abi3 floor stays at `py39` to match
  `requires-python = ">=3.9"`.

## [0.3.0-rc.24] — Python 0.2.0-rc.24 — 2026-06-11

### Fixed
- **Fleet-scale fan-out reset connections under MQTT QoS1.** A name-addressed
  `set`/`get` (or a gateway cascade) emits hundreds of device-event deltas and
  per-id responses at once. The bridge published everything at QoS1, and the
  burst of per-message PUBACK round-trips plus rumqttc's in-flight window (100)
  stalled the MQTT event loop long enough to starve the device actors' runtime —
  ~60% of a 500-device fleet's connections dropped, so those devices missed the
  command and their responses were lost (~99/500 delivered). Two changes fix it:
  - Live/transient messages (device-event deltas, error/connect notices, command
    responses) now publish at **QoS0**; retained state (per-device snapshots, the
    bridge-config sentinel) stays **QoS1**. A dropped live delta self-heals via
    the next push or the retained snapshot.
  - The main publish loop hands each message to a non-blocking `try_publish`
    (a pending slot flushed at the loop top) instead of `publish().await`.
    Awaiting `publish()` in the same `select!` as `eventloop.poll()` starved the
    poll that drains PubAcks to free the in-flight window — a self-deadlock under
    a QoS1 burst. This mirrors the try_publish+poll interleave `clear_and_flush`
    already uses, so even a cache-mode (retain=on) 500-device concurrent control
    stays stall-free.
  A 500-device name fan-out now completes with **0 connection resets** in both
  pass-through and cache mode.

### Changed
- Fan-out (`set`/`get`/`request`/`sub_discover` to a name or gateway cascade) now
  runs **bounded-concurrent** (100 in flight) instead of strictly sequential —
  a 500-device set is serviced in a few waves rather than 500 back-to-back trips
  — and the outbound MQTT channel capacity is raised to 4096 to absorb a
  whole-fleet transient without shedding.

### Testing / CI
- New name-fan-out + heartbeat-survival scale test (default **500** devices) and a
  **1000-device** mock fleet-scale CI job; the broker-backed test gate now **fails**
  (rather than skips) when no broker is reachable in CI.

## [0.3.0-rc.23] — Python 0.2.0-rc.23 — 2026-06-10

### Fixed
- **Python binding: shutdown-time process abort.** During a graceful shutdown a
  tokio worker still draining could forward a log record to Python via pyo3-log;
  acquiring the GIL from that non-main thread once the interpreter had begun
  finalizing made CPython forcibly terminate the thread (`PyThread_exit_thread`
  → `pthread_exit`), whose forced unwind aborts the process at our
  `panic = "abort"` nounwind boundary. The binding now installs a
  `ShutdownSafeLogger` wrapper that drops Python log forwarding from the moment
  shutdown is requested (`stop()`/`close()`) until the next `start()`, bracketing
  the dangerous cancel → drain → exit window. Steady-state logging is unchanged;
  only shutdown-time records are dropped from Python logging (rustuya's panic
  hook still writes to raw stderr regardless). `Py_IsFinalizing` is 3.13+ and
  unavailable on the abi3 (≥3.9) limited API, so the window is bracketed by the
  shutdown request rather than detected directly.

### Changed
- **Bumped `rustuya` `0.3.0-rc.6` → `rc.7`.** Pulls in *replay latched status to
  listeners* — a device that had already latched a status before a listener
  attached now replays it, fixing a large-fleet straggler tail where the last
  few devices never surfaced their state — plus safe panic-hook output.

## [0.3.0-rc.22] — Python 0.2.0-rc.22 — 2026-06-09

### Added
- **Panic logging for background tasks.** `setup()` now installs
  `rustuya::install_panic_logging()` (new in `rustuya` `0.3.0-rc.6`), a global
  hook that routes every panic — including those on background
  connection-establishment threads — through the `log` facade (so it reaches
  `pyo3-log` in the Python binding) with its `file:line:col` location and a
  best-effort backtrace, before the default hook aborts. Under our release build
  (`panic = "abort"` + `strip`) such a worker panic would otherwise vanish to
  raw stderr with no symbols; the location survives even stripped. Added to
  diagnose an intermittent panic seen during large-fleet mock testing.

### Changed
- **Bumped `rustuya` `0.3.0-rc.5` → `rc.6`** for `install_panic_logging()`.

## [0.3.0-rc.21] — Python 0.2.0-rc.21 — 2026-06-09

### Added
- **`--connect-concurrency` (`CONNECT_CONCURRENCY`, default 128).** Caps how
  many devices establish a connection at once, taming the onboarding "connect
  storm" when a large fleet is added in one go: a 1000-wide add otherwise fires
  1000 simultaneous handshakes that saturate the runtime, so early-connected
  devices miss their idle/heartbeat window and drop into a reconnect storm that
  may never converge. The permit is held only during the handshake (an idle
  connection is cheap), so steady-state heartbeats are unaffected. `0` =
  unbounded. Bumps `rustuya` `0.3.0-rc.4` → `rc.5` for the underlying cap.

### Fixed
- **Lifted rumqttc's 10 KiB client packet cap.** rumqttc defaults
  `max_outgoing_packet_size` to 10 KiB and refuses any larger publish
  *client-side, before it reaches the broker* — surfacing as a misleading
  "greater than the broker's maximum packet size of '10240'" and wedging the
  connection on a retry loop that blocks all publishes. A big `status` reply or
  multi-DP snapshot could stall everything. Raised the client cap to 1 MiB (the
  broker still enforces its own).
- **`status` is now paginated.** It serialized every registered device into one
  reply (~127 KB for 1000 devices), which the above cap refused. It now returns
  the id-sorted `[offset, offset+limit)` window (default 50, max 500) always
  alongside the full `device_count` plus `offset`/`limit`/`returned`/`has_more`.
  Small fleets (≤ 50) are unchanged bar the added metadata.

## [0.3.0-rc.20] — Python 0.2.0-rc.20 — 2026-06-08

### Changed
- **Bumped `rustuya` to `0.3.0-rc.4`.** Pulls in tinytuya payload-parity
  hardening — device22 now layers on the base version (v3.4/v3.5 keep the
  modern `Control` envelope), v3.2 is treated as device22 with a `ControlNew`
  status query, and `LanExtStream` wraps its body under `data` for every
  version — plus a wire-claimed frame-length bound (256 KiB) and the
  tuyamock device-emulator integration tests. No bridge API change.

## [0.3.0-rc.19] — Python 0.2.0-rc.19 — 2026-06-08

### Added
- **Python: `parse_seed_dps(payload, dp=None, template=None)`** is now exposed in
  `pyrustuyabridge`. It extracts the DPS map from an event payload byte-identical
  to the bridge's seed phase (`rustuyabridge::payload::parse_seed_dps`), so an
  embedding host (e.g. the manager) can interpret `{root}/event/{type}/{id}`
  payloads — including the multi-DP case where the topic carries no `{dp}` and the
  payload is the full DPS object — without re-implementing the logic. Pass `dp`
  for single-DP (`{dp}`) topics, `None` for multi-DP topics.

## [0.3.0-rc.18] — Python 0.2.0-rc.18 — 2026-06-06

### Changed
- **BREAKING (cache mode, `--mqtt-retain true`): the retained state snapshot
  moved from `{type}=passive` to a new `{type}=state`, and passive events now
  also emit a live no-retain delta.** Previously cache mode swallowed passive
  events into the cache and published the merged snapshot on `{type}=passive`,
  so a `get`/`status` readback that didn't change anything produced no MQTT
  traffic at all — silent. Now `{type}` cleanly separates three kinds:
  `active`/`passive` are the raw device deltas (both **no-retain**, fired on
  every update so a readback is always observable), and `state` is the merged
  full-state snapshot (**retained**, deduped — republished only when a value
  changed). Cache mode is now exactly "pass-through + a retained `state`
  snapshot". The startup seed phase now recovers from `{type}=state`.

  Migration: consumers that subscribed to `{type}=passive` for *retained
  current state* must switch to `{type}=state`. Snapshots previously retained on
  `{type}=passive` become orphans on the broker — a plain upgrade does not clear
  them (the template string didn't change, so `reconfigure`'s skip-guard treats
  it as unchanged). Clear them once with a `clear` (then re-register) or by
  publishing an empty retained message to the old `{root}/event/passive/#`
  topics.

## [0.3.0-rc.17] — Python 0.2.0-rc.17 — 2026-06-05

### Changed
- **Multi-target command responses are now emitted per id.** Commands that
  affect more than one device — a `set`/`get`/`remove`/etc. that fans out by
  name, or a `remove` that cascades from a gateway to its sub-devices — used to
  answer with a single response whose `id` was the comma-joined target list.
  That put commas in the response topic (`{root}/response/a,b,c`), which no
  single subscriber is addressed by: the requester listening on their own id's
  topic never saw it, and a consumer keying off the topic id (e.g. the manager)
  acted on the literal `"a,b,c"` and dropped nothing. Now **every affected
  target answers with its own response**, addressed to its own `{id}` so it
  lands on that device's response topic. Partial failure is also visible
  per-device: targets are attempted independently (no abort on the first error)
  and each reports its own `ok`/`error`. The single-target suppression of a
  successful `set`/`get` is unchanged.
- **`reconfigure` now responds at the bridge level** (`status` response with no
  device `id`, on the bridge response topic) instead of `id="all"` — it is a
  bridge operation, not an all-devices operation. `clear` still answers with
  `id="all"`.

### Removed
- The `matched` / `targets` fan-out annotation on responses. The per-id
  responses are themselves the fan-out signal, so the extra count/list is no
  longer needed.

## [0.3.0-rc.16] — Python 0.2.0-rc.16 — 2026-06-04

### Fixed
- **Power loss could permanently deadlock startup.** `check_existing_instance`
  treated any retained bridge-config (the `session_id` sentinel) as proof that
  another instance was live, and bailed. Clearing that sentinel relied on the
  LWT — which only fires if the broker observes the disconnect. On power loss
  with a co-located broker the broker dies too, never publishes the will, and
  restores the stale retained config on reboot, so every restart bailed. The
  check now probes *liveness* instead of *presence*: when the sentinel is seen
  it pings the `status` action and watches the bridge response topic, retrying
  generously (2s × 12 ≈ 24s, under the ~45s LWT fallback it supersedes) and
  returning the instant any reply arrives. A live instance answers in
  milliseconds; a stale ghost never does, so startup proceeds. The LWT (fast
  path on clean-socket crashes) and the config sid-guard (backstop) are
  unchanged. Both probe topics are rendered through the existing `replace_vars`
  translator — extended with an `action` variable — so the ping and its reply
  still route correctly when the command/message topics carry `{action}` or
  other template variables.

## [0.3.0-rc.15] — Python 0.2.0-rc.15 — 2026-06-03

### Fixed
- **Retained cleanup reported success but left most messages on the broker.**
  `clear_and_flush` counted `Outgoing::Publish` events — but rumqttc buffers its
  network writes, so that only means "encoded into the write buffer". The
  scavenger/purge then disconnected its transient client without polling the
  eventloop further, so the buffered tail was never flushed (and the DISCONNECT
  never sent), silently dropping most clears even though the log said
  "112/112". Now counts incoming `PubAck`s: the broker can only ack a clear it
  actually received, which forces the flush and confirms delivery. The logged
  count is the real acked total.

## [0.3.0-rc.14] — Python 0.2.0-rc.14 — 2026-06-03

### Changed
- **Retained cleanup now logs at `info`** how many retained it collected,
  matched, and actually cleared (plus the topic lists) — diagnostic for
  pinpointing whether a partial cleanup is a collection, matching, or publish
  problem. `clear_and_flush` returns the real sent count.

## [0.3.0-rc.13] — Python 0.2.0-rc.13 — 2026-06-03

### Fixed
- **Retained cleanup deadlocked after a handful of messages (completes the
  rc.12 fix).** The scavenger and reconfigure purge published their clears
  *inline* in the receive loop with `publish().await`; once the bounded request
  channel filled during a retained burst, the await blocked the loop, the
  eventloop stopped being polled, and the task hung — clearing only ~6–10
  messages. For `reconfigure` the hung `purge().await` also never reached the
  restart. Rewritten to **collect-then-clear**: receive and collect all retained
  topics first (no publishing, so PUBACKs stay prompt and the channel can't
  fill), then clear via a non-blocking `try_publish`/`poll` interleave that
  drains before disconnect. (rc.12's QoS0 switch only traded the QoS1 throttle
  for broker-side QoS0 drops; reverted to QoS1.)
- **Coalesced `remove`s missed most devices.** When several `remove`s were
  forwarded to a running scavenger, retained was matched against the targets
  known at the instant each message arrived — but retained is delivered once (at
  subscribe), so devices whose `remove` landed later never matched. The
  scavenger now collects every retained message and matches against the *final*
  target set, so a burst of individual removes clears them all.

## [0.3.0-rc.12] — Python 0.2.0-rc.12 — 2026-06-03

### Fixed
- **Retained cleanup (`clear` / `remove` / `reconfigure`) now clears the whole
  fleet, not a random 1–6 messages.** The scavenger and the reconfigure purge
  subscribed and published their empty-retain clears at QoS1; the PUBACK
  round-trips throttled the broker into dribbling out retained one
  inflight-window at a time, so the short idle window only caught a handful.
  Both now use QoS0 (an empty retained is idempotent — no delivery guarantee
  needed) so the broker dumps all retained at once, and both flush the
  eventloop before disconnecting so the last queued clears aren't dropped.

## [0.3.0-rc.11] — Python 0.2.0-rc.11 — 2026-06-03

### Added
- **`reconfigure` action** — applies a config change (topic/payload templates
  or `mqtt_retain`) by cleanly restarting the bridge instead of re-registering
  devices. While the old in-memory config is still live it stops retaining new
  publishes (live events keep flowing — no event loss), clears the retained
  messages published under the old topic scheme so they don't become orphans,
  then exits for a process supervisor to restart into the edited config. Device
  registrations are preserved on disk. Always restarts (warns if `mqtt_retain`
  is off or no broker is configured), but **skips the retained cleanup when the
  scavenge-relevant config on disk is unchanged** (broker + root/event/message
  topic + retain), so a casual `reconfigure` on an unchanged scheme is just a
  restart, not a state wipe. A broker change still purges the *old* broker
  before restarting. See `README.md` → "Changing templates or retain" and
  `docs/internals.md` §4.11.

### Fixed
- **`bridgectl --prerelease` now correctly picks the newest pre-release.**
  GitHub's `GET /repos/.../releases` is documented as `created_at desc`
  but in practice can return entries out of order — observed with
  `v0.3.0-rc.10` landing 5th in the response despite being the newest.
  `api_latest_tag()` now sorts the filtered tags by GitHub's monotonic
  release `id` (largest = newest) instead of trusting the response order.
  Both the `jq` path and the `awk` fallback are fixed; the awk path
  extracts the release id from the top-level `url` field (ends in
  `/releases/<id>`) rather than the `author.id` that sits between it
  and `tag_name` in the JSON.

## [0.3.0-rc.10] — Python 0.2.0-rc.10 — 2026-06-02

Seed phase no longer restricted to the default payload template.

### Added
- **`payload_parse` module** — Rust port of the reverse-template parser
  that has been living standalone in `rustuya-manager/payload.py`.
  Algorithm: sentinel-substitute every recognized `{var}` placeholder in
  the template, JSON-parse the sentinelled template and the incoming
  payload, walk both trees in parallel, capture each sentinel position's
  payload value. Handles arbitrary JSON-shaped templates — nested
  objects, arrays, multiple placeholders. Returns `None` on structural
  mismatch or non-JSON templates.
- **Python bindings** for the new helpers:
  `pyrustuyabridge.parse_payload_with_template(payload, template)` and
  `pyrustuyabridge.validate_payload_template(template) -> (ok, msg)`.
  These will eventually replace the duplicate Python implementation in
  `rustuya-manager.payload` — manager refactor is a separate step.

### Changed
- **Cache-mode seed phase now works with any JSON-shaped
  `mqtt_payload_template`**, not just the default `{value}`. Previously
  any custom template (e.g. `{"type":"{type}","value":{value}}`) would
  log a WARN and skip seed entirely, leaving the first publish per
  device to overwrite the broker's prior retained. Now those templates
  feed `parse_payload_with_template` and seed runs normally.
  Only text-style templates (`v={value};ts={timestamp}` — not valid
  JSON after sentinel substitution) still skip seed; the WARN now
  spells out the specific reason.

### Documentation
- `docs/internals.md` §4.6 (Seed limitations) updated — "custom payload
  templates disable seed" reframed as "non-JSON payload templates
  disable seed", with the new module linked.

## [0.3.0-rc.9] — Python 0.2.0-rc.9 — 2026-06-02

Long-standing active/passive misclassification corrected during
rc.8 field testing.

### Fixed
- **DP_QUERY responses (root `dps`) were silently labeled as active.**
  The detection rule `is_passive = root_dps.is_none() && data_dps.is_none()`
  in `handle_device_event` treated *any* dps presence as active, but
  the Tuya wire shape is:
    - Active push (cmd 8 / DP_STATUS-like): `{"data":{"dps":...},...}`
    - Passive (cmd 16 / DP_QUERY response):  `{"dps":{...}}`
  Discriminator is the `data` wrapper, not the presence of `dps`. As
  a result every periodic status report and every `get` response was
  being routed to `{type}=active`, while `{type}=passive` only ever
  saw the rare no-dps fallback path. HA event automations subscribed
  to active received noisy query-response replays. Bug pre-dated
  rc.6 cache mode; the cache-mode split made it newly visible
  because user-side filtering on `{type}` started to matter.

  Fix: `is_passive = data_dps.is_none()`. Source preference now
  `data.dps` then root `dps` (was the other way around).

### Documentation
- `docs/internals.md` §3.3 already describes the active/passive
  semantics correctly — no change there. Inline code comments
  in `handle_device_event` clarified to spell out the wire shapes.

## [0.3.0-rc.8] — Python 0.2.0-rc.8 — 2026-06-02

Hot-fix on top of rc.7 for a cache-mode bug discovered in field
testing.

### Fixed
- **Single-DP snapshot republished every cached DP, not just the
  changed one.** In cache mode with a `{dp}`-bearing event topic, an
  event that changed DP 1 would also emit `type=passive` retained
  snapshots for every other DP currently in the device's cache —
  surfacing spurious "events" for DPs whose broker retained value
  hadn't changed at all. The cache is per-device but single-DP topics
  are per-(device, DP), so each per-DP topic already had the correct
  retained from prior snapshots. The per-event path now publishes
  only the DPs that actually changed; the seed-end flush still
  re-asserts the full cache as one-shot initial sync. Multi-DP mode
  (one topic per device, full DPS dict in payload) is unaffected.

## [0.3.0-rc.7] — Python 0.2.0-rc.7 — 2026-06-02

Follow-up to rc.6 — fixes the `{type}` validation that wrongly
downgraded a real user's working setup, plus channel headroom and
documentation cleanups.

### Fixed
- **Cache mode now accepts `{type}` in `mqtt_payload_template` alone**
  (not just in `mqtt_event_topic`). The earlier check refused to
  enable cache mode for users with a custom payload template like
  `{"type":"{type}","value":{value}}` — even though HA can filter on
  `value_json.type` perfectly well in that setup. Validation also
  demoted from ERROR + downgrade to WARN-only: MQTT semantics keep
  the reload path safe regardless (no-retain active never overwrites
  the retained snapshot); only live event automations on the snapshot
  topic might double-fire without `{type}`. mqtt_retain=true is the
  user's explicit opt-in and the bridge now honors it.

### Changed
- **MQTT outbound channel capacity 100 → 200.** Cache mode emits two
  publishes per active event (delta + snapshot); the original 100-slot
  buffer left half the burst headroom of the pre-rc.6 workload.

### Documentation
- `docs/internals.md` §4.3 rewritten around the live-double-fire
  framing (the reload re-fire was already gone in rc.6 regardless of
  templates; the remaining concern is per-event live double-fire when
  consumers can't filter active vs snapshot).
- ★/☆ chat shorthand replaced with **pass-through mode** /
  **cache mode** across code, docs, CHANGELOG, and runtime logs.
  No behavior change.
- Tuya `HEART_BEAT` no longer described as a source of device state.
  State arrives via `DP_STATUS` push, `DP_QUERY` response, or
  periodic device-initiated reports — never the keepalive timer.
  Affected wording in rc.5 and rc.6 entries fixed for accuracy.

## [0.3.0-rc.6] — Python 0.2.0-rc.6 — 2026-06-02

Retain-semantics overhaul. Fixes a long-standing data-loss bug for
`mqtt_retain=true` users and removes the spurious-event-replay footgun
on HA reconnect. Retain-off users (the default) are unaffected.

### Fixed
- **`mqtt_retain=true` no longer overwrites the retained snapshot with a
  partial passive update.** Previously, in multi-DP mode (event topic
  without `{dp}`), a battery-only or RSSI-only periodic device-initiated
  report would publish *that single field* as the device's retained
  snapshot — wiping the switch state, temperature, brightness etc. that
  the previous full status report had established. HA reload would then
  show "unknown" until the next full report (sometimes minutes). The
  bridge now keeps a per-device merged DPS cache and publishes snapshots
  from the cache, so partial updates merge instead of replacing.
- **Active events no longer re-fire HA event automations on reconnect.**
  Active deltas (button presses, motion fires) used to be published
  retained; on HA reload the broker re-delivered the retained active
  and HA automations re-fired the button-press. Active is now always
  published with `retain=false` to a dedicated `{type}=active` topic.

### Added
- **cache mode** (`mqtt_retain=true`): in-memory DPS cache + two publish
  routes — direct (active deltas, no retain, `{type}=active`) and cache
  (merged snapshots, retain, `{type}=passive`).
- **Seed phase** (cache mode only): on first MQTT connect the bridge subscribes
  to its own state wildcard to recover prior-session snapshots from the
  broker, drains them into the cache, then unsubscribes. Hard cap 5s,
  quiet 200ms. Snapshot publishes are deferred for any device that
  changes during the seed window; one batched flush at seed end.
- **`{type}` distinguishability check** at startup: cache mode WARN
  (no downgrade) if `{type}` is absent from both `mqtt_event_topic`
  and `mqtt_payload_template`. Reload re-fires are safe regardless;
  the warn flags potential live double-fire on event automations
  subscribed to the snapshot topic.
- **`src/dps_cache.rs`** — new module housing `DpsCache` with
  `merge`/`fill_missing`/`snapshot`/`remove`.

### Changed
- **`mqtt_retain` semantic clarified:** in cache mode the flag now means
  "publish full state snapshots on `{type}=passive` retained, and live
  deltas on `{type}=active` no-retain." Active deltas are no longer
  retained even when the flag is on. Previously `mqtt_retain=true`
  applied retain uniformly to every publish.
- **Default `mqtt_retain` stays `false`** (pass-through mode, current behavior).
  No silent breaking change for the majority of users.

### Migration
| Setup | Effect |
|---|---|
| `mqtt_retain=false` (default) | No change. |
| `mqtt_retain=true`, default topic | Auto-enrolls into the new model. Broker-resident retained from the old (buggy) layout is overwritten by the first full publish per device. Snapshot publishes are deferred ≤5s on startup to absorb broker retained. |
| `mqtt_retain=true`, custom event topic *with* `{type}` | Same as above. |
| `mqtt_retain=true`, neither topic nor payload template has `{type}` | Cache mode still enabled (reload path safe). Bridge logs WARN about potential live double-fire on event automations subscribed to the snapshot topic. Add `{type}` to either template if event automations matter. |
| `mqtt_retain=true`, custom `mqtt_payload_template` | Bridge logs WARN, runs in cache mode but **skips the seed phase**. First publish per device overwrites broker retained until the next full device status report (active push or DP_QUERY response). |

### Documentation
- `docs/internals.md` §3.3 (active vs passive) and §4 (retain
  semantics) rewritten around the pass-through/cache split. New §4.5 covers the seed
  phase mechanics; §4.6 documents known seed limitations.

## [0.3.0-rc.5] — Python 0.2.0-rc.5 — 2026-05-29

Embedded-shutdown release. The headline fix lets a host application
(e.g. rustuya-manager) stop the bridge programmatically — without an OS
signal — and have graceful MQTT cleanup actually run. Also folds in the
`state_file` resolution / `bridgectl` polish that had accumulated under
[Unreleased]. No rustuya dep bump; no on-the-wire MQTT/topic change.

### Fixed
- **Python binding: programmatic shutdown no longer deadlocks.** The
  binding held the internal `BridgeServer` mutex across `run()` for the
  server's entire lifetime, so `close()` could not acquire it to stop a
  running server. On the OS-signal path `run()`'s own handler returned
  and released the lock (racy, but worked); on the **non-signal path**
  (host app stops the bridge programmatically) nothing told `run()` to
  return — `close()` blocked forever on the lock, MQTT retained-message
  cleanup never ran, and the daemon thread was hard-killed at process
  exit (retained-state leak).

  Fix: the server's `CancellationToken` (which `run()` already selects
  on) is now created by the caller and shared *outside* the mutex.
  `PyBridgeServer.close()` trips it before awaiting the lock — so a
  running `run()` returns, performs graceful cleanup, and releases the
  lock, which `close()` then acquires for final (idempotent) cleanup.
  Verified: threaded `start()` → `stop()` joins in ~10 ms with state
  flushed, no signal involved.

### Added
- **`PyBridgeServer.stop()`** — synchronous, lock-free "request shutdown"
  that trips the cancel token and returns immediately (use `close()` if
  you need to await cleanup completion). Recommended embedded pattern:
  construct with `no_signals=True` (host owns SIGINT/SIGTERM) and drive
  shutdown via `stop()`/`close()`.
- **`BridgeServer::with_cancel(cli, token)`** and
  **`BridgeServer::cancellation_token()`** in the core crate, so an
  embedding application can own the shutdown signal. `BridgeServer::new`
  is unchanged in behavior (allocates a fresh token internally) but is no
  longer `const`.

### Documentation
- `docs/internals.md` §3.3: spelled out *when* active vs passive
  matters in practice. State DPs (on/off, temperature) can treat both
  types interchangeably; event DPs (single_click, motion_detected,
  scene buttons) MUST filter to `type == "active"` only, or
  automations re-fire spuriously on every periodic status report or
  reconnect.

### Changed
- `state_file` resolution is now anchored to the config file's directory
  whenever `--config` is given:
  - **Unset** → defaults to `<config-dir>/rustuya.json` (previously fell
    through to the literal `"rustuya.json"` against CWD — a UX trap when
    the bridge was launched from a directory other than the config's).
  - **Relative** (e.g. `"mystate.json"` or `"data/state.json"` in the
    config file) → reinterpreted as `<config-dir>/<state_file>`. Anyone
    writing just a filename almost certainly means "next to the config",
    not "whatever CWD I started from".
  - **Absolute** → left untouched.

  Implemented in [`Cli::resolve_default_state_file`](src/config.rs);
  six new unit tests cover the absolute / relative / unset / no-config
  combinations. Default `bridgectl install` is unaffected because it
  writes an absolute `state_file` into `config.json`.
- `bridgectl purge` now reads `state_file` from `config.json` and
  resolves it the same way as the bridge. When the resolved path falls
  outside `${DATA_DIR}`, the confirmation message lists it explicitly
  and the file is removed after the data dir is wiped — closes the gap
  where a hand-edited `state_file` pointing outside `/var/lib/rustuya/`
  was orphaned by purge.
- `bridgectl upgrade` now warns when it leaves the service inactive
  after an upgrade. Previous behavior preserved: a service that was
  stopped before the upgrade stays stopped (don't override operator
  intent). New behavior: if the service is also `enabled` (i.e. set to
  start at boot), print a yellow hint with the `systemctl start`
  command instead of silently finishing. Avoids the "I upgraded, why
  isn't it running?" confusion.

## [0.3.0-rc.4] — Python 0.2.0-rc.4 — 2026-05-26

Internals-review release. No rustuya dep bump; ships 10 bridge-side
behavior fixes uncovered while writing the new [internals.md](docs/internals.md)
deep-dive doc, plus operational caveats that the doc was previously
silent on (broker retain/LWT compatibility, fsync cost on slow flash,
state-file corruption recovery, name fan-out partial-failure
semantics, and the 1280s-retry-cap gotcha).

### Added
- New config option `scavenger_timeout_secs` / `--scavenger-timeout-secs` /
  `SCAVENGER_TIMEOUT_SECS` (default `1`). Controls how long the retained-MQTT
  scavenger waits for messages before exiting after a `remove`/`clear`. Raise
  this on slow brokers if retained device state isn't being cleared.
- `status` responses now include `mqtt_drop_count`, a cumulative counter of
  MQTT messages dropped because the outbound channel stayed full past the
  500ms timeout. Watch this to detect a wedged broker or downstream consumer
  that can't keep up.
- Name-based lookups (`set`/`get`/`remove`/`request`/`sub_discover` by `name`)
  that resolve to more than one device now publish a response containing
  `matched: N` and `targets: [...]` so the caller can detect fan-out — even
  for successful `set`/`get` which would normally be suppressed.
- New internals documentation at [`docs/internals.md`](docs/internals.md)
  covering device lifecycle, the unified listener, the template engine,
  retain semantics, sub-device routing, and operator tips.

### Changed
- **Saved state files are now `fsync`'d** before and after rename, so an
  unclean shutdown after `save_state` returns can no longer revert the
  state file to its pre-save contents on next boot (Unix). Windows
  silently skips the directory fsync (not supported by the OS).
- **`add_device` is now idempotent for the listener.** Re-adding a direct
  device with identical `key`/`ip`/`version` no longer rebuilds the
  internal `Device` or triggers a `request_refresh`; only metadata
  bookkeeping runs. Scripted "reapply config" flows no longer churn TCP
  connections.
- **MQTT outbound drops are now logged at `error`** (was `warn`) and the
  cumulative drop count is included in the message and exposed via
  `mqtt_drop_count` in `status`.
- **Per-event retain warnings are now `debug`-level** (was `warn`) to avoid
  log flooding when a fleet has devices without `name`/`cid` and the
  template references them. The structurally-impossible case (no
  identifier in any template) is still warned **once at startup**.
- **`apply_set_heuristic` deny-list** now covers every `BridgeRequest`
  field (`action`/`id`/`name`/`key`/`ip`/`version`/`cid`/`parent_id`/
  `cmd`/`data`/`dps`/`dp`/`payload`), preventing a typo'd reserved field
  from accidentally becoming a DP write.
- **`replace_vars` now resolves missing optional variables to empty
  string** (was: left the literal `{key}` placeholder). Affects `{dp}`,
  `{type}`, `{level}`, `{cid}`, `{name}`, `{value}` — symmetry across
  all optional vars and avoids `{"dp": "{dp}", ...}`-shaped payload
  breakage when payload-template variables aren't in scope.
- **`publish_device_message` now wraps non-object payloads** before
  injecting `id`/`name`/`cid`, so the scavenger's payload-fallback search
  can always locate retained messages by id regardless of caller-provided
  payload shape.

### Fixed
- **Scavenger race**: the `tokio::select!` driving the retain scavenger
  now uses `biased;` ordering so a simultaneous new-target arrival and
  deadline expiry cannot lose the deadline extension. Previously, with
  unlucky timing, a device added to an in-flight scavenger could have its
  retained messages left orphaned.
- **`remove_device` now refreshes the listener only when a direct device
  was evicted.** Sub-device-only removals no longer trigger gratuitous
  TCP reconnects of unrelated gateways. (Matches the selective-refresh
  treatment `add_device` already received.)
- **`remove` response's `matched` count now reflects name-matched
  devices only, not cascaded sub-devices.** Previously, removing a
  single gateway by name that cascaded to N sub-devices reported
  `matched: N+1`, conflating cascading with name fan-out. The
  `targets` extra now also lists only the name-matched ids.

### Diagnostics
- `find_device_ids` now logs a `warn` when an `id` selector contains an
  empty string (a common symptom of `{id}` placeholders being merged
  from a topic when name-based lookup was intended), and a `debug` when
  both `id` and `name` are provided in the same request (id wins, name
  is silently ignored).

### Documentation
- `docs/internals.md` — added operational caveats that aren't visible
  from code alone: partial-failure semantics in name fan-out, what
  silently breaks when a broker strips retain/LWT, fsync cost on slow
  flash, state-file corruption recovery (there isn't one — back up
  yourself), and the "stuck at 1280s retry" gotcha during long broker
  outages. Also: corrected the `last_error_code` example from the
  fictional `1106` to a real rustuya code (`905`, with a table of the
  `900..=914` codes the bridge actually surfaces).

## [0.3.0-rc.3] — Python 0.2.0-rc.3 — 2026-05-25

### Changed
- **Bumped `rustuya` dep to 0.3.0-rc.3.** Scanner-only patch release with
  no API change. The bridge calls only
  [`rustuya::Scanner::scan_stream()`](src/handlers.rs#L178) (singleton
  entry point), so the rc.3 setter behaviour fixes (`set_ports` /
  `set_bind_address`) don't apply directly; what does apply, without any
  bridge code change, is the underlying scanner robustness:
  - `ensure_passive_listener` now serializes startup behind a mutex
    guard, so two MQTT-triggered `scan_stream()` calls landing close
    together can no longer race to spawn duplicate dispatcher tasks.
  - `PACKET_CHANNEL_CAPACITY` 100 → 1024, removing the headroom shortage
    that fleet-scale scans could hit when many devices respond in the
    same broadcast window.
  - Internal discovery-loop cleanup after `MAX_BROADCASTS` (no timing
    change).

## [0.3.0-rc.2] — Python 0.2.0-rc.2 — 2026-05-24

### Changed
- **Bumped `rustuya` dep to 0.3.0-rc.2.** rc.2 is API-compatible — the only
  removed surface (`DeviceBuilder::run`) was already migrated to
  `.build()` in `[0.3.0-rc.1]`. The bridge's
  [`rustuya::device::unified_listener`](src/bridge.rs#L407) path is
  preserved through rc.2's `device.rs → device/` module split, and
  [`rustuya::Scanner::scan_stream()`](src/handlers.rs#L178) still routes
  through the singleton after the `ScannerBuilder` removal.
- Behaviour gained from rc.2 without code change:
  - **`Device::listener` broadcast-lag visibility**: rc.2 emits a
    synthetic `{errorCode: 906, reason: "listener_lagged", skipped: n}`
    event when a listener falls behind. The bridge's existing
    error-path handler (`handle_device_event`) already routes any
    payload with `errorCode/errorMsg` to the MQTT `error` topic, so
    lag becomes observable without extra code — previously these
    events were silently swallowed by rustuya.
  - Local-IP caching removed in rustuya — `send_discovery_broadcast`
    now re-resolves the host IP per call, so v3.5 discovery on hosts
    whose IP can change mid-process (DHCP renewal, VPN, container
    restart) stops stamping stale addresses.

  Note: rc.2's `persist=false` burst-collapse fix does **not** apply to
  the bridge. The bridge sets `nowait(true)` (return immediately after
  queueing — different flag) but leaves `persist=true` (the default),
  so requests against an unreachable device hit the existing
  persistent-reconnect path, not the per-request connect path that
  rc.2 fixed.
- `rustuya-bridge` binary now suppresses `env_logger`'s UTC timestamp prefix
  when launched by systemd/journald (detected via the `$JOURNAL_STREAM`
  env var that systemd.exec sets on the inherited stderr). Journald
  already stamps each line with local time, so the duplicate UTC prefix
  is just noise. Docker, piped stderr, and interactive terminals don't
  set `$JOURNAL_STREAM`, so the timestamp is preserved there
  (`docker logs` still shows a usable time).
- `bridgectl status` is now semver-aware: when the installed binary is a
  pre-release that is newer than the channel's latest, the line reads
  "you are on pre-release X" instead of "⬆ upgrade available", avoiding
  the misleading downgrade hint.
- `bridgectl upgrade` warns and reframes the prompt as "Downgrade ... → ..."
  when the target version is older than the installed one. Stable-channel
  downgrades from a pre-release also point at `--prerelease` as the likely
  intent.

### Fixed
- `bridgectl` `api_latest_tag` no longer fails under `set -o pipefail`. The
  awk fallback parser used `exit` on the first match, which triggered
  SIGPIPE on the upstream `printf` when the response was large (≈50KB for
  the `/releases` endpoint behind `--prerelease`), causing `status` to
  print "could not query GitHub" despite a successful fetch.

## [0.3.0-rc.1] — Python 0.2.0-rc.1

### Added
- `bridgectl --prerelease` flag (applies to `status` / `install` / `upgrade`)
  — opt-in channel for installing or upgrading to the newest release including
  pre-releases. Without the flag, the stable channel (`releases/latest`,
  which excludes pre-releases) is used.

### Changed
- **Bumped to `rustuya` 0.3.0-rc.1** (release candidate). Picks up the new
  `DeviceBuilder::build` API; the deprecated `DeviceBuilder::run` is replaced
  in both registration paths.
- Retain-safety gate is now driven by template structure (`IdentifierSet`)
  instead of per-publish substring matching. Eliminates false positives where
  an unrelated substring of a device id allowed retain to slip past the gate
  while the scavenger could not later identify the retained message
  (orphaned retained messages).
- `BridgeContext::new` warns once at startup if `mqtt_retain=true` but neither
  `mqtt_event_topic` nor `mqtt_payload_template` references an identifier
  (`{id}`, `{name}`, or `{cid}`).
- `publish_device_message` drops its redundant retain gate; the id is injected
  into the payload object earlier in the same function, so the scavenger's
  quoted-payload match always finds it.
- Extracted `handle_device_event` from `spawn_device_listener` to keep the
  `tokio::select!` driver shallow and restore consistent indentation.
- `python/src/lib.rs` consolidates the 17 kwarg → `Cli` field assignments
  behind a local `map_kwargs!` macro; new fields require a single line.

### Added
- Unit tests for `IdentifierSet`, `tpl_to_wildcard`, `compile_topic_regex`,
  `match_topic`, `render_template`, and `BridgeContext::parse_mqtt_payload`.
- `CHANGELOG.md` (this file) in Keep a Changelog format.

### CI
- `binary-publish.yml` auto-detects pre-release tags (`-rc` / `-alpha` /
  `-beta`) and creates the GitHub Release as `prerelease=true`, so RC builds
  do not become `releases/latest`.
- `docker-publish.yml` skips `latest` / `stable` raw tags for pre-release
  versions; only the exact semver tag is published. Prevents `docker pull`
  default from silently shipping an RC.

### Documentation
- Comment on the post-disconnect eventloop drain explaining its dependence on
  the 7s outer timeout in `BridgeServer::close`.

## [0.2.8] — Python 0.1.4

### Changed
- Bumped to `rustuya` 0.2.8.

## [0.2.7] — Python 0.1.3

### Changed
- Bumped to `rustuya` 0.2.7.

### Documentation
- Clarified post-install flow for `bridgectl`.

## [0.2.6] — Python 0.1.2

### Added
- `scripts/bridgectl.sh` installer for Linux + systemd: one-line install,
  upgrade, remove, and purge; self-installs to `/usr/local/bin/bridgectl`.
  Purge confirmation includes a retain-scavenger warning when
  `mqtt_retain=true` is detected in the config.
- Python bindings: `PyBridgeServer.config_path` kwarg, plus
  `tpl_to_wildcard` / `match_topic` / `render_template` / `parse_payload`
  helpers exposed for manager interop.
- PyPI publish workflow with `abi3` wheels (Linux x86_64 / aarch64, macOS,
  Windows).
- Multi-platform binary publish workflow.

### Changed
- Standalone mode: bridge now warns and continues without MQTT when
  `--mqtt-broker` is omitted (devices are still tracked and persisted).
- Bumped to `rustuya` 0.2.6 and adapted to its API changes.
- Idiomatic Rust cleanup across all modules.

## [0.2.5]

### Added
- Runtime session id + MQTT-based duplicate-instance detection
  (`{root}/bridge/config` retained topic) — refuses to start when another
  bridge is already running against the same broker/root.
- `verify_write_permission` check before initializing `BridgeContext`.
- `no_signals` option to disable internal signal handling (for library use).

### Changed
- Graceful shutdown timeout for background tasks; MQTT task waits for PubAcks
  before disconnecting to ensure retained-cleanup completes.
- Retain tracking replaced with a dedicated background scavenger task
  (`ScavengerTarget`) that performs precise topic + payload matching.
- LWT is now optional in MQTT options; scavenger ignores the bridge config
  topic.
- `BridgeServer` lifecycle decoupled into `setup` / `run` / `close` to support
  controlled cleanup and Python integration.
- Suppressed redundant API responses for successful `set` / `get` actions.

### Fixed
- Device instances are cleared before shutdown so background tasks terminate
  correctly.

## [0.2.4] and earlier

See `git log` for detailed history. Highlights:

- MQTT topic/payload templating with `{root}`, `{id}`, `{name}`, `{cid}`,
  `{type}`, `{dp}`, `{value}`, `{dps}`, `{timestamp}`, `{level}` variables.
- MQTT username/password authentication.
- Dynamic MQTT client id and topics based on root topic configuration.
- Device error code tracking and reporting in bridge state and API responses.
- Graceful shutdown with `CancellationToken`.
- Python bindings (`pyrustuyabridge`).
