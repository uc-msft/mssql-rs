# Connection and decoding behavior

Detailed behavior for SDK and driver authors using
[`mssql-tds`](https://github.com/microsoft/mssql-rs/blob/main/mssql-tds/README.md).

## Encryption defaults

`ClientContext::default()` selects `EncryptionSetting::Strict` (TDS 8.0).
The server must support that protocol, and its certificate must be trusted and
match the expected hostname. `TrustServerCertificate` does not bypass validation
in Strict mode. For TDS 7.4 with encrypted query traffic, set
`context.encryption_options.mode = EncryptionSetting::On` before connecting.

## Connection policy and migration

Eligible TCP connections default to MultiSubnetFailover (MSF): attempt all
resolved addresses immediately and use the first successful connection. There
is no Transparent Network IP Resolution (TNIR) first-address phase. One address
is attempted once; zero addresses or more than 64 is an error with MSF on.
MSF off attempts the complete address list sequentially, respecting
`IPAddressPreference`. Parallel mode does not prioritize an address family.
Parallel attempts share the TCP-connect budget, including DNS; sequential
attempts retain their per-address budgets. Both remain inside the existing
login deadline. Cancelling a parallel race aborts its remaining socket tasks.

Precedence is **explicit connection > application startup default > deployment
environment > built-in true**. Set `MSSQL_RS_MULTISUBNET_FAILOVER_DEFAULT` to
case-insensitive `true` or `false` before starting the application. Other values
are errors unless a higher-priority setting overrides them; the variable is
never reread after the first connection attempt or default lookup. Rust
applications can instead call
`connection::multi_subnet_failover::set_default_multi_subnet_failover(false)`
before first use. Late calls fail. Set this before opening pools; separately
loaded native modules have separate startup state, so use the environment to
configure multiple bindings together. Changing the environment or a default
does not change an established connection, a recovery, or a secondary login.

The Rust `ClientContext::multi_subnet_failover` field changed from `bool` to
`Option<bool>`:

| Value | Meaning |
|---|---|
| `None` | Inherit startup defaults |
| `Some(false)` | Explicit opt-out; sequential TCP |
| `Some(true)` | Explicit MSF; incompatible options are errors |

An inherited on default is suppressed for named pipes, shared memory, LocalDB,
DAC (`admin:`), a nonempty failover partner, or a named instance requiring SQL
Browser (SSRP). Those retain their existing transport/discovery paths.
`tcp:host\instance,port` is eligible because discovery is unnecessary. On Windows,
a local target without a protocol or port (`localhost`, `.`, `(local)`, loopback
IP, or the machine name) also suppresses inherited MSF. Local aliases are
case-insensitive, including `(Local)` and `(LOCAL)`. This retains the
shared-memory-first waterfall, so a local instance with TCP/IP disabled remains
reachable. An explicit per-connection MSF-on value, `tcp:`, or a port still selects
TCP; application and environment defaults do not force local connections onto it.
On other platforms, or for non-local targets, bare names without discovery select
TCP when MSF is on. When TCP is selected, local aliases (`localhost`, `.`, `(local)`)
remain `localhost` for resolution and certificate hostname validation rather than
becoming the machine hostname.
With certificate hostname validation enabled, connecting by IP requires a
matching IP SAN or an explicit expected hostname (`host_name_in_cert` /
ODBC `HostnameInCertificate`). MSF does not relax TLS validation.
This does not implement database-mirroring failover.

`TdsClient::multi_subnet_failover_policy()` reports the captured value, source,
and any applicability suppression; the same fields appear in connection
tracing. Cloned contexts preserve this policy. A caller can deliberately change
the explicit override on a secondary context before opening a new connection;
it cannot bypass the new endpoint's applicability checks.

| Surface | Explicit opt-out | Application startup default |
|---|---|---|
| Rust | `context.multi_subnet_failover = Some(false)` | `set_default_multi_subnet_failover(false)?` |
| ODBC | `MultiSubnetFailover=No` or `SQL_COPT_SS_MULTISUBNET_FAILOVER=OFF` | Set the process environment before driver use |
| Native Python, sync/async | `{"multi_subnet_failover": False}` (also `"No"`) | `mssql_py_core.set_default_multi_subnet_failover(False)` |
| Node.js | `multiSubnetFailover: false` | `setDefaultMultiSubnetFailover(false)` |
| CLI | `--multi-subnet-failover false` | Environment |

Native Python reads `multi_subnet_failover` and
`transparent_network_ip_resolution` from the context dictionary passed to
`PyCoreConnection` or `PyAsyncConnection.connect`. These are dictionary options,
not an ODBC connection-string parser; higher-level clients must forward them.
Check the consuming SDK's mapper before relying on either setting.

ODBC attributes outrank keywords. Omitted native options remain inherited;
native Python also treats `multi_subnet_failover=None` as omission, not false.
Native Python accepts case-insensitive `"Yes"`/`"No"` strings as well as booleans;
other MSF values are errors.
Legacy TNIR off/`Disabled` inputs in ODBC and native Python are accepted no-ops;
on/`Enabled` is unsupported, and invalid values fail validation. **Disabling
TNIR does not disable MSF.** See the
[parity decisions](https://github.com/microsoft/mssql-rs/blob/main/mssql-odbc/docs/parity-deviations.md) for the intentional
differences from msodbcsql and outstanding approval/evidence.

## Request deadlines and interrupted sends

`begin_transaction_with_options`, `commit_transaction_with_options`, and
`rollback_transaction_with_options` accept the same timeout and cancellation
options as `execute`. These options expire when the transaction request returns,
including on error; later savepoint or DTC requests do not inherit them.
Language batches and transaction requests charge serialization and packet-send
time against the remaining response budget. Packet sends reject an expired
deadline before polling the transport; a pending send does not receive a fresh
timeout per packet.

For interrupted-send retirement and transport-failure recovery, see
[Response lifecycle](client-guide.md#response-lifecycle).

## DNS fallback caching

LOGIN7 advertises DNS caching (`0x0B`). Each TCP connection keeps its resolved
addresses until login completes with LOGINACK and a successful DONE. The last
FEATUREEXTACK then decides whether to publish those addresses in the process-wide
fallback cache: DNS bit 0 allows them; a missing or negative DNS acknowledgement
removes the host. A malformed FEATUREEXTACK revokes caching after that accepted
response is drained, then returns its parsing error.

Responses without FEATUREEXTACK leave an earlier allowance unchanged, including
gateway redirects. Rejected, truncated, and authentication-continuation responses
also leave it unchanged, so a failed retry cannot discard its own fallback.
Pending resolutions belong to their connection, not a shared host-limited map.
Concurrent accepted verdicts take effect in completion order and publish each
connection's own addresses. Cached IPv6 addresses retain their scope IDs.

Every connect still attempts DNS first. Fallback is used only if the resolver
returns an error before the connection deadline, including a resolver-reported
timeout. A resolver that remains pending until the caller's deadline expires
does **not** get extra time for a cached TCP attempt. Reserving an earlier DNS
sub-deadline for fallback is not implemented; caching does not guarantee that
every form of DNS outage can be recovered within the login timeout.

The deliberate differences from msodbcsql's eager cache are recorded in the
[ODBC parity registry](https://github.com/microsoft/mssql-rs/blob/main/mssql-odbc/docs/parity-deviations.md).

## TLS on macOS

SQL Server negotiates TLS 1.3 only for TDS 8.0 (`Encrypt=Strict`), where the
handshake runs directly on the connection. Secure Transport, which `native-tls`
uses on macOS, stops at TLS 1.2 and has no post-quantum key exchange. With the
default `tls-network-framework-on-macos` feature, Strict TCP connections are
therefore opened by Apple's Network.framework, which keeps all cryptography in
the operating system. Handshakes tunneled through PreLogin packets (TDS 7.x,
every non-Strict mode) stay on a socket with Secure Transport.

- **Deployment target.** With `tls-network-framework` enabled, artifacts must
  target macOS 10.15 or later. The build rejects a lower
  `MACOSX_DEPLOYMENT_TARGET`, including Rust's default x86_64 target of 10.12.
  Set `MACOSX_DEPLOYMENT_TARGET=10.15` (or later) for the entire build, so the
  final executable or library advertises the correct floor. Apple Silicon's
  default target already meets it. Disabling the feature removes this added
  requirement; it does not lower other dependencies' platform requirements.
- **Protocols and groups.** TLS 1.3 and 1.2 with ALPN `tds/8.0`; TLS 1.0 and 1.1
  are not offered. On macOS 26 and later the ClientHello carries `X25519MLKEM768`
  and X25519 key shares, so a server without post-quantum support, including
  current SQL Server, completes with X25519 and no extra round trip.
  Network.framework offers no way to inspect or force the group; the log records
  the negotiated version, cipher suite, and ALPN protocol. Session resumption is
  off, so every connection presents a certificate to validate or pin.
- **Connection.** Network.framework cannot take over an existing socket, so it
  makes the TCP connection itself. The driver still resolves the name and walks
  or races the addresses as described under
  [Connection policy and migration](#connection-policy-and-migration); each
  attempt is a Network.framework connection to one address with `TCP_NODELAY`,
  the configured keep-alive in whole seconds, and system proxies avoided, as on
  the socket path. On loopback, Strict reads ran within about 10% of the
  tunneled Secure Transport path.
- **Timeouts and failover.** An attempt completes when both TCP and TLS do, so
  the connect timeout covers the handshake: for each address when they are
  tried in turn, and for the whole race under MSF, which goes to the first
  address that finishes both. A server that accepts the connection but stalls
  the handshake is given up at the connect timeout instead of holding the
  attempt until the login deadline. In turn, the next address is tried, and
  the last one fails with `Error::Io` (`TimedOut`); under MSF, the race fails
  with `Error::TimeoutError`. An address that refuses or cannot be reached
  fails with the same `Error::Io` as the socket path, and the next address is
  tried. A server that is reached but fails the handshake or certificate
  checks ends the attempt, as when the handshake follows the TCP connect.
- **Connect stages.** Each attempt's `tcp` stage covers the handshake. An address
  that fails the handshake records a successful `tcp` stage, then a failed
  `tls` stage; after a successful attempt, the `tls` stage records success and
  takes no time. TLS options that contradict each other fail a `tls` stage
  before any address is tried, after the `dns` stage when addresses are tried
  in turn, so a diagnostic connection can still stop after resolution. A
  connection Network.framework cannot set up counts as a socket that cannot be
  created: in turn, it fails that address's `tcp` stage and ends the attempt;
  under MSF, the race moves on. A diagnostic connection's extra connects to the
  remaining addresses are TCP-only, as on the socket path.
  Combined attempts record `includes_tls=true`; a timeout cannot distinguish
  TCP non-acceptance from a stalled TLS handshake. Transport-stop diagnostics
  remain TLS-inclusive, and sqlcmd reports that TCP reachability as unconfirmed.
- **Trust.** Security.framework evaluates the chain under Apple's TLS server
  policy, so keychain roots, administrator-installed CAs, and trust settings
  decide which servers are trusted. The expected name is `host_name_in_cert`,
  else the server name. The policy matches it against the subject alternative
  names, DNS names and IP addresses alike, and ignores the common name. It also
  requires the `serverAuth` extended key usage and rejects overly long validity
  periods; a ten-year certificate fails where an 825-day one passes.
  `TrustServerCertificate` is ignored in Strict mode, as on every platform.
  `server_certificate` pinning skips the chain and name checks, so it also
  accepts X.509 v1 certificates.
- **Shutdown.** Closing the connection sends `close_notify` once earlier writes
  have gone out. If the server stops reading, the connection is cancelled after
  a second, whether it was closed or dropped, and `close_connection` fails with
  `Error::Io` (`TimedOut`). Closing also fails if earlier writes failed or were
  still unsent when the connection ended. Closing a connection that has already
  ended with all writes sent succeeds, as on the socket path. A peer that
  closes the transport without `close_notify` reads as a clean end of stream,
  as with Secure Transport; TDS framing catches a truncated response. A hard
  abort after an interrupted request write instead force-cancels the connection
  immediately, without draining queued writes or negotiating TLS shutdown.
- **Errors.** All TLS engines report handshake failures as
  `Error::TlsHandshakeError`. The displayed host is the name used for TLS
  server identity validation, which can differ from the network destination.
  A pin mismatch is `Error::CertificateMismatch` on every platform.

`default-features = false` removes the Network.framework path and its `block2`
dependency, which hands Objective-C blocks to Network.framework, so Strict
connections use a socket and Secure Transport (TLS 1.2 maximum).

## Execution stack usage

Command execution keeps session-recovery state in a separately boxed future,
allocated only when a dead connection needs recovery. Healthy commands do not
pay for that allocation or carry the login state inline. This reduces caller
stack use for synchronous adapters such as ODBC on musl's small worker stacks,
without moving execution to another thread or changing cancellation and timeout
handling.

Connection establishment boxes the action-chain future once per connection.
This keeps transport attempts, TLS/login, and client construction out of the
caller's future, leaving room for the Driver Manager and native TLS on small
application stacks. The connection is still polled on the calling thread with
the same cancellation and login deadline; no worker-thread handoff is introduced.

## SQL string decoding

`SqlString::decode` and `to_utf8_string` use the encoding supplied by TDS metadata,
not a byte-order mark (BOM) inferred from the value. Leading BOM-shaped bytes are
data: UTF-16LE `FF FE` remains U+FEFF, `FE FF` remains U+FFFE without switching to
big-endian decoding, and Windows-1252 `EF BB BF` remains U+00EF U+00BB U+00BF.

This behavior also applies to decoded column strings in the `mssql-js` row writer
and the `mssql-py-core` cursor, not just ODBC. Applications using those bindings
can therefore receive leading characters that were previously stripped or decoded
under the wrong encoding. Malformed-sequence handling is unchanged; preserving
raw unpaired UTF-16 units in ODBC `SQL_C_WCHAR` buffers is a separate behavior.

## Native decoding budgets

`ClientContext.decode_limits: Option<Box<DecodeLimits>>` opts a connection into
native limits. Import `DecodeLimits` and `DecodeLimitKind` from
`mssql_tds::decode_limits`. Both derive `Clone`, `Copy`, `Debug`, `PartialEq` and
`Eq`. Configure the context before creating the client; clones used for login
recovery retain the same configuration. `None` is the compatibility default.

`max_response_bytes` limits cumulative response accounting. `max_column_bytes`
independently limits each cell or output parameter's value reservation. Zero is
a real bound, not an unlimited sentinel: zero response rejects the first
consumed byte; zero column still permits null and empty values with no value
reservation. Exactly reaching a budget succeeds; the first excess fails.

### Accounting

The aggregate includes consumed TDS payload bytes (excluding packet headers),
value reservations, metadata and row storage reservations, and control-token
retention allowances. Known payload lengths and metadata counts are checked
before allocating; unknown PLP lengths are checked cumulatively before each
chunk reserve. Direct `RowWriter` destinations, decoder fallbacks, pull cursors,
skips, and drains use the same checks.

Value reservations use these conservative byte allowances:

| Value | Reservation |
|---|---|
| Binary, native JSON, UDT, scalar | Input value bytes |
| UTF-16 strings, XML | `3 * ceil(total_input_bytes / 2)` |
| Narrow/codepage strings | `3 * total_input_bytes` |
| Vector elements | `2 * element_input_bytes` |

UTF-16 rounding is over the whole value, not each chunk. It includes a possible
three-byte replacement character for an odd trailing byte. Vector allowance
covers float16-to-f32 expansion; existing native JSON and vector negotiation
semantics are unchanged. String conversion remains lazy; the reservation does
not force transcoding. Encrypted values first reserve their ciphertext, then
reserve decryption/authentication scratch and a plaintext allowance using the
ciphertext length as an upper bound and the base type's expansion rule.

Metadata reservations include typed column/CEK/classification arrays, names,
raw buffers and Unicode scratch/output, row slots, and retained control-token
capacity growth. These implementation-dependent reservations can change with
type layout and platform. They are intentionally conservative, not a promise of
exact heap usage, RSS, or exact serialized-output size. Fixed transport/TLS
buffers, allocator overhead, user-provided writers/key-store providers, and
allocations performed by consumers after delivery are outside the accounting.
Applications still need their own output and concurrency bounds.

Consequently, a `2_162_688` aggregate setting can reject a response smaller than
2,162,688 wire bytes. It is not interchangeable with PostgreSQL wire-message or
CSV limits. Consumers should configure only their bounded-query pools and keep
their separate output-size checks.

### Lifecycle and errors

The login token phase has its own budget. A fresh command begins a fresh budget
only at an existing new-request boundary, after the previous response has been
settled. Multiple result sets, output parameters, metadata, unread-row cleanup,
`close_query`, cursor continuation and ATTENTION settlement share that request's
budget. Reader resets and pool reset preparation do not reset it. Cursor RPCs
are separate requests, while streaming chunks and a batched response are not.

Failures are structured:

```rust
use mssql_tds::decode_limits::DecodeLimitKind;
use mssql_tds::error::Error;

fn is_limit(error: &Error) -> bool {
    matches!(error, Error::DecodeLimitExceeded {
        kind: DecodeLimitKind::Response | DecodeLimitKind::Column,
        limit: _,
        attempted: _,
    })
}
```

`limit` is the configured cap. `attempted` is the rejected cumulative reservation
for `Column`, or cumulative wire-plus-reservations accounting for `Response`;
arithmetic overflow is reported as `usize::MAX`. The first failure is sticky.
The transport immediately drops its socket and sets the native known-dead flag
before propagating the error. The client also abandons the partial response and
disables recovery from the desynchronized state. A limit hit while settling
cancellation takes precedence over that cancellation error. Pool reset cannot
revive the connection: `TdsClient::is_connection_dead()` remains true. Classify
these errors as fatal/nontransient, not SQL Server errors, and discard the client.

Configured connections intentionally use the checked asynchronous decoder,
including when bytes are already buffered; synchronous `try_*` cursor methods
may return `Pending`. Unconfigured connections retain their existing buffered
fast paths. This trades bounded-mode throughput for one auditable enforcement
path, without changing ordinary clients.

### Source provenance

This change remains on the 0.4.0 source line. The downloaded crates.io archive
has SHA-256
`812c3993a5f6d98e14da9d8ab0bf9f9f536e49c18240f34af9bae301e4d35ae8`.
Its `.cargo_vcs_info.json` claims
`02d8a71b2588f5c700cbad637daccc242847c021`, which the upstream Git fetch rejected
as `not our ref` and the GitHub commit API could not find.

The actual reachable base is
`a08c47b212fa2565073daa5f71887363ccf60ae0`. All 170 comparable packaged files,
including every `src/` file, `Cargo.toml.orig`, and `build.rs`, match that commit
byte-for-byte. The packaged license matches the repository-root `LICENSE`.
Cargo-generated normalized `Cargo.toml`, `Cargo.lock`, and VCS metadata are
packaging artifacts rather than source comparisons. No import commit or
ancestry to the unavailable claimed SHA is asserted, and no 0.6.0 source was
mixed into this change.
