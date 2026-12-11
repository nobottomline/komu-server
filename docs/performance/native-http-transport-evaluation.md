# Native HTTP transport: evaluation

Status: evaluated, not implemented. Follow-up to `library-update-cost.md`.

## What Tachimanga does

Tachimanga's server (reference checkout `tachimanga-latest`, `2e522141`)
routes most source HTTP through the app's `NSURLSession` instead of OkHttp's
own transport:

- Its `UncaughtExceptionInterceptor` (the first application interceptor)
  rewrites the chain by reflection on OkHttp's private `interceptors` list:
  it removes `RetryAndFollowUpInterceptor`, `BridgeInterceptor`,
  `CacheInterceptor`, `ConnectInterceptor`, `CallServerInterceptor` and the
  two rate-limit interceptors, and appends `CallNativeNetInterceptor`. It
  does so unless the client has a proxy authenticator; a global switch turns
  it off.
- `CallNativeNetInterceptor` serializes the request (url, method, headers as
  a `Map<String, String>`, the body buffered) to JSON and calls the JNI
  function `NativeNet.call_utf8`. That call blocks the JVM thread until the
  native side returns the status, headers and the whole body as one
  `byte[]`. A follow-up interceptor handles authenticators; redirects and,
  optionally, cookies are handled natively.

## Expected gain

Under `-Xint`, everything OkHttp does below the application interceptors runs
interpreted: the TLS handshake (key exchange and certificate path
validation), record encryption and decryption, HTTP/2 framing, and gzip or
Brotli decoding. The interpreter is roughly an order of magnitude slower
than JIT code, and these are byte-crunching loops. Moved to
`NSURLSession`, they run natively, with hardware AES, HTTP/2 and HTTP/3,
the system's connection reuse, and the system's proxy, VPN and NAT64 paths.
Parsing (Jsoup, JSON) stays in the JVM and is unchanged.

The CPU saved per update therefore depends on how much of a title's cost is
transport rather than parsing. That split has not been measured on a
device. Measure first: Instruments Time Profiler on a Release build, one
update over the same library with transport and parse phases signposted.
If transport dominates, the expected reduction for HTTPS-heavy sources is
large (most of the transport cost); if parsing dominates, it is small.

## Risks and what a Komu version would need

- **Cancellation.** A blocking JNI call has no cancel path; it would undo
  the stop contract of `library-update-cost.md`. A Komu bridge needs a task
  token and a native `cancel(token)`, registered with the same
  `withCancellableCalls` owner, and the body delivered as a stream.
- **Memory.** Buffering whole bodies is fine for HTML and JSON but not for
  page images or large archives. Streaming, or limiting the native path to
  non-image requests, is required.
- **HTTP semantics.** Headers as a single-valued map lose repeated headers
  (`Set-Cookie`, `Vary`, `Link`). Removing the rate-limit interceptors from
  the chain removes the extensions' own request pacing, which sites rely on
  to avoid bans. Redirects, caching and authenticators move to two places.
  App Transport Security applies to plain-HTTP sources.
- **Cookies and egress.** Komu merges cookies between the server and the
  WebView engine per record (ADR-0087) and admits WebView traffic through a
  loopback proxy. A second cookie store or a transport outside OkHttp's jar
  must join that reconciliation, not bypass it.
- **Fork cost.** Reflection into OkHttp internals breaks with OkHttp
  updates. A supported seam is a custom `Call.Factory`, or one interceptor
  placed last in the application chain that answers the request itself,
  with an explicit allow-list per request kind.
- **JNI ABI.** A new native capability in `Modules/Sources/JNIBridge` with
  its own ABI version, as for `JsExecutor`, and a pure-OkHttp fallback when
  the app's ABI is older.

## Recommendation

Do not start with transport replacement. First land the cheaper fixes
(this change, the app's admission and energy gates, two parallel sources)
and measure the update on the owner's library. If transport still dominates
the remaining CPU, build a Komu native transport behind a call factory with
streaming bodies, a cancel token, multi-valued headers and the rate limiters
kept, enabled for HTML and JSON requests first.
