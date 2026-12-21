# Threat model

This file names what the Steampipe plugin SDK protects, where it trusts or distrusts its input, and which control stands at each boundary. Check a change that moves a boundary against it, and update it in the same pull request.

The SDK is a library. It runs inside a plugin process, which a host (Steampipe, or another program that embeds the SDK) starts and talks to. The SDK has no network service of its own, no user accounts and no state that outlives the process (it writes only temporary download folders, section 5). Most of what follows is about what the SDK hands to, and accepts from, the host and the plugin that links it.

## What is protected

| Asset | Where it lives in the SDK | Why it matters |
| --- | --- | --- |
| Connection config, which holds credentials for the service a plugin queries | Delivered by `SetConnectionConfig`, `SetAllConnectionConfigs` and `UpdateConnectionConfigs` (`grpc/`, `plugin/plugin_grpc.go`), parsed in `plugin/connection_config_schema.go`, then held in memory on the plugin's `Connection` | A leaked credential gives access to the plugin user's account on the remote service |
| Query results | Rows streamed back over `Execute`, and the copies held in the query cache (`query_cache/`) | Rows can contain data the plugin user is allowed to read and nobody else is |
| The query cache and the connection caches | In process memory: `query_cache.pageStore` and `connection.ConnectionCache` (a ristretto cache per connection) | A cached row is served again without a call to the remote service, so a wrong key serves one query's rows to another |
| Plugin availability | The plugin process, its goroutines, memory and rate limiters | A plugin that hangs or runs out of memory fails every query to every connection it serves |
| The release pipeline and its secrets | `.github/workflows/` and the repository's release secrets | A tag is a publish: the Go proxy serves the version once the tag exists, and every plugin that updates takes it |

## Who is trusted

- **The host process** is trusted. It starts the plugin, supplies the connection config and decides which SQL runs. The SDK does not try to defend a plugin from its own host.
- **The plugin author's code** is trusted. Hydrate functions, transforms and `TableMapFunc` run in the plugin process with the plugin's full privileges, and the SDK does not sandbox them.
- **Database users who run SQL** are not trusted to be well behaved, but they are not trusted to be authorised either: the SDK sees only their quals, columns and limit, never who they are. Deciding who may query which connection is the host's job.
- **The remote services a plugin calls** are outside the SDK. The SDK carries what they return and does not vouch for it.

## Boundaries and controls

### 1. Host to plugin: the gRPC service over go-plugin's local transport

The plugin serves `WrapperPlugin` through HashiCorp go-plugin (`grpc/pluginServer.go`, `grpc/shared/`). The host reaches it over a local socket that go-plugin opens, not over a network address the plugin chooses.

- **The handshake is not authentication.** `shared.Handshake` carries a fixed magic cookie. It stops someone running the plugin binary by accident. It does not prove who the caller is, and anyone who can read the source knows the value.
- **Authentication and transport protection are the host's choice.** The SDK sets no TLS provider. Whether the channel uses mTLS, and who can reach the socket, depends on how the host starts the plugin and on the permissions of the socket's folder.
- **Control that the SDK does supply:** the server recovers from a panic in `GetSchema`, `Execute` and the three connection config calls and returns it as an error, so one bad request does not take the process down (`grpc/pluginServer.go`). The other calls have no recover of their own, and `Execute` adds a recover per connection in `plugin/plugin.go`. Administrative calls made *from* the SDK's client side carry a deadline, 5 minutes by default and set by `STEAMPIPE_ADMIN_RPC_TIMEOUT` (`grpc/shared/grpc.go`), so a plugin that never answers cannot block the host for ever.
- **Residual risk:** any local process that can open the socket can call every method, including `SetAllConnectionConfigs`, so a plugin must be started with a socket only its host can reach.

### 2. Database users to `Execute`: quals, columns and limits

A SQL query reaches the plugin as an `ExecuteRequest`: a table name, a list of columns, quals (a column, an operator and a value), a limit, a sort order and cache settings (`plugin/plugin.go`, `grpc/proto/`).

- **Controls in place:** the table must exist in the connection's table map or the request fails (`plugin does not provide table …`). Quals are typed values (`proto.QualValue`), not SQL text, so the SDK builds no SQL from them. Panics are recovered at the server.
- **What the SDK leaves to the plugin:** what a qual value does once a hydrate function uses it. A plugin that puts a qual into a URL, a command or a query for the remote service must escape it. The SDK passes the value through untouched.
- **The cache is shared by every caller of a connection.** The query cache key is built from the connection name, table, quals, columns and limit (`query_cache/query_cache.go`). It does not include who is asking. A row cached for one database user is served to the next user whose query matches. This is safe only while the host allows the same people to query a connection, which is how Steampipe behaves today. A host that adds per-user access to one connection must turn the cache off for it or key it by user.
- **Residual risk:** a very large limit, many quals or many parallel scans can use a lot of memory and CPU. The SDK bounds work with its rate limiters and `STEAMPIPE_MAX_CONCURRENT_CONNECTIONS`, and the query cache with a size in megabytes and a maximum entry age that the host sets (`SetCacheOptions`). It does not limit what a single query asks for.

### 3. Connection config: the host to the plugin's parser

Config text arrives as a string in `proto.ConnectionConfig` and is parsed with HCL into the plugin's own struct (`plugin/connection_config_schema.go`). It holds credentials.

- **Controls in place:** parsing is by schema, into a struct the plugin defines, with no evaluation context beyond an empty one (no variables and no functions), so config text cannot call code. A panic during parsing is recovered and returned as an error. Validation of the schema itself is in `plugin/connection_config_schema_validate.go`.
- **Config is held in memory only.** The SDK does not write it to disk. The plugin may, so a plugin author must not.
- **Config text is not logged by the SDK.** The log lines about a connection name the connection and never print its config (`plugin/plugin_connection_config.go`). Parse and decode failures are turned into errors from HCL diagnostics (`plugin/diags.go`). Those carry the summary and detail HCL wrote, which name attributes and can describe a value. The SDK passes no file name, so no source snippet is attached. A plugin author who adds a config value to an error or a log line breaks this control.
- **Residual risk:** the connection name and the config's validity are chosen by whoever writes the config, so both count as untrusted text wherever they are logged or used as part of a key.

### 4. What reaches logs and telemetry

- **Logs:** go to stderr through go-hclog, with newlines escaped so one record stays one line (`logging/escape_newline_writer.go`). The level comes from `STEAMPIPE_LOG_LEVEL` (or the older `SP_LOG` and `STEAMPIPE_LOG`) and defaults to `WARN`. At `INFO` and `TRACE` the SDK writes call ids, connection names, table names, row counts, timings and the quals of a query (`query_cache/query_cache.go` prints `QualMapToLogLine`). Quals are what a database user typed, and can hold personal data or a secret, so they are as sensitive as the query itself. Logs are written for whoever runs the plugin and must be handled as sensitive.
- **Spans and metrics:** when `STEAMPIPE_OTEL_LEVEL` enables tracing, `Plugin.Execute` records the connection, call id, table, columns, limit and the quals as span attributes (`plugin/plugin.go`, `startExecuteSpan`), and the hydrate spans record the error text of a failed call. Nothing is recorded when the level is unset. The SDK samples every span once tracing is on. The `connection` attribute is the request's deprecated `Connection` field, which newer hosts leave empty.
- **Never logged by the SDK:** connection config text and the values a plugin returns in rows.
- **Residual risk:** error text comes from the remote service and the plugin, so it can contain whatever they put there, and it reaches both logs and spans. A change that adds a field to a log line or a span attribute widens this boundary, and the pull request must say so.

### 5. Downloads and permitted root paths (`getter/`)

`getter.GetFiles` takes a source path that a plugin reads from its connection config (`plugin/get_source_files.go`). A local path is listed from disk. Anything else goes to `go-getter`, which can fetch from HTTP, git, S3 and other sources, into a temporary folder under the connection's temp directory.

- **Who sets the source:** whoever writes the connection config, not a database user. The SDK treats that person as able to read any file the plugin process can read, unless the host narrows it.
- **Control for local paths:** `STEAMPIPE_SDK_PERMITTED_ROOT_PATHS` is a comma-separated list of absolute folders. When it is set, a local source outside every listed root is refused and `GetFiles` returns no files. Relative roots are ignored with a warning. When the variable is unset or empty, every local path is allowed.
- **Limits of that control:** the check is a lexical one on the path (`filepath.Rel`), so it does not resolve symlinks. A link inside a permitted root that points outside it is followed. The roots apply only to a source that resolves as a local path. Anything else goes to go-getter without the check, and is written inside the temp folder.
- **`file::` is such a source.** A source written as `file::/some/folder//*` does not resolve as a local path, so it reaches go-getter's file getter, which links the folder into the temp folder. The permitted roots do not stop it, so they do not confine a config author who can write that form to the files the plugin process can read.
- **Residual risk:** a remote source makes the plugin host connect out to an address chosen by whoever writes the config, which is a server-side request forgery surface in any deployment where that person is less trusted than the host. Keep `go-getter` up to date. The permitted roots narrow the plain local-path form only, so wherever the config author is less trusted than the machine's owner, the host must restrict who can write connection config, or run the plugin with the file and network access that author is meant to have.

### 6. The opt-in pprof listener

When `STEAMPIPE_PPROF` is set in the plugin's environment, `plugin/serve.go` starts an HTTP server on `localhost` with a random port that serves Go's `net/http/pprof` handlers, and logs the URL.

- **Controls in place:** it is off unless the variable is set, and it listens on `localhost` only, so another machine cannot reach it.
- **Residual risk:** any local user or process can read goroutine stacks, heap contents and command line from it, and can start a CPU profile that slows the plugin. Set it only on a machine you control and for the time you are debugging. It is never a setting for a shared host.

### 7. OpenTelemetry export (`telemetry/`)

With `STEAMPIPE_OTEL_LEVEL` set to `trace`, `metrics` or `all`, `telemetry.Init` dials a collector at `OTEL_EXPORTER_OTLP_ENDPOINT` (default `localhost:4317`) and exports spans and metrics over gRPC.

- **Controls in place:** export is off by default. The endpoint comes from the environment of the plugin, not from a request.
- **Export is plain text, and there is no TLS option.** The SDK passes insecure credentials only when `STEAMPIPE_OTEL_INSECURE` is set. Without it no credentials option is given, current gRPC refuses to dial without credentials, and `telemetry.Init` returns an error, which `plugin/serve.go` ignores, so export does not start. Every export that works therefore travels unencrypted.
- **Residual risk:** the collector receives the span attributes listed in section 4, including quals and error text, and nothing protects them on the way. Point the endpoint only at a collector on the same machine or on a network you trust, and treat a collector outside the host's trust boundary as a leak of those attributes. The trace context is also passed in each `Execute` request (`grpc/trace_context.go`), and the SDK accepts a trace parent and baggage from it without checking either, so a caller can choose the trace a span joins.

### 8. CI and the release workflows

- **Workflows:** `shipyard-pr.yml` and `shipyard-release.yml` call shared workflows pinned to a major tag in the `turbot/shipyard-workflows` repository. `test-pr.yml` runs on `pull_request` with `contents: read`, and its third-party actions are pinned to commit SHAs.
- **`shipyard-pr.yml` is the workflow a fork can reach with credentials.** It runs on `pull_request_target` and on a `/` comment on a pull request, in the base repository's context, with `pull-requests`, `issues`, `statuses` and `actions` write and `id-token: write`. It is `uses:`-ed from the shared repository and, like the release workflow, is the same in every repository and is not edited here. What it does with the pull request is set in the shared repository, not here: that workflow must never run code from the pull request's head, and must treat the title, body and comments as untrusted text. This repository cannot check that.
- **Secrets:** the release workflow hands `RELEASE_APP_PRIVATE_KEY`, `SHIPYARD_SLACK_BOT_TOKEN`, `RELEASE_SIGNING_KEY` and `RELEASE_SIGNING_PASSPHRASE` to the shared router. They are never given to `test-pr.yml`, which a fork's pull request can trigger.
- **Controls in place:** the `release` job skips a push or a manual run started by a bot, other than the named release actors. `.github/` has a `CODEOWNERS` entry that sends any change to it to the release approvers. Nothing is tagged by hand: merging the approved release pull request into `main` makes the tag, and the tag is the publish.
- **Residual risk:** a change to the shared workflows, or to the release approvers' group, changes what runs with the secrets. The tag is a publish and cannot be taken back once the Go proxy has served it. The `test-pr` chaos job checks out `turbot/steampipe` at `develop` and installs a plugin from the registry, and runs both in a job with no secrets.

## Controls a change must keep

A pull request that touches any of these needs a second look against this file:

1. A new method on the gRPC service, or a new way to start or reach the plugin's socket.
2. Any new field that reaches a log line, a span attribute or an error message, above all one taken from connection config, quals, or a remote service's reply.
3. The query cache key, or anything that lets one caller's rows reach another.
4. The permitted-root check, and every new place a path or URL from config is read or fetched.
5. A new listener, environment switch, exporter or outbound connection.
6. A workflow, a secret, a permission or the release approvers.

## What this file does not cover

- The host. Steampipe's own model (who may connect, how the database is exposed, where plugins are installed from) belongs in its repository.
- Individual plugins. A plugin that handles credentials, shells out or calls a service has its own threats.
- Denial of service by a legitimate but heavy query, beyond the limits named above.
