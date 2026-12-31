<p align="center">
  <img src="icon.svg" width="104" alt="Portcraft" />
</p>

<h1 align="center">Portcraft</h1>

<p align="center">
  <strong>See why one request worked and another failed.</strong><br>
  A native HTTP debugging proxy for Windows, built with Rust and GPUI.
</p>

<p align="center">
  <a href="crates/ui-gpui/src/fixture.rs">Sample traffic</a> ·
  <a href="#build-from-source">Build from source</a> ·
  <a href="README.es.md">Leer en español</a>
</p>

<p align="center">
  <img src="demo.svg" width="1000" alt="Illustration based on the built-in sample orders. A quantity of zero explains the 422." /><br>
  <sub>Illustration based on the built-in sample orders. A quantity of zero explains the 422.</sub>
</p>

Open the sample session, find two `POST /v1/orders` requests and choose **Compare**. Both orders use the same plan. One asks for zero units and gets `422 invalid_quantity`. The other asks for one and gets `201`. You can try this without starting a proxy or changing any Windows settings.

## What you can inspect

- Read HTTP request and response headers and bodies side by side.
- Follow WebSocket messages in both directions and inspect server-sent events as they arrive.
- Replay a request against your own test server and compare the result with the original. Portcraft records the replay as a separate, linked exchange.
- [Receive webhooks](#receiving-webhooks) on a local port and forward them to a service on your PC. The sample session uses simulated traffic.

## Build from source

Portcraft is in early development. Use Windows 10 or 11 x64, stable Rust with `x86_64-pc-windows-msvc`, Visual Studio 2022 or Build Tools with **Desktop development with C++**, and a Windows SDK.

```powershell
git clone https://github.com/edzondev/portcraft.git
cd portcraft
cargo build --workspace --locked
cargo run -p ui-gpui -- --fixture
```

The [fixture](crates/ui-gpui/src/fixture.rs) starts with 10,000 simulated exchanges and adds one per second. Run `pwsh scripts/check.ps1` for the same format, lint and test checks as CI.

## Using your own app

Run `cargo run -p ui-gpui` to start the local proxy on `127.0.0.1:9090`. Point just your development client at it to limit the scope. **System proxy** changes the Windows proxy for the current user while Portcraft is open. Only inspect traffic you have permission to debug.

| Traffic | Default | With the optional local CA |
| --- | --- | --- |
| HTTP, WS and SSE over HTTP | Visible | Visible |
| HTTPS, WSS and SSE over HTTPS | Encrypted, hidden | Visible for clients that trust the CA |

### HTTPS and trust

**Enable HTTPS…** asks Windows to trust a per-user certificate authority. Portcraft starts without it. You can decline the Windows prompt and continue using HTTP. The private key is protected by DPAPI in `%LOCALAPPDATA%\Portcraft\portcraft-ca.dat`.

**Remove certificate…** removes trust and deletes the key. You can also remove **Portcraft Local CA** in `certmgr.msc`. Portcraft checks trust at startup. Changing trust closes active proxy connections. Reopen any Proxy Shell windows afterwards.

Clients that use their own trust store or pin a certificate can reject the connection. Non-HTTP tunnels such as SSH may stop working in this mode. Portcraft still verifies the upstream certificate and returns `502` if it is invalid.

### Long sessions

The latest 1000 requests stay in memory. Older ones move to a temporary file, up to 1 GB, and open or compare the same way. The file is deleted when Portcraft closes. Replays are never written to it. If the capture fills up or the disk runs out of space, Portcraft discards the oldest requests and tells you how many. It keeps the selected request and those in an open Diff.

### Receiving webhooks

**Receive webhooks**, in the sidebar, opens a receiver on the port you choose, 9091 by default. It only listens on this PC, on `127.0.0.1` and `::1`, so webhooks from the internet need a tunnel. It accepts `POST` requests with JSON or a form, captures them and answers `200`. Set a local destination such as `localhost:3000/api/webhooks` to deliver them there and return its response instead. If the webhooks waiting for delivery add up to 64 MB, new ones get a `503` until there is room.

A row is a webhook because it came in through the receiver, whatever its path. A replay goes back through it and appears as a single row, also a webhook, so the receiver has to be running on the same port. Portcraft does not send the replay otherwise, because another program could be using that port. It does not follow redirects within the receiver either, because that would deliver the same webhook again.

### Before replaying

A replay sends a real request and can repeat a write. Use test data. Review the destination and body before sending. Fill in or remove any `[REDACTADO]` placeholders. Values supplied for those fields are masked again in the new capture.

Portcraft follows same-origin redirects automatically. It asks before changing origin and strips credential headers. **A 307 or 308 can still forward the entire body.** The connection timeout is 10 seconds and the inactivity timeout is 120 seconds. Use **Stop** to end a live WebSocket or SSE replay.

## License

[MIT](LICENSE).
