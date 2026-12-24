# rust-sonos

Sonos players over UPnP/SOAP, with room discovery.

A [HomeControl](https://github.com/alexraddas) device driver in Rust, published so it can be reused as a starting point in other projects. It implements the `Driver` trait from [rust-driver-sdk](https://github.com/alexraddas/rust-driver-sdk) and has no dependency on the rest of HomeControl.

## What it does

Sonos player via its local UPnP API, port 1400 (src/drivers/sonos.ts).
Same behaviour, same messages, including finding the player by room:
a remembered address first, else SSDP, retried with backoff when the
answers get lost (several players and drivers searching at once).

## Notes

UPnP/SOAP, room discovery with retry and a remembered address

## Interface

- Driver id: `sonos` (device: one instance per device, commands are addressed by binding id)
- Settings read (`ctx.prop`): `Host`, `Poll Interval (ms)`, `Sonos Room`
- Secrets kept (`ctx.secret`): `host`
- Commands handled: `MUTE_ON`, `OFF`, `SET_INPUT`, `SET_VOLUME_LEVEL`

## Using it in your own program

```toml
[dependencies]
rust-sonos = { git = "https://github.com/alexraddas/rust-sonos" }
hc-driver-sdk = { git = "https://github.com/alexraddas/rust-driver-sdk", tag = "v0.1.0" }
tokio = { version = "1", features = ["full"] }
```

```rust
use hc_driver_sdk::{Driver, ctx::Ctx};
use hc_driver_sdk::protocol::{DeviceConfig, ProxyBinding};
use std::{collections::HashMap, sync::Arc};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Everything the driver reports arrives here as one JSON line each:
    // {"id":1,"m":{"t":"state","proxyId":..,"patch":{..}}}, events, status, logs.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let settings: HashMap<String, String> = HashMap::from([("Host".into(), "...".into())]);
    // One device: its settings and the proxies (controls) it reports on.
    let proxies = vec![ProxyBinding { proxy_id: 10, kind: "proxy_type".into(), binding_id: 1, name: "Main".into() }];
    let device = DeviceConfig { device_id: 1, name: "My sonos".into(), address: None, properties: settings, proxies };
    let ctx = Ctx::new(1, tx, device, HashMap::new());
    let driver: Arc<dyn Driver> = Arc::new(sonos::Sonos::new(ctx.clone()));
    driver.clone().start().await?;
    tokio::spawn(async move { while let Some(line) = rx.recv().await { println!("{line}"); } });
    // driver.command(target, "SOME_COMMAND", &params).await?;
    tokio::signal::ctrl_c().await?;
    driver.stop().await;
    Ok(())
}
```

See the [rust-driver-sdk README](https://github.com/alexraddas/rust-driver-sdk#readme) for the message format and the `Ctx` API.

## Development

```sh
cargo test
cargo clippy --all-targets -- -D warnings
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
