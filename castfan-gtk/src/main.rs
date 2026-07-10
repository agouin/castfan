//! castfan-gtk: libadwaita desktop client for the castfan daemon.
//!
//! Daemon address resolution: `--url http://host:8977` > `CASTFAN_URL` env >
//! `http://127.0.0.1:8977`.

mod app;
mod client;
mod widgets;

fn daemon_url() -> String {
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        if a == "--url" {
            if let Some(v) = args.next() {
                return v;
            }
        } else if let Some(v) = a.strip_prefix("--url=") {
            return v.to_string();
        }
    }
    std::env::var("CASTFAN_URL").unwrap_or_else(|_| "http://127.0.0.1:8977".into())
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();
    let url = daemon_url();
    // Empty args: GTK must not try to parse --url.
    relm4::RelmApp::new("io.gouin.castfan")
        .with_args(vec![])
        .run::<app::App>(url);
}
