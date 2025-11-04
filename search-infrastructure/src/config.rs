use anyhow::{bail, Context, Result};
use serde::Deserialize;
use tracing::info;

/// App settings loaded from env, .env(.local), and optional config files.
#[derive(Debug, Clone, Deserialize)]
pub struct Settings {
    pub service_name: String,
    pub service_version: String,
    pub http_port: u16,

    // Rabbit
    pub amqp_uri: String,
    pub catalog_exchange: String,
    pub search_queue: String,
    pub rabbit_prefetch: u16,
    pub rabbit_retry_ttl_ms: u64,

    // Storage
    pub index_path: String,
    pub idem_path: String,
}

impl Settings {
    pub fn load() -> Result<Self> {
        // Load .env files first, then overlay with OS env, then config files.
        load_dotenvs();

        // Build config from environment and optional files in /config
        let builder = config::Config::builder()
            // Optional structured files (yaml/json/etc). Keep false to avoid hard fail.
            .add_source(config::File::with_name("config/default").required(false))
            .add_source(config::File::with_name("config/local").required(false))
            // Environment, with "__" separator for nesting (RABBIT__QUEUE -> rabbit.queue)
            .add_source(config::Environment::default().separator("__"));

        let cfg = builder.build().context("building config")?;

        // Helpers
        let get_u16 = |key: &str| -> Option<u16> {
            std::env::var(key).ok().and_then(|s| s.parse::<u16>().ok()).or_else(|| cfg.get::<u16>(key).ok())
        };
        let _get_u64 = |key: &str| -> Option<u64> {
            std::env::var(key).ok().and_then(|s| s.parse::<u64>().ok()).or_else(|| cfg.get::<u64>(key).ok())
        };
        let get_str_env_cfg = |ek: &str, ck: &str| -> Option<String> {
            std::env::var(ek).ok().or_else(|| cfg.get_string(ck).ok())
        };

        // AMQP_URI is required, accept either env AMQP_URI or config key amqp_uri
        let amqp_uri = std::env::var("AMQP_URI")
            .ok()
            .or_else(|| cfg.get_string("amqp_uri").ok())
            .ok_or_else(|| anyhow::anyhow!("AMQP_URI (or amqp_uri) is required"))?;

        if !(amqp_uri.starts_with("amqp://") || amqp_uri.starts_with("amqps://")) {
            bail!("AMQP_URI must start with amqp:// or amqps://, got: {}", amqp_uri);
        }
        info!("AMQP_URI loaded: {}", amqp_uri);

        // Service info
        let service_name = get_str_env_cfg("SERVICE_NAME", "service_name")
            .unwrap_or_else(|| "search-service".to_string());
        let service_version = get_str_env_cfg("SERVICE_VERSION", "service_version")
            .unwrap_or_else(|| "0.1.0".to_string());
        let http_port = get_u16("HTTP_PORT").or_else(|| cfg.get::<u16>("http_port").ok()).unwrap_or(8080);

        // Rabbit mapping (compat with flat env and nested config)
        let catalog_exchange = std::env::var("RABBIT__EXCHANGE")
            .ok()
            .or_else(|| cfg.get_string("rabbit.exchange").ok())
            .or_else(|| cfg.get_string("catalog_exchange").ok())
            .unwrap_or_else(|| "catalog.events".to_string());

        let search_queue = std::env::var("RABBIT__QUEUE")
            .ok()
            .or_else(|| cfg.get_string("rabbit.queue").ok())
            .or_else(|| cfg.get_string("search_queue").ok())
            .unwrap_or_else(|| "search.product-events.v1".to_string());

        let rabbit_prefetch = std::env::var("RABBIT__PREFETCH")
            .ok()
            .and_then(|s| s.parse::<u16>().ok())
            .or_else(|| cfg.get::<u16>("rabbit.prefetch").ok())
            .unwrap_or(32);

        let rabbit_retry_ttl_ms = std::env::var("RABBIT__RETRY_TTL_MS")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .or_else(|| cfg.get::<u64>("rabbit.retry_ttl_ms").ok())
            .unwrap_or(30_000);

        // Storage paths (support INDEX__DIR / idempotency.dir and legacy keys)
        let index_path = std::env::var("INDEX__DIR")
            .ok()
            .or_else(|| cfg.get_string("index.dir").ok())
            .or_else(|| cfg.get_string("index_path").ok())
            .unwrap_or_else(|| "./data/index".to_string());

        let idem_path = std::env::var("IDEMPOTENCY__DIR")
            .ok()
            .or_else(|| cfg.get_string("idempotency.dir").ok())
            .or_else(|| cfg.get_string("idem_path").ok())
            .unwrap_or_else(|| "./data/idem".to_string());

        Ok(Self {
            service_name,
            service_version,
            http_port,
            amqp_uri,
            catalog_exchange,
            search_queue,
            rabbit_prefetch,
            rabbit_retry_ttl_ms,
            index_path,
            idem_path,
        })
    }
}

/// Robust .env loader with logs, so you can see where it was read from.
fn load_dotenvs() {
    if let Ok(cwd) = std::env::current_dir() {
        info!("cwd: {}", cwd.display());
    }

    // Try .env.local in CWD
    match dotenvy::from_filename(".env.local") {
        Ok(path) => {
            info!("loaded .env.local at {}", path.display());
            return;
        }
        Err(_) => {}
    }

    // Try .env in CWD
    match dotenvy::from_filename(".env") {
        Ok(path) => {
            info!("loaded .env at {}", path.display());
            return;
        }
        Err(_) => {}
    }

    // Fallback: recursive search for .env (walk up directories)
    if let Ok(path) = dotenvy::dotenv() {
        info!("dotenv recursive loaded at {}", path.display());
    } else {
        info!("no .env/.env.local found; relying on OS env only");
    }
}
