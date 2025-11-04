// search-api/src/main.rs
use std::net::SocketAddr;
use std::sync::Arc;
use std::convert::TryFrom; // para u32::try_from

use anyhow::Result;
use axum::{
    extract::{Query, State},
    routing::get,
    Json, Router,
};
use dotenvy;
use tracing::{info, Level};
use tracing_subscriber::EnvFilter;

use search_infrastructure::config::Settings;
use search_infrastructure::idempotency_sled::SledIdempotency;
use search_infrastructure::index_tantivy::{ProductDoc, TantivyIndex};
use search_infrastructure::messaging_bus::start_consumer;
use search_infrastructure::metrics;

use eventshop_messaging_rabbitmq::RabbitMqOptions;
use http::Method;
use tower_http::cors::{Any, CorsLayer};
use utoipa::OpenApi;
use utoipa_swagger_ui::SwaggerUi;

mod dto;
mod params;

use dto::{ProductDto, SearchResponse};
use params::SearchParams;

// ----- OpenAPI Doc -----

#[derive(OpenApi)]
#[openapi(
    paths(search_handler, healthz_handler, readyz_handler),
    components(schemas(ProductDto, SearchResponse)),
    tags(
        (name = "search", description = "Text search over catalog index")
    )
)]
struct ApiDoc;

// ----- Handlers -----

#[utoipa::path(
    get,
    path = "/search",
    tag = "search",
    params(SearchParams),
    responses(
        (status = 200, description = "Search results", body = SearchResponse, content_type = "application/json")
    )
)]
async fn search_handler(
    State(state_index): State<Arc<TantivyIndex>>,
    Query(p): Query<SearchParams>,
) -> Json<SearchResponse> {
    let t_start = std::time::Instant::now();

    let q = p.q;
    let limit = p.limit.unwrap_or(10).min(100);
    let offset = p.offset.unwrap_or(0);

    let res = state_index.search(
        Some(q),
        p.vendor_id,
        p.category_id,
        p.only_active,
        p.only_not_discontinued,
        offset,
        limit,
    );

    let elapsed_ms = metrics::duration_ms(t_start.elapsed());
    metrics::observe_query_ms(elapsed_ms);

    match res {
        Ok(items) => {
            let items: Vec<ProductDto> = items.into_iter().map(ProductDoc::into).collect();
            Json(SearchResponse {
                success: true,
                count: items.len(),
                items,
                offset,
                limit,
            })
        }
        Err(_e) => {
            Json(SearchResponse {
                success: false,
                count: 0,
                items: Vec::new(),
                offset,
                limit,
            })
        }
    }
}

#[utoipa::path(
    get,
    path = "/healthz",
    responses((status = 200, description = "Service alive"))
)]
async fn healthz_handler() -> &'static str {
    "OK"
}

#[utoipa::path(
    get,
    path = "/readyz",
    responses((status = 200, description = "Service ready"))
)]
async fn readyz_handler() -> &'static str {
    "OK"
}

// /metrics no se documenta en OpenAPI, solo se expone para Prometheus.
async fn metrics_handler() -> String {
    metrics::gather_text()
}

// ----- Main -----

#[tokio::main]
async fn main() -> Result<()> {
    let _ = dotenvy::dotenv();

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_max_level(Level::INFO)
        .init();

    let settings = Settings::load()?;
    info!("settings loaded");

    let index = Arc::new(TantivyIndex::new_on_disk(&settings.index_path)?);
    let idem = Arc::new(SledIdempotency::open(&settings.idem_path)?);

    // Rabbit consumer (hexagonal: infra bus como adapter saliente)
    {
        let idx_clone = index.clone();
        let idem_clone = idem.clone();

        let retry_ttl_ms_u32 =
            u32::try_from(settings.rabbit_retry_ttl_ms).unwrap_or(u32::MAX);

        let opts = RabbitMqOptions {
            uri: settings.amqp_uri.clone(),
            exchange: settings.catalog_exchange.clone(),
            durable: true,
            prefetch: settings.rabbit_prefetch,
            retry_ttl_ms: retry_ttl_ms_u32,
            service: settings.service_name.clone(),
            confirms: true,
        };
        let queue = settings.search_queue.clone();

        tokio::spawn(async move {
            if let Err(e) = start_consumer(idx_clone, idem_clone, opts, &queue, None).await {
                eprintln!("consumer start error: {}", e);
            }
        });
    }

    // Routers HTTP
    let api_routes = Router::new()
        .route("/search", get(search_handler))
        .route("/healthz", get(healthz_handler))
        .route("/readyz", get(readyz_handler))
        .route("/metrics", get(metrics_handler))
        .route("/health", get(healthz_handler))
        .with_state(index.clone());

    // Swagger UI en /swagger-ui y JSON en /api-docs/openapi.json
    let openapi = ApiDoc::openapi();
    let swagger_ui = SwaggerUi::new("/swagger-ui")
        .url("/api-docs/openapi.json", openapi);

    // CORS
    let cors = CorsLayer::new()
        .allow_methods([Method::GET])
        .allow_origin(Any)
        .allow_headers(Any);

    let app = Router::new()
        .merge(api_routes)
        .merge(swagger_ui)
        .layer(cors);

    let addr: SocketAddr = SocketAddr::from(([0, 0, 0, 0], settings.http_port));
    info!("search-api listening on {}", addr);

    axum::serve(tokio::net::TcpListener::bind(addr).await?, app).await?;

    Ok(())
}

// Conversion impl separado para no acoplar dto.rs a infraestructura.
impl From<ProductDoc> for ProductDto {
    fn from(d: ProductDoc) -> Self {
        ProductDto {
            product_id: d.product_id,
            vendor_id: d.vendor_id,
            sku: d.sku,
            name: d.name,
            description: d.description,
            slug: d.slug,
            category_id: d.category_id,
            price: d.price,
            stock_quantity: d.stock_quantity,
            is_active: d.is_active,
            is_discontinued: d.is_discontinued,
            main_image_url: d.main_image_url,
            image_urls: d.image_urls,
            created_at_utc: d.created_at_utc,
            updated_at_utc: d.updated_at_utc,
        }
    }
}
