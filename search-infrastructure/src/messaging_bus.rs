// search-infrastructure/src/messaging_bus.rs

use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;

use anyhow::{Error, Result};
use async_trait::async_trait;
use amq_protocol_uri::AMQPUri;
use eventshop_messaging_core::{EventBus, EventCallback, MessagingError};
use eventshop_messaging_rabbitmq::{RabbitEventBus, RabbitMqOptions};
use serde_json;
use tracing::{error, info, warn};

use search_application::{IdempotencyPort, IngestEventUseCase};
use search_domain::{
    CatalogEvent, ALL_ROUTING_KEYS, RK_PRODUCT_CREATED,
    RK_PRODUCT_DEACTIVATED, RK_PRODUCT_DETAILS_UPDATED, RK_PRODUCT_DISCONTINUED,RK_PRODUCT_REACTIVATED,
    RK_PRODUCT_PRICE_CHANGED, RK_PRODUCT_STOCK_ADJUSTED,
};

use crate::idempotency_sled::SledIdempotency;
use crate::index_tantivy::{IndexHandle, TantivyIndex};
use crate::metrics;
use serde_json::Value as JsonValue;


// TTL por defecto para idempotencia (24h)
const IDEM_TTL_MS: u64 = 24 * 60 * 60 * 1000;

// Wrapper por orphan rules para exponer SledIdempotency como IdempotencyPort
#[derive(Clone)]
pub(crate) struct IdemHandle(pub Arc<SledIdempotency>);

#[async_trait]
impl IdempotencyPort for IdemHandle {
    async fn already_processed(&self, key: &str, ttl_ms: u64) -> anyhow::Result<bool> {
        self.0.already_processed(key, ttl_ms).await
    }
    async fn mark_processed(&self, key: &str, ttl_ms: u64) -> anyhow::Result<()> {
        self.0.mark_processed(key, ttl_ms).await
    }
}

// Handler de eventos que delega en el caso de uso de Ingest
pub struct UpsertHandler {
    usecase: Arc<IngestEventUseCase<IdemHandle, IndexHandle>>,
}

impl UpsertHandler {
    pub(crate) fn new(usecase: Arc<IngestEventUseCase<IdemHandle, IndexHandle>>) -> Self {
        Self { usecase }
    }
}

// Extrae routing key efectiva y el JSON de dominio a partir del body
fn extract_rk_and_payload(original_rk: &str, body: &[u8]) -> (String, String) {
    let body_str = String::from_utf8_lossy(body);

    // 1) Intentar parsear el mensaje como JSON genérico
    if let Ok(v) = serde_json::from_str::<JsonValue>(&body_str) {
        if let Some(obj) = v.as_object() {
            // ----- Routing key efectiva -----
            // Preferimos RoutingKey / routingKey / Type / type; si nada, usamos la original
            let rk_eff = obj
                .get("RoutingKey")
                .and_then(|x| x.as_str())
                .or_else(|| obj.get("routingKey").and_then(|x| x.as_str()))
                .or_else(|| obj.get("Type").and_then(|x| x.as_str()))
                .or_else(|| obj.get("type").and_then(|x| x.as_str()))
                .unwrap_or(original_rk)
                .to_string();

            // ----- Payload de dominio -----
            // Buscamos PayloadJson / payloadJson
            if let Some(payload_val) = obj.get("PayloadJson").or_else(|| obj.get("payloadJson")) {
                // Si viene como string (tu caso actual), usamos esa string;
                // si viene como objeto, lo serializamos a string.
                let payload_json = match payload_val {
                    JsonValue::String(s) => s.clone(),
                    other => other.to_string(),
                };

                return (rk_eff, payload_json);
            }

            // Si no hay PayloadJson, pero sí era un JSON, usamos el cuerpo tal cual
            return (rk_eff, body_str.to_string());
        }

        // Era JSON pero no objeto → usar cuerpo tal cual
        return (original_rk.to_string(), body_str.to_string());
    }

    // 2) Si ni siquiera es JSON válido, devolvemos original
    (original_rk.to_string(), body_str.to_string())
}

#[async_trait]
impl EventCallback for UpsertHandler {
    async fn handle(&self, rk: &str, body: &[u8]) -> std::result::Result<(), MessagingError> {
        let start = Instant::now();

        // 🔍 LOG 1: cuerpo crudo como texto
        let raw = String::from_utf8_lossy(body);
        tracing::info!(
            target: "search_infrastructure::messaging_bus",
            "RabbitMQ message received: rk={rk} raw_body={raw}"
        );

        // Aquí usamos la función auxiliar que ya tienes
        let (rk_eff, payload_json) = extract_rk_and_payload(rk, body);

        // 🔍 LOG 2: qué interpretó la función auxiliar
        tracing::info!(
            target: "search_infrastructure::messaging_bus",
            "Effective rk={rk_eff}, payload_json={payload_json}"
        );

        // Filtrar solo los routing keys conocidos
        let known = matches!(
            rk_eff.as_str(),
                 RK_PRODUCT_CREATED
                | RK_PRODUCT_DETAILS_UPDATED
                | RK_PRODUCT_PRICE_CHANGED
                | RK_PRODUCT_STOCK_ADJUSTED
                | RK_PRODUCT_DEACTIVATED
                | RK_PRODUCT_REACTIVATED
                | RK_PRODUCT_DISCONTINUED
        );
        if !known {
            warn!("unknown event type/routing key: {}", rk_eff);
            metrics::inc_event_skipped("unknown");
            return Ok(());
        }

        let evt = match CatalogEvent::parse(&rk_eff, &payload_json) {
            Ok(e) => e,
            Err(e) => {
                // 🔍 LOG 3: error de parseo con contexto
                warn!(
                    "domain parse failed for {}: serde error: {e}; payload_json={payload_json}",
                    rk_eff
                );
                metrics::inc_event_failed(&rk_eff);
                return Ok(());
            }
        };

        let event_key = evt.event_id().to_string();

        let timer = metrics::start_ingest_timer();
        let res = self.usecase.handle(&evt, &event_key).await;
        timer.observe_duration();

        match res {
            Ok(()) => {
                metrics::inc_event_processed(&rk_eff);
                use search_domain::CatalogEvent::*;
                match &evt {
                    ProductCreated(_)
                    | ProductDetailsUpdated(_)
                    | ProductPriceChanged(_)
                    | ProductStockAdjusted(_)
                    | ProductDeactivated(_)
                    | ProductReactivated(_)
                    | ProductDiscontinued(_) => metrics::inc_index_upserted(),
                }
            }
            Err(e) => {
                error!("ingest failed: {}", e);
                metrics::inc_event_failed(&rk_eff);
            }
        }

        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        metrics::observe_ingest_ms(elapsed_ms);

        Ok(())
    }
}


/// Bootstrap del consumidor RabbitMQ
///
/// Nota importante:
/// - Recibimos `opts: RabbitMqOptions` directamente para evitar construirlo desde `&str`.
/// - Validamos la URI con `AMQPUri::from_str` y mapeamos su error `String` a `anyhow::Error`.
pub async fn start_consumer(
    index: Arc<TantivyIndex>,
    idem: Arc<SledIdempotency>,
    opts: RabbitMqOptions,
    queue: &str,
    bindings: Option<&[&str]>,
) -> Result<RabbitEventBus> {
    // 1) Validar la URI
    AMQPUri::from_str(&opts.uri).map_err(Error::msg)?;

    // 2) Conectar el bus con las opciones ya construidas aguas arriba
    let bus = RabbitEventBus::connect(opts.clone()).await?;

    // 3) Preparar bindings
    let keys: Vec<&str> = match bindings {
        Some(b) => b.to_vec(),
        None => ALL_ROUTING_KEYS.to_vec(),
    };

    // 4) Armar caso de uso con puertos de Idempotencia e Index
    let usecase = Arc::new(IngestEventUseCase::new(
        IdemHandle(idem),
        IndexHandle(index),
        IDEM_TTL_MS,
    ));
    let handler = UpsertHandler::new(usecase);
    let handler: Arc<dyn EventCallback> = Arc::new(handler);

    // 5) Subscribir la cola con los bindings y el handler
    bus.subscribe(queue, &keys, handler).await?;

    info!(
        "consumer started on queue {} with {} bindings",
        queue,
        keys.len()
    );

    Ok(bus)
}
