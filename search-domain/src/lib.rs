use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;
use uuid::Uuid;

// Routing keys (type) publicados por el producer .NET
pub const RK_PRODUCT_CREATED: &str = "ProductCreated";
pub const RK_PRODUCT_DETAILS_UPDATED: &str = "ProductDetailsUpdated";
pub const RK_PRODUCT_PRICE_CHANGED: &str = "ProductPriceChanged";
pub const RK_PRODUCT_STOCK_ADJUSTED: &str = "ProductStockAdjusted";
pub const RK_PRODUCT_DEACTIVATED: &str = "ProductDeactivated";
pub const RK_PRODUCT_DISCONTINUED: &str = "ProductDiscontinued";
pub const RK_PRODUCT_REACTIVATED: &str = "ProductReactivated";

pub const ALL_ROUTING_KEYS: &[&str] = &[
    RK_PRODUCT_CREATED,
    RK_PRODUCT_DETAILS_UPDATED,
    RK_PRODUCT_PRICE_CHANGED,
    RK_PRODUCT_STOCK_ADJUSTED,
    RK_PRODUCT_DEACTIVATED,
    RK_PRODUCT_REACTIVATED,
    RK_PRODUCT_DISCONTINUED,
];

pub type EventId = Uuid;
pub type ProductId = Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventMeta {
    #[serde(default, alias = "eventId", alias = "event_id")]
    pub event_id: Option<EventId>,
    #[serde(alias = "productId", alias = "product_id")]
    pub product_id: ProductId,
    #[serde(default, alias = "createdAtUtc", alias = "created_at_utc")]
    pub created_at_utc: Option<DateTime<Utc>>,
    #[serde(default, alias = "updatedAtUtc", alias = "updated_at_utc")]
    pub updated_at_utc: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProductCreated {
    #[serde(flatten)]
    pub meta: EventMeta,
    pub vendor_id: Uuid,
    pub sku: String,
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    pub slug: String,
    #[serde(default)]
    pub category_id: Option<Uuid>,
    pub price: f64,
    #[serde(default)]
    pub initial_stock: Option<i64>,
    #[serde(default)]
    pub is_active: Option<bool>,
    #[serde(default)]
    pub is_discontinued: Option<bool>,
    #[serde(default)]
    pub main_image_url: Option<String>,
    #[serde(default)]
    pub image_urls: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProductDetailsUpdated {
    #[serde(flatten)]
    pub meta: EventMeta,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub slug: Option<String>,
    #[serde(default)]
    pub category_id: Option<Uuid>,
    #[serde(default)]
    pub main_image_url: Option<String>,
    #[serde(default)]
    pub image_urls: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProductPriceChanged {
    #[serde(flatten)]
    pub meta: EventMeta,
    #[serde(default)]
    pub old_price: Option<f64>,
    #[serde(alias = "newPrice", alias = "price")]
    pub new_price: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProductStockAdjusted {
   #[serde(flatten)]
    pub meta: EventMeta,
    pub delta: i64,
    #[serde(default, alias = "newStock")]
    pub new_stock: Option<i64>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProductDeactivated {
    #[serde(flatten)]
    pub meta: EventMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProductDiscontinued {
    #[serde(flatten)]
    pub meta: EventMeta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProductReactivated {
    #[serde(flatten)]
    pub meta: EventMeta,
}

#[derive(Debug, Clone)]
pub enum CatalogEvent {
    ProductCreated(ProductCreated),
    ProductDetailsUpdated(ProductDetailsUpdated),
    ProductPriceChanged(ProductPriceChanged),
    ProductStockAdjusted(ProductStockAdjusted),
    ProductDeactivated(ProductDeactivated),
    ProductDiscontinued(ProductDiscontinued),
    ProductReactivated(ProductReactivated),
}

#[derive(Debug, Error)]
pub enum DomainParseError {
    #[error("unknown event type: {0}")]
    UnknownType(String),
    #[error("serde error: {0}")]
    Serde(String),
}

impl From<serde_json::Error> for DomainParseError {
    fn from(e: serde_json::Error) -> Self {
        DomainParseError::Serde(e.to_string())
    }
}

impl CatalogEvent {
    /// json aquí SIEMPRE es el payload del evento (ProductCreated, etc),
    /// NO el envelope.
    pub fn parse(routing_key: &str, json: &str) -> Result<Self, DomainParseError> {
        match routing_key {
            RK_PRODUCT_CREATED => {
                Ok(CatalogEvent::ProductCreated(serde_json::from_str(json)?))
            }
            RK_PRODUCT_DETAILS_UPDATED => {
                Ok(CatalogEvent::ProductDetailsUpdated(serde_json::from_str(json)?))
            }
            RK_PRODUCT_PRICE_CHANGED => {
                Ok(CatalogEvent::ProductPriceChanged(serde_json::from_str(json)?))
            }
            RK_PRODUCT_STOCK_ADJUSTED => {
                Ok(CatalogEvent::ProductStockAdjusted(serde_json::from_str(json)?))
            }
            RK_PRODUCT_DEACTIVATED => {
                Ok(CatalogEvent::ProductDeactivated(serde_json::from_str(json)?))
            }
            RK_PRODUCT_REACTIVATED => {
            Ok(CatalogEvent::ProductReactivated(serde_json::from_str(json)?))
            }
            RK_PRODUCT_DISCONTINUED => {
                Ok(CatalogEvent::ProductDiscontinued(serde_json::from_str(json)?))
            }
            other => Err(DomainParseError::UnknownType(other.to_string())),
        }
    }

    pub fn product_id(&self) -> ProductId {
        match self {
            CatalogEvent::ProductCreated(x) => x.meta.product_id,
            CatalogEvent::ProductDetailsUpdated(x) => x.meta.product_id,
            CatalogEvent::ProductPriceChanged(x) => x.meta.product_id,
            CatalogEvent::ProductStockAdjusted(x) => x.meta.product_id,
            CatalogEvent::ProductDeactivated(x) => x.meta.product_id,
            CatalogEvent::ProductReactivated(x) => x.meta.product_id,
            CatalogEvent::ProductDiscontinued(x) => x.meta.product_id,
        }
    }

    pub fn event_id(&self) -> EventId {
        fn fallback(kind: &str, meta: &EventMeta) -> EventId {
            let pid = meta.product_id;
            let ts = meta
                .updated_at_utc
                .or(meta.created_at_utc)
                .map(|t| t.timestamp_millis().to_string())
                .unwrap_or_else(|| "0".to_string());
            let seed = format!("{kind}:{pid}:{ts}");
            Uuid::new_v5(&Uuid::NAMESPACE_OID, seed.as_bytes())
        }

        match self {
            CatalogEvent::ProductCreated(x) => {
                x.meta.event_id.unwrap_or_else(|| fallback("ProductCreated", &x.meta))
            }
            CatalogEvent::ProductDetailsUpdated(x) => {
                x.meta.event_id
                    .unwrap_or_else(|| fallback("ProductDetailsUpdated", &x.meta))
            }
            CatalogEvent::ProductPriceChanged(x) => {
                x.meta.event_id
                    .unwrap_or_else(|| fallback("ProductPriceChanged", &x.meta))
            }
            CatalogEvent::ProductStockAdjusted(x) => {
                x.meta.event_id
                    .unwrap_or_else(|| fallback("ProductStockAdjusted", &x.meta))
            }
            CatalogEvent::ProductDeactivated(x) => {
                x.meta.event_id
                    .unwrap_or_else(|| fallback("ProductDeactivated", &x.meta))
            }
            CatalogEvent::ProductReactivated(x) => {
                x.meta.event_id
                    .unwrap_or_else(|| fallback("ProductReactivated", &x.meta))
            }
            CatalogEvent::ProductDiscontinued(x) => {
                x.meta.event_id
                    .unwrap_or_else(|| fallback("ProductDiscontinued", &x.meta))
            }
        }
    }
}

// Sobre de integracion publicado por el producer .NET (si algún día lo vuelves a usar)
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IntegrationEventEnvelope {
    pub r#type: String,
    pub payload_json: Value,
    pub occurred_at_utc: DateTime<Utc>,
}
