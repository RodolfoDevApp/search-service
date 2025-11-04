// search-api/src/dto.rs

use serde::Serialize;
use utoipa::ToSchema;
use uuid::Uuid;

/// HTTP representation of a product in search results.
/// This lives in the API (adapter) layer and is mapped from the
/// infrastructure search document (ProductDoc) in main.rs.
#[derive(Debug, Clone, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ProductDto {
    pub product_id: Uuid,
    pub vendor_id: Uuid,
    pub sku: String,
    pub name: String,
    pub description: String,
    pub slug: String,
    pub category_id: Uuid,
    pub price: f64,
    pub stock_quantity: i64,
    pub is_active: bool,
    pub is_discontinued: bool,
    pub main_image_url: String,
    pub image_urls: Vec<String>,
    pub created_at_utc: i64,
    pub updated_at_utc: i64,
}

/// Envelope for search responses used by the HTTP API and OpenAPI.
#[derive(Debug, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchResponse {
    pub success: bool,
    pub count: usize,
    pub items: Vec<ProductDto>,
    pub offset: usize,
    pub limit: usize,
}
