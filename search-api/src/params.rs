// search-api/src/params.rs

use serde::Deserialize;
use utoipa::IntoParams;
use uuid::Uuid;

/// Query string parameters for /search endpoint.
/// This is the contract the frontend uses.
#[derive(Debug, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct SearchParams {
    /// Free text query for name, sku, slug, description.
    pub q: String,
    /// Max results per page (1..100). Default 10.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Zero-based offset for pagination. Default 0.
    #[serde(default)]
    pub offset: Option<usize>,
    /// Optional vendor id filter.
    #[serde(default)]
    pub vendor_id: Option<Uuid>,
    /// Optional category id filter.
    #[serde(default)]
    pub category_id: Option<Uuid>,
    /// If true, only active products.
    #[serde(default)]
    pub only_active: Option<bool>,
    /// If true, exclude discontinued products.
    #[serde(default)]
    pub only_not_discontinued: Option<bool>,
}
