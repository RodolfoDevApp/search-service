use anyhow::Result;
use async_trait::async_trait;
use chrono::Utc;
use search_application::SearchIndexPort;
use search_domain::*;
use std::path::Path;
use std::sync::Arc;
use tantivy::{
    collector::TopDocs,
    query::{BooleanQuery, Query, QueryParser, TermQuery},
    schema::{Schema, SchemaBuilder, FAST, STORED, TEXT, IndexRecordOption, STRING},
    Index, IndexReader, IndexWriter, Term,
};
use tantivy::doc;
use tantivy::schema::Value as _;
use tracing::{info, warn};
use uuid::Uuid;

use crate::metrics;

pub struct TantivyIndex {
    index: Index,
    writer: parking_lot::Mutex<IndexWriter>,
    reader: IndexReader,
    // fields
    f_product_id: tantivy::schema::Field,
    f_vendor_id: tantivy::schema::Field,
    f_sku: tantivy::schema::Field,
    f_name: tantivy::schema::Field,
    f_description: tantivy::schema::Field,
    f_slug: tantivy::schema::Field,
    f_category_id: tantivy::schema::Field,
    f_price: tantivy::schema::Field,
    f_stock_quantity: tantivy::schema::Field,
    f_is_active: tantivy::schema::Field,
    f_is_discontinued: tantivy::schema::Field,
    f_main_image_url: tantivy::schema::Field,
    f_image_urls: tantivy::schema::Field,
    f_created_at_utc: tantivy::schema::Field,
    f_updated_at_utc: tantivy::schema::Field,
}

impl TantivyIndex {
    pub fn new_on_disk<P: AsRef<Path>>(path: P) -> Result<Self> {
        let (schema, fields) = build_schema();
        let index = if path.as_ref().exists() {
            Index::open_in_dir(path.as_ref())?
        } else {
            std::fs::create_dir_all(path.as_ref())?;
            Index::create_in_dir(path.as_ref(), schema.clone())?
        };

        let writer = index.writer(256 * 1024 * 1024)?;
        let reader = index.reader()?;
        Ok(Self::from_parts(index, writer, reader, fields))
    }

    pub fn new_in_ram() -> Result<Self> {
        let (schema, fields) = build_schema();
        let index = Index::create_in_ram(schema);
        let writer = index.writer(256 * 1024 * 1024)?;
        let reader = index.reader()?;
        Ok(Self::from_parts(index, writer, reader, fields))
    }

    fn from_parts(index: Index, writer: IndexWriter, reader: IndexReader, f: Fields) -> Self {
        Self {
            index,
            writer: parking_lot::Mutex::new(writer),
            reader,
            f_product_id: f.f_product_id,
            f_vendor_id: f.f_vendor_id,
            f_sku: f.f_sku,
            f_name: f.f_name,
            f_description: f.f_description,
            f_slug: f.f_slug,
            f_category_id: f.f_category_id,
            f_price: f.f_price,
            f_stock_quantity: f.f_stock_quantity,
            f_is_active: f.f_is_active,
            f_is_discontinued: f.f_is_discontinued,
            f_main_image_url: f.f_main_image_url,
            f_image_urls: f.f_image_urls,
            f_created_at_utc: f.f_created_at_utc,
            f_updated_at_utc: f.f_updated_at_utc,
        }
    }

    fn term_by_product(&self, id: Uuid) -> Term {
        Term::from_field_text(self.f_product_id, &id.to_string())
    }
    fn term_by_sku(&self, sku: &str) -> Term {
        Term::from_field_text(self.f_sku, sku)
    }
    fn term_by_slug(&self, slug: &str) -> Term {
        Term::from_field_text(self.f_slug, slug)
    }

    fn commit_and_reload(&self) -> Result<()> {
        {
            let w = &mut *self.writer.lock();
            w.commit()?;
        }
        self.reader.reload()?;
        Ok(())
    }

    fn join_imgs(imgs: &[String]) -> String {
        if imgs.is_empty() {
            String::new()
        } else {
            imgs.join("|")
        }
    }
    fn parse_imgs(joined: Option<&str>) -> Vec<String> {
        joined
            .map(|s| s.split('|').map(|x| x.to_string()).collect())
            .unwrap_or_else(Vec::new)
    }

    // ----------------- upserts -----------------

    fn upsert_from_created(&self, e: &ProductCreated) -> Result<()> {
        let desc = e.description.clone().unwrap_or_default();
        let cid = e.category_id.unwrap_or_else(Uuid::nil);
        let created_ms = e
            .meta
            .created_at_utc
            .unwrap_or_else(Utc::now)
            .timestamp_millis();
        let updated_ms = e
            .meta
            .updated_at_utc
            .unwrap_or_else(Utc::now)
            .timestamp_millis();
        let imgs = Self::join_imgs(&e.image_urls);

        {
            let w = &mut *self.writer.lock();
            w.delete_term(self.term_by_product(e.meta.product_id));
            let d = doc!(
                self.f_product_id => e.meta.product_id.to_string(),
                self.f_vendor_id => e.vendor_id.to_string(),
                self.f_sku => e.sku.clone(),
                self.f_name => e.name.clone(),
                self.f_description => desc,
                self.f_slug => e.slug.clone(),
                self.f_category_id => cid.to_string(),
                self.f_price => e.price,
                self.f_stock_quantity => e.initial_stock.unwrap_or(0),
                self.f_is_active => e.is_active.unwrap_or(true),
                self.f_is_discontinued => e.is_discontinued.unwrap_or(false),
                self.f_main_image_url => e.main_image_url.clone().unwrap_or_default(),
                self.f_image_urls => imgs,
                self.f_created_at_utc => created_ms,
                self.f_updated_at_utc => updated_ms,
            );
            if let Err(e) = w.add_document(d) {
                warn!("add_document failed (upsert): {e}");
                metrics::inc_event_failed("index_add");
            }
        }
        self.commit_and_reload()
    }

    fn rewrite_from_read(&self, p: ProductDoc) -> Result<()> {
        {
            let w = &mut *self.writer.lock();
            w.delete_term(self.term_by_product(p.product_id));
            let d = doc!(
                self.f_product_id => p.product_id.to_string(),
                self.f_vendor_id => p.vendor_id.to_string(),
                self.f_sku => p.sku,
                self.f_name => p.name,
                self.f_description => p.description,
                self.f_slug => p.slug,
                self.f_category_id => p.category_id.to_string(),
                self.f_price => p.price,
                self.f_stock_quantity => p.stock_quantity,
                self.f_is_active => p.is_active,
                self.f_is_discontinued => p.is_discontinued,
                self.f_main_image_url => p.main_image_url,
                self.f_image_urls => Self::join_imgs(&p.image_urls),
                self.f_created_at_utc => p.created_at_utc,
                self.f_updated_at_utc => p.updated_at_utc,
            );
            if let Err(e) = w.add_document(d) {
                warn!("add_document failed (bulk): {e}");
                metrics::inc_event_failed("index_add");
            }
        }
        self.commit_and_reload()
    }

    // ----------------- reads -----------------

    pub fn get_by_id(&self, id: Uuid) -> Result<Option<ProductDoc>> {
        let searcher = self.reader.searcher();
        let q = TermQuery::new(self.term_by_product(id), IndexRecordOption::Basic);
        let top = searcher.search(&q, &TopDocs::with_limit(1))?;
        if let Some((_, addr)) = top.first() {
            let d = searcher.doc::<tantivy::schema::TantivyDocument>(*addr)?;
            let product_id: Uuid = d
                .get_first(self.f_product_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let vendor_id: Uuid = d
                .get_first(self.f_vendor_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let sku = d
                .get_first(self.f_sku)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let name = d
                .get_first(self.f_name)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let description = d
                .get_first(self.f_description)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let slug = d
                .get_first(self.f_slug)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let category_id: Uuid = d
                .get_first(self.f_category_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let price = d
                .get_first(self.f_price)
                .and_then(|v| v.as_f64())
                .unwrap();
            let stock_quantity = d
                .get_first(self.f_stock_quantity)
                .and_then(|v| v.as_i64())
                .unwrap();
            let is_active = d
                .get_first(self.f_is_active)
                .and_then(|v| v.as_bool())
                .unwrap();
            let is_discontinued = d
                .get_first(self.f_is_discontinued)
                .and_then(|v| v.as_bool())
                .unwrap();
            let main_image_url = d
                .get_first(self.f_main_image_url)
                .and_then(|f| f.as_str())
                .unwrap_or("")
                .to_string();
            let image_urls =
                Self::parse_imgs(d.get_first(self.f_image_urls).and_then(|f| f.as_str()));
            let created_at_utc = d
                .get_first(self.f_created_at_utc)
                .and_then(|v| v.as_i64())
                .unwrap();
            let updated_at_utc = d
                .get_first(self.f_updated_at_utc)
                .and_then(|v| v.as_i64())
                .unwrap();

            return Ok(Some(ProductDoc {
                product_id,
                vendor_id,
                sku,
                name,
                description,
                slug,
                category_id,
                price,
                stock_quantity,
                is_active,
                is_discontinued,
                main_image_url,
                image_urls,
                created_at_utc,
                updated_at_utc,
            }));
        }
        Ok(None)
    }

    pub fn get_by_sku(&self, sku: &str) -> Result<Option<ProductDoc>> {
        let searcher = self.reader.searcher();
        let q = TermQuery::new(self.term_by_sku(sku), IndexRecordOption::Basic);
        let top = searcher.search(&q, &TopDocs::with_limit(1))?;
        if let Some((_, addr)) = top.first() {
            let d = searcher.doc::<tantivy::schema::TantivyDocument>(*addr)?;
            let product_id: Uuid = d
                .get_first(self.f_product_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let vendor_id: Uuid = d
                .get_first(self.f_vendor_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let sku = d
                .get_first(self.f_sku)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let name = d
                .get_first(self.f_name)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let description = d
                .get_first(self.f_description)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let slug = d
                .get_first(self.f_slug)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let category_id: Uuid = d
                .get_first(self.f_category_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let price = d
                .get_first(self.f_price)
                .and_then(|v| v.as_f64())
                .unwrap();
            let stock_quantity = d
                .get_first(self.f_stock_quantity)
                .and_then(|v| v.as_i64())
                .unwrap();
            let is_active = d
                .get_first(self.f_is_active)
                .and_then(|v| v.as_bool())
                .unwrap();
            let is_discontinued = d
                .get_first(self.f_is_discontinued)
                .and_then(|v| v.as_bool())
                .unwrap();
            let main_image_url = d
                .get_first(self.f_main_image_url)
                .and_then(|f| f.as_str())
                .unwrap_or("")
                .to_string();
            let image_urls =
                Self::parse_imgs(d.get_first(self.f_image_urls).and_then(|f| f.as_str()));
            let created_at_utc = d
                .get_first(self.f_created_at_utc)
                .and_then(|v| v.as_i64())
                .unwrap();
            let updated_at_utc = d
                .get_first(self.f_updated_at_utc)
                .and_then(|v| v.as_i64())
                .unwrap();

            return Ok(Some(ProductDoc {
                product_id,
                vendor_id,
                sku,
                name,
                description,
                slug,
                category_id,
                price,
                stock_quantity,
                is_active,
                is_discontinued,
                main_image_url,
                image_urls,
                created_at_utc,
                updated_at_utc,
            }));
        }
        Ok(None)
    }

    pub fn get_by_slug(&self, slug: &str) -> Result<Option<ProductDoc>> {
        let searcher = self.reader.searcher();
        let q = TermQuery::new(self.term_by_slug(slug), IndexRecordOption::Basic);
        let top = searcher.search(&q, &TopDocs::with_limit(1))?;
        if let Some((_, addr)) = top.first() {
            let d = searcher.doc::<tantivy::schema::TantivyDocument>(*addr)?;
            let product_id: Uuid = d
                .get_first(self.f_product_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let vendor_id: Uuid = d
                .get_first(self.f_vendor_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let sku = d
                .get_first(self.f_sku)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let name = d
                .get_first(self.f_name)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let description = d
                .get_first(self.f_description)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let slug = d
                .get_first(self.f_slug)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let category_id: Uuid = d
                .get_first(self.f_category_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let price = d
                .get_first(self.f_price)
                .and_then(|v| v.as_f64())
                .unwrap();
            let stock_quantity = d
                .get_first(self.f_stock_quantity)
                .and_then(|v| v.as_i64())
                .unwrap();
            let is_active = d
                .get_first(self.f_is_active)
                .and_then(|v| v.as_bool())
                .unwrap();
            let is_discontinued = d
                .get_first(self.f_is_discontinued)
                .and_then(|v| v.as_bool())
                .unwrap();
            let main_image_url = d
                .get_first(self.f_main_image_url)
                .and_then(|f| f.as_str())
                .unwrap_or("")
                .to_string();
            let image_urls =
                Self::parse_imgs(d.get_first(self.f_image_urls).and_then(|f| f.as_str()));
            let created_at_utc = d
                .get_first(self.f_created_at_utc)
                .and_then(|v| v.as_i64())
                .unwrap();
            let updated_at_utc = d
                .get_first(self.f_updated_at_utc)
                .and_then(|v| v.as_i64())
                .unwrap();

            return Ok(Some(ProductDoc {
                product_id,
                vendor_id,
                sku,
                name,
                description,
                slug,
                category_id,
                price,
                stock_quantity,
                is_active,
                is_discontinued,
                main_image_url,
                image_urls,
                created_at_utc,
                updated_at_utc,
            }));
        }
        Ok(None)
    }

    // ----------------- search -----------------

    fn make_filter_query(
        &self,
        q_text: Option<&str>,
        vendor_id: Option<Uuid>,
        category_id: Option<Uuid>,
        only_active: Option<bool>,
        only_not_discontinued: Option<bool>,
    ) -> Result<Box<dyn Query>> {
        let mut clauses: Vec<(tantivy::query::Occur, Box<dyn Query>)> = Vec::new();

        if let Some(t) = q_text {
            let mut qp = QueryParser::for_index(
                &self.index,
                vec![self.f_name, self.f_sku, self.f_slug, self.f_description],
            );
            qp.set_field_boost(self.f_name, 3.0);
            qp.set_field_boost(self.f_sku, 2.0);
            qp.set_field_boost(self.f_slug, 1.5);
            let text_q = qp.parse_query(t)?;
            clauses.push((tantivy::query::Occur::Must, text_q));
        }

        if let Some(v) = vendor_id {
            let tq = TermQuery::new(
                Term::from_field_text(self.f_vendor_id, &v.to_string()),
                IndexRecordOption::Basic,
            );
            clauses.push((tantivy::query::Occur::Must, Box::new(tq)));
        }

        if let Some(c) = category_id {
            let tq = TermQuery::new(
                Term::from_field_text(self.f_category_id, &c.to_string()),
                IndexRecordOption::Basic,
            );
            clauses.push((tantivy::query::Occur::Must, Box::new(tq)));
        }

        if let Some(true) = only_active {
            let tq = TermQuery::new(
                Term::from_field_bool(self.f_is_active, true),
                IndexRecordOption::Basic,
            );
            clauses.push((tantivy::query::Occur::Must, Box::new(tq)));
        }

        if let Some(true) = only_not_discontinued {
            let tq = TermQuery::new(
                Term::from_field_bool(self.f_is_discontinued, false),
                IndexRecordOption::Basic,
            );
            clauses.push((tantivy::query::Occur::Must, Box::new(tq)));
        }

        if clauses.is_empty() {
            let qp = QueryParser::for_index(
                &self.index,
                vec![self.f_name, self.f_sku, self.f_slug, self.f_description],
            );
            let text_q = qp.parse_query("*")?;
            return Ok(text_q);
        }

        Ok(Box::new(BooleanQuery::from(clauses)))
    }

    pub fn search_text(&self, q: &str, limit: usize) -> Result<Vec<ProductDoc>> {
        self.search(Some(q.to_string()), None, None, None, None, 0, limit)
    }

    pub fn search(
        &self,
        q_text: impl Into<Option<String>>,
        vendor_id: impl Into<Option<Uuid>>,
        category_id: impl Into<Option<Uuid>>,
        only_active: impl Into<Option<bool>>,
        only_not_discontinued: impl Into<Option<bool>>,
        offset: usize,
        limit: usize,
    ) -> Result<Vec<ProductDoc>> {
        let q = self.make_filter_query(
            q_text.into().as_deref(),
            vendor_id.into(),
            category_id.into(),
            only_active.into(),
            only_not_discontinued.into(),
        )?;

        let searcher = self.reader.searcher();
        let top = searcher.search(&q, &TopDocs::with_limit(offset + limit))?;
        let mut out = Vec::new();
        for (_, addr) in top.into_iter().skip(offset) {
            let d = searcher.doc::<tantivy::schema::TantivyDocument>(addr)?;
            let product_id: Uuid = d
                .get_first(self.f_product_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let vendor_id: Uuid = d
                .get_first(self.f_vendor_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let sku = d
                .get_first(self.f_sku)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let name = d
                .get_first(self.f_name)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let description = d
                .get_first(self.f_description)
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let slug = d
                .get_first(self.f_slug)
                .and_then(|v| v.as_str())
                .unwrap()
                .to_string();
            let category_id: Uuid = d
                .get_first(self.f_category_id)
                .and_then(|v| v.as_str())
                .unwrap()
                .parse()
                .unwrap();
            let price = d
                .get_first(self.f_price)
                .and_then(|v| v.as_f64())
                .unwrap();
            let stock_quantity = d
                .get_first(self.f_stock_quantity)
                .and_then(|v| v.as_i64())
                .unwrap();
            let is_active = d
                .get_first(self.f_is_active)
                .and_then(|v| v.as_bool())
                .unwrap();
            let is_discontinued = d
                .get_first(self.f_is_discontinued)
                .and_then(|v| v.as_bool())
                .unwrap();
            let main_image_url = d
                .get_first(self.f_main_image_url)
                .and_then(|f| f.as_str())
                .unwrap_or("")
                .to_string();
            let image_urls =
                Self::parse_imgs(d.get_first(self.f_image_urls).and_then(|f| f.as_str()));
            let created_at_utc = d
                .get_first(self.f_created_at_utc)
                .and_then(|v| v.as_i64())
                .unwrap();
            let updated_at_utc = d
                .get_first(self.f_updated_at_utc)
                .and_then(|v| v.as_i64())
                .unwrap();

            out.push(ProductDoc {
                product_id,
                vendor_id,
                sku,
                name,
                description,
                slug,
                category_id,
                price,
                stock_quantity,
                is_active,
                is_discontinued,
                main_image_url,
                image_urls,
                created_at_utc,
                updated_at_utc,
            });
        }
        Ok(out)
    }

    pub async fn apply(&self, evt: &search_domain::CatalogEvent) -> anyhow::Result<()> {
        use search_domain::CatalogEvent::*;
        match evt {
            ProductCreated(e) => {
                info!("Apply ProductCreated for product_id={}", e.meta.product_id);
                self.upsert_from_created(e)?;
            }
            ProductDetailsUpdated(e) => {
                let pid = e.meta.product_id;
                match self.get_by_id(pid)? {
                    None => {
                        warn!(
                            "ProductDetailsUpdated: product_id={} not found in index, skipping",
                            pid
                        );
                    }
                    Some(mut base) => {
                        info!(
                            "ProductDetailsUpdated before update id={} name='{}' slug='{}'",
                            pid, base.name, base.slug
                        );

                        if let Some(v) = &e.name {
                            base.name = v.clone();
                        }
                        if let Some(v) = &e.description {
                            base.description = v.clone();
                        }
                        if let Some(v) = &e.slug {
                            base.slug = v.clone();
                        }
                        if let Some(v) = &e.category_id {
                            base.category_id = *v;
                        }
                        if let Some(v) = &e.image_urls {
                            base.image_urls = v.clone();
                        }
                        base.updated_at_utc = e
                            .meta
                            .updated_at_utc
                            .unwrap_or_else(Utc::now)
                            .timestamp_millis();

                        info!(
                            "ProductDetailsUpdated after update id={} name='{}' slug='{}'",
                            pid, base.name, base.slug
                        );

                        self.rewrite_from_read(base)?;
                    }
                }
            }
            ProductPriceChanged(e) => {
    let pid = e.meta.product_id;
    if let Some(mut base) = self.get_by_id(pid)? {
        info!(
            "ProductPriceChanged id={} old_price={} new_price={}",
            pid, base.price, e.new_price
        );
        base.price = e.new_price;
        base.updated_at_utc = e
            .meta
            .updated_at_utc
            .unwrap_or_else(Utc::now)
            .timestamp_millis();
        self.rewrite_from_read(base)?;
    } else {
        warn!("ProductPriceChanged: product_id={} not found in index", pid);
    }
}

            ProductStockAdjusted(e) => {
    let pid = e.meta.product_id;
    if let Some(mut base) = self.get_by_id(pid)? {
        let old_stock = base.stock_quantity;
        if let Some(new_stock) = e.new_stock {
            base.stock_quantity = new_stock;
            info!(
                "ProductStockAdjusted id={} old_stock={} new_stock={}",
                pid, old_stock, new_stock
            );
        } else {
            base.stock_quantity = base.stock_quantity.saturating_add(e.delta);
            info!(
                "ProductStockAdjusted id={} old_stock={} delta={} new_stock={}",
                pid, old_stock, e.delta, base.stock_quantity
            );
        }
        base.updated_at_utc = e
            .meta
            .updated_at_utc
            .unwrap_or_else(Utc::now)
            .timestamp_millis();
        self.rewrite_from_read(base)?;
    } else {
        warn!("ProductStockAdjusted: product_id={} not found in index", pid);
    }
}

            ProductDeactivated(e) => {
                let pid = e.meta.product_id;
                if let Some(mut base) = self.get_by_id(pid)? {
                    info!("ProductDeactivated id={}", pid);
                    base.is_active = false;
                    base.updated_at_utc = e
                        .meta
                        .updated_at_utc
                        .unwrap_or_else(Utc::now)
                        .timestamp_millis();
                    self.rewrite_from_read(base)?;
                } else {
                    warn!("ProductDeactivated: product_id={} not found in index", pid);
                }
            }

ProductReactivated(e) => {
    let pid = e.meta.product_id;
    if let Some(mut base) = self.get_by_id(pid)? {
        info!("ProductReactivated id={}", pid);
        base.is_active = true;
        base.is_discontinued = false;
        base.updated_at_utc = e
            .meta
            .updated_at_utc
            .unwrap_or_else(Utc::now)
            .timestamp_millis();
        self.rewrite_from_read(base)?;
    } else {
        warn!("ProductReactivated: product_id={} not found in index", pid);
    }
}

            ProductDiscontinued(e) => {
                let pid = e.meta.product_id;
                if let Some(mut base) = self.get_by_id(pid)? {
                    info!("ProductDiscontinued id={}", pid);
                    base.is_discontinued = true;
                    base.updated_at_utc = e
                        .meta
                        .updated_at_utc
                        .unwrap_or_else(Utc::now)
                        .timestamp_millis();
                    self.rewrite_from_read(base)?;
                } else {
                    warn!("ProductDiscontinued: product_id={} not found in index", pid);
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct ProductDoc {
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

struct Fields {
    f_product_id: tantivy::schema::Field,
    f_vendor_id: tantivy::schema::Field,
    f_sku: tantivy::schema::Field,
    f_name: tantivy::schema::Field,
    f_description: tantivy::schema::Field,
    f_slug: tantivy::schema::Field,
    f_category_id: tantivy::schema::Field,
    f_price: tantivy::schema::Field,
    f_stock_quantity: tantivy::schema::Field,
    f_is_active: tantivy::schema::Field,
    f_is_discontinued: tantivy::schema::Field,
    f_main_image_url: tantivy::schema::Field,
    f_image_urls: tantivy::schema::Field,
    f_created_at_utc: tantivy::schema::Field,
    f_updated_at_utc: tantivy::schema::Field,
}

fn build_schema() -> (Schema, Fields) {
    let mut sb = SchemaBuilder::default();

    // IDs como STRING (no tokenizados) para que TermQuery por UUID funcione
    let f_product_id = sb.add_text_field("product_id", STRING | STORED);
    let f_vendor_id = sb.add_text_field("vendor_id", STRING | STORED);

    // sku / name / description / slug los dejamos TEXT para search full-text
    let f_sku = sb.add_text_field("sku", TEXT | STORED);
    let f_name = sb.add_text_field("name", TEXT | STORED);
    let f_description = sb.add_text_field("description", TEXT | STORED);
    let f_slug = sb.add_text_field("slug", TEXT | STORED);

    let f_category_id = sb.add_text_field("category_id", STRING | STORED);

    let f_price = sb.add_f64_field("price", STORED | FAST);
    let f_stock_quantity = sb.add_i64_field("stock_quantity", STORED | FAST);
    let f_is_active = sb.add_bool_field("is_active", STORED);
    let f_is_discontinued = sb.add_bool_field("is_discontinued", STORED);

    let f_main_image_url = sb.add_text_field("main_image_url", STORED);
    let f_image_urls = sb.add_text_field("image_urls", STORED);

    let f_created_at_utc = sb.add_i64_field("created_at_utc", STORED | FAST);
    let f_updated_at_utc = sb.add_i64_field("updated_at_utc", STORED | FAST);

    let schema = sb.build();
    let fields = Fields {
        f_product_id,
        f_vendor_id,
        f_sku,
        f_name,
        f_description,
        f_slug,
        f_category_id,
        f_price,
        f_stock_quantity,
        f_is_active,
        f_is_discontinued,
        f_main_image_url,
        f_image_urls,
        f_created_at_utc,
        f_updated_at_utc,
    };
    (schema, fields)
}

// Port wrapper
#[derive(Clone)]
pub struct IndexHandle(pub Arc<TantivyIndex>);

#[async_trait]
impl SearchIndexPort for IndexHandle {
    async fn apply(&self, evt: &search_domain::CatalogEvent) -> anyhow::Result<()> {
        self.0.apply(evt).await
    }
}
