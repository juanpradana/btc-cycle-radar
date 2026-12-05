//! HTTP API Phase 1: healthz, meta, bootstrap & update trigger.
//!
//! Prinsip: tidak ada `unwrap()` pada path runtime. Kegagalan DB/network
//! dikembalikan sebagai respons JSON terstruktur dengan status code yang tepat.
use crate::chart::{
    get_bulk_indicator_history, get_indicator_history, get_onchain_chart, get_price_chart,
    get_score_history, list_onchain_metrics, IndicatorHistoryQuery, IndicatorsHistoryQuery,
    OnchainChartQuery, PriceChartQuery, ScoreHistoryQuery,
};
use crate::config::AppConfig;
use crate::db;
use crate::engine::loader::LoaderError;
use crate::engine::service::{compute_valuation, list_indicators};
use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use chrono::NaiveDate;
use serde::Deserialize;
use serde_json::json;
use sqlx::SqlitePool;
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub pool: SqlitePool,
    pub cfg: AppConfig,
    pub http: reqwest::Client,
    /// Cache harga spot realtime (TTL pendek) — dipakai `/api/v1/spot`.
    pub spot_cache: std::sync::Arc<crate::spot::SpotCache>,
}

impl AppState {
    /// Bangun state dengan cache spot sesuai konfigurasi.
    pub fn new(pool: SqlitePool, cfg: AppConfig, http: reqwest::Client) -> Self {
        let spot_cache = std::sync::Arc::new(crate::spot::SpotCache::from_config(&cfg));
        Self { pool, cfg, http, spot_cache }
    }
}

pub fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/api/v1/meta", get(meta))
        // Status kesegaran tiap lane sinkronisasi — untuk monitoring/alerting.
        .route("/api/v1/sync-status", get(get_sync_status))
        // Harga spot realtime (cache TTL pendek) — dipisah dari valuasi agar UI
        // bisa polling cepat tanpa memicu perhitungan 19 indikator setiap kali.
        .route("/api/v1/spot", get(get_spot))
        // Phase 2: Valuation & Indicators API (GET-only, read-only)
        .route("/api/v1/valuation", get(get_valuation))
        .route("/api/v1/indicators", get(get_indicators))
        // Phase 3: Chart API (read-only real data)
        .route("/api/v1/chart/price", get(chart_price_handler))
        .route("/api/v1/chart/onchain", get(chart_onchain_handler))
        .route(
            "/api/v1/chart/onchain-metrics",
            get(chart_onchain_metrics_handler),
        )
        .route("/api/v1/chart/score-history", get(chart_score_history_handler))
        .route(
            "/api/v1/chart/indicator-history",
            get(chart_indicator_history_handler),
        )
        .route(
            "/api/v1/chart/indicators-history",
            get(chart_bulk_indicator_history_handler),
        )
        .route(
            "/api/v1/chart/indicator-specs",
            get(chart_indicator_specs_handler),
        )
        .route(
            "/api/v1/chart/backfill-indicators",
            post(chart_backfill_indicators_handler),
        )
        // POST-only: operasi ini memicu I/O jaringan ke sumber eksternal.
        .route("/api/v1/bootstrap", post(trigger_bootstrap))
        .route("/api/v1/update", post(trigger_update))
        // Sinkronisasi on-chain + intermarket. Body opsional:
        //   { "mode": "full" | "incremental" }  — default "incremental"
        .route("/api/v1/sync", post(trigger_sync))
        .with_state(state)
}

/// Hanya nama file DB yang di-expose (jangan bocorkan path absolut host).
fn database_label(database_url: &str) -> String {
    database_url
        .trim_start_matches("sqlite:")
        .trim_start_matches("//")
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(database_url)
        .to_string()
}

async fn healthz() -> impl IntoResponse {
    Json(json!({
        "status": "ok",
        "service": "btc-cycle-radar",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

/// Ringkasan metadata DB untuk UI / monitoring.
/// Kalau query DB gagal → 503 dengan pesan transparan (bukan data palsu).
async fn meta(State(state): State<Arc<AppState>>) -> Response {
    let bounds = match db::candle_bounds(&state.pool).await {
        Ok(b) => b,
        Err(e) => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({
                    "ok": false,
                    "error": format!("database unavailable: {e}"),
                })),
            )
                .into_response();
        }
    };

    Json(json!({
        "ok": true,
        "candle_count": bounds.count,
        "first_date": bounds.first_date,
        "last_date": bounds.last_date,
        "min_required": state.cfg.min_required_candles,
        "bootstrap_ok": bounds.count >= state.cfg.min_required_candles,
        "database": database_label(&state.cfg.database_url),
        "coinmetrics_base_url": state.cfg.coinmetrics_base_url,
        "binance_base_urls": state.cfg.binance_base_urls,
        "has_bgeometrics_key": state.cfg.bgeometrics_api_key.is_some(),
        "has_fred_key": state.cfg.fred_api_key.is_some(),
        "version": env!("CARGO_PKG_VERSION"),
    }))
    .into_response()
}

/// GET /api/v1/sync-status — kesegaran setiap lane sinkronisasi.
///
/// Berguna untuk monitoring: apakah lane fast/onchain/coinmetrics berjalan
/// tepat jadwal, atau terjebak/hang. Membaca `last_sync_*` dari `app_meta`.
async fn get_sync_status(
    State(state): State<Arc<AppState>>,
) -> Response {
    let pool = &state.pool;
    let now = chrono::Utc::now();

    let lanes = [
        ("fast", crate::schedule::SyncLane::Fast),
        ("onchain", crate::schedule::SyncLane::Onchain),
        ("coinmetrics", crate::schedule::SyncLane::CoinMetrics),
    ];
    let intervals = crate::schedule::LaneIntervals::from_config(&state.cfg);
    let tick_seconds: i64 = std::env::var("SYNC_TICK_SECONDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(60);

    let mut statuses = Vec::new();
    for (lane, lane_id) in lanes {
        let interval = intervals.for_lane(lane_id);
        let key = format!("last_sync_{}", lane);
        let last_run = match db::get_meta(pool, &key).await {
            Ok(v) => v,
            Err(e) => {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    Json(json!({
                        "ok": false,
                        "error": format!("database unavailable: {e}"),
                    })),
                )
                    .into_response();
            }
        };
        let last_ts: Option<i64> = last_run.and_then(|s| s.parse().ok());
        let age_sec = last_ts.map(|ts| (now.timestamp() - ts).max(0));
        let overdue = crate::schedule::lane_is_overdue(age_sec, interval, tick_seconds);
        statuses.push(json!({
            "lane": lane,
            "interval_seconds": interval,
            "last_run_epoch": last_ts,
            "age_seconds": age_sec,
            "overdue": overdue,
        }));
    }

    // Ringkasan cepat untuk health check: apakah ada lane yang overdue?
    let any_overdue = statuses.iter().any(|s| s["overdue"].as_bool().unwrap_or(false));

    let body = json!({
        "ok": !any_overdue,
        "checked_at": now.to_rfc3339(),
        "lanes": statuses,
    });
    (if any_overdue { StatusCode::SERVICE_UNAVAILABLE } else { StatusCode::OK }, Json(body)).into_response()
}

/// GET /api/v1/spot — harga spot BTC realtime (cache TTL pendek).
///
/// Dipisahkan dari `/api/v1/valuation` supaya frontend bisa polling cepat:
/// endpoint ini hanya menyentuh ticker Binance + cache, bukan 19 indikator.
/// Tidak pernah mengarang angka — kegagalan selalu tampak pada `source`/`error`.
async fn get_spot(State(state): State<Arc<AppState>>) -> Response {
    let now = chrono::Utc::now();
    let snap = crate::spot::resolve_spot(&state.spot_cache, &state.cfg, &state.http, now).await;

    // Bila cache kosong DAN upstream gagal, sertakan candle terakhir dari DB
    // sebagai referensi jujur (dengan tanggalnya), bukan sebagai "harga sekarang".
    let fallback = if snap.price.is_none() {
        match crate::db::candle_bounds(&state.pool).await {
            Ok(b) => b.last_date,
            Err(_) => None,
        }
    } else {
        None
    };

    let body = json!({
        "ok": true,
        "symbol": "BTCUSDT",
        "price": snap.price,
        "source": snap.source,
        "as_of": snap.as_of.map(|t| t.to_rfc3339()),
        "age_seconds": snap.age_seconds,
        "is_stale": snap.is_stale,
        "error": snap.error,
        "ttl_seconds": state.spot_cache.ttl_seconds(),
        "last_candle_date": fallback,
    });
    (StatusCode::OK, Json(body)).into_response()
}

/// Trigger bootstrap manual via HTTP (mis. dari UI/admin).
async fn trigger_bootstrap(State(state): State<Arc<AppState>>) -> Response {
    match crate::bootstrap::bootstrap_history(&state.pool, &state.cfg, &state.http, true).await {
        Ok(report) => (StatusCode::OK, Json(json!({ "ok": true, "report": report }))).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
            .into_response(),
    }
}

/// Trigger update harian manual (klines + spot price).
async fn trigger_update(State(state): State<Arc<AppState>>) -> Response {
    match crate::bootstrap::update_recent(&state.pool, &state.cfg, &state.http, 5).await {
        Ok(report) => (StatusCode::OK, Json(json!({ "ok": true, "report": report }))).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
            .into_response(),
    }
}

/// Body request untuk POST /api/v1/sync.
#[derive(serde::Deserialize, Default)]
struct SyncRequest {
    #[serde(default)]
    mode: Option<String>,
}

/// Trigger sinkronisasi on-chain (BGeometrics + CoinMetrics) & intermarket (Yahoo).
/// Tidak ada `unwrap()` di path ini: error jaringan/DB → JSON terstruktur.
async fn trigger_sync(
    State(state): State<Arc<AppState>>,
    body: Option<Json<SyncRequest>>,
) -> Response {
    let mode = body
        .and_then(|Json(b)| b.mode)
        .unwrap_or_else(|| "incremental".to_string())
        .to_ascii_lowercase();

    let result = match mode.as_str() {
        "full" => crate::sync::run_full_sync(&state.pool, &state.cfg, &state.http).await,
        "incremental" | "inc" => {
            crate::sync::run_incremental_sync(&state.pool, &state.cfg, &state.http).await
        }
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "ok": false,
                    "error": format!("mode tidak dikenal: {other} (gunakan \"full\" atau \"incremental\")"),
                })),
            )
                .into_response();
        }
    };

    match result {
        Ok(report) => {
            let summary = report.summary();
            let status = if summary.has_critical_errors {
                StatusCode::PARTIAL_CONTENT
            } else {
                StatusCode::OK
            };
            (status, Json(json!({ "ok": !summary.has_critical_errors, "summary": summary, "report": report })))
                .into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "ok": false, "error": e.to_string() })),
        )
            .into_response(),
    }
}

/// Query params untuk endpoint GET /api/v1/valuation & /api/v1/indicators.
#[derive(Deserialize, Default)]
struct ValuationQuery {
    /// Tanggal evaluasi (YYYY-MM-DD). Opsional — default hari terakhir di DB.
    as_of: Option<String>,
}

/// GET /api/v1/valuation — evaluasi valuasi lengkap (19 indikator + komposit + zone + provenance).
///
/// Tidak ada `unwrap()` di path ini: seluruh kegagalan loader dipetakan ke
/// status code + `error_code` yang eksplisit.
async fn get_valuation(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ValuationQuery>,
) -> Response {
    let as_of = match parse_as_of(q.as_of) {
        Ok(v) => v,
        Err(resp) => return resp,
    };

    match compute_valuation(&state.pool, as_of, state.cfg.min_required_candles).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => loader_error_response(e),
    }
}

/// GET /api/v1/indicators — registry 19 indikator + bobot efektif + hasil evaluasi terakhir.
async fn get_indicators(
    State(state): State<Arc<AppState>>,
    Query(q): Query<ValuationQuery>,
) -> Response {
    let as_of = match parse_as_of(q.as_of) {
        Ok(v) => v,
        Err(resp) => return resp,
    };

    match list_indicators(&state.pool, as_of, state.cfg.min_required_candles).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => loader_error_response(e),
    }
}

/// Parse query `as_of` (YYYY-MM-DD). `Err` berisi respons 400 siap-kirim.
fn parse_as_of(raw: Option<String>) -> Result<Option<NaiveDate>, Response> {
    match raw {
        None => Ok(None),
        Some(s) => match NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d") {
            Ok(d) => Ok(Some(d)),
            Err(_) => Err((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "ok": false,
                    "error_code": "invalid_date",
                    "error": format!("format tanggal tidak valid: {s} (gunakan YYYY-MM-DD)"),
                })),
            )
                .into_response()),
        },
    }
}

/// Petakan `LoaderError` ke respons HTTP yang transparan (tanpa data palsu).
fn loader_error_response(err: LoaderError) -> Response {
    let (status, code, message) = match &err {
        LoaderError::NoCandles => (
            StatusCode::SERVICE_UNAVAILABLE,
            "no_candles",
            "tidak ada candle OHLCV di database".to_string(),
        ),
        LoaderError::InsufficientCoverage { available, required } => (
            StatusCode::SERVICE_UNAVAILABLE,
            "insufficient_coverage",
            format!("candle tidak mencukupi: {available} < {required}"),
        ),
        LoaderError::DateOutOfRange { requested, first, last } => (
            StatusCode::BAD_REQUEST,
            "date_out_of_range",
            format!("tanggal {requested} di luar rentang data: {first} s.d. {last}"),
        ),
        LoaderError::NoCandleForDate(d) => (
            StatusCode::NOT_FOUND,
            "no_candle_for_date",
            format!("tidak ada candle OHLCV untuk tanggal {d}"),
        ),
        LoaderError::InvalidPrice { date, value } => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid_price",
            format!("harga close tidak valid pada {date} (nilai: {value})"),
        ),
        LoaderError::Db(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            "database_error",
            format!("gagal membaca database: {e}"),
        ),
    };

    let mut body = json!({
        "ok": false,
        "error_code": code,
        "error": message,
    });

    match &err {
        LoaderError::InsufficientCoverage { available, required } => {
            body["available"] = json!(available);
            body["required"] = json!(required);
        }
        LoaderError::DateOutOfRange { requested, first, last } => {
            body["requested"] = json!(requested.to_string());
            body["first"] = json!(first.to_string());
            body["last"] = json!(last.to_string());
        }
        _ => {}
    }

    (status, Json(body)).into_response()
}

// ---------------------------------------------------------------------------
// Chart endpoint handlers (read-only real data)
// ---------------------------------------------------------------------------

async fn chart_price_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<PriceChartQuery>,
) -> Response {
    match get_price_chart(&state.pool, query).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "ok": false,
                "error_code": "chart_price_failed",
                "error": e.to_string(),
            })),
        )
            .into_response(),
    }
}

async fn chart_onchain_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<OnchainChartQuery>,
) -> Response {
    match get_onchain_chart(&state.pool, query).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error_code": "chart_onchain_failed",
                "error": e.to_string(),
            })),
        )
            .into_response(),
    }
}

async fn chart_onchain_metrics_handler(State(state): State<Arc<AppState>>) -> Response {
    match list_onchain_metrics(&state.pool).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "ok": false,
                "error_code": "chart_onchain_metrics_failed",
                "error": e.to_string(),
            })),
        )
            .into_response(),
    }
}

async fn chart_score_history_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<ScoreHistoryQuery>,
) -> Response {
    match get_score_history(&state.pool, query, state.cfg.min_required_candles).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "ok": false,
                "error_code": "chart_score_history_failed",
                "error": e.to_string(),
            })),
        )
            .into_response(),
    }
}

async fn chart_indicator_history_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<IndicatorHistoryQuery>,
) -> Response {
    match get_indicator_history(&state.pool, query, state.cfg.min_required_candles).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({
                "ok": false,
                "error_code": "chart_indicator_history_failed",
                "error": e.to_string(),
            })),
        )
            .into_response(),
    }
}

async fn chart_bulk_indicator_history_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<IndicatorsHistoryQuery>,
) -> Response {
    match get_bulk_indicator_history(&state.pool, query, state.cfg.min_required_candles).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "ok": false,
                "error_code": "chart_indicators_history_failed",
                "error": e.to_string(),
            })),
        )
            .into_response(),
    }
}

/// GET /api/v1/chart/indicator-specs — daftar 19 indikator lengkap (ID, nama, kategori, tier, rank).
async fn chart_indicator_specs_handler(
    State(_state): State<Arc<AppState>>,
) -> Response {
    let specs: Vec<_> = crate::engine::INDICATOR_SPECS
        .iter()
        .map(|s| {
            json!({
                "id": s.id.as_str(),
                "name": s.name,
                "category": s.category.as_str(),
                "tier": format!("{:?}", s.tier),
                "rank": s.rank,
            })
        })
        .collect();

    (StatusCode::OK, Json(json!({
        "ok": true,
        "indicators": specs,
        "count": specs.len(),
    }))).into_response()
}

/// Query parameter untuk POST /api/v1/chart/backfill-indicators
#[derive(Deserialize, Default)]
pub struct BackfillIndicatorsQuery {
    pub step_days: Option<i64>,
    pub limit: Option<i64>,
}

/// POST /api/v1/chart/backfill-indicators — materialisasi penuh histori indikator.
async fn chart_backfill_indicators_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<BackfillIndicatorsQuery>,
) -> Response {
    let step_days = query.step_days.unwrap_or(30).clamp(7, 365);
    let limit = query.limit.unwrap_or(500).clamp(10, 2000);

    match crate::chart::backfill_indicator_history(&state.pool, step_days, limit, state.cfg.min_required_candles).await {
        Ok((rows_written, unique_ids)) => (
            StatusCode::OK,
            Json(json!({
                "ok": true,
                "step_days": step_days,
                "limit": limit,
                "rows_written": rows_written,
                "indicators_materialized": unique_ids,
                "engine_version": crate::engine::service::CURRENT_ENGINE_VERSION.to_string(),
            })),
        )
            .into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({
                "ok": false,
                "error_code": "chart_backfill_indicators_failed",
                "error": e.to_string(),
            })),
        )
            .into_response(),
    }
}
