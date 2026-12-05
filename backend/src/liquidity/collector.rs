//! Kolektor latar belakang: snapshot order book multi-bursa berkala + posisi futures.
//!
//! # Kenapa interval terpisah dari lane sinkronisasi
//!
//! Lane `fast` berjalan tiap 5 menit karena itu cadence yang pantas untuk candle
//! harian. Order book berubah **jauh lebih cepat** — tembok bisa muncul dan hilang
//! dalam hitungan detik. Menyampelnya tiap 5 menit akan menghasilkan heatmap yang
//! tampak bergerak acak karena setiap kolom adalah snapshot yang tidak berhubungan.
//!
//! Sebaliknya, menyampel tiap detik akan membebani bursa dan membanjiri SQLite.
//! Interval default **15 detik** dipilih dari pengukuran nyata:
//!
//! - Binance Spot `depth?limit=5000` berbobot **250** dari 6000/menit.
//!   Pada 15 detik → 20 req/menit → **5000 bobot/menit** (83% kuota) — terlalu dekat
//!   dengan batas. Pada 30 detik → 2500 (42%) — aman.
//! - Karena itu default dipasang **30 detik** untuk snapshot penuh, dan bursa lain
//!   (Kraken, Hyperliquid, OKX) jauh lebih ringan.
//!
//! # Kegagalan sebagian
//!
//! Bila satu bursa gagal, bursa lain tetap dipakai dan statusnya dicatat. Bila
//! **semua** bursa gagal, tidak ada baris yang ditulis: lebih baik heatmap kosong
//! dengan pesan error daripada heatmap berisi angka lama yang menyamar sebagai baru.

use std::time::Duration;

use sqlx::SqlitePool;
use tokio::sync::watch;

use super::positioning::PositioningClient;
use super::store;
use super::venues::VenueClient;
use super::{
    merge_venues, summarize_side, MergedCell, Side, SideSummary, VenueHeat, Venue,
    DEFAULT_BUCKET_USD, DEFAULT_RANGE_PCT,
};

/// Interval minimum antarsnapshot. Di bawah ini bobot Binance melampaui kuota aman.
pub const MIN_SNAPSHOT_INTERVAL_SECONDS: i64 = 10;

/// Interval default snapshot order book (detik).
///
/// 30 detik: Binance weight 250/req → 500 bobot/menit (8% dari 6000).
pub const DEFAULT_SNAPSHOT_INTERVAL_SECONDS: i64 = 30;

/// Interval default polling data posisi futures (detik).
/// Cukup cepat untuk funding/OI berubah terlihat, cukup lambat untuk tidak boros.
pub const DEFAULT_POSITIONING_INTERVAL_SECONDS: i64 = 60;

/// Konfigurasi kolektor.
#[derive(Debug, Clone, Copy)]
pub struct CollectorConfig {
    pub snapshot_interval_seconds: i64,
    pub positioning_interval_seconds: i64,
    pub bucket_usd: f64,
    pub range_pct: f64,
    pub heatmap_retention_hours: i64,
    pub liquidation_retention_hours: i64,
    /// Tingkat agregasi Hyperliquid: 3 = bucket $100 (±4,5%), 2 = $1000 (±45%).
    pub hyperliquid_sig_figs: u8,
}

impl Default for CollectorConfig {
    fn default() -> Self {
        Self {
            snapshot_interval_seconds: DEFAULT_SNAPSHOT_INTERVAL_SECONDS.max(MIN_SNAPSHOT_INTERVAL_SECONDS),
            positioning_interval_seconds: DEFAULT_POSITIONING_INTERVAL_SECONDS,
            bucket_usd: DEFAULT_BUCKET_USD,
            range_pct: DEFAULT_RANGE_PCT,
            heatmap_retention_hours: store::DEFAULT_HEATMAP_RETENTION_HOURS,
            liquidation_retention_hours: store::DEFAULT_LIQUIDATION_RETENTION_HOURS,
            hyperliquid_sig_figs: 3,
        }
    }
}

impl CollectorConfig {
    /// Bangun dari env, dengan clamp agar konfigurasi keliru tidak memicu rate limit.
    pub fn from_source(get: impl Fn(&str) -> Option<String>) -> Self {
        let default = CollectorConfig::default();
        let parse_i64 = |key: &str, fallback: i64| -> i64 {
            get(key).and_then(|v| v.parse::<i64>().ok()).unwrap_or(fallback)
        };

        let bucket = get("LIQUIDITY_BUCKET_USD")
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v >= 1.0)
            .unwrap_or(default.bucket_usd);

        let range = get("LIQUIDITY_RANGE_PCT")
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v > 0.0 && *v <= 0.5)
            .unwrap_or(default.range_pct);

        let sig = get("LIQUIDITY_HL_SIG_FIGS")
            .and_then(|v| v.parse::<u8>().ok())
            .filter(|v| (2..=5).contains(v))
            .unwrap_or(default.hyperliquid_sig_figs);

        Self {
            snapshot_interval_seconds: parse_i64(
                "LIQUIDITY_SNAPSHOT_INTERVAL_SECONDS",
                default.snapshot_interval_seconds,
            )
            .max(MIN_SNAPSHOT_INTERVAL_SECONDS),
            positioning_interval_seconds: parse_i64(
                "LIQUIDITY_POSITIONING_INTERVAL_SECONDS",
                default.positioning_interval_seconds,
            )
            .max(15),
            bucket_usd: bucket,
            range_pct: range,
            heatmap_retention_hours: parse_i64(
                "LIQUIDITY_RETENTION_HOURS",
                default.heatmap_retention_hours,
            )
            .max(1),
            liquidation_retention_hours: parse_i64(
                "LIQUIDATION_RETENTION_HOURS",
                default.liquidation_retention_hours,
            )
            .max(1),
            hyperliquid_sig_figs: sig,
        }
    }
}

/// Hasil satu putaran snapshot (dipakai untuk log & pengujian).
#[derive(Debug, Clone, PartialEq)]
pub struct SnapshotOutcome {
    pub ts_ms: i64,
    pub mid_price: Option<f64>,
    pub venue_ok: Vec<String>,
    pub venue_failed: Vec<(String, String)>,
    pub merged_bid: SideSummary,
    pub merged_ask: SideSummary,
    pub stored: bool,
}

/// Jalankan satu putaran snapshot: ambil semua bursa, agregasi, simpan.
///
/// Fungsi ini **tidak** menyimpan apa pun bila tidak ada bursa yang berhasil,
/// sehingga tidak pernah ada frame "kosong" yang tampak seperti data riil.
pub async fn snapshot_once(
    pool: &SqlitePool,
    venue_client: &VenueClient,
    cfg: &CollectorConfig,
    now_ms: i64,
) -> SnapshotOutcome {
    let (books, failures) = venue_client.all_books(cfg.hyperliquid_sig_figs).await;

    let mut heats: Vec<VenueHeat> = Vec::new();
    let mut venue_ok = Vec::new();
    let mut venue_failed: Vec<(String, String)> = Vec::new();

    for (venue, (bids, asks)) in &books {
        match super::venue_heat(*venue, bids, asks, cfg.bucket_usd, cfg.range_pct) {
            Some(heat) => {
                venue_ok.push(venue.as_str().to_string());
                heats.push(heat);
            }
            None => {
                venue_failed.push((
                    venue.as_str().to_string(),
                    "order book tidak layak (kosong/crossed/harga invalid)".to_string(),
                ));
            }
        }
    }
    for (venue, err) in failures {
        venue_failed.push((venue.as_str().to_string(), err.to_string()));
    }

    // Catat status tiap bursa yang dikenal, termasuk yang tidak muncul sama sekali.
    for venue in Venue::all() {
        let name = venue.as_str();
        let is_ok = venue_ok.iter().any(|v| v == name);
        let err_msg = venue_failed
            .iter()
            .find(|(v, _)| v == name)
            .map(|(_, e)| e.clone());
        if let Err(e) = store::record_venue_status(pool, name, is_ok, err_msg.as_deref(), now_ms).await
        {
            tracing::warn!(venue = name, error = %e, "gagal catat status bursa");
        }
    }

    let mut outcome = SnapshotOutcome {
        ts_ms: now_ms,
        mid_price: None,
        venue_ok,
        venue_failed,
        merged_bid: SideSummary {
            total_notional_usd: 0.0,
            bucket_count: 0,
            wall_price_bucket: None,
            wall_notional_usd: 0.0,
        },
        merged_ask: SideSummary {
            total_notional_usd: 0.0,
            bucket_count: 0,
            wall_price_bucket: None,
            wall_notional_usd: 0.0,
        },
        stored: false,
    };

    if heats.is_empty() {
        tracing::warn!("liquidity snapshot dilewati: tidak ada bursa yang berhasil");
        return outcome;
    }

    let merged: Vec<MergedCell> = merge_venues(&heats, cfg.bucket_usd);
    outcome.mid_price = median_mid(&heats);
    outcome.merged_bid = summarize_side(&merged, Side::Bid);
    outcome.merged_ask = summarize_side(&merged, Side::Ask);

    if let Err(e) = store::insert_snapshot(
        pool,
        now_ms,
        cfg.bucket_usd,
        cfg.range_pct,
        outcome.mid_price,
        &heats,
        &merged,
    )
    .await
    {
        tracing::error!(error = %e, "gagal simpan liquidity snapshot");
        return outcome;
    }
    outcome.stored = true;

    if let Err(e) = store::prune(
        pool,
        now_ms,
        cfg.heatmap_retention_hours,
        cfg.liquidation_retention_hours,
    )
    .await
    {
        // Prune gagal tidak fatal: data lama menumpuk, tapi data baru tetap masuk.
        tracing::warn!(error = %e, "prune data likuiditas gagal");
    }

    outcome
}

/// Median harga tengah lintas bursa — lebih tahan outlier daripada rata-rata.
///
/// Bila satu bursa melaporkan harga basi/aneh, rata-rata akan tertarik; median tidak.
pub fn median_mid(heats: &[VenueHeat]) -> Option<f64> {
    let mut mids: Vec<f64> = heats
        .iter()
        .map(|h| h.mid_price)
        .filter(|m| m.is_finite() && *m > 0.0)
        .collect();
    if mids.is_empty() {
        return None;
    }
    mids.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = mids.len();
    Some(if n % 2 == 0 {
        (mids[n / 2 - 1] + mids[n / 2]) / 2.0
    } else {
        mids[n / 2]
    })
}

/// Loop latar belakang untuk order book.
pub async fn run_orderbook_collector(
    pool: SqlitePool,
    cfg: CollectorConfig,
    mut shutdown: watch::Receiver<bool>,
) {
    let client = match VenueClient::new() {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "gagal membuat VenueClient; kolektor order book berhenti");
            return;
        }
    };

    let interval = Duration::from_secs(cfg.snapshot_interval_seconds.max(1) as u64);
    tracing::info!(
        interval_s = cfg.snapshot_interval_seconds,
        bucket_usd = cfg.bucket_usd,
        range_pct = cfg.range_pct,
        "kolektor liquidity heatmap aktif"
    );

    loop {
        if *shutdown.borrow() {
            break;
        }

        let now = chrono::Utc::now().timestamp_millis();
        let outcome = snapshot_once(&pool, &client, &cfg, now).await;
        tracing::info!(
            stored = outcome.stored,
            venues_ok = outcome.venue_ok.len(),
            venues_failed = outcome.venue_failed.len(),
            mid = outcome.mid_price,
            "liquidity snapshot"
        );
        for (venue, err) in &outcome.venue_failed {
            tracing::warn!(venue, error = %err, "bursa order book gagal");
        }

        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
        }
    }

    tracing::info!("kolektor liquidity heatmap berhenti");
}

/// Loop latar belakang untuk data posisi futures.
pub async fn run_positioning_collector(
    pool: SqlitePool,
    cfg: CollectorConfig,
    mut shutdown: watch::Receiver<bool>,
) {
    let client = match PositioningClient::new() {
        Ok(c) => c,
        Err(e) => {
            tracing::error!(error = %e, "gagal membuat PositioningClient; kolektor posisi berhenti");
            return;
        }
    };

    let interval = Duration::from_secs(cfg.positioning_interval_seconds.max(1) as u64);
    tracing::info!(
        interval_s = cfg.positioning_interval_seconds,
        "kolektor positioning futures aktif"
    );

    let venue_client = VenueClient::new().ok();

    loop {
        if *shutdown.borrow() {
            break;
        }

        let now = chrono::Utc::now().timestamp_millis();
        let snap = client.fetch(now).await;
        if let Err(e) = store::insert_positioning(&pool, &snap).await {
            tracing::warn!(error = %e, "gagal simpan positioning snapshot");
        } else if !snap.errors.is_empty() {
            tracing::warn!(errors = ?snap.errors, "sebagian data positioning gagal diambil");
        }

        // Likuidasi OKX diambil pada cadence yang sama (REST, bukan WebSocket).
        if let Some(vc) = &venue_client {
            let ct_val = vc.okx_ct_val().await;
            let okx_now = chrono::Utc::now().timestamp_millis();
            match vc.okx_liquidations(ct_val).await {
                Ok(liqs) => {
                    let _ = store::record_venue_status(&pool, "okx_liq", true, None, okx_now).await;
                    if !liqs.is_empty() {
                        if let Err(e) = store::insert_liquidations(&pool, &liqs).await {
                            tracing::warn!(error = %e, "gagal simpan likuidasi OKX");
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "gagal ambil likuidasi OKX");
                    let _ = store::record_venue_status(&pool, "okx_liq", false, Some(&e.to_string()), okx_now).await;
                }
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(interval) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() { break; }
            }
        }
    }

    tracing::info!("kolektor positioning futures berhenti");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::liquidity::BookLevel;

    #[test]
    fn collector_config_clamps_dangerous_snapshot_interval() {
        let cfg = CollectorConfig::from_source(|k| match k {
            // 1 detik → Binance weight 250 × 60 = 15.000/menit > 6000 limit.
            "LIQUIDITY_SNAPSHOT_INTERVAL_SECONDS" => Some("1".into()),
            _ => None,
        });
        assert_eq!(
            cfg.snapshot_interval_seconds, MIN_SNAPSHOT_INTERVAL_SECONDS,
            "interval terlalu kecil harus di-clamp agar tidak memicu ban Binance"
        );
    }

    #[test]
    fn collector_config_rejects_invalid_bucket_and_range() {
        let cfg = CollectorConfig::from_source(|k| match k {
            "LIQUIDITY_BUCKET_USD" => Some("-50".into()),
            "LIQUIDITY_RANGE_PCT" => Some("9".into()),
            _ => None,
        });
        assert_eq!(cfg.bucket_usd, DEFAULT_BUCKET_USD);
        assert_eq!(cfg.range_pct, DEFAULT_RANGE_PCT);
    }

    #[test]
    fn median_mid_resists_single_outlier_venue() {
        let heats: Vec<VenueHeat> = [42_900.0, 43_000.0, 43_050.0, 200_000.0]
            .iter()
            .enumerate()
            .map(|(i, &mid)| VenueHeat {
                venue: Venue::all()[i % 4],
                mid_price: mid,
                cells: vec![],
                total_notional_usd: 0.0,
            })
            .collect();
        // Median dari [42900, 43000, 43050, 200000] = (43000+43050)/2 = 43025
        let m = median_mid(&heats).expect("median");
        assert!((m - 43_025.0).abs() < 1e-9, "outlier tidak boleh menarik median: {m}");
    }

    #[test]
    fn median_mid_returns_none_without_valid_values() {
        assert_eq!(median_mid(&[]), None);
        let bad = vec![VenueHeat {
            venue: Venue::Kraken,
            mid_price: f64::NAN,
            cells: vec![],
            total_notional_usd: 0.0,
        }];
        assert_eq!(median_mid(&bad), None);
    }

    #[test]
    fn single_venue_heat_is_computed_from_sample_levels() {
        // Verifikasi bahwa jalur snapshot memakai fungsi agregasi yang sama.
        let bids = [
            BookLevel { price: 42_950.0, size_btc: 2.0 },
            BookLevel { price: 42_850.0, size_btc: 5.0 },
        ];
        let asks = [
            BookLevel { price: 43_050.0, size_btc: 1.5 },
            BookLevel { price: 43_150.0, size_btc: 3.0 },
        ];
        let heat = super::super::venue_heat(Venue::BinanceSpot, &bids, &asks, 100.0, 0.06)
            .expect("heat");
        let merged = merge_venues(&[heat], 100.0);
        let bid = summarize_side(&merged, Side::Bid);
        let ask = summarize_side(&merged, Side::Ask);
        assert!(bid.total_notional_usd > 0.0);
        assert!(ask.total_notional_usd > 0.0);
        assert!(bid.wall_notional_usd >= 5.0 * 42_850.0 - 1.0);
    }
}
