//! Harga spot realtime dengan cache pendek (Phase 2.1).
//!
//! # Kenapa modul ini ada
//!
//! Sebelum ini, `spot_price` pada respons valuasi diambil dari **candle harian
//! terakhir yang tersimpan di SQLite**. Akibatnya harga yang tampil di dashboard
//! adalah harga penutupan sync terakhir (di produksi: beku sampai 24 jam, bahkan
//! sempat 7 hari ketika jalur sinkronisasi tidak menarik OHLCV).
//!
//! Modul ini menambahkan sumber harga **ticker realtime** Binance dengan cache
//! sangat pendek, sehingga:
//! - UI dapat menampilkan harga sekarang (delay ≤ TTL cache, default 10 detik);
//! - lonjakan trafik pengguna tidak membanjiri Binance (1 request per TTL, bukan
//!   per pengunjung);
//! - kegagalan upstream tidak pernah menghasilkan angka palsu: cache lama
//!   dikembalikan dengan `is_stale: true` + pesan error, dan bila cache kosong
//!   pemanggil jatuh ke candle terakhir dengan penanda sumber yang berbeda.

use crate::config::AppConfig;
use anyhow::Result;
use chrono::{DateTime, Utc};
use reqwest::Client;
use std::sync::Mutex;

/// TTL cache default: 10 detik. Dipilih karena ticker Binance berbobot rendah
/// (`x-mbx-used-weight: 2`, limit 6000/menit) sehingga 6 request/menit aman
/// dengan margin sangat besar, sementara 10 detik sudah terasa "realtime" di UI.
pub const DEFAULT_SPOT_TTL_SECONDS: i64 = 10;

/// Batas atas TTL agar salah konfigurasi tidak membuat harga beku berjam-jam.
pub const MAX_SPOT_TTL_SECONDS: i64 = 300;

/// Apakah entri cache masih layak dipakai?
///
/// Fungsi murni supaya perilaku TTL dapat diuji tanpa menunggu waktu nyata.
/// - `age_seconds < 0` (jam sistem mundur) → anggap tidak segar, fetch ulang.
/// - `ttl_seconds <= 0` → cache dimatikan, selalu fetch.
pub fn cache_is_fresh(age_seconds: i64, ttl_seconds: i64) -> bool {
    if ttl_seconds <= 0 || age_seconds < 0 {
        return false;
    }
    age_seconds < ttl_seconds
}

/// Sumber harga spot — dikirim ke UI agar transparan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SpotSource {
    /// Ticker realtime Binance (`/api/v3/ticker/price`).
    BinanceTicker,
    /// Ticker realtime dari cache yang belum kedaluwarsa.
    BinanceTickerCached,
    /// Cache kedaluwarsa tapi upstream gagal → nilai lama dipakai, ditandai stale.
    BinanceTickerStale,
    /// Upstream gagal & cache kosong → UI harus memakai candle harian dari payload valuasi.
    CandleFallback,
}

/// Nilai spot yang dikembalikan endpoint `/api/v1/spot`.
#[derive(Debug, Clone, serde::Serialize)]
pub struct SpotSnapshot {
    pub price: Option<f64>,
    pub source: SpotSource,
    /// Kapan harga ini benar-benar diambil dari upstream (bukan kapan request masuk).
    pub as_of: Option<DateTime<Utc>>,
    /// Usia nilai terhadap waktu permintaan, dalam detik.
    pub age_seconds: Option<i64>,
    /// True bila nilai berasal dari cache kedaluwarsa (upstream gagal).
    pub is_stale: bool,
    /// Pesan error upstream apa adanya — tidak pernah ditelan.
    pub error: Option<String>,
}

/// Cache in-memory berukuran satu entri.
///
/// Satu entri cukup: hanya ada satu simbol (BTCUSDT) dan permintaan selalu
/// menanyakan harga "sekarang". Cache berisi `(harga, waktu_ambil)`.
#[derive(Debug, Default)]
pub struct SpotCache {
    ttl_seconds: i64,
    entry: Mutex<Option<(f64, DateTime<Utc>)>>,
}

impl SpotCache {
    pub fn new(ttl_seconds: i64) -> Self {
        // Jaga agar TTL tidak negatif atau tidak masuk akal.
        let ttl = if ttl_seconds <= 0 {
            DEFAULT_SPOT_TTL_SECONDS
        } else {
            ttl_seconds.min(MAX_SPOT_TTL_SECONDS)
        };
        Self {
            ttl_seconds: ttl,
            entry: Mutex::new(None),
        }
    }

    pub fn from_config(cfg: &AppConfig) -> Self {
        Self::new(cfg.spot_cache_ttl_seconds)
    }

    pub fn ttl_seconds(&self) -> i64 {
        self.ttl_seconds
    }

    /// Baca entri cache bila masih segar. Return `(harga, waktu_ambil, usia_detik)`.
    pub fn peek_fresh(&self, now: DateTime<Utc>) -> Option<(f64, DateTime<Utc>, i64)> {
        let guard = self.entry.lock().ok()?;
        let (price, at) = (*guard)?;
        let age = (now - at).num_seconds();
        if cache_is_fresh(age, self.ttl_seconds) {
            Some((price, at, age))
        } else {
            None
        }
    }

    /// Baca entri cache apa pun keadaannya (untuk fallback saat upstream gagal).
    pub fn peek_any(&self, now: DateTime<Utc>) -> Option<(f64, DateTime<Utc>, i64)> {
        let guard = self.entry.lock().ok()?;
        let (price, at) = (*guard)?;
        Some((price, at, (now - at).num_seconds()))
    }

    pub fn store(&self, price: f64, at: DateTime<Utc>) {
        if !price.is_finite() || price <= 0.0 {
            // Jangan pernah menyimpan nilai tak masuk akal ke cache.
            return;
        }
        if let Ok(mut guard) = self.entry.lock() {
            *guard = Some((price, at));
        }
    }

    /// Reset cache — dipakai test dan pemanggilan manual.
    pub fn clear(&self) {
        if let Ok(mut guard) = self.entry.lock() {
            *guard = None;
        }
    }
}

/// Ambil harga spot live dari Binance (tanpa cache).
pub async fn fetch_live_spot(cfg: &AppConfig, http: &Client) -> Result<f64> {
    let client = crate::market_data::BinanceClient::new(http.clone(), cfg.binance_base_urls.clone());
    client.fetch_spot_price("BTCUSDT").await
}

/// Resolusi harga spot untuk satu permintaan HTTP.
///
/// Urutan: cache segar → upstream → cache kedaluwarsa (stale) → candle fallback.
/// Tidak pernah mengembalikan harga karangan; kegagalan selalu terlihat pada
/// `source` dan `error`.
pub async fn resolve_spot(
    cache: &SpotCache,
    cfg: &AppConfig,
    http: &Client,
    now: DateTime<Utc>,
) -> SpotSnapshot {
    // 1) Cache masih segar → tidak menyentuh jaringan sama sekali.
    if let Some((price, at, age)) = cache.peek_fresh(now) {
        return SpotSnapshot {
            price: Some(price),
            source: SpotSource::BinanceTickerCached,
            as_of: Some(at),
            age_seconds: Some(age),
            is_stale: false,
            error: None,
        };
    }

    // 2) Ambil dari upstream.
    match fetch_live_spot(cfg, http).await {
        Ok(price) if price.is_finite() && price > 0.0 => {
            cache.store(price, now);
            SpotSnapshot {
                price: Some(price),
                source: SpotSource::BinanceTicker,
                as_of: Some(now),
                age_seconds: Some(0),
                is_stale: false,
                error: None,
            }
        }
        Ok(bad) => {
            // Upstream "sukses" tapi nilainya tidak masuk akal — tetap dilaporkan.
            let err = format!("harga ticker tidak valid: {bad}");
            fallback_after_failure(cache, now, err)
        }
        Err(e) => fallback_after_failure(cache, now, e.to_string()),
    }
}

/// Setelah upstream gagal: pakai cache kedaluwarsa bila ada (ditandai stale),
/// jika tidak ada sama sekali beri tahu pemanggil untuk memakai candle.
fn fallback_after_failure(
    cache: &SpotCache,
    now: DateTime<Utc>,
    error: String,
) -> SpotSnapshot {
    match cache.peek_any(now) {
        Some((price, at, age)) => SpotSnapshot {
            price: Some(price),
            source: SpotSource::BinanceTickerStale,
            as_of: Some(at),
            age_seconds: Some(age),
            is_stale: true,
            error: Some(error),
        },
        None => SpotSnapshot {
            price: None,
            source: SpotSource::CandleFallback,
            as_of: None,
            age_seconds: None,
            is_stale: true,
            error: Some(error),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(ts: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(ts, 0).expect("timestamp valid")
    }

    #[test]
    fn cache_is_fresh_respects_ttl_boundaries() {
        // Di dalam TTL → segar.
        assert!(cache_is_fresh(0, 10));
        assert!(cache_is_fresh(9, 10));
        // Tepat di TTL → sudah kedaluwarsa (batas atas eksklusif).
        assert!(!cache_is_fresh(10, 10));
        assert!(!cache_is_fresh(11, 10));
        // TTL non-positif → cache dimatikan.
        assert!(!cache_is_fresh(0, 0));
        assert!(!cache_is_fresh(0, -5));
        // Waktu mundur (jam sistem tidak konsisten) → jangan percaya cache.
        assert!(!cache_is_fresh(-3, 10));
    }

    #[test]
    fn spot_cache_returns_fresh_entry_within_ttl() {
        let cache = SpotCache::new(10);
        let base = t(1_800_000_000);
        cache.store(52_000.0, base);

        let got = cache.peek_fresh(base + chrono::Duration::seconds(4));
        let (price, at, age) = got.expect("harus segar pada detik ke-4");
        assert!((price - 52_000.0).abs() < 1e-9);
        assert_eq!(at, base);
        assert_eq!(age, 4);
    }

    #[test]
    fn spot_cache_expires_at_ttl_and_still_available_as_stale() {
        let cache = SpotCache::new(10);
        let base = t(1_800_000_000);
        cache.store(52_000.0, base);

        let later = base + chrono::Duration::seconds(25);
        assert!(cache.peek_fresh(later).is_none(), "harus kedaluwarsa");
        let (price, _, age) = cache.peek_any(later).expect("masih tersimpan untuk fallback");
        assert!((price - 52_000.0).abs() < 1e-9);
        assert_eq!(age, 25);
    }

    #[test]
    fn spot_cache_refuses_non_finite_or_non_positive_prices() {
        let cache = SpotCache::new(10);
        let now = t(1_800_000_000);

        cache.store(f64::NAN, now);
        assert!(cache.peek_any(now).is_none(), "NaN tidak boleh masuk cache");

        cache.store(f64::INFINITY, now);
        assert!(cache.peek_any(now).is_none(), "Infinity tidak boleh masuk cache");

        cache.store(0.0, now);
        assert!(cache.peek_any(now).is_none(), "0 tidak boleh masuk cache");

        cache.store(-1.0, now);
        assert!(cache.peek_any(now).is_none(), "negatif tidak boleh masuk cache");

        cache.store(51_000.0, now);
        assert!(cache.peek_any(now).is_some(), "nilai valid harus tersimpan");
    }

    #[test]
    fn cache_ttl_is_clamped_to_sane_range() {
        assert_eq!(SpotCache::new(0).ttl_seconds(), DEFAULT_SPOT_TTL_SECONDS);
        assert_eq!(SpotCache::new(-99).ttl_seconds(), DEFAULT_SPOT_TTL_SECONDS);
        assert_eq!(SpotCache::new(10).ttl_seconds(), 10);
        assert_eq!(
            SpotCache::new(999_999).ttl_seconds(),
            MAX_SPOT_TTL_SECONDS,
            "TTL ekstrem harus di-clamp agar harga tidak beku berjam-jam"
        );
    }

    #[test]
    fn failure_without_cache_asks_caller_for_candle_fallback() {
        let cache = SpotCache::new(10);
        let now = t(1_800_000_000);
        let snap = fallback_after_failure(&cache, now, "binance down".into());

        assert!(snap.price.is_none(), "tidak boleh mengarang harga");
        assert_eq!(snap.source, SpotSource::CandleFallback);
        assert!(snap.is_stale);
        assert_eq!(snap.error.as_deref(), Some("binance down"));
    }

    #[test]
    fn failure_with_cache_serves_last_price_marked_stale() {
        let cache = SpotCache::new(10);
        let base = t(1_800_000_000);
        cache.store(50_000.0, base);

        let now = base + chrono::Duration::seconds(120);
        let snap = fallback_after_failure(&cache, now, "429".into());

        assert_eq!(snap.price, Some(50_000.0));
        assert_eq!(snap.source, SpotSource::BinanceTickerStale);
        assert!(snap.is_stale, "nilai lama wajib ditandai stale");
        assert_eq!(snap.age_seconds, Some(120));
        assert_eq!(snap.error.as_deref(), Some("429"));
    }

    #[test]
    fn spot_source_serializes_to_snake_case() {
        // UI memakai string ini; pastikan kontraknya tidak bergeser.
        let cases = [
            (SpotSource::BinanceTicker, "\"binance_ticker\""),
            (SpotSource::BinanceTickerCached, "\"binance_ticker_cached\""),
            (SpotSource::BinanceTickerStale, "\"binance_ticker_stale\""),
            (SpotSource::CandleFallback, "\"candle_fallback\""),
        ];
        for (src, expected) in cases {
            assert_eq!(serde_json::to_string(&src).expect("serialize"), expected);
        }
    }
}
