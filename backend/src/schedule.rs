//! Penjadwalan sinkronisasi per-lane (Phase 2.2).
//!
//! # Kenapa per-lane, bukan satu interval global
//!
//! Semua sumber data sebelumnya disinkronkan dengan **satu interval** (24 jam).
//! Itu salah dalam dua arah sekaligus:
//!
//! - **Terlalu lambat** untuk sumber yang cepat. Ticker Binance berubah tiap
//!   detik, dan candle harian berjalan ikut bergerak intraday (terverifikasi:
//!   close bergerak dalam 6 detik). Menunggu 24 jam membuat dashboard menampilkan
//!   harga kemarin.
//! - **Terlalu cepat (berbahaya)** untuk sumber berkuota. BGeometrics tier gratis
//!   punya batas keras **10 request/jam** dan hanya 8 endpoint terverifikasi;
//!   memanggilnya tiap menit akan memicu 429 dan mengunci akses.
//!
//! Jadi interval ditentukan oleh **kecepatan sumber** dan **batas kuotanya**,
//! bukan oleh satu angka global.
//!
//! # Lane
//!
//! | Lane | Sumber | Cadence | Alasan |
//! |------|--------|---------|--------|
//! | `Fast` | Binance klines + PAXG + FRED | ~5 menit | bobot 2/request dari 6000/menit; data bergerak intraday |
//! | `Onchain` | BGeometrics | **≥ 1 jam** | batas keras 10 req/jam, 8 endpoint = 8 req → tepat di batas |
//! | `CoinMetrics` | CoinMetrics Community | ~6 jam | delay publik ~1 hari, tidak ada gunanya lebih sering |

use crate::config::AppConfig;

/// Interval minimum untuk lane on-chain.
///
/// BGeometrics tier gratis membatasi **10 request/jam**, dan satu putaran penuh
/// memakai 8 endpoint. Karena itu satu putaran per jam adalah frekuensi
/// **maksimum** yang aman — bukan sekadar anjuran. Nilai lebih kecil di-clamp.
pub const MIN_ONCHAIN_INTERVAL_SECONDS: i64 = 3600;

/// Batas bawah interval lane cepat, agar konfigurasi keliru tidak membanjiri Binance.
pub const MIN_FAST_INTERVAL_SECONDS: i64 = 30;

/// Lane sinkronisasi.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SyncLane {
    /// OHLCV BTC + intermarket (PAXG emas, FRED SP500, Yahoo DXY fallback).
    Fast,
    /// Metrik on-chain BGeometrics (berkuota ketat, delay 7 hari).
    Onchain,
    /// Metrik on-chain CoinMetrics (riwayat panjang, delay ~1 hari).
    CoinMetrics,
}

impl SyncLane {
    pub fn as_str(self) -> &'static str {
        match self {
            SyncLane::Fast => "fast",
            SyncLane::Onchain => "onchain",
            SyncLane::CoinMetrics => "coinmetrics",
        }
    }

    /// Urutan eksekusi: lane cepat didahulukan agar harga paling awal segar.
    pub fn all() -> [SyncLane; 3] {
        [SyncLane::Fast, SyncLane::Onchain, SyncLane::CoinMetrics]
    }
}

/// Interval efektif per lane setelah clamp ke batas aman.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LaneIntervals {
    pub fast_seconds: i64,
    pub onchain_seconds: i64,
    pub coinmetrics_seconds: i64,
}

impl LaneIntervals {
    /// Ambil dari config, lalu clamp ke batas aman masing-masing sumber.
    ///
    /// Clamp bukan kosmetik: `onchain_seconds < 3600` akan menghabiskan kuota
    /// BGeometrics dan memicu 429 yang mengunci seluruh metrik on-chain.
    pub fn from_config(cfg: &AppConfig) -> Self {
        Self {
            fast_seconds: cfg
                .sync_fast_interval_seconds
                .max(MIN_FAST_INTERVAL_SECONDS),
            onchain_seconds: cfg
                .sync_onchain_interval_seconds
                .max(MIN_ONCHAIN_INTERVAL_SECONDS),
            coinmetrics_seconds: cfg.sync_coinmetrics_interval_seconds.max(60),
        }
    }

    pub fn for_lane(&self, lane: SyncLane) -> i64 {
        match lane {
            SyncLane::Fast => self.fast_seconds,
            SyncLane::Onchain => self.onchain_seconds,
            SyncLane::CoinMetrics => self.coinmetrics_seconds,
        }
    }
}

/// Apakah lane sudah waktunya dijalankan?
///
/// - `elapsed_seconds = None` → belum pernah jalan → jalankan.
/// - `elapsed_seconds < 0` (jam sistem mundur) → jalankan, jangan percaya nilai negatif.
/// - selain itu → bandingkan dengan interval.
pub fn lane_is_due(elapsed_seconds: Option<i64>, interval_seconds: i64) -> bool {
    match elapsed_seconds {
        None => true,
        Some(e) if e < 0 => true,
        Some(e) => e >= interval_seconds,
    }
}

/// Pilih lane yang harus dijalankan pada tick ini.
///
/// `elapsed` berisi usia terakhir eksekusi per lane (detik). Fungsi murni supaya
/// keputusan penjadwalan dapat diuji tanpa menunggu waktu nyata atau menyentuh
/// jaringan.
pub fn lanes_due(
    elapsed: [(SyncLane, Option<i64>); 3],
    intervals: &LaneIntervals,
) -> Vec<SyncLane> {
    let mut out = Vec::new();
    for (lane, age) in elapsed {
        if lane_is_due(age, intervals.for_lane(lane)) {
            out.push(lane);
        }
    }
    // Urutan stabil: fast selalu lebih dulu agar harga cepat segar.
    out.sort_by_key(|l| match l {
        SyncLane::Fast => 0,
        SyncLane::Onchain => 1,
        SyncLane::CoinMetrics => 2,
    });
    out
}

/// Apakah lane dianggap **terlambat** untuk keperluan monitoring?
///
/// Kenapa butuh toleransi: layar tick container berjalan tiap `SYNC_TICK_SECONDS`
/// (default 60 detik), jadi lane berinterval 300 detik memang baru dijalankan
/// antara 300–360 detik setelah tick sebelumnya. Tanpa toleransi, endpoint status
/// akan melaporkan "overdue" ~20% waktu dan monitoring berkedip (flapping) —
/// alarm palsu yang membuat operator berhenti mempercayai alert.
///
/// Toleransi = 2× tick (cukup menutup jeda tidur + waktu eksekusi).
pub fn lane_is_overdue(age_seconds: Option<i64>, interval_seconds: i64, tick_seconds: i64) -> bool {
    let grace = tick_seconds.max(1) * 2;
    match age_seconds {
        None => true,                                  // belum pernah jalan
        Some(a) => a > interval_seconds + grace,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lane_due_when_never_run() {
        assert!(lane_is_due(None, 300));
    }

    #[test]
    fn lane_not_due_before_interval() {
        assert!(!lane_is_due(Some(0), 300));
        assert!(!lane_is_due(Some(299), 300));
    }

    #[test]
    fn lane_due_at_and_after_interval() {
        assert!(lane_is_due(Some(300), 300));
        assert!(lane_is_due(Some(301), 300));
        assert!(lane_is_due(Some(99_999), 300));
    }

    #[test]
    fn negative_elapsed_is_treated_as_due() {
        // Jam sistem mundur / nilai korup tidak boleh membekukan sinkronisasi.
        assert!(lane_is_due(Some(-500), 300));
    }

    #[test]
    fn onchain_interval_is_clamped_to_quota_safe_minimum() {
        let cfg = AppConfig::from_source(|k| match k {
            // Nilai berbahaya: tiap 60 detik akan memicu 429 (batas 10/jam).
            "SYNC_ONCHAIN_INTERVAL_SECONDS" => Some("60".to_string()),
            _ => None,
        })
        .expect("config");

        let intervals = LaneIntervals::from_config(&cfg);
        assert_eq!(
            intervals.onchain_seconds, MIN_ONCHAIN_INTERVAL_SECONDS,
            "interval on-chain < 1 jam harus di-clamp; kalau tidak, kuota BGeometrics habis"
        );
    }

    #[test]
    fn fast_interval_is_clamped_to_protect_binance() {
        let cfg = AppConfig::from_source(|k| match k {
            "SYNC_FAST_INTERVAL_SECONDS" => Some("1".to_string()),
            _ => None,
        })
        .expect("config");
        let intervals = LaneIntervals::from_config(&cfg);
        assert_eq!(intervals.fast_seconds, MIN_FAST_INTERVAL_SECONDS);
    }

    #[test]
    fn sane_intervals_are_preserved() {
        let cfg = AppConfig::from_source(|k| match k {
            "SYNC_FAST_INTERVAL_SECONDS" => Some("300".to_string()),
            "SYNC_ONCHAIN_INTERVAL_SECONDS" => Some("7200".to_string()),
            "SYNC_COINMETRICS_INTERVAL_SECONDS" => Some("21600".to_string()),
            _ => None,
        })
        .expect("config");
        let intervals = LaneIntervals::from_config(&cfg);
        assert_eq!(intervals.fast_seconds, 300);
        assert_eq!(intervals.onchain_seconds, 7200);
        assert_eq!(intervals.coinmetrics_seconds, 21600);
    }

    #[test]
    fn lanes_due_selects_only_matured_lanes() {
        let intervals = LaneIntervals {
            fast_seconds: 300,
            onchain_seconds: 3600,
            coinmetrics_seconds: 21_600,
        };

        // Semua baru jalan 10 detik lalu → tidak ada yang due.
        let due = lanes_due(
            [
                (SyncLane::Fast, Some(10)),
                (SyncLane::Onchain, Some(10)),
                (SyncLane::CoinMetrics, Some(10)),
            ],
            &intervals,
        );
        assert!(due.is_empty(), "tidak boleh ada fetch sebelum waktunya");

        // Fast sudah 5 menit → hanya Fast.
        let due = lanes_due(
            [
                (SyncLane::Fast, Some(300)),
                (SyncLane::Onchain, Some(300)),
                (SyncLane::CoinMetrics, Some(300)),
            ],
            &intervals,
        );
        assert_eq!(due, vec![SyncLane::Fast]);

        // Semua sudah matang → urutan fast, onchain, coinmetrics.
        let due = lanes_due(
            [
                (SyncLane::CoinMetrics, Some(30_000)),
                (SyncLane::Onchain, Some(4_000)),
                (SyncLane::Fast, Some(400)),
            ],
            &intervals,
        );
        assert_eq!(
            due,
            vec![SyncLane::Fast, SyncLane::Onchain, SyncLane::CoinMetrics],
            "fast harus selalu didahulukan agar harga cepat segar"
        );
    }

    #[test]
    fn lanes_due_includes_never_run_lanes() {
        let intervals = LaneIntervals {
            fast_seconds: 300,
            onchain_seconds: 3600,
            coinmetrics_seconds: 21_600,
        };
        let due = lanes_due(
            [
                (SyncLane::Fast, None),
                (SyncLane::Onchain, None),
                (SyncLane::CoinMetrics, None),
            ],
            &intervals,
        );
        assert_eq!(due.len(), 3, "lane yang belum pernah jalan harus dijalankan");
    }

    #[test]
    fn overdue_allows_tick_granularity_to_prevent_flapping() {
        // Tick container 60 detik → lane berinterval 300s wajar baru jalan di detik 350.
        // Tidak boleh dianggap terlambat.
        assert!(!lane_is_overdue(Some(305), 300, 60));
        assert!(!lane_is_overdue(Some(420), 300, 60), "300 + 2*60 masih dalam toleransi");
        // Lewat grace (421+) → benar-benar macet / cron mati.
        assert!(lane_is_overdue(Some(421), 300, 60));
        // Belum pernah jalan sama sekali → terlambat.
        assert!(lane_is_overdue(None, 300, 60));
    }
}
