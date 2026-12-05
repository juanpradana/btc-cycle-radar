//! Liquidity heatmap: agregasi orderbook multi-bursa + stream likuidasi.
//!
//! # Masalah yang diselesaikan
//!
//! Dashboard valuasi menjawab "mahal atau murah" pada skala siklus (mingguan/bulanan).
//! Pertanyaan yang berbeda dan lebih pendek jangkauannya: **di harga mana likuiditas
//! nyata berada sekarang** — tembok bid/ask mana yang benar-benar terpasang, dan di
//! mana posisi leverage baru saja dipaksa tutup.
//!
//! # Prinsip: hanya data yang benar-benar teramati
//!
//! Seluruh isi modul ini berasal dari order book bursa yang benar-benar ada dan dari
//! feed likuidasi yang benar-benar dieksekusi bursa. **Tidak ada** klaster likuidasi
//! yang "diperkirakan" dari model leverage — itu angka karangan dan melanggar aturan
//! proyek. Kalau sebuah bursa gagal, venue itu dilaporkan `error` dengan pesan asli
//! dan **tidak** menyumbang angka apa pun.
//!
//! # Kenapa harus snapshot berkala, bukan satu kali baca
//!
//! Order book adalah data yang bisa ditarik: tembok besar bisa dipasang lalu dibatalkan
//! dalam hitungan detik (*spoofing*). Satu snapshot tidak dapat membedakan tembok nyata
//! dari tipuan. Dengan menyimpan deret waktu (harga × waktu), tembok yang bertahan
//! berjam-jam terlihat berbeda dari lonjakan sesaat. Inilah alasan utama panel ini
//! berupa heatmap, bukan sekadar angka kedalaman.
//!
//! # Cakupan per bursa (diukur langsung dari VPS produksi, 2026-12-05)
//!
//! | Bursa | Endpoint | Level | Cakupan harga |
//! |-------|----------|-------|---------------|
//! | Binance Spot | `/api/v3/depth?limit=5000` | 5000/sisi | ±5–6% |
//! | Kraken | `/0/public/Depth?count=500` | 500/sisi | −3%..+8% |
//! | Hyperliquid | `l2Book` `nSigFigs=3` | 20 bucket `$100` | ±4,5% |
//! | OKX | `/api/v5/market/books?sz=400` | 400/sisi | ±0,15% (bucket sempit) |
//!
//! Binance Futures REST hanya mencakup ±0,37% (tick $0,10 sangat padat), sehingga
//! cakupan lebar diambil dari bursa spot + Hyperliquid yang sudah teragregasi.

use serde::{Deserialize, Serialize};

pub mod collector;
pub mod positioning;
pub mod store;
pub mod venues;
pub mod ws_liq;

/// Bucket harga (USD) untuk mengagregasi seluruh venue ke grid yang sama.
///
/// Kenapa `$100`: dengan harga BTC ~$43k, bucket `$100` menghasilkan ~10–12 baris
/// pada rentang ±5%, cukup untuk melihat "tembok" tanpa membuat payload API meledak.
/// Bucket `$50` akan menggandakan jumlah sel tanpa menambah informasi yang terlihat.
pub const DEFAULT_BUCKET_USD: f64 = 100.0;

/// Lebar rentang yang ditampilkan di sekitar harga tengah (fraksi).
/// 0,06 = ±6%, menutup cakupan Binance Spot dan Hyperliquid.
pub const DEFAULT_RANGE_PCT: f64 = 0.06;

/// Batas jumlah bucket agar payload tetap wajar walau harga/bucket berubah ekstrem.
pub const MAX_BUCKETS: usize = 240;

/// Venue yang ikut menyumbang likuiditas.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Venue {
    BinanceSpot,
    Kraken,
    Hyperliquid,
    Okx,
}

impl Venue {
    pub fn as_str(self) -> &'static str {
        match self {
            Venue::BinanceSpot => "binance_spot",
            Venue::Kraken => "kraken",
            Venue::Hyperliquid => "hyperliquid",
            Venue::Okx => "okx",
        }
    }

    /// Semua venue yang didukung, urut menurut kontribusi cakupan.
    pub fn all() -> [Venue; 4] {
        [
            Venue::BinanceSpot,
            Venue::Hyperliquid,
            Venue::Kraken,
            Venue::Okx,
        ]
    }
}

/// Satu level order book hasil normalisasi.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BookLevel {
    pub price: f64,
    /// Ukuran dalam BTC (bukan kontrak, bukan lot).
    pub size_btc: f64,
}

impl BookLevel {
    /// Nilai nosional USD pada level ini.
    pub fn notional_usd(&self) -> f64 {
        self.price * self.size_btc
    }
}

/// Sisi order book.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Side {
    Bid,
    Ask,
}

impl Side {
    pub fn as_str(self) -> &'static str {
        match self {
            Side::Bid => "bid",
            Side::Ask => "ask",
        }
    }
}

/// Satu sel heatmap: total likuiditas pada satu bucket harga dan satu sisi.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HeatCell {
    /// Batas bawah bucket (USD), dibulatkan ke kelipatan `bucket_usd`.
    pub price_bucket: f64,
    pub side: Side,
    pub notional_usd: f64,
}

/// Hasil normalisasi satu venue menjadi sel-sel heatmap.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct VenueHeat {
    pub venue: Venue,
    /// Harga tengah yang dilaporkan venue (bid/ask terbaik).
    pub mid_price: f64,
    pub cells: Vec<HeatCell>,
    /// Total nosional yang lolos filter rentang (USD).
    pub total_notional_usd: f64,
}

/// Bulatkan harga ke batas bawah bucket.
///
/// `floor` dipakai (bukan `round`) supaya bucket selalu punya batas bawah yang stabil:
/// harga 43.050 dan 43.099 sama-sama masuk bucket 43.000, sehingga sel tidak
/// berpindah-pindah hanya karena satu dolar.
pub fn bucket_floor(price: f64, bucket_usd: f64) -> Option<f64> {
    if !price.is_finite() || price <= 0.0 || !bucket_usd.is_finite() || bucket_usd <= 0.0 {
        return None;
    }
    Some((price / bucket_usd).floor() * bucket_usd)
}

/// Saring level ke dalam rentang `[mid*(1-range), mid*(1+range)]` lalu agregasi per bucket.
///
/// Level di luar rentang dibuang, bukan di-clamp: meng-clamp akan memindahkan likuiditas
/// jauh ke tepi grafik dan membuat tembok palsu di batas tampilan.
///
/// Level non-finite atau berukuran <= 0 juga dibuang.
pub fn aggregate_levels(
    levels: &[BookLevel],
    side: Side,
    mid_price: f64,
    bucket_usd: f64,
    range_pct: f64,
) -> Vec<HeatCell> {
    if !mid_price.is_finite() || mid_price <= 0.0 {
        return Vec::new();
    }
    if !range_pct.is_finite() || range_pct <= 0.0 {
        return Vec::new();
    }
    let lo = mid_price * (1.0 - range_pct);
    let hi = mid_price * (1.0 + range_pct);

    // Akumulasi memakai kunci integer bucket supaya tidak ada galat pembulatan f64
    // saat penjumlahan berulang (mis. 43_000.0000000001 != 43_000.0).
    let mut acc: std::collections::BTreeMap<i64, f64> = std::collections::BTreeMap::new();
    for lv in levels {
        if !lv.price.is_finite() || !lv.size_btc.is_finite() || lv.size_btc <= 0.0 {
            continue;
        }
        if lv.price < lo || lv.price > hi {
            continue;
        }
        let Some(bucket) = bucket_floor(lv.price, bucket_usd) else {
            continue;
        };
        let key = (bucket / bucket_usd).round() as i64;
        *acc.entry(key).or_insert(0.0) += lv.notional_usd();
    }

    acc.into_iter()
        .map(|(key, notional)| HeatCell {
            price_bucket: key as f64 * bucket_usd,
            side,
            notional_usd: notional,
        })
        .collect()
}

/// Normalisasi satu venue menjadi heatmap.
///
/// Mengembalikan `None` bila data tidak layak (tanpa bid/ask, harga tengah invalid,
/// atau sel kosong) — pemanggil melaporkan venue itu sebagai gagal, bukan mengarang.
pub fn venue_heat(
    venue: Venue,
    bids: &[BookLevel],
    asks: &[BookLevel],
    bucket_usd: f64,
    range_pct: f64,
) -> Option<VenueHeat> {
    let best_bid = bids
        .iter()
        .map(|l| l.price)
        .filter(|p| p.is_finite() && *p > 0.0)
        .fold(f64::NEG_INFINITY, f64::max);
    let best_ask = asks
        .iter()
        .map(|l| l.price)
        .filter(|p| p.is_finite() && *p > 0.0)
        .fold(f64::INFINITY, f64::min);

    if !best_bid.is_finite() || !best_ask.is_finite() {
        return None;
    }
    if best_bid <= 0.0 || best_ask <= 0.0 || best_ask <= best_bid {
        return None;
    }
    let mid = (best_bid + best_ask) / 2.0;

    let mut cells = aggregate_levels(bids, Side::Bid, mid, bucket_usd, range_pct);
    cells.extend(aggregate_levels(asks, Side::Ask, mid, bucket_usd, range_pct));
    if cells.is_empty() {
        return None;
    }

    let total: f64 = cells.iter().map(|c| c.notional_usd).sum();
    Some(VenueHeat {
        venue,
        mid_price: mid,
        cells,
        total_notional_usd: total,
    })
}

/// Gabungkan beberapa venue menjadi satu grid harga.
///
/// Bids dan asks dijumlahkan lintas bursa per bucket — inilah "likuiditas gabungan"
/// yang ingin dilihat: tembok besar di satu bursa tetap terlihat walau bursa lain tipis.
/// Setiap venue tetap dilaporkan terpisah agar kontribusinya dapat diaudit.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct MergedCell {
    pub price_bucket: f64,
    pub bid_notional_usd: f64,
    pub ask_notional_usd: f64,
}

pub fn merge_venues(heats: &[VenueHeat], bucket_usd: f64) -> Vec<MergedCell> {
    let mut acc: std::collections::BTreeMap<i64, (f64, f64)> = std::collections::BTreeMap::new();
    for vh in heats {
        for cell in &vh.cells {
            let key = (cell.price_bucket / bucket_usd).round() as i64;
            let slot = acc.entry(key).or_insert((0.0, 0.0));
            match cell.side {
                Side::Bid => slot.0 += cell.notional_usd,
                Side::Ask => slot.1 += cell.notional_usd,
            }
        }
    }
    acc.into_iter()
        .map(|(key, (bid, ask))| MergedCell {
            price_bucket: key as f64 * bucket_usd,
            bid_notional_usd: bid,
            ask_notional_usd: ask,
        })
        .collect()
}

/// Ringkasan likuiditas terdekat pada satu sisi.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct SideSummary {
    pub total_notional_usd: f64,
    pub bucket_count: usize,
    /// Bucket dengan nosional terbesar — "tembok" terkuat pada rentang ini.
    pub wall_price_bucket: Option<f64>,
    pub wall_notional_usd: f64,
}

/// Ringkas satu sisi dari sel gabungan.
///
/// Dipakai UI untuk menampilkan "tembok bid/ask terkuat" secara numerik tanpa perlu
/// membaca seluruh matriks.
pub fn summarize_side(cells: &[MergedCell], side: Side) -> SideSummary {
    let mut total = 0.0;
    let mut count = 0usize;
    let mut wall_price = None;
    let mut wall_notional = 0.0;

    for c in cells {
        let notional = match side {
            Side::Bid => c.bid_notional_usd,
            Side::Ask => c.ask_notional_usd,
        };
        if notional <= 0.0 {
            continue;
        }
        total += notional;
        count += 1;
        if notional > wall_notional {
            wall_notional = notional;
            wall_price = Some(c.price_bucket);
        }
    }

    SideSummary {
        total_notional_usd: total,
        bucket_count: count,
        wall_price_bucket: wall_price,
        wall_notional_usd: wall_notional,
    }
}

/// Satu peristiwa likuidasi yang **benar-benar dieksekusi** bursa.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Liquidation {
    pub venue: String,
    /// Harga eksekusi paksa.
    pub price: f64,
    /// Ukuran dalam BTC.
    pub size_btc: f64,
    /// Posisi yang terlikuidasi: `long` (dijual paksa) atau `short` (dibeli paksa).
    pub liquidated_side: LiquidatedSide,
    /// Waktu eksekusi (epoch milidetik, UTC).
    pub ts_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiquidatedSide {
    Long,
    Short,
}

impl LiquidatedSide {
    pub fn as_str(self) -> &'static str {
        match self {
            LiquidatedSide::Long => "long",
            LiquidatedSide::Short => "short",
        }
    }
}

impl Liquidation {
    pub fn notional_usd(&self) -> f64 {
        self.price * self.size_btc
    }
}

/// Normalisasi likuidasi OKX.
///
/// OKX mengirim `side` sebagai arah **order paksa**, bukan arah posisi:
/// - posisi SHORT terlikuidasi → bursa **membeli** (`side: "buy"`)
/// - posisi LONG terlikuidasi  → bursa **menjual** (`side: "sell"`)
///
/// Kebingungan arah ini adalah sumber kesalahan umum, jadi dikonversi eksplisit di
/// satu tempat dan diuji.
pub fn okx_liquidation_side(order_side: &str, pos_side: &str) -> Option<LiquidatedSide> {
    match (order_side.to_ascii_lowercase().as_str(), pos_side.to_ascii_lowercase().as_str()) {
        // Sumber utama: arah posisi langsung tersedia.
        (_, "long") => Some(LiquidatedSide::Long),
        (_, "short") => Some(LiquidatedSide::Short),
        // Fallback: turunkan dari arah order paksa.
        ("sell", _) => Some(LiquidatedSide::Long),
        ("buy", _) => Some(LiquidatedSide::Short),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lvl(price: f64, size: f64) -> BookLevel {
        BookLevel {
            price,
            size_btc: size,
        }
    }

    #[test]
    fn bucket_floor_is_stable_within_a_bucket() {
        // Dua harga dalam bucket yang sama harus menghasilkan batas bawah identik.
        assert_eq!(bucket_floor(43_000.0, 100.0), Some(43_000.0));
        assert_eq!(bucket_floor(43_099.99, 100.0), Some(43_000.0));
        assert_eq!(bucket_floor(43_199.99, 100.0), Some(43_100.0));
    }

    #[test]
    fn bucket_floor_rejects_invalid_input() {
        assert_eq!(bucket_floor(0.0, 100.0), None);
        assert_eq!(bucket_floor(-1.0, 100.0), None);
        assert_eq!(bucket_floor(f64::NAN, 100.0), None);
        assert_eq!(bucket_floor(43_000.0, 0.0), None);
        assert_eq!(bucket_floor(43_000.0, -5.0), None);
    }

    #[test]
    fn aggregate_sums_levels_into_same_bucket() {
        // Dua level di bucket 43.000 → dijumlah, bukan dua sel terpisah.
        let levels = [lvl(43_050.0, 1.0), lvl(43_010.0, 2.0), lvl(43_250.0, 1.0)];
        let cells = aggregate_levels(&levels, Side::Bid, 43_000.0, 100.0, 0.06);
        assert_eq!(cells.len(), 2, "43.050+43.010 satu bucket, 43.250 bucket lain");

        let b43000 = cells.iter().find(|c| c.price_bucket == 43_000.0).expect("bucket 43000");
        // 43.050*1 + 43.010*2 = 43.050 + 86.020 = 129.070
        assert!((b43000.notional_usd - 129_070.0).abs() < 1e-6);

        let b43200 = cells.iter().find(|c| c.price_bucket == 43_200.0).expect("bucket 43200");
        assert!((b43200.notional_usd - 43_250.0).abs() < 1e-6);
    }

    #[test]
    fn aggregate_drops_levels_outside_range_instead_of_clamping() {
        // Rentang ±1% dari 43.000 → [42.570, 43.430]. Harga 50.000 harus DIBUANG,
        // bukan dipindah ke tepi grafik (itu akan menciptakan tembok palsu).
        let levels = [lvl(43_000.0, 1.0), lvl(50_000.0, 100.0)];
        let cells = aggregate_levels(&levels, Side::Bid, 43_000.0, 100.0, 0.01);
        assert_eq!(cells.len(), 1);
        assert_eq!(cells[0].price_bucket, 43_000.0);
    }

    #[test]
    fn aggregate_discards_non_finite_and_zero_size() {
        let levels = [
            lvl(f64::NAN, 1.0),
            lvl(43_000.0, f64::NAN),
            lvl(43_000.0, 0.0),
            lvl(43_000.0, -2.0),
            lvl(43_000.0, 1.0),
        ];
        let cells = aggregate_levels(&levels, Side::Bid, 43_000.0, 100.0, 0.06);
        assert_eq!(cells.len(), 1);
        assert!((cells[0].notional_usd - 43_000.0).abs() < 1e-6);
    }

    #[test]
    fn aggregate_returns_empty_for_invalid_mid_or_range() {
        let levels = [lvl(43_000.0, 1.0)];
        assert!(aggregate_levels(&levels, Side::Bid, 0.0, 100.0, 0.06).is_empty());
        assert!(aggregate_levels(&levels, Side::Bid, f64::NAN, 100.0, 0.06).is_empty());
        assert!(aggregate_levels(&levels, Side::Bid, 43_000.0, 100.0, 0.0).is_empty());
        assert!(aggregate_levels(&levels, Side::Bid, 43_000.0, 100.0, -1.0).is_empty());
    }

    #[test]
    fn venue_heat_uses_touch_prices_for_mid() {
        let bids = [lvl(42_990.0, 1.0), lvl(42_900.0, 5.0)];
        let asks = [lvl(43_010.0, 1.0), lvl(43_100.0, 5.0)];
        let vh = venue_heat(Venue::BinanceSpot, &bids, &asks, 100.0, 0.06).expect("valid");
        // mid = (42990 + 43010)/2 = 43.000
        assert!((vh.mid_price - 43_000.0).abs() < 1e-9);
        assert!(!vh.cells.is_empty());
        assert!(vh.total_notional_usd > 0.0);
    }

    #[test]
    fn venue_heat_rejects_broken_books() {
        // Tanpa bids
        assert!(venue_heat(Venue::Kraken, &[], &[lvl(43_010.0, 1.0)], 100.0, 0.06).is_none());
        // Tanpa asks
        assert!(venue_heat(Venue::Kraken, &[lvl(42_990.0, 1.0)], &[], 100.0, 0.06).is_none());
        // Crossed book (ask <= bid) → data rusak, jangan dipakai.
        assert!(venue_heat(
            Venue::Okx,
            &[lvl(43_100.0, 1.0)],
            &[lvl(43_000.0, 1.0)],
            100.0,
            0.06
        )
        .is_none());
        // Harga nol
        assert!(venue_heat(
            Venue::Okx,
            &[lvl(0.0, 1.0)],
            &[lvl(43_000.0, 1.0)],
            100.0,
            0.06
        )
        .is_none());
    }

    #[test]
    fn merge_sums_across_venues_per_bucket() {
        let v1 = venue_heat(
            Venue::BinanceSpot,
            &[lvl(43_000.0, 1.0)],
            &[lvl(43_100.0, 1.0)],
            100.0,
            0.06,
        )
        .expect("v1");
        let v2 = venue_heat(
            Venue::Kraken,
            &[lvl(43_050.0, 2.0)],
            &[lvl(43_150.0, 2.0)],
            100.0,
            0.06,
        )
        .expect("v2");

        let merged = merge_venues(&[v1, v2], 100.0);
        let b43000 = merged.iter().find(|c| c.price_bucket == 43_000.0).expect("43000");
        // Binance 43.000*1 + Kraken 43.050*2 = 43.000 + 86.100 = 129.100
        assert!((b43000.bid_notional_usd - 129_100.0).abs() < 1e-6);
    }

    #[test]
    fn summarize_side_finds_strongest_wall() {
        let cells = vec![
            MergedCell { price_bucket: 43_000.0, bid_notional_usd: 1_000_000.0, ask_notional_usd: 0.0 },
            MergedCell { price_bucket: 43_100.0, bid_notional_usd: 5_000_000.0, ask_notional_usd: 0.0 },
            MergedCell { price_bucket: 43_200.0, bid_notional_usd: 2_000_000.0, ask_notional_usd: 0.0 },
        ];
        let s = summarize_side(&cells, Side::Bid);
        assert_eq!(s.bucket_count, 3);
        assert!((s.total_notional_usd - 8_000_000.0).abs() < 1e-6);
        assert_eq!(s.wall_price_bucket, Some(43_100.0));
        assert!((s.wall_notional_usd - 5_000_000.0).abs() < 1e-6);
    }

    #[test]
    fn summarize_side_handles_empty_and_zero() {
        let s = summarize_side(&[], Side::Bid);
        assert_eq!(s.bucket_count, 0);
        assert_eq!(s.wall_price_bucket, None);
        assert!((s.total_notional_usd - 0.0).abs() < 1e-12);

        let zeros = vec![MergedCell {
            price_bucket: 43_000.0,
            bid_notional_usd: 0.0,
            ask_notional_usd: 10.0,
        }];
        assert_eq!(summarize_side(&zeros, Side::Bid).wall_price_bucket, None);
    }

    #[test]
    fn okx_side_maps_position_side_when_present() {
        // posSide adalah sumber paling andal.
        assert_eq!(
            okx_liquidation_side("buy", "short"),
            Some(LiquidatedSide::Short),
            "posisi short terlikuidasi → bursa membeli"
        );
        assert_eq!(
            okx_liquidation_side("sell", "long"),
            Some(LiquidatedSide::Long),
            "posisi long terlikuidasi → bursa menjual"
        );
    }

    #[test]
    fn okx_side_falls_back_to_order_side() {
        assert_eq!(okx_liquidation_side("sell", ""), Some(LiquidatedSide::Long));
        assert_eq!(okx_liquidation_side("buy", ""), Some(LiquidatedSide::Short));
        assert_eq!(okx_liquidation_side("", ""), None);
        assert_eq!(okx_liquidation_side("hold", "weird"), None);
    }

    #[test]
    fn liquidation_notional_is_price_times_size() {
        let l = Liquidation {
            venue: "okx".into(),
            price: 43_000.0,
            size_btc: 0.5,
            liquidated_side: LiquidatedSide::Long,
            ts_ms: 1_796_483_830_482,
        };
        assert!((l.notional_usd() - 21_500.0).abs() < 1e-9);
    }

    #[test]
    fn venue_and_side_serialize_snake_case() {
        assert_eq!(serde_json::to_string(&Venue::BinanceSpot).expect("ser"), "\"binance_spot\"");
        assert_eq!(serde_json::to_string(&Venue::Hyperliquid).expect("ser"), "\"hyperliquid\"");
        assert_eq!(serde_json::to_string(&Side::Bid).expect("ser"), "\"bid\"");
        assert_eq!(
            serde_json::to_string(&LiquidatedSide::Long).expect("ser"),
            "\"long\""
        );
    }
}
