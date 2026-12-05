//! Konektor order book per bursa.
//!
//! Setiap bursa mengirim format yang berbeda dan — yang lebih berbahaya — **satuan
//! yang berbeda**. Modul ini menormalkan semuanya ke [`BookLevel`] dengan ukuran
//! dalam BTC, sehingga lapisan agregasi tidak perlu tahu asal datanya.
//!
//! # Jebakan satuan yang sudah terverifikasi langsung dari produksi (2026-12-05)
//!
//! | Bursa | Field ukuran | Satuan asli | Konversi |
//! |-------|--------------|-------------|----------|
//! | Binance Spot | `qty` | BTC | langsung |
//! | Kraken | `sz` (elemen ke-2) | BTC | langsung |
//! | Hyperliquid | `sz` | BTC | langsung |
//! | OKX | `sz` (elemen ke-2) | **kontrak** | × `ctVal` = **0,01 BTC** |
//!
//! OKX adalah satu-satunya bursa yang butuh konversi. Tanpa konversi ini, likuiditas
//! OKX akan **100× lebih besar** dari kenyataan. `ctVal` diambil ulang dari endpoint
//! instrumen setiap putaran (bukan di-hardcode) supaya bursa yang mengubah spesifikasi
//! kontrak tidak diam-diam merusak angka.

use std::fmt;
use std::time::Duration;

use serde_json::Value;

use super::{BookLevel, Venue};

/// Nilai `ctVal` OKX yang dipakai bila endpoint instrumen tidak dapat diakses.
/// Terverifikasi 2026-12-05: `ctVal = 0.01`, `ctValCcy = BTC`, `ctType = linear`.
pub const OKX_CT_VAL_FALLBACK_BTC: f64 = 0.01;

/// Batas level yang diambil per sisi (menjaga ukuran payload & memori).
const MAX_LEVELS_PER_SIDE: usize = 5_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchError {
    /// Permintaan jaringan/HTTP gagal.
    Transport(String),
    /// Badan respons bukan JSON yang diharapkan.
    Decode(String),
    /// Bursa membalas kode error aplikatif (mis. OKX `code != "0"`).
    Upstream { venue: &'static str, detail: String },
    /// Struktur data tidak sesuai harapan (field hilang / tipe salah).
    Shape(String),
}

impl fmt::Display for FetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FetchError::Transport(m) => write!(f, "transport: {m}"),
            FetchError::Decode(m) => write!(f, "decode: {m}"),
            FetchError::Upstream { venue, detail } => write!(f, "{venue} menolak: {detail}"),
            FetchError::Shape(m) => write!(f, "bentuk data tidak sesuai: {m}"),
        }
    }
}

impl std::error::Error for FetchError {}

type Book = (Vec<BookLevel>, Vec<BookLevel>);

/// Ubah string JSON menjadi f64, menolak nilai non-finite.
fn num(v: &Value) -> Option<f64> {
    // Sebagian bursa mengirim angka sebagai string; terima keduanya.
    let parsed = match v {
        Value::String(s) => s.parse::<f64>().ok()?,
        Value::Number(n) => n.as_f64()?,
        _ => return None,
    };
    if parsed.is_finite() {
        Some(parsed)
    } else {
        None
    }
}

/// Ambil level dari array `[["px","sz",...], ...]` dengan skala ukuran tertentu.
///
/// Level yang tidak dapat di-parse **dibuang**, bukan diganti nol — mengganti dengan
/// nol akan menyisipkan likuiditas palsu ke dalam bucket.
fn parse_array_levels(arr: &Value, size_scale: f64) -> Vec<BookLevel> {
    let Some(items) = arr.as_array() else {
        return Vec::new();
    };
    let mut out = Vec::with_capacity(items.len().min(MAX_LEVELS_PER_SIDE));
    for item in items.iter().take(MAX_LEVELS_PER_SIDE) {
        let Some(parts) = item.as_array() else {
            continue;
        };
        let (Some(price), Some(raw_size)) = (parts.first().and_then(num), parts.get(1).and_then(num))
        else {
            continue;
        };
        if price <= 0.0 || raw_size <= 0.0 {
            continue;
        }
        out.push(BookLevel {
            price,
            size_btc: raw_size * size_scale,
        });
    }
    out
}

/// Parse respons `GET /api/v3/depth` Binance (ukuran sudah BTC).
pub fn parse_binance_depth(body: &str) -> Result<Book, FetchError> {
    let v: Value =
        serde_json::from_str(body).map_err(|e| FetchError::Decode(format!("binance: {e}")))?;
    let bids = v.get("bids").map(|b| parse_array_levels(b, 1.0));
    let asks = v.get("asks").map(|a| parse_array_levels(a, 1.0));
    match (bids, asks) {
        (Some(b), Some(a)) if !b.is_empty() && !a.is_empty() => Ok((b, a)),
        _ => Err(FetchError::Shape(
            "binance depth tanpa bids/asks yang terisi".into(),
        )),
    }
}

/// Parse respons `GET /0/public/Depth` Kraken (ukuran sudah BTC).
///
/// Kraken membungkus hasil dalam map dengan kunci pair yang **tidak stabil**
/// (`XXBTZUSD`, `XBTUSD`, …), jadi entri pertama yang bukan metadata `last` dipakai.
pub fn parse_kraken_depth(body: &str) -> Result<Book, FetchError> {
    let v: Value =
        serde_json::from_str(body).map_err(|e| FetchError::Decode(format!("kraken: {e}")))?;

    if let Some(errs) = v.get("error").and_then(|e| e.as_array()) {
        if !errs.is_empty() {
            return Err(FetchError::Upstream {
                venue: "kraken",
                detail: errs
                    .iter()
                    .filter_map(|e| e.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            });
        }
    }

    let result = v
        .get("result")
        .and_then(|r| r.as_object())
        .ok_or_else(|| FetchError::Shape("kraken tanpa objek result".into()))?;

    for (key, val) in result {
        if key == "last" {
            continue;
        }
        let bids = val.get("bids").map(|b| parse_array_levels(b, 1.0));
        let asks = val.get("asks").map(|a| parse_array_levels(a, 1.0));
        if let (Some(b), Some(a)) = (bids, asks) {
            if !b.is_empty() && !a.is_empty() {
                return Ok((b, a));
            }
        }
    }
    Err(FetchError::Shape("kraken tanpa level order book".into()))
}

/// Parse respons `POST /info {"type":"l2Book"}` Hyperliquid (ukuran sudah BTC).
///
/// `levels` adalah array dua elemen: indeks 0 = bids, indeks 1 = asks,
/// masing-masing berisi objek `{px, sz, n}`. Karena `nSigFigs` membuat harga
/// teragregasi ke bucket lebar, `sz` di sini adalah total pada bucket tersebut.
pub fn parse_hyperliquid_book(body: &str) -> Result<Book, FetchError> {
    let v: Value =
        serde_json::from_str(body).map_err(|e| FetchError::Decode(format!("hyperliquid: {e}")))?;

    let levels = v
        .get("levels")
        .and_then(|l| l.as_array())
        .ok_or_else(|| FetchError::Shape("hyperliquid tanpa array levels".into()))?;

    let mut sides: Vec<Vec<BookLevel>> = Vec::with_capacity(2);
    for side in levels.iter().take(2) {
        let mut parsed = Vec::new();
        if let Some(items) = side.as_array() {
            for item in items.iter().take(MAX_LEVELS_PER_SIDE) {
                let (Some(price), Some(size)) = (
                    item.get("px").and_then(num),
                    item.get("sz").and_then(num),
                ) else {
                    continue;
                };
                if price <= 0.0 || size <= 0.0 {
                    continue;
                }
                parsed.push(BookLevel {
                    price,
                    size_btc: size,
                });
            }
        }
        sides.push(parsed);
    }

    match sides.len() {
        2 if !sides[0].is_empty() && !sides[1].is_empty() => {
            Ok((sides.remove(0), sides.remove(0)))
        }
        _ => Err(FetchError::Shape(
            "hyperliquid tanpa level bid/ask yang terisi".into(),
        )),
    }
}

/// Parse respons `GET /api/v5/market/books` OKX.
///
/// **Perhatian satuan:** array level OKX adalah `[px, sz, deprecated, orderCount]`
/// dan `sz` dalam **kontrak**. `ct_val_btc` mengalikan agar menjadi BTC.
pub fn parse_okx_book(body: &str, ct_val_btc: f64) -> Result<Book, FetchError> {
    let v: Value =
        serde_json::from_str(body).map_err(|e| FetchError::Decode(format!("okx: {e}")))?;

    let code = v.get("code").and_then(|c| c.as_str()).unwrap_or("");
    if code != "0" {
        let msg = v.get("msg").and_then(|m| m.as_str()).unwrap_or("tanpa pesan");
        return Err(FetchError::Upstream {
            venue: "okx",
            detail: format!("code={code} msg={msg}"),
        });
    }

    let scale = if ct_val_btc.is_finite() && ct_val_btc > 0.0 {
        ct_val_btc
    } else {
        OKX_CT_VAL_FALLBACK_BTC
    };

    let book = v
        .get("data")
        .and_then(|d| d.as_array())
        .and_then(|d| d.first())
        .ok_or_else(|| FetchError::Shape("okx tanpa elemen data".into()))?;

    let bids = book.get("bids").map(|b| parse_array_levels(b, scale));
    let asks = book.get("asks").map(|a| parse_array_levels(a, scale));
    match (bids, asks) {
        (Some(b), Some(a)) if !b.is_empty() && !a.is_empty() => Ok((b, a)),
        _ => Err(FetchError::Shape("okx tanpa level bid/ask".into())),
    }
}

/// Parse `ctVal` dari respons `GET /api/v5/public/instruments` OKX.
pub fn parse_okx_ct_val(body: &str) -> Option<f64> {
    let v: Value = serde_json::from_str(body).ok()?;
    let inst = v.get("data")?.as_array()?.first()?;
    let ct_val = inst.get("ctVal").and_then(num)?;
    if ct_val.is_finite() && ct_val > 0.0 {
        Some(ct_val)
    } else {
        None
    }
}

/// Parser likuidasi OKX dari `GET /api/v5/public/liquidation-orders`.
///
/// Setiap instrumen punya array `details`; setiap detail berisi `bkPx` (harga
/// bangkrut), `sz` (dalam kontrak), `ts` (epoch ms), dan `posSide`/`side`.
pub fn parse_okx_liquidations(body: &str, ct_val_btc: f64) -> Result<Vec<super::Liquidation>, FetchError> {
    let v: Value =
        serde_json::from_str(body).map_err(|e| FetchError::Decode(format!("okx liq: {e}")))?;

    let code = v.get("code").and_then(|c| c.as_str()).unwrap_or("");
    if code != "0" {
        let msg = v.get("msg").and_then(|m| m.as_str()).unwrap_or("tanpa pesan");
        return Err(FetchError::Upstream {
            venue: "okx",
            detail: format!("code={code} msg={msg}"),
        });
    }

    let scale = if ct_val_btc.is_finite() && ct_val_btc > 0.0 {
        ct_val_btc
    } else {
        OKX_CT_VAL_FALLBACK_BTC
    };

    let mut out = Vec::new();
    let Some(families) = v.get("data").and_then(|d| d.as_array()) else {
        return Ok(out);
    };
    for family in families {
        let Some(details) = family.get("details").and_then(|d| d.as_array()) else {
            continue;
        };
        for det in details {
            let (Some(price), Some(raw_size), Some(ts)) = (
                det.get("bkPx").and_then(num),
                det.get("sz").and_then(num),
                det.get("ts").and_then(|t| {
                    t.as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .or_else(|| t.as_i64())
                }),
            ) else {
                continue;
            };
            if price <= 0.0 || raw_size <= 0.0 {
                continue;
            }
            let order_side = det.get("side").and_then(|s| s.as_str()).unwrap_or("");
            let pos_side = det.get("posSide").and_then(|s| s.as_str()).unwrap_or("");
            let Some(liquidated_side) = super::okx_liquidation_side(order_side, pos_side) else {
                continue;
            };
            out.push(super::Liquidation {
                venue: "okx".into(),
                price,
                size_btc: raw_size * scale,
                liquidated_side,
                ts_ms: ts,
            });
        }
    }
    Ok(out)
}

/// Klien HTTP untuk seluruh venue order book.
#[derive(Clone)]
pub struct VenueClient {
    http: reqwest::Client,
}

impl VenueClient {
    pub fn new() -> Result<Self, FetchError> {
        let http = reqwest::Client::builder()
            .user_agent("curl/8.5.0")
            .timeout(Duration::from_secs(12))
            .build()
            .map_err(|e| FetchError::Transport(format!("bangun klien: {e}")))?;
        Ok(Self { http })
    }

    async fn get_text(&self, url: &str) -> Result<String, FetchError> {
        let resp = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|e| FetchError::Transport(e.to_string()))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| FetchError::Transport(e.to_string()))?;
        if !status.is_success() {
            return Err(FetchError::Transport(format!(
                "HTTP {}: {}",
                status.as_u16(),
                text.chars().take(120).collect::<String>()
            )));
        }
        Ok(text)
    }

    async fn post_json(&self, url: &str, payload: &Value) -> Result<String, FetchError> {
        let resp = self
            .http
            .post(url)
            .json(payload)
            .send()
            .await
            .map_err(|e| FetchError::Transport(e.to_string()))?;
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| FetchError::Transport(e.to_string()))?;
        if !status.is_success() {
            return Err(FetchError::Transport(format!("HTTP {}", status.as_u16())));
        }
        Ok(text)
    }

    /// Ambil buku Binance Spot (cakupan lebar: ±5–6%).
    pub async fn binance_spot(&self) -> Result<Book, FetchError> {
        let body = self
            .get_text("https://data-api.binance.vision/api/v3/depth?symbol=BTCUSDT&limit=5000")
            .await?;
        parse_binance_depth(&body)
    }

    /// Ambil buku Kraken (cakupan −3%..+8%).
    pub async fn kraken(&self) -> Result<Book, FetchError> {
        let body = self
            .get_text("https://api.kraken.com/0/public/Depth?pair=XBTUSD&count=500")
            .await?;
        parse_kraken_depth(&body)
    }

    /// Ambil buku Hyperliquid teragregasi `nSigFigs=3` (bucket $100, ±4,5%).
    pub async fn hyperliquid(&self, n_sig_figs: u8) -> Result<Book, FetchError> {
        let body = self
            .post_json(
                "https://api.hyperliquid.xyz/info",
                &serde_json::json!({"type": "l2Book", "coin": "BTC", "nSigFigs": n_sig_figs}),
            )
            .await?;
        parse_hyperliquid_book(&body)
    }

    /// Ambil `ctVal` OKX untuk konversi kontrak → BTC.
    pub async fn okx_ct_val(&self) -> f64 {
        match self
            .get_text(
                "https://www.okx.com/api/v5/public/instruments?instType=SWAP&instId=BTC-USDT-SWAP",
            )
            .await
        {
            Ok(body) => parse_okx_ct_val(&body).unwrap_or(OKX_CT_VAL_FALLBACK_BTC),
            Err(_) => OKX_CT_VAL_FALLBACK_BTC,
        }
    }

    /// Ambil buku OKX dengan skala kontrak yang benar.
    pub async fn okx(&self, ct_val_btc: f64) -> Result<Book, FetchError> {
        let body = self
            .get_text("https://www.okx.com/api/v5/market/books?instId=BTC-USDT-SWAP&sz=400")
            .await?;
        parse_okx_book(&body, ct_val_btc)
    }

    /// Ambil likuidasi OKX yang sudah dieksekusi.
    pub async fn okx_liquidations(&self, ct_val_btc: f64) -> Result<Vec<super::Liquidation>, FetchError> {
        let body = self
            .get_text(
                "https://www.okx.com/api/v5/public/liquidation-orders?instType=SWAP&instFamily=BTC-USDT&state=filled&limit=100",
            )
            .await?;
        parse_okx_liquidations(&body, ct_val_btc)
    }

    /// Ambil seluruh venue secara serentak; yang gagal dilaporkan, bukan diganti nol.
    pub async fn all_books(
        &self,
        n_sig_figs: u8,
    ) -> (Vec<(Venue, Book)>, Vec<(Venue, FetchError)>) {
        let ct_val = self.okx_ct_val().await;
        let (binance, kraken, hl, okx) = tokio::join!(
            self.binance_spot(),
            self.kraken(),
            self.hyperliquid(n_sig_figs),
            self.okx(ct_val),
        );

        let mut ok = Vec::new();
        let mut errs = Vec::new();
        for (venue, res) in [
            (Venue::BinanceSpot, binance),
            (Venue::Hyperliquid, hl),
            (Venue::Kraken, kraken),
            (Venue::Okx, okx),
        ] {
            match res {
                Ok(book) => ok.push((venue, book)),
                Err(e) => errs.push((venue, e)),
            }
        }
        (ok, errs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::liquidity::LiquidatedSide;

    // --- Sampel payload NYATA (dipotong) yang diambil dari bursa 2026-12-05 ---

    const BINANCE_SAMPLE: &str = r#"{"lastUpdateId":104598982674,"bids":[["43001.99000000","0.00608000"],["42997.69000000","0.00012000"]],"asks":[["43002.00000000","1.84373000"],["43003.59000000","0.00013000"]]}"#;

    const KRAKEN_SAMPLE: &str = r#"{"error":[],"result":{"XXBTZUSD":{"asks":[["42936.30000","0.024",1796483966],["42936.80000","0.001",1796484052]],"bids":[["42930.50000","0.079",1796484052],["42923.30000","0.005",1796484052]]}}}"#;

    const KRAKEN_ERROR_SAMPLE: &str = r#"{"error":["EQuery:Unknown asset pair"],"result":{}}"#;

    const HL_SAMPLE: &str = r#"{"coin":"BTC","time":1796484052632,"levels":[[{"px":"42900.0","sz":"205.03148","n":276},{"px":"42800.0","sz":"376.98321","n":155}],[{"px":"42900.0","sz":"100.5","n":50},{"px":"43000.0","sz":"50.25","n":25}]]}"#;

    const OKX_SAMPLE: &str = r#"{"code":"0","msg":"","data":[{"asks":[["42984.4","152.39","0","3"],["42984.5","0.04","0","4"]],"bids":[["42984.3","58.45","0","16"],["42984.2","0.03","0","2"]],"ts":"1796484053659","seqId":361926959496}]}"#;

    const OKX_ERR_SAMPLE: &str = r#"{"code":"51001","msg":"Instrument ID does not exist","data":[]}"#;

    const OKX_LIQ_SAMPLE: &str = r#"{"code":"0","msg":"","data":[{"instFamily":"BTC-USDT","details":[{"bkLoss":"0","bkPx":"42632.3","ccy":"","posSide":"short","side":"buy","sz":"0.22","time":1796483830482,"ts":"1796483830482"},{"bkLoss":"0","bkPx":"42628.4","ccy":"","posSide":"long","side":"sell","sz":"0.67","time":1796483830467,"ts":"1796483830467"}]}]}"#;

    const OKX_INSTRUMENT_SAMPLE: &str = r#"{"code":"0","msg":"","data":[{"instId":"BTC-USDT-SWAP","ctVal":"0.01","ctValCcy":"BTC","ctType":"linear","ctMult":"1"}]}"#;

    #[test]
    fn binance_depth_parses_prices_and_sizes() {
        let (bids, asks) = parse_binance_depth(BINANCE_SAMPLE).expect("valid");
        assert_eq!(bids.len(), 2);
        assert_eq!(asks.len(), 2);
        assert!((bids[0].price - 43_001.99).abs() < 1e-6);
        assert!((bids[0].size_btc - 0.00608).abs() < 1e-12);
        assert!((asks[0].price - 43_002.0).abs() < 1e-6);
        assert!((asks[0].size_btc - 1.84373).abs() < 1e-9);
    }

    #[test]
    fn binance_depth_rejects_empty_book() {
        let body = r#"{"bids":[],"asks":[]}"#;
        assert!(parse_binance_depth(body).is_err());
        assert!(parse_binance_depth("not json").is_err());
    }

    #[test]
    fn kraken_depth_parses_three_element_levels() {
        let (bids, asks) = parse_kraken_depth(KRAKEN_SAMPLE).expect("valid");
        assert_eq!(bids.len(), 2);
        assert_eq!(asks.len(), 2);
        // Elemen ke-3 (timestamp) harus diabaikan, ukuran tetap BTC.
        assert!((bids[0].price - 42_930.5).abs() < 1e-6);
        assert!((bids[0].size_btc - 0.079).abs() < 1e-12);
        assert!((asks[0].size_btc - 0.024).abs() < 1e-12);
    }

    #[test]
    fn kraken_surfaces_upstream_error_array() {
        let err = parse_kraken_depth(KRAKEN_ERROR_SAMPLE).expect_err("harus error");
        match err {
            FetchError::Upstream { venue, detail } => {
                assert_eq!(venue, "kraken");
                assert!(detail.contains("Unknown asset pair"));
            }
            other => panic!("tipe error salah: {other:?}"),
        }
    }

    #[test]
    fn hyperliquid_book_reads_nested_px_sz() {
        let (bids, asks) = parse_hyperliquid_book(HL_SAMPLE).expect("valid");
        assert_eq!(bids.len(), 2);
        assert_eq!(asks.len(), 2);
        assert!((bids[0].price - 42_900.0).abs() < 1e-6);
        assert!((bids[0].size_btc - 205.03148).abs() < 1e-9);
        assert!((asks[0].price - 42_900.0).abs() < 1e-6);
    }

    #[test]
    fn hyperliquid_rejects_missing_levels() {
        assert!(parse_hyperliquid_book(r#"{"coin":"BTC"}"#).is_err());
        assert!(parse_hyperliquid_book(r#"{"levels":[]}"#).is_err());
    }

    #[test]
    fn okx_multiplies_size_by_ct_val() {
        // sz 152.39 kontrak × 0.01 BTC = 1.5239 BTC. Tanpa konversi akan 100× salah.
        let (bids, asks) = parse_okx_book(OKX_SAMPLE, 0.01).expect("valid");
        assert!((bids[0].price - 42_984.3).abs() < 1e-6);
        assert!(
            (bids[0].size_btc - 0.5845).abs() < 1e-9,
            "58.45 kontrak × 0.01 = 0.5845 BTC, dapat {}",
            bids[0].size_btc
        );
        assert!((asks[0].size_btc - 1.5239).abs() < 1e-9);
    }

    #[test]
    fn okx_uses_fallback_ct_val_when_given_invalid() {
        let (bids, _) = parse_okx_book(OKX_SAMPLE, 0.0).expect("valid");
        // Fallback 0.01 → sama dengan kasus normal.
        assert!((bids[0].size_btc - 0.5845).abs() < 1e-9);
    }

    #[test]
    fn okx_surfaces_application_error_code() {
        let err = parse_okx_book(OKX_ERR_SAMPLE, 0.01).expect_err("harus error");
        match err {
            FetchError::Upstream { detail, .. } => assert!(detail.contains("51001")),
            other => panic!("tipe error salah: {other:?}"),
        }
    }

    #[test]
    fn okx_ct_val_parsed_from_instruments() {
        assert_eq!(parse_okx_ct_val(OKX_INSTRUMENT_SAMPLE), Some(0.01));
        assert_eq!(parse_okx_ct_val(r#"{"data":[]}"#), None);
    }

    #[test]
    fn okx_liquidations_convert_contracts_and_map_sides() {
        let liqs = parse_okx_liquidations(OKX_LIQ_SAMPLE, 0.01).expect("valid");
        assert_eq!(liqs.len(), 2);

        let short_liq = liqs.iter().find(|l| l.liquidated_side == LiquidatedSide::Short).expect("short");
        assert!((short_liq.price - 42_632.3).abs() < 1e-6);
        assert!((short_liq.size_btc - 0.0022).abs() < 1e-12, "0.22 kontrak × 0.01");
        assert_eq!(short_liq.ts_ms, 1_796_483_830_482);

        let long_liq = liqs.iter().find(|l| l.liquidated_side == LiquidatedSide::Long).expect("long");
        assert!((long_liq.size_btc - 0.0067).abs() < 1e-12);
    }

    #[test]
    fn okx_liquidations_tolerate_empty_data() {
        let empty = r#"{"code":"0","data":[]}"#;
        assert_eq!(parse_okx_liquidations(empty, 0.01).expect("ok").len(), 0);
    }

    #[test]
    fn okx_liquidations_reject_bad_code() {
        assert!(parse_okx_liquidations(OKX_ERR_SAMPLE, 0.01).is_err());
    }

    #[test]
    fn parse_array_levels_drops_unparseable_rows_instead_of_zeroing() {
        let arr: Value = serde_json::from_str(
            r#"[["43000.0","1.0"],["bad","2.0"],["43010.0","0"],["43020.0","3.0"]]"#,
        )
        .expect("json");
        let out = parse_array_levels(&arr, 1.0);
        assert_eq!(out.len(), 2, "baris rusak & ukuran nol dibuang");
        assert!((out[0].price - 43_000.0).abs() < 1e-6);
        assert!((out[1].price - 43_020.0).abs() < 1e-6);
    }
}
