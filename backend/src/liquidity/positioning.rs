//! Data posisi futures & funding lintas bursa (100% teramati, nol estimasi).
//!
//! Seluruh angka di sini diambil langsung dari endpoint publik bursa:
//! - Binance USD-M Futures: Open Interest, Mark/Index/Funding Rate, Long/Short
//!   Account Ratio, Top Trader Position Ratio, Taker Buy/Sell Volume Ratio.
//! - Hyperliquid: Open Interest, Funding per jam, Mark/Oracle price, 24h Notional Volume.
//!
//! Setiap bidang bersifat `Option` dan membawa catatan error per sumber — jika satu
//! endpoint gagal atau rate-limited, yang lain tetap tampil dan sumber yang gagal
//! dilaporkan transparan.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::venues::FetchError;

/// Data posisi terstruktur dari satu siklus polling.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PositioningSnapshot {
    pub ts_ms: i64,
    pub binance_oi_btc: Option<f64>,
    pub binance_oi_usd: Option<f64>,
    pub binance_mark_price: Option<f64>,
    pub binance_index_price: Option<f64>,
    /// Funding rate 8-jam Binance (desimal, mis. 0.0001 = 0,01%).
    pub binance_funding_rate: Option<f64>,
    pub binance_next_funding_ms: Option<i64>,
    /// Rasio akun long/short global (5m), mis. 3.02 berarti 3,02 akun long per 1 short.
    pub binance_ls_account_ratio: Option<f64>,
    pub binance_long_account_pct: Option<f64>,
    /// Rasio posisi top-trader (5m).
    pub binance_top_pos_ratio: Option<f64>,
    /// Taker buy / sell volume ratio (5m). >1 artinya taker agresif membeli.
    pub binance_taker_buy_sell_ratio: Option<f64>,
    pub hyperliquid_oi_btc: Option<f64>,
    pub hyperliquid_oi_usd: Option<f64>,
    /// Funding rate **per jam** Hyperliquid (desimal).
    pub hyperliquid_funding_1h: Option<f64>,
    pub hyperliquid_day_volume_usd: Option<f64>,
    /// Error per sumber agar UI bisa melaporkan ketimpangan data secara jujur.
    pub errors: BTreeMap<String, String>,
}

fn num(v: &Value) -> Option<f64> {
    let f = match v {
        Value::String(s) => s.parse::<f64>().ok()?,
        Value::Number(n) => n.as_f64()?,
        _ => return None,
    };
    if f.is_finite() { Some(f) } else { None }
}

pub fn parse_binance_oi(body: &str) -> Result<f64, FetchError> {
    let v: Value =
        serde_json::from_str(body).map_err(|e| FetchError::Decode(format!("binance oi: {e}")))?;
    v.get("openInterest")
        .and_then(num)
        .filter(|x| *x >= 0.0)
        .ok_or_else(|| FetchError::Shape("openInterest hilang atau invalid".into()))
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct BinancePremium {
    pub mark_price: f64,
    pub index_price: f64,
    pub last_funding_rate: f64,
    pub next_funding_time: i64,
}

pub fn parse_binance_premium(body: &str) -> Result<BinancePremium, FetchError> {
    let v: Value = serde_json::from_str(body)
        .map_err(|e| FetchError::Decode(format!("binance premium: {e}")))?;
    let mark = v
        .get("markPrice")
        .and_then(num)
        .filter(|x| *x > 0.0)
        .ok_or_else(|| FetchError::Shape("markPrice hilang".into()))?;
    let index = v
        .get("indexPrice")
        .and_then(num)
        .filter(|x| *x > 0.0)
        .ok_or_else(|| FetchError::Shape("indexPrice hilang".into()))?;
    let funding = v
        .get("lastFundingRate")
        .and_then(num)
        .ok_or_else(|| FetchError::Shape("lastFundingRate hilang".into()))?;
    let next_ms = v
        .get("nextFundingTime")
        .and_then(|x| x.as_i64())
        .ok_or_else(|| FetchError::Shape("nextFundingTime hilang".into()))?;
    Ok(BinancePremium {
        mark_price: mark,
        index_price: index,
        last_funding_rate: funding,
        next_funding_time: next_ms,
    })
}

pub fn parse_binance_ls_ratio(body: &str) -> Result<(f64, Option<f64>), FetchError> {
    let arr: Value =
        serde_json::from_str(body).map_err(|e| FetchError::Decode(format!("binance ls: {e}")))?;
    let first = arr
        .as_array()
        .and_then(|a| a.last())
        .ok_or_else(|| FetchError::Shape("array ls kosong".into()))?;
    let ratio = first
        .get("longShortRatio")
        .and_then(num)
        .filter(|x| *x >= 0.0)
        .ok_or_else(|| FetchError::Shape("longShortRatio hilang".into()))?;
    let long_pct = first.get("longAccount").and_then(num).map(|x| x * 100.0);
    Ok((ratio, long_pct))
}

pub fn parse_binance_taker_ratio(body: &str) -> Result<f64, FetchError> {
    let arr: Value = serde_json::from_str(body)
        .map_err(|e| FetchError::Decode(format!("binance taker: {e}")))?;
    let first = arr
        .as_array()
        .and_then(|a| a.last())
        .ok_or_else(|| FetchError::Shape("array taker kosong".into()))?;
    first
        .get("buySellRatio")
        .and_then(num)
        .filter(|x| *x >= 0.0)
        .ok_or_else(|| FetchError::Shape("buySellRatio hilang".into()))
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HyperliquidCtx {
    pub oi_btc: f64,
    pub oi_usd: f64,
    pub funding_1h: f64,
    pub day_volume_usd: f64,
}

/// Ekstrak statistik BTC dari respons `POST /info {"type":"metaAndAssetCtxs"}`.
///
/// Format Hyperliquid adalah array 2 elemen `[meta, assetCtxs]` di mana indeks
/// `meta.universe[i].name == "BTC"` menunjuk ke `assetCtxs[i]`. Kita cari `"BTC"`
/// secara dinamis — bukan asumsi indeks 0 — supaya penambahan aset baru oleh
/// Hyperliquid tidak menggeser angka ke koin lain.
pub fn parse_hyperliquid_btc_ctx(body: &str) -> Result<HyperliquidCtx, FetchError> {
    let root: Value = serde_json::from_str(body)
        .map_err(|e| FetchError::Decode(format!("hl assetCtx: {e}")))?;
    let arr = root
        .as_array()
        .filter(|a| a.len() >= 2)
        .ok_or_else(|| FetchError::Shape("metaAndAssetCtxs bukan tuple 2 elemen".into()))?;

    let universe = arr[0]
        .get("universe")
        .and_then(|u| u.as_array())
        .ok_or_else(|| FetchError::Shape("meta.universe hilang".into()))?;
    let ctxs = arr[1]
        .as_array()
        .ok_or_else(|| FetchError::Shape("assetCtxs bukan array".into()))?;

    let idx = universe
        .iter()
        .position(|u| u.get("name").and_then(|n| n.as_str()) == Some("BTC"))
        .ok_or_else(|| FetchError::Shape("BTC tidak ditemukan di universe Hyperliquid".into()))?;

    let ctx = ctxs
        .get(idx)
        .ok_or_else(|| FetchError::Shape("indeks BTC melebihi panjang assetCtxs".into()))?;

    let oi_btc = ctx
        .get("openInterest")
        .and_then(num)
        .filter(|x| *x >= 0.0)
        .ok_or_else(|| FetchError::Shape("hl openInterest hilang".into()))?;
    let mark = ctx
        .get("markPx")
        .and_then(num)
        .filter(|x| *x > 0.0)
        .ok_or_else(|| FetchError::Shape("hl markPx hilang".into()))?;
    let funding = ctx
        .get("funding")
        .and_then(num)
        .ok_or_else(|| FetchError::Shape("hl funding hilang".into()))?;
    let day_vlm = ctx
        .get("dayNtlVlm")
        .and_then(num)
        .filter(|x| *x >= 0.0)
        .ok_or_else(|| FetchError::Shape("hl dayNtlVlm hilang".into()))?;

    Ok(HyperliquidCtx {
        oi_btc,
        oi_usd: oi_btc * mark,
        funding_1h: funding,
        day_volume_usd: day_vlm,
    })
}

#[derive(Clone)]
pub struct PositioningClient {
    http: reqwest::Client,
}

impl PositioningClient {
    pub fn new() -> Result<Self, FetchError> {
        let http = reqwest::Client::builder()
            .user_agent("curl/8.5.0")
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| FetchError::Transport(e.to_string()))?;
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
            return Err(FetchError::Transport(format!("HTTP {}", status.as_u16())));
        }
        Ok(text)
    }

    pub async fn fetch(&self, ts_ms: i64) -> PositioningSnapshot {
        let (oi_res, prem_res, ls_glob_res, ls_top_res, taker_res, hl_res) = tokio::join!(
            self.get_text("https://fapi.binance.com/fapi/v1/openInterest?symbol=BTCUSDT"),
            self.get_text("https://fapi.binance.com/fapi/v1/premiumIndex?symbol=BTCUSDT"),
            self.get_text("https://fapi.binance.com/futures/data/globalLongShortAccountRatio?symbol=BTCUSDT&period=5m&limit=1"),
            self.get_text("https://fapi.binance.com/futures/data/topLongShortPositionRatio?symbol=BTCUSDT&period=5m&limit=1"),
            self.get_text("https://fapi.binance.com/futures/data/takerlongshortRatio?symbol=BTCUSDT&period=5m&limit=1"),
            self.fetch_hl_raw(),
        );

        let mut errors = BTreeMap::new();

        let binance_oi_btc = match oi_res.and_then(|b| parse_binance_oi(&b)) {
            Ok(v) => Some(v),
            Err(e) => {
                errors.insert("binance_oi".into(), e.to_string());
                None
            }
        };

        let prem = match prem_res.and_then(|b| parse_binance_premium(&b)) {
            Ok(p) => Some(p),
            Err(e) => {
                errors.insert("binance_premium".into(), e.to_string());
                None
            }
        };

        let binance_oi_usd = match (binance_oi_btc, prem) {
            (Some(oi), Some(p)) => Some(oi * p.mark_price),
            _ => None,
        };

        let (binance_ls_account_ratio, binance_long_account_pct) =
            match ls_glob_res.and_then(|b| parse_binance_ls_ratio(&b)) {
                Ok((r, pct)) => (Some(r), pct),
                Err(e) => {
                    errors.insert("binance_ls_global".into(), e.to_string());
                    (None, None)
                }
            };

        let binance_top_pos_ratio = match ls_top_res.and_then(|b| parse_binance_ls_ratio(&b)) {
            Ok((r, _)) => Some(r),
            Err(e) => {
                errors.insert("binance_ls_top".into(), e.to_string());
                None
            }
        };

        let binance_taker_buy_sell_ratio =
            match taker_res.and_then(|b| parse_binance_taker_ratio(&b)) {
                Ok(r) => Some(r),
                Err(e) => {
                    errors.insert("binance_taker".into(), e.to_string());
                    None
                }
            };

        let hl = match hl_res.and_then(|b| parse_hyperliquid_btc_ctx(&b)) {
            Ok(c) => Some(c),
            Err(e) => {
                errors.insert("hyperliquid_ctx".into(), e.to_string());
                None
            }
        };

        PositioningSnapshot {
            ts_ms,
            binance_oi_btc,
            binance_oi_usd,
            binance_mark_price: prem.map(|p| p.mark_price),
            binance_index_price: prem.map(|p| p.index_price),
            binance_funding_rate: prem.map(|p| p.last_funding_rate),
            binance_next_funding_ms: prem.map(|p| p.next_funding_time),
            binance_ls_account_ratio,
            binance_long_account_pct,
            binance_top_pos_ratio,
            binance_taker_buy_sell_ratio,
            hyperliquid_oi_btc: hl.map(|h| h.oi_btc),
            hyperliquid_oi_usd: hl.map(|h| h.oi_usd),
            hyperliquid_funding_1h: hl.map(|h| h.funding_1h),
            hyperliquid_day_volume_usd: hl.map(|h| h.day_volume_usd),
            errors,
        }
    }

    async fn fetch_hl_raw(&self) -> Result<String, FetchError> {
        let resp = self
            .http
            .post("https://api.hyperliquid.xyz/info")
            .json(&serde_json::json!({"type": "metaAndAssetCtxs"}))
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
}

#[cfg(test)]
mod tests {
    use super::*;

    const OI_SAMPLE: &str = r#"{"symbol":"BTCUSDT","openInterest":"118353.389","time":1796484227815}"#;
    const PREM_SAMPLE: &str = r#"{"symbol":"BTCUSDT","markPrice":"42870.04353823","indexPrice":"42892.21043478","lastFundingRate":"0.00008613","nextFundingTime":1796486400000,"time":1796484230002}"#;
    const LS_SAMPLE: &str = r#"[{"symbol":"BTCUSDT","longAccount":"0.7514","longShortRatio":"3.0225","shortAccount":"0.2486","timestamp":1796484000000}]"#;
    const TAKER_SAMPLE: &str = r#"[{"buySellRatio":"1.2984","sellVol":"1882.8490","buyVol":"2444.6940","timestamp":1796483700000}]"#;
    const HL_META_SAMPLE: &str = r#"[{"universe":[{"name":"ETH","szDecimals":4},{"name":"BTC","szDecimals":5}]},[{"funding":"0.00001","openInterest":"100","markPx":"2000","dayNtlVlm":"5000000"},{"funding":"0.0000125","openInterest":"48900.23878","markPx":"42597.0","dayNtlVlm":"14693159477.24"}]]"#;

    #[test]
    fn parses_binance_oi_and_premium_from_live_samples() {
        let oi = parse_binance_oi(OI_SAMPLE).expect("oi");
        assert!((oi - 118_353.389).abs() < 1e-6);

        let prem = parse_binance_premium(PREM_SAMPLE).expect("prem");
        assert!((prem.mark_price - 42_870.04353823).abs() < 1e-6);
        assert!((prem.index_price - 42_892.21043478).abs() < 1e-6);
        assert!((prem.last_funding_rate - 0.00008613).abs() < 1e-10);
        assert_eq!(prem.next_funding_time, 1_796_486_400_000);
    }

    #[test]
    fn parses_ls_and_taker_ratios() {
        let (ratio, long_pct) = parse_binance_ls_ratio(LS_SAMPLE).expect("ls");
        assert!((ratio - 3.0225).abs() < 1e-6);
        assert!((long_pct.expect("pct") - 75.14).abs() < 1e-4);

        let taker = parse_binance_taker_ratio(TAKER_SAMPLE).expect("taker");
        assert!((taker - 1.2984).abs() < 1e-6);
    }

    #[test]
    fn hyperliquid_finds_btc_even_when_not_index_zero() {
        // Sampel sengaja menempatkan ETH di indeks 0 dan BTC di indeks 1.
        let ctx = parse_hyperliquid_btc_ctx(HL_META_SAMPLE).expect("hl");
        assert!((ctx.oi_btc - 48_900.23878).abs() < 1e-5);
        assert!((ctx.oi_usd - 48_900.23878 * 42_597.0).abs() < 1.0);
        assert!((ctx.funding_1h - 0.0000125).abs() < 1e-10);
        assert!((ctx.day_volume_usd - 14_693_159_477.24).abs() < 1.0);
    }

    #[test]
    fn rejects_invalid_or_empty_positioning_payloads() {
        assert!(parse_binance_oi(r#"{"openInterest":"NaN"}"#).is_err());
        assert!(parse_binance_ls_ratio("[]").is_err());
        assert!(parse_binance_taker_ratio("[]").is_err());
        assert!(parse_hyperliquid_btc_ctx(r#"[{"universe":[]},[]]"#).is_err());
    }
}
