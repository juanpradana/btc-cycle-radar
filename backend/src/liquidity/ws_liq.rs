//! Stream likuidasi realtime via WebSocket Binance USD-M Futures.
//!
//! Menggunakan stream `wss://fstream.binance.com/ws/btcusdt@forceOrder`:
//! bursa mengirim satu event setiap kali order likuidasi terjadi pada `BTCUSDT`
//! (maksimal 1 snapshot/detik saat likuidasi terjadi; hening saat tidak ada likuidasi).
//!
//! # Batas yang harus diakui, bukan disembunyikan
//!
//! Dokumentasi Binance menyatakan stream ini mempublikasikan **hanya satu order
//! terbesar per simbol per 1000 ms** — bukan setiap order. Saat pasar kacau (persis
//! ketika likuidasi paling banyak), angka yang terlihat adalah **lantai**, bukan total.
//! Karena itu UI tidak menyebut panel ini "total likuidasi", melainkan
//! "likuidasi tereksekusi (teramati)" dengan disclaimer eksplisit. Menyajikan angka
//! ini seolah lengkap akan melanggar aturan anti-data-palsu proyek.
//!
//! Data **tidak** pernah dikarang saat stream hening atau terputus: konektor hanya
//! melakukan reconnect dengan backoff eksponensial (2s → 60s), sedangkan peristiwa
//! historis tetap dibaca dari SQLite (`liquidation_events`, termasuk dari OKX REST).

use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use sqlx::SqlitePool;
use tokio::sync::watch;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use super::{LiquidatedSide, Liquidation};

pub const BINANCE_FORCE_ORDER_WS: &str = "wss://fstream.binance.com/ws/btcusdt@forceOrder";

fn num(v: &Value) -> Option<f64> {
    let f = match v {
        Value::String(s) => s.parse::<f64>().ok()?,
        Value::Number(n) => n.as_f64()?,
        _ => return None,
    };
    if f.is_finite() { Some(f) } else { None }
}

fn parse_one_force_order(obj: &Value) -> Option<Liquidation> {
    if obj.get("e").and_then(|e| e.as_str()) != Some("forceOrder") {
        return None;
    }
    let o = obj.get("o")?;
    let symbol = o.get("s").and_then(|s| s.as_str())?;
    if !symbol.eq_ignore_ascii_case("BTCUSDT") {
        return None;
    }

    // Di Binance: S="SELL" berarti posisi LONG terlikuidasi (jual paksa);
    // S="BUY" berarti posisi SHORT terlikuidasi (beli paksa).
    let liquidated_side = match o.get("S").and_then(|s| s.as_str()) {
        Some("SELL") => LiquidatedSide::Long,
        Some("BUY") => LiquidatedSide::Short,
        _ => return None,
    };

    // Pakai average execution price `ap` jika > 0; fallback ke limit `p`.
    let ap = o.get("ap").and_then(num).filter(|x| *x > 0.0);
    let p = o.get("p").and_then(num).filter(|x| *x > 0.0);
    let price = ap.or(p)?;

    // Pakai filled accumulated qty `z` jika > 0; fallback ke original `q`.
    let z = o.get("z").and_then(num).filter(|x| *x > 0.0);
    let q = o.get("q").and_then(num).filter(|x| *x > 0.0);
    let size_btc = z.or(q)?;

    let ts_ms = o
        .get("T")
        .and_then(|t| t.as_i64())
        .or_else(|| obj.get("E").and_then(|t| t.as_i64()))?;

    Some(Liquidation {
        venue: "binance_perp".into(),
        price,
        size_btc,
        liquidated_side,
        ts_ms,
    })
}

/// Parse pesan teks dari WebSocket Binance `forceOrder` (bisa berupa objek tunggal
/// pada `<symbol>@forceOrder` atau array pada `!forceOrder@arr`).
pub fn parse_binance_force_order(text: &str) -> Vec<Liquidation> {
    let Ok(v) = serde_json::from_str::<Value>(text) else {
        return Vec::new();
    };
    match &v {
        Value::Object(_) => parse_one_force_order(&v).into_iter().collect(),
        Value::Array(arr) => arr.iter().filter_map(parse_one_force_order).collect(),
        _ => Vec::new(),
    }
}

/// Loop latar belakang yang menjaga koneksi WebSocket likuidasi Binance dan
/// menyimpan tiap peristiwa BTCUSDT ke `liquidation_events`.
pub async fn run_binance_liq_stream(pool: SqlitePool, mut shutdown: watch::Receiver<bool>) {
    let mut backoff_secs = 2u64;

    loop {
        if *shutdown.borrow() {
            break;
        }

        match connect_async(BINANCE_FORCE_ORDER_WS).await {
            Ok((mut ws, _resp)) => {
                tracing::info!(url = BINANCE_FORCE_ORDER_WS, "binance forceOrder WS terhubung");
                backoff_secs = 2;
                let now_ms = chrono::Utc::now().timestamp_millis();
                let _ = super::store::record_venue_status(&pool, "binance_liq_ws", true, None, now_ms).await;

                loop {
                    tokio::select! {
                        changed = shutdown.changed() => {
                            if changed.is_err() || *shutdown.borrow() {
                                let _ = ws.close(None).await;
                                return;
                            }
                        }
                        msg = ws.next() => {
                            match msg {
                                Some(Ok(Message::Text(txt))) => {
                                    let liqs = parse_binance_force_order(&txt);
                                    if !liqs.is_empty() {
                                        if let Err(e) = super::store::insert_liquidations(&pool, &liqs).await {
                                            tracing::warn!(error = %e, "gagal simpan forceOrder ke SQLite");
                                        }
                                    }
                                    let now_ms = chrono::Utc::now().timestamp_millis();
                                    let _ = super::store::record_venue_status(&pool, "binance_liq_ws", true, None, now_ms).await;
                                }
                                Some(Ok(Message::Ping(payload))) => {
                                    let _ = ws.send(Message::Pong(payload)).await;
                                    let now_ms = chrono::Utc::now().timestamp_millis();
                                    let _ = super::store::record_venue_status(&pool, "binance_liq_ws", true, None, now_ms).await;
                                }
                                Some(Ok(Message::Close(_))) | None => {
                                    tracing::warn!("binance forceOrder WS ditutup server");
                                    let now_ms = chrono::Utc::now().timestamp_millis();
                                    let _ = super::store::record_venue_status(&pool, "binance_liq_ws", false, Some("WS ditutup server"), now_ms).await;
                                    break;
                                }
                                Some(Err(e)) => {
                                    tracing::warn!(error = %e, "binance forceOrder WS error");
                                    let now_ms = chrono::Utc::now().timestamp_millis();
                                    let _ = super::store::record_venue_status(&pool, "binance_liq_ws", false, Some(&e.to_string()), now_ms).await;
                                    break;
                                }
                                _ => {}
                            }
                        }
                    }
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, retry_s = backoff_secs, "gagal konek binance forceOrder WS");
                let now_ms = chrono::Utc::now().timestamp_millis();
                let _ = super::store::record_venue_status(&pool, "binance_liq_ws", false, Some(&e.to_string()), now_ms).await;
            }
        }

        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(backoff_secs)) => {}
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
        }
        backoff_secs = (backoff_secs * 2).min(60);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_single_btcusdt_sell_force_order_as_long_liquidation() {
        let msg = r#"{"e":"forceOrder","E":1568014460893,"o":{"s":"BTCUSDT","S":"SELL","o":"LIMIT","f":"IOC","q":"0.014","p":"9910","ap":"9920.5","X":"FILLED","l":"0.014","z":"0.014","T":1568014460893}}"#;
        let out = parse_binance_force_order(msg);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].venue, "binance_perp");
        assert_eq!(out[0].liquidated_side, LiquidatedSide::Long);
        assert!((out[0].price - 9920.5).abs() < 1e-6, "pakai ap jika > 0");
        assert!((out[0].size_btc - 0.014).abs() < 1e-9);
        assert_eq!(out[0].ts_ms, 1_568_014_460_893);
    }

    #[test]
    fn parses_buy_force_order_as_short_liquidation_with_fallbacks() {
        // ap="0" dan z="0" → fallback ke p dan q.
        let msg = r#"{"e":"forceOrder","E":1700000000000,"o":{"s":"BTCUSDT","S":"BUY","q":"0.25","p":"43100","ap":"0","z":"0","T":1700000000100}}"#;
        let out = parse_binance_force_order(msg);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].liquidated_side, LiquidatedSide::Short);
        assert!((out[0].price - 43_100.0).abs() < 1e-6);
        assert!((out[0].size_btc - 0.25).abs() < 1e-9);
    }

    #[test]
    fn filters_out_non_btcusdt_and_handles_array_payloads() {
        let msg = r#"[
            {"e":"forceOrder","E":1700000000000,"o":{"s":"ETHUSDT","S":"SELL","q":"5","p":"2200","ap":"2200","z":"5","T":1700000000001}},
            {"e":"forceOrder","E":1700000000000,"o":{"s":"BTCUSDT","S":"BUY","q":"0.5","p":"43000","ap":"43010","z":"0.5","T":1700000000002}}
        ]"#;
        let out = parse_binance_force_order(msg);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].liquidated_side, LiquidatedSide::Short);
    }

    #[test]
    fn ignores_malformed_or_non_force_order_frames() {
        assert!(parse_binance_force_order("not json").is_empty());
        assert!(parse_binance_force_order(r#"{"e":"trade"}"#).is_empty());
        assert!(parse_binance_force_order(r#"{"e":"forceOrder","o":{"s":"BTCUSDT","S":"SELL","q":"0","p":"43000"}}"#).is_empty());
    }
}
