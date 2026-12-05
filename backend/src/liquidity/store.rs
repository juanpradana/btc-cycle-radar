//! Penyimpanan & pembacaan data likuiditas di SQLite.
//!
//! Semua penulisan memakai `INSERT ... ON CONFLICT` agar idempoten: polling yang
//! tumpang tindih tidak menghasilkan duplikat, dan WebSocket + REST yang melaporkan
//! likuidasi yang sama tidak menggandakan angka.
//!
//! # Retensi
//!
//! `prune` dipanggil setelah setiap putaran tulis. Retention default 24 jam untuk
//! sel heatmap (720 putaran × ~120 sel ≈ 86k baris) — cukup untuk melihat pola
//! harian tanpa membuat SQLite membengkak. Peristiwa likuidasi disimpan lebih lama
//! (default 7 hari) karena volumenya kecil dan berguna untuk analisis.

use anyhow::{Context, Result};
use sqlx::{QueryBuilder, Row, Sqlite, SqlitePool};

use super::positioning::PositioningSnapshot;
use super::{summarize_side, Liquidation, MergedCell, Side, SideSummary, VenueHeat};

/// Retensi default sel heatmap (jam).
pub const DEFAULT_HEATMAP_RETENTION_HOURS: i64 = 24;

/// Retensi default peristiwa likuidasi (jam).
pub const DEFAULT_LIQUIDATION_RETENTION_HOURS: i64 = 24 * 7;

/// Simpan satu putaran heatmap beserta sel-selnya secara atomik.
pub async fn insert_snapshot(
    pool: &SqlitePool,
    ts_ms: i64,
    bucket_usd: f64,
    range_pct: f64,
    mid_price: Option<f64>,
    venue_heats: &[VenueHeat],
    merged: &[MergedCell],
) -> Result<()> {
    let total_bid: f64 = merged.iter().map(|c| c.bid_notional_usd).sum();
    let total_ask: f64 = merged.iter().map(|c| c.ask_notional_usd).sum();

    let mut tx = pool.begin().await.context("mulai transaksi heatmap")?;

    sqlx::query(
        "INSERT INTO liquidity_snapshots
             (ts_ms, bucket_usd, range_pct, mid_price, venue_count, total_bid_usd, total_ask_usd)
         VALUES (?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(ts_ms) DO UPDATE SET
             bucket_usd    = excluded.bucket_usd,
             range_pct     = excluded.range_pct,
             mid_price     = excluded.mid_price,
             venue_count   = excluded.venue_count,
             total_bid_usd = excluded.total_bid_usd,
             total_ask_usd = excluded.total_ask_usd",
    )
    .bind(ts_ms)
    .bind(bucket_usd)
    .bind(range_pct)
    .bind(mid_price)
    .bind(venue_heats.len() as i64)
    .bind(total_bid)
    .bind(total_ask)
    .execute(&mut *tx)
    .await
    .context("insert liquidity_snapshots")?;

    // Gabungan lintas bursa: venue 'all'.
    for cell in merged {
        for (side, notional) in [
            ("bid", cell.bid_notional_usd),
            ("ask", cell.ask_notional_usd),
        ] {
            if notional <= 0.0 {
                continue;
            }
            sqlx::query(
                "INSERT INTO liquidity_cells (ts_ms, price_bucket, side, venue, notional_usd)
                 VALUES (?, ?, ?, 'all', ?)
                 ON CONFLICT(ts_ms, price_bucket, side, venue)
                 DO UPDATE SET notional_usd = excluded.notional_usd",
            )
            .bind(ts_ms)
            .bind(cell.price_bucket)
            .bind(side)
            .bind(notional)
            .execute(&mut *tx)
            .await
            .context("insert liquidity_cells (all)")?;
        }
    }

    // Kontribusi per bursa.
    for vh in venue_heats {
        sqlx::query(
            "INSERT INTO liquidity_venue_totals (ts_ms, venue, mid_price, total_notional_usd)
             VALUES (?, ?, ?, ?)
             ON CONFLICT(ts_ms, venue) DO UPDATE SET
                 mid_price          = excluded.mid_price,
                 total_notional_usd = excluded.total_notional_usd",
        )
        .bind(ts_ms)
        .bind(vh.venue.as_str())
        .bind(vh.mid_price)
        .bind(vh.total_notional_usd)
        .execute(&mut *tx)
        .await
        .context("insert liquidity_venue_totals")?;

        for cell in &vh.cells {
            sqlx::query(
                "INSERT INTO liquidity_cells (ts_ms, price_bucket, side, venue, notional_usd)
                 VALUES (?, ?, ?, ?, ?)
                 ON CONFLICT(ts_ms, price_bucket, side, venue)
                 DO UPDATE SET notional_usd = excluded.notional_usd",
            )
            .bind(ts_ms)
            .bind(cell.price_bucket)
            .bind(cell.side.as_str())
            .bind(vh.venue.as_str())
            .bind(cell.notional_usd)
            .execute(&mut *tx)
            .await
            .context("insert liquidity_cells (venue)")?;
        }
    }

    tx.commit().await.context("commit transaksi heatmap")?;
    Ok(())
}

/// Simpan peristiwa likuidasi (idempoten).
pub async fn insert_liquidations(pool: &SqlitePool, liqs: &[Liquidation]) -> Result<()> {
    if liqs.is_empty() {
        return Ok(());
    }
    let mut tx = pool.begin().await.context("mulai transaksi likuidasi")?;
    for l in liqs {
        if !l.price.is_finite() || !l.size_btc.is_finite() || l.price <= 0.0 || l.size_btc <= 0.0 {
            continue;
        }
        sqlx::query(
            "INSERT INTO liquidation_events
                 (venue, ts_ms, price, size_btc, liquidated_side, notional_usd)
             VALUES (?, ?, ?, ?, ?, ?)
             ON CONFLICT(venue, ts_ms, price, size_btc) DO NOTHING",
        )
        .bind(&l.venue)
        .bind(l.ts_ms)
        .bind(l.price)
        .bind(l.size_btc)
        .bind(l.liquidated_side.as_str())
        .bind(l.notional_usd())
        .execute(&mut *tx)
        .await
        .context("insert liquidation_events")?;
    }
    tx.commit().await.context("commit transaksi likuidasi")?;
    Ok(())
}

/// Simpan snapshot posisi futures.
pub async fn insert_positioning(pool: &SqlitePool, snap: &PositioningSnapshot) -> Result<()> {
    let errors_json = if snap.errors.is_empty() {
        None
    } else {
        Some(serde_json::to_string(&snap.errors).context("serialisasi errors positioning")?)
    };

    sqlx::query(
        "INSERT INTO positioning_snapshots (
             ts_ms, binance_oi_btc, binance_oi_usd, binance_mark_price, binance_index_price,
             binance_funding_rate, binance_next_funding_ms, binance_ls_account_ratio,
             binance_long_account_pct, binance_top_pos_ratio, binance_taker_buy_sell_ratio,
             hyperliquid_oi_btc, hyperliquid_oi_usd, hyperliquid_funding_1h,
             hyperliquid_day_volume_usd, error_count, errors_json
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(ts_ms) DO UPDATE SET
             binance_oi_btc               = excluded.binance_oi_btc,
             binance_oi_usd               = excluded.binance_oi_usd,
             binance_mark_price           = excluded.binance_mark_price,
             binance_index_price          = excluded.binance_index_price,
             binance_funding_rate         = excluded.binance_funding_rate,
             binance_next_funding_ms      = excluded.binance_next_funding_ms,
             binance_ls_account_ratio     = excluded.binance_ls_account_ratio,
             binance_long_account_pct     = excluded.binance_long_account_pct,
             binance_top_pos_ratio        = excluded.binance_top_pos_ratio,
             binance_taker_buy_sell_ratio = excluded.binance_taker_buy_sell_ratio,
             hyperliquid_oi_btc           = excluded.hyperliquid_oi_btc,
             hyperliquid_oi_usd           = excluded.hyperliquid_oi_usd,
             hyperliquid_funding_1h       = excluded.hyperliquid_funding_1h,
             hyperliquid_day_volume_usd   = excluded.hyperliquid_day_volume_usd,
             error_count                  = excluded.error_count,
             errors_json                  = excluded.errors_json",
    )
    .bind(snap.ts_ms)
    .bind(snap.binance_oi_btc)
    .bind(snap.binance_oi_usd)
    .bind(snap.binance_mark_price)
    .bind(snap.binance_index_price)
    .bind(snap.binance_funding_rate)
    .bind(snap.binance_next_funding_ms)
    .bind(snap.binance_ls_account_ratio)
    .bind(snap.binance_long_account_pct)
    .bind(snap.binance_top_pos_ratio)
    .bind(snap.binance_taker_buy_sell_ratio)
    .bind(snap.hyperliquid_oi_btc)
    .bind(snap.hyperliquid_oi_usd)
    .bind(snap.hyperliquid_funding_1h)
    .bind(snap.hyperliquid_day_volume_usd)
    .bind(snap.errors.len() as i64)
    .bind(errors_json)
    .execute(pool)
    .await
    .context("insert positioning_snapshots")?;

    Ok(())
}

/// Catat status sehat/gagal sebuah venue.
pub async fn record_venue_status(
    pool: &SqlitePool,
    venue: &str,
    ok: bool,
    error: Option<&str>,
    now_ms: i64,
) -> Result<()> {
    let sql = if ok {
        "INSERT INTO liquidity_venue_status (venue, last_ok_ms, last_error, last_error_ms)
         VALUES (?, ?, NULL, NULL)
         ON CONFLICT(venue) DO UPDATE SET
             last_ok_ms    = excluded.last_ok_ms,
             last_error    = NULL,
             last_error_ms = NULL,
             updated_at    = strftime('%Y-%m-%dT%H:%M:%SZ','now')"
    } else {
        "INSERT INTO liquidity_venue_status (venue, last_ok_ms, last_error, last_error_ms)
         VALUES (?, NULL, ?, ?)
         ON CONFLICT(venue) DO UPDATE SET
             last_error    = excluded.last_error,
             last_error_ms = excluded.last_error_ms,
             updated_at    = strftime('%Y-%m-%dT%H:%M:%SZ','now')"
    };

    let mut q = sqlx::query(sql).bind(venue);
    if ok {
        q = q.bind(now_ms);
    } else {
        q = q.bind(error.unwrap_or("unknown error")).bind(now_ms);
    }
    q.execute(pool).await.context("record_venue_status")?;
    Ok(())
}

/// Hapus data lebih lama dari retensi.
///
/// Mengembalikan jumlah baris yang dihapus agar bisa dicatat di log; kegagalan prune
/// tidak boleh menggagalkan putaran penulisan, jadi pemanggil hanya memberi peringatan.
pub async fn prune(
    pool: &SqlitePool,
    now_ms: i64,
    heatmap_retention_hours: i64,
    liquidation_retention_hours: i64,
) -> Result<(u64, u64)> {
    let heatmap_cutoff = now_ms - heatmap_retention_hours.max(1) * 3_600_000;
    let liq_cutoff = now_ms - liquidation_retention_hours.max(1) * 3_600_000;

    // Hapus snapshot dulu (cascade menghapus cells & venue_totals).
    let snap = sqlx::query("DELETE FROM liquidity_snapshots WHERE ts_ms < ?")
        .bind(heatmap_cutoff)
        .execute(pool)
        .await
        .context("prune liquidity_snapshots")?;

    // Jaring pengaman: bila foreign_keys dinonaktifkan di suatu koneksi, hapus manual.
    sqlx::query("DELETE FROM liquidity_cells WHERE ts_ms < ?")
        .bind(heatmap_cutoff)
        .execute(pool)
        .await
        .context("prune liquidity_cells")?;
    sqlx::query("DELETE FROM liquidity_venue_totals WHERE ts_ms < ?")
        .bind(heatmap_cutoff)
        .execute(pool)
        .await
        .context("prune liquidity_venue_totals")?;

    let liq = sqlx::query("DELETE FROM liquidation_events WHERE ts_ms < ?")
        .bind(liq_cutoff)
        .execute(pool)
        .await
        .context("prune liquidation_events")?;

    Ok((snap.rows_affected(), liq.rows_affected()))
}

/// Satu titik waktu pada matriks heatmap.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct HeatmapFrame {
    pub ts_ms: i64,
    pub mid_price: Option<f64>,
    pub cells: Vec<MergedCell>,
}

/// Baca deret heatmap gabungan dalam rentang waktu.
pub async fn load_heatmap(
    pool: &SqlitePool,
    since_ms: i64,
    bucket_usd: f64,
) -> Result<Vec<HeatmapFrame>> {
    let rows = sqlx::query(
        "SELECT ts_ms, mid_price FROM liquidity_snapshots
         WHERE ts_ms >= ? ORDER BY ts_ms ASC",
    )
    .bind(since_ms)
    .fetch_all(pool)
    .await
    .context("load liquidity_snapshots")?;

    if rows.is_empty() {
        return Ok(Vec::new());
    }

    let cells = sqlx::query(
        "SELECT ts_ms, price_bucket, side, notional_usd FROM liquidity_cells
         WHERE venue = 'all' AND ts_ms >= ?
         ORDER BY ts_ms ASC, price_bucket ASC",
    )
    .bind(since_ms)
    .fetch_all(pool)
    .await
    .context("load liquidity_cells")?;

    // Kelompokkan sel per timestamp. BTreeMap menjaga urutan waktu.
    let mut by_ts: std::collections::BTreeMap<i64, std::collections::BTreeMap<i64, (f64, f64)>> =
        std::collections::BTreeMap::new();
    for row in cells {
        let ts: i64 = row.get("ts_ms");
        let bucket: f64 = row.get("price_bucket");
        let side: String = row.get("side");
        let notional: f64 = row.get("notional_usd");
        let key = (bucket / bucket_usd).round() as i64;
        let slot = by_ts.entry(ts).or_default().entry(key).or_insert((0.0, 0.0));
        if side == "ask" {
            slot.1 += notional;
        } else {
            slot.0 += notional;
        }
    }

    let mut frames = Vec::with_capacity(rows.len());
    for row in rows {
        let ts: i64 = row.get("ts_ms");
        let mid_price: Option<f64> = row.get("mid_price");
        let cells = by_ts
            .remove(&ts)
            .map(|m| {
                m.into_iter()
                    .map(|(key, (bid, ask))| MergedCell {
                        price_bucket: key as f64 * bucket_usd,
                        bid_notional_usd: bid,
                        ask_notional_usd: ask,
                    })
                    .collect()
            })
            .unwrap_or_default();
        frames.push(HeatmapFrame {
            ts_ms: ts,
            mid_price,
            cells,
        });
    }

    Ok(frames)
}

/// Baca peristiwa likuidasi dalam rentang waktu.
pub async fn load_liquidations(
    pool: &SqlitePool,
    since_ms: i64,
    limit: i64,
) -> Result<Vec<Liquidation>> {
    let rows = sqlx::query(
        "SELECT venue, ts_ms, price, size_btc, liquidated_side FROM liquidation_events
         WHERE ts_ms >= ? ORDER BY ts_ms DESC LIMIT ?",
    )
    .bind(since_ms)
    .bind(limit.clamp(1, 5_000))
    .fetch_all(pool)
    .await
    .context("load liquidation_events")?;

    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let side_str: String = row.get("liquidated_side");
        let liquidated_side = match side_str.as_str() {
            "long" => super::LiquidatedSide::Long,
            "short" => super::LiquidatedSide::Short,
            _ => continue,
        };
        out.push(Liquidation {
            venue: row.get("venue"),
            price: row.get("price"),
            size_btc: row.get("size_btc"),
            liquidated_side,
            ts_ms: row.get("ts_ms"),
        });
    }
    Ok(out)
}

/// Baca snapshot posisi terbaru.
pub async fn load_latest_positioning(pool: &SqlitePool) -> Result<Option<PositioningSnapshot>> {
    let row = sqlx::query(
        "SELECT * FROM positioning_snapshots ORDER BY ts_ms DESC LIMIT 1",
    )
    .fetch_optional(pool)
    .await
    .context("load positioning_snapshots")?;

    let Some(row) = row else { return Ok(None) };

    let errors_json: Option<String> = row.get("errors_json");
    let errors = errors_json
        .and_then(|j| serde_json::from_str(&j).ok())
        .unwrap_or_default();

    Ok(Some(PositioningSnapshot {
        ts_ms: row.get("ts_ms"),
        binance_oi_btc: row.get("binance_oi_btc"),
        binance_oi_usd: row.get("binance_oi_usd"),
        binance_mark_price: row.get("binance_mark_price"),
        binance_index_price: row.get("binance_index_price"),
        binance_funding_rate: row.get("binance_funding_rate"),
        binance_next_funding_ms: row.get("binance_next_funding_ms"),
        binance_ls_account_ratio: row.get("binance_ls_account_ratio"),
        binance_long_account_pct: row.get("binance_long_account_pct"),
        binance_top_pos_ratio: row.get("binance_top_pos_ratio"),
        binance_taker_buy_sell_ratio: row.get("binance_taker_buy_sell_ratio"),
        hyperliquid_oi_btc: row.get("hyperliquid_oi_btc"),
        hyperliquid_oi_usd: row.get("hyperliquid_oi_usd"),
        hyperliquid_funding_1h: row.get("hyperliquid_funding_1h"),
        hyperliquid_day_volume_usd: row.get("hyperliquid_day_volume_usd"),
        errors,
    }))
}

/// Status kesehatan per bursa untuk ditampilkan di UI.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct VenueStatus {
    pub venue: String,
    pub last_ok_ms: Option<i64>,
    pub last_error: Option<String>,
    pub last_error_ms: Option<i64>,
}

pub async fn load_venue_status(pool: &SqlitePool) -> Result<Vec<VenueStatus>> {
    let rows = sqlx::query(
        "SELECT venue, last_ok_ms, last_error, last_error_ms
         FROM liquidity_venue_status ORDER BY venue ASC",
    )
    .fetch_all(pool)
    .await
    .context("load liquidity_venue_status")?;

    Ok(rows
        .into_iter()
        .map(|row| VenueStatus {
            venue: row.get("venue"),
            last_ok_ms: row.get("last_ok_ms"),
            last_error: row.get("last_error"),
            last_error_ms: row.get("last_error_ms"),
        })
        .collect())
}

/// Pilih indeks merata hingga `max_cols`, selalu mempertahankan indeks terakhir
/// agar snapshot paling baru tidak pernah terpotong.
pub fn downsample_indices(len: usize, max_cols: usize) -> Vec<usize> {
    if len == 0 || max_cols == 0 {
        return Vec::new();
    }
    if len <= max_cols {
        return (0..len).collect();
    }
    if max_cols == 1 {
        return vec![len - 1];
    }
    let mut idx = Vec::with_capacity(max_cols);
    let last = len - 1;
    for k in 0..max_cols {
        let pos = k * last / (max_cols - 1);
        if idx.last().copied() != Some(pos) {
            idx.push(pos);
        }
    }
    if idx.last().copied() != Some(last) {
        idx.push(last);
    }
    idx
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct VenueTotal {
    pub venue: String,
    pub mid_price: f64,
    pub total_notional_usd: f64,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct CompactFrame {
    pub ts_ms: i64,
    pub mid_price: Option<f64>,
    /// `[price_bucket, bid_usd, ask_usd]` — format kompak agar payload ringan di 6h/24h.
    pub cells: Vec<[f64; 3]>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct HeatmapSeries {
    pub venue: String,
    pub bucket_usd: f64,
    pub range_pct: f64,
    pub latest_ts_ms: Option<i64>,
    pub latest_mid_price: Option<f64>,
    pub raw_snapshot_count: usize,
    pub bid_summary: SideSummary,
    pub ask_summary: SideSummary,
    pub venue_totals: Vec<VenueTotal>,
    pub frames: Vec<CompactFrame>,
}

/// Baca deret heatmap ter-downsample (maks `max_cols` kolom) untuk `venue` (`all` atau nama bursa).
pub async fn load_heatmap_series(
    pool: &SqlitePool,
    since_ms: i64,
    venue: &str,
    max_cols: usize,
) -> Result<HeatmapSeries> {
    let snap_rows = sqlx::query(
        "SELECT ts_ms, mid_price, bucket_usd, range_pct
         FROM liquidity_snapshots
         WHERE ts_ms >= ?
         ORDER BY ts_ms ASC",
    )
    .bind(since_ms)
    .fetch_all(pool)
    .await
    .context("load liquidity_snapshots series")?;

    let empty_side = SideSummary {
        total_notional_usd: 0.0,
        bucket_count: 0,
        wall_price_bucket: None,
        wall_notional_usd: 0.0,
    };

    if snap_rows.is_empty() {
        return Ok(HeatmapSeries {
            venue: venue.to_string(),
            bucket_usd: super::DEFAULT_BUCKET_USD,
            range_pct: super::DEFAULT_RANGE_PCT,
            latest_ts_ms: None,
            latest_mid_price: None,
            raw_snapshot_count: 0,
            bid_summary: empty_side,
            ask_summary: empty_side,
            venue_totals: Vec::new(),
            frames: Vec::new(),
        });
    }

    let raw_snapshot_count = snap_rows.len();
    let indices = downsample_indices(raw_snapshot_count, max_cols.clamp(1, 360));
    let last_row = &snap_rows[raw_snapshot_count - 1];
    let latest_ts_ms: i64 = last_row.get("ts_ms");
    let latest_mid_price: Option<f64> = last_row.get("mid_price");
    let bucket_usd: f64 = last_row.get("bucket_usd");
    let range_pct: f64 = last_row.get("range_pct");

    let selected_snaps: Vec<(i64, Option<f64>, f64)> = indices
        .iter()
        .map(|&i| {
            let r = &snap_rows[i];
            (r.get("ts_ms"), r.get("mid_price"), r.get("bucket_usd"))
        })
        .collect();

    // Query sel HANYA untuk timestamp terpilih memakai QueryBuilder (parameterized, aman).
    let mut qb: QueryBuilder<'_, Sqlite> = QueryBuilder::new(
        "SELECT ts_ms, price_bucket, side, notional_usd FROM liquidity_cells WHERE venue = ",
    );
    qb.push_bind(venue);
    qb.push(" AND ts_ms IN (");
    let mut sep = qb.separated(", ");
    for (ts, _, _) in &selected_snaps {
        sep.push_bind(*ts);
    }
    sep.push_unseparated(") ORDER BY ts_ms ASC, price_bucket ASC");

    let cell_rows = qb
        .build()
        .fetch_all(pool)
        .await
        .context("load selected liquidity_cells")?;

    let mut by_ts: std::collections::BTreeMap<i64, std::collections::BTreeMap<i64, (f64, f64)>> =
        std::collections::BTreeMap::new();
    for row in cell_rows {
        let ts: i64 = row.get("ts_ms");
        let bucket: f64 = row.get("price_bucket");
        let side: String = row.get("side");
        let notional: f64 = row.get("notional_usd");
        let step = bucket_usd.max(1.0);
        let key = (bucket / step).round() as i64;
        let slot = by_ts.entry(ts).or_default().entry(key).or_insert((0.0, 0.0));
        if side == "ask" {
            slot.1 += notional;
        } else {
            slot.0 += notional;
        }
    }

    let mut frames = Vec::with_capacity(selected_snaps.len());
    let mut latest_merged: Vec<MergedCell> = Vec::new();
    for (ts, mid_price, frame_bucket) in &selected_snaps {
        let step = frame_bucket.max(1.0);
        let map = by_ts.remove(ts).unwrap_or_default();
        let mut compact = Vec::with_capacity(map.len());
        if *ts == latest_ts_ms {
            latest_merged.reserve(map.len());
        }
        for (key, (bid, ask)) in map {
            let pb = key as f64 * step;
            compact.push([pb, bid, ask]);
            if *ts == latest_ts_ms {
                latest_merged.push(MergedCell {
                    price_bucket: pb,
                    bid_notional_usd: bid,
                    ask_notional_usd: ask,
                });
            }
        }
        frames.push(CompactFrame {
            ts_ms: *ts,
            mid_price: *mid_price,
            cells: compact,
        });
    }

    let bid_summary = summarize_side(&latest_merged, Side::Bid);
    let ask_summary = summarize_side(&latest_merged, Side::Ask);

    let vt_rows = sqlx::query(
        "SELECT venue, mid_price, total_notional_usd
         FROM liquidity_venue_totals
         WHERE ts_ms = ?
         ORDER BY total_notional_usd DESC",
    )
    .bind(latest_ts_ms)
    .fetch_all(pool)
    .await
    .context("load latest liquidity_venue_totals")?;

    let venue_totals = vt_rows
        .into_iter()
        .map(|r| VenueTotal {
            venue: r.get("venue"),
            mid_price: r.get("mid_price"),
            total_notional_usd: r.get("total_notional_usd"),
        })
        .collect();

    Ok(HeatmapSeries {
        venue: venue.to_string(),
        bucket_usd,
        range_pct,
        latest_ts_ms: Some(latest_ts_ms),
        latest_mid_price,
        raw_snapshot_count,
        bid_summary,
        ask_summary,
        venue_totals,
        frames,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn downsample_indices_keeps_all_when_under_limit() {
        assert_eq!(downsample_indices(5, 10), vec![0, 1, 2, 3, 4]);
        assert_eq!(downsample_indices(0, 10), Vec::<usize>::new());
    }

    #[test]
    fn downsample_indices_always_includes_first_and_latest() {
        let idx = downsample_indices(100, 10);
        assert_eq!(idx.first().copied(), Some(0));
        assert_eq!(idx.last().copied(), Some(99), "frame terbaru wajib ikut");
        assert_eq!(idx.len(), 10);
        // Pastikan monotonik menaik tanpa duplikat.
        for w in idx.windows(2) {
            assert!(w[1] > w[0]);
        }
    }
}
