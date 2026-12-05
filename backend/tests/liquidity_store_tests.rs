//! Integration test: penyimpanan & pembacaan liquidity heatmap di SQLite nyata.
//!
//! Fokus pengujian:
//! - Idempotensi tulis (polling yang tumpang tindih tidak menggandakan angka).
//! - Kebenaran pembacaan kembali (nilai tersimpan == nilai terbaca).
//! - Downsampling tidak pernah membuang frame terbaru.
//! - Prune benar-benar menghapus data lama beserta sel turunannya.
//! - Likuidasi dedupe saat REST dan WebSocket melaporkan peristiwa yang sama.

use btc_cycle_radar::liquidity::positioning::PositioningSnapshot;
use btc_cycle_radar::liquidity::store;
use btc_cycle_radar::liquidity::{
    BookLevel, LiquidatedSide, Liquidation, Venue, DEFAULT_BUCKET_USD, DEFAULT_RANGE_PCT,
};
use sqlx::SqlitePool;
use std::collections::BTreeMap;

async fn fresh_pool() -> SqlitePool {
    let pool = btc_cycle_radar::db::connect("sqlite::memory:")
        .await
        .expect("connect in-memory");
    pool
}

fn sample_heat(venue: Venue, mid: f64) -> btc_cycle_radar::liquidity::VenueHeat {
    let bids = vec![
        BookLevel { price: mid - 50.0, size_btc: 1.5 },
        BookLevel { price: mid - 150.0, size_btc: 4.0 },
    ];
    let asks = vec![
        BookLevel { price: mid + 50.0, size_btc: 1.0 },
        BookLevel { price: mid + 150.0, size_btc: 2.5 },
    ];
    btc_cycle_radar::liquidity::venue_heat(
        venue,
        &bids,
        &asks,
        DEFAULT_BUCKET_USD,
        DEFAULT_RANGE_PCT,
    )
    .expect("venue heat valid")
}

#[tokio::test]
async fn schema_0005_creates_all_liquidity_tables() {
    let pool = fresh_pool().await;
    for table in [
        "liquidity_snapshots",
        "liquidity_cells",
        "liquidity_venue_totals",
        "liquidation_events",
        "positioning_snapshots",
        "liquidity_venue_status",
    ] {
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name = ?")
                .bind(table)
                .fetch_one(&pool)
                .await
                .expect("query sqlite_master");
        assert_eq!(count, 1, "tabel {table} harus dibuat oleh migration 0005");
    }

    let version = btc_cycle_radar::db::get_meta(&pool, "schema_version")
        .await
        .expect("meta")
        .expect("schema_version ada");
    assert_eq!(version, "0005");
}

#[tokio::test]
async fn snapshot_roundtrip_preserves_notional_values() {
    let pool = fresh_pool().await;
    let mid = 43_000.0;
    let heat = sample_heat(Venue::BinanceSpot, mid);
    let expected_total = heat.total_notional_usd;
    let merged = btc_cycle_radar::liquidity::merge_venues(&[heat.clone()], DEFAULT_BUCKET_USD);

    store::insert_snapshot(
        &pool,
        1_700_000_000_000,
        DEFAULT_BUCKET_USD,
        DEFAULT_RANGE_PCT,
        Some(mid),
        &[heat],
        &merged,
    )
    .await
    .expect("insert snapshot");

    let series = store::load_heatmap_series(&pool, 0, "all", 180)
        .await
        .expect("load series");

    assert_eq!(series.frames.len(), 1);
    assert_eq!(series.raw_snapshot_count, 1);
    assert_eq!(series.latest_mid_price, Some(mid));

    let total_bid: f64 = series.frames[0].cells.iter().map(|c| c[1]).sum();
    let total_ask: f64 = series.frames[0].cells.iter().map(|c| c[2]).sum();
    assert!(
        (total_bid + total_ask - expected_total).abs() < 1.0,
        "total terbaca {:.2} harus sama dengan tersimpan {:.2}",
        total_bid + total_ask,
        expected_total
    );

    // Ringkasan tembok harus menunjuk bucket dengan nosional terbesar.
    assert!(series.bid_summary.wall_price_bucket.is_some());
    assert!(series.ask_summary.wall_price_bucket.is_some());
    assert!(series.bid_summary.wall_notional_usd > 0.0);
}

#[tokio::test]
async fn insert_snapshot_is_idempotent_for_same_timestamp() {
    let pool = fresh_pool().await;
    let heat = sample_heat(Venue::Kraken, 43_000.0);
    let merged = btc_cycle_radar::liquidity::merge_venues(&[heat.clone()], DEFAULT_BUCKET_USD);

    for _ in 0..3 {
        store::insert_snapshot(
            &pool,
            1_700_000_000_000,
            DEFAULT_BUCKET_USD,
            DEFAULT_RANGE_PCT,
            Some(43_000.0),
            &[heat.clone()],
            &merged,
        )
        .await
        .expect("insert snapshot");
    }

    let snapshots: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM liquidity_snapshots")
        .fetch_one(&pool)
        .await
        .expect("count snapshots");
    assert_eq!(snapshots, 1, "timestamp sama tidak boleh menghasilkan baris ganda");

    let cells: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM liquidity_cells WHERE venue = 'all'")
        .fetch_one(&pool)
        .await
        .expect("count cells");
    // 2 bucket bid + 2 bucket ask = 4 sel gabungan.
    assert_eq!(cells, 4, "sel tidak boleh terduplikasi");
}

#[tokio::test]
async fn heatmap_series_keeps_latest_frame_when_downsampled() {
    let pool = fresh_pool().await;
    let heat = sample_heat(Venue::BinanceSpot, 43_000.0);
    let merged = btc_cycle_radar::liquidity::merge_venues(&[heat.clone()], DEFAULT_BUCKET_USD);

    // 50 snapshot, minta hanya 10 kolom.
    for i in 0..50i64 {
        let ts = 1_700_000_000_000 + i * 30_000;
        let mid = 43_000.0 + (i as f64);
        let h = sample_heat(Venue::BinanceSpot, mid);
        let m = btc_cycle_radar::liquidity::merge_venues(&[h.clone()], DEFAULT_BUCKET_USD);
        store::insert_snapshot(
            &pool,
            ts,
            DEFAULT_BUCKET_USD,
            DEFAULT_RANGE_PCT,
            Some(mid),
            &[h],
            &m,
        )
        .await
        .expect("insert");
    }
    let _ = merged;

    let series = store::load_heatmap_series(&pool, 0, "all", 10)
        .await
        .expect("load series");

    assert_eq!(series.raw_snapshot_count, 50);
    assert_eq!(series.frames.len(), 10, "harus di-downsample ke 10 kolom");
    let latest_expected = 1_700_000_000_000 + 49 * 30_000;
    assert_eq!(
        series.latest_ts_ms,
        Some(latest_expected),
        "frame terbaru wajib dipertahankan"
    );
    assert_eq!(
        series.frames.last().map(|f| f.ts_ms),
        Some(latest_expected),
        "kolom terakhir harus snapshot paling baru"
    );
    // Snapshot terbaru punya mid 43.000 + 49.
    assert!((series.latest_mid_price.expect("mid") - 43_049.0).abs() < 1e-6);
}

#[tokio::test]
async fn venue_filter_only_returns_that_venue_cells() {
    let pool = fresh_pool().await;
    let binance = sample_heat(Venue::BinanceSpot, 43_000.0);
    let kraken = sample_heat(Venue::Kraken, 43_000.0);
    let merged =
        btc_cycle_radar::liquidity::merge_venues(&[binance.clone(), kraken.clone()], DEFAULT_BUCKET_USD);

    store::insert_snapshot(
        &pool,
        1_700_000_000_000,
        DEFAULT_BUCKET_USD,
        DEFAULT_RANGE_PCT,
        Some(43_000.0),
        &[binance.clone(), kraken.clone()],
        &merged,
    )
    .await
    .expect("insert");

    let all = store::load_heatmap_series(&pool, 0, "all", 180).await.expect("all");
    let only_kraken = store::load_heatmap_series(&pool, 0, "kraken", 180)
        .await
        .expect("kraken");

    let sum_all: f64 = all.frames[0].cells.iter().map(|c| c[1] + c[2]).sum();
    let sum_kraken: f64 = only_kraken.frames[0].cells.iter().map(|c| c[1] + c[2]).sum();
    let sum_binance: f64 = binance.cells.iter().map(|c| c.notional_usd).sum();

    assert!(
        (sum_kraken - kraken.total_notional_usd).abs() < 1.0,
        "venue filter harus mengembalikan hanya sel Kraken"
    );
    assert!(
        (sum_all - (kraken.total_notional_usd + sum_binance)).abs() < 2.0,
        "agregat 'all' harus menjumlahkan semua bursa"
    );
}

#[tokio::test]
async fn liquidations_are_deduplicated_across_rest_and_websocket() {
    let pool = fresh_pool().await;
    let liq = Liquidation {
        venue: "binance_perp".into(),
        price: 43_000.0,
        size_btc: 0.5,
        liquidated_side: LiquidatedSide::Long,
        ts_ms: 1_700_000_000_123,
    };

    // REST poll dan WS stream melaporkan peristiwa identik dua kali.
    store::insert_liquidations(&pool, std::slice::from_ref(&liq))
        .await
        .expect("insert 1");
    store::insert_liquidations(&pool, std::slice::from_ref(&liq))
        .await
        .expect("insert 2");

    let rows = store::load_liquidations(&pool, 0, 100).await.expect("load");
    assert_eq!(rows.len(), 1, "peristiwa identik tidak boleh tercatat dua kali");
    assert!((rows[0].notional_usd() - 21_500.0).abs() < 1e-6);
    assert_eq!(rows[0].liquidated_side, LiquidatedSide::Long);
}

#[tokio::test]
async fn liquidation_insert_skips_non_finite_values() {
    let pool = fresh_pool().await;
    let bad = vec![
        Liquidation {
            venue: "okx".into(),
            price: f64::NAN,
            size_btc: 1.0,
            liquidated_side: LiquidatedSide::Short,
            ts_ms: 1,
        },
        Liquidation {
            venue: "okx".into(),
            price: 43_000.0,
            size_btc: -1.0,
            liquidated_side: LiquidatedSide::Short,
            ts_ms: 2,
        },
        Liquidation {
            venue: "okx".into(),
            price: 43_000.0,
            size_btc: 0.1,
            liquidated_side: LiquidatedSide::Short,
            ts_ms: 3,
        },
    ];
    store::insert_liquidations(&pool, &bad).await.expect("insert");
    let rows = store::load_liquidations(&pool, 0, 100).await.expect("load");
    assert_eq!(rows.len(), 1, "hanya entri valid yang disimpan");
}

#[tokio::test]
async fn positioning_snapshot_roundtrip_keeps_nullable_fields() {
    let pool = fresh_pool().await;
    let mut errors = BTreeMap::new();
    errors.insert("binance_oi".to_string(), "HTTP 418".to_string());

    let snap = PositioningSnapshot {
        ts_ms: 1_700_000_000_000,
        binance_oi_btc: Some(118_353.389),
        binance_oi_usd: None, // belajar: premium gagal → OI USD tidak bisa dihitung
        binance_mark_price: None,
        binance_index_price: None,
        binance_funding_rate: None,
        binance_next_funding_ms: None,
        binance_ls_account_ratio: Some(3.0225),
        binance_long_account_pct: Some(75.14),
        binance_top_pos_ratio: None,
        binance_taker_buy_sell_ratio: None,
        hyperliquid_oi_btc: Some(48_900.23878),
        hyperliquid_oi_usd: Some(2_082_000_000.0),
        hyperliquid_funding_1h: Some(0.0000125),
        hyperliquid_day_volume_usd: Some(14_693_159_477.24),
        errors,
    };

    store::insert_positioning(&pool, &snap).await.expect("insert positioning");
    let loaded = store::load_latest_positioning(&pool)
        .await
        .expect("load positioning")
        .expect("ada snapshot");

    assert_eq!(loaded.ts_ms, snap.ts_ms);
    assert_eq!(loaded.binance_oi_btc, snap.binance_oi_btc);
    assert_eq!(loaded.binance_oi_usd, None, "field gagal tetap NULL, bukan 0");
    assert_eq!(loaded.hyperliquid_oi_btc, snap.hyperliquid_oi_btc);
    assert_eq!(loaded.errors.get("binance_oi").map(|s| s.as_str()), Some("HTTP 418"));
}

#[tokio::test]
async fn positioning_insert_is_idempotent_per_timestamp() {
    let pool = fresh_pool().await;
    let base = PositioningSnapshot {
        ts_ms: 1_700_000_000_000,
        binance_oi_btc: Some(100.0),
        binance_oi_usd: Some(4_300_000.0),
        binance_mark_price: Some(43_000.0),
        binance_index_price: Some(43_010.0),
        binance_funding_rate: Some(0.0001),
        binance_next_funding_ms: Some(1_700_028_800_000),
        binance_ls_account_ratio: Some(2.0),
        binance_long_account_pct: Some(66.0),
        binance_top_pos_ratio: Some(1.5),
        binance_taker_buy_sell_ratio: Some(1.1),
        hyperliquid_oi_btc: None,
        hyperliquid_oi_usd: None,
        hyperliquid_funding_1h: None,
        hyperliquid_day_volume_usd: None,
        errors: BTreeMap::new(),
    };

    store::insert_positioning(&pool, &base).await.expect("insert 1");
    let mut updated = base.clone();
    updated.binance_oi_btc = Some(200.0);
    store::insert_positioning(&pool, &updated).await.expect("insert 2");

    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM positioning_snapshots")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(count, 1);
    let loaded = store::load_latest_positioning(&pool).await.expect("load").expect("some");
    assert_eq!(loaded.binance_oi_btc, Some(200.0), "upsert harus memperbarui nilai");
}

#[tokio::test]
async fn prune_removes_old_snapshots_and_their_cells() {
    let pool = fresh_pool().await;
    let now = 1_700_000_000_000i64;
    let old_ts = now - 48 * 3_600_000; // 48 jam lalu
    let new_ts = now - 60_000; // 1 menit lalu

    for ts in [old_ts, new_ts] {
        let heat = sample_heat(Venue::BinanceSpot, 43_000.0);
        let merged = btc_cycle_radar::liquidity::merge_venues(&[heat.clone()], DEFAULT_BUCKET_USD);
        store::insert_snapshot(
            &pool,
            ts,
            DEFAULT_BUCKET_USD,
            DEFAULT_RANGE_PCT,
            Some(43_000.0),
            &[heat],
            &merged,
        )
        .await
        .expect("insert");
    }

    let (snap_deleted, _liq_deleted) = store::prune(&pool, now, 24, 24 * 7).await.expect("prune");
    assert_eq!(snap_deleted, 1, "hanya snapshot >24 jam yang dihapus");

    // Sel lama harus ikut terhapus (cascade / delete manual).
    let old_cells: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM liquidity_cells WHERE ts_ms = ?")
        .bind(old_ts)
        .fetch_one(&pool)
        .await
        .expect("count old cells");
    assert_eq!(old_cells, 0, "sel snapshot lama harus ikut terhapus");

    let new_cells: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM liquidity_cells WHERE ts_ms = ?")
        .bind(new_ts)
        .fetch_one(&pool)
        .await
        .expect("count new cells");
    assert!(new_cells > 0, "data baru tidak boleh terhapus");

    let series = store::load_heatmap_series(&pool, 0, "all", 180).await.expect("load");
    assert_eq!(series.raw_snapshot_count, 1);
}

#[tokio::test]
async fn venue_status_tracks_success_and_failure_transitions() {
    let pool = fresh_pool().await;

    store::record_venue_status(&pool, "kraken", true, None, 1_000)
        .await
        .expect("ok");
    let statuses = store::load_venue_status(&pool).await.expect("load");
    let kraken = statuses.iter().find(|s| s.venue == "kraken").expect("kraken");
    assert_eq!(kraken.last_ok_ms, Some(1_000));
    assert_eq!(kraken.last_error, None);

    store::record_venue_status(&pool, "kraken", false, Some("HTTP 429"), 2_000)
        .await
        .expect("fail");
    let statuses = store::load_venue_status(&pool).await.expect("load");
    let kraken = statuses.iter().find(|s| s.venue == "kraken").expect("kraken");
    assert_eq!(kraken.last_ok_ms, Some(1_000), "kesuksesan terakhir tetap tercatat");
    assert_eq!(kraken.last_error.as_deref(), Some("HTTP 429"));
    assert_eq!(kraken.last_error_ms, Some(2_000));
}

#[tokio::test]
async fn venue_status_success_clears_previous_error() {
    let pool = fresh_pool().await;

    store::record_venue_status(&pool, "okx", false, Some("HTTP 429"), 1_000)
        .await
        .expect("fail first");
    let s = store::load_venue_status(&pool).await.expect("load");
    let okx = s.iter().find(|x| x.venue == "okx").expect("okx");
    assert_eq!(okx.last_error.as_deref(), Some("HTTP 429"));
    assert_eq!(okx.last_ok_ms, None);

    // Setelah pulih, error lama HARUS hilang — kalau tidak, UI akan menandai bursa
    // yang sudah sehat sebagai merah selamanya.
    store::record_venue_status(&pool, "okx", true, None, 2_000)
        .await
        .expect("recover");
    let s = store::load_venue_status(&pool).await.expect("load");
    let okx = s.iter().find(|x| x.venue == "okx").expect("okx");
    assert_eq!(okx.last_ok_ms, Some(2_000));
    assert_eq!(okx.last_error, None, "error lama harus dibersihkan saat pulih");
    assert_eq!(okx.last_error_ms, None);
}

#[tokio::test]
async fn empty_heatmap_series_is_reported_as_empty_not_zero_filled() {
    let pool = fresh_pool().await;
    let series = store::load_heatmap_series(&pool, 0, "all", 180)
        .await
        .expect("load empty");

    assert_eq!(series.raw_snapshot_count, 0);
    assert!(series.frames.is_empty());
    assert_eq!(series.latest_ts_ms, None);
    assert_eq!(series.latest_mid_price, None);
    assert_eq!(series.bid_summary.bucket_count, 0);
    assert_eq!(series.ask_summary.wall_price_bucket, None);
}
