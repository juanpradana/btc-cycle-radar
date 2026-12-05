-- 0005_liquidity_heatmap.sql
--
-- Penyimpanan deret waktu likuiditas order book + peristiwa likuidasi + data posisi.
--
-- Kenapa deret waktu, bukan hanya snapshot terakhir:
-- order book dapat dimanipulasi (pasang tembok lalu batalkan). Yang membedakan tembok
-- nyata dari tipuan adalah **umur**-nya. Menyimpan hanya snapshot terakhir membuang
-- satu-satunya informasi yang membuat heatmap berguna.
--
-- Retensi dikendalikan kode (prune), bukan trigger, agar mudah diaudit dan diuji.

-- Satu baris per putaran polling.
CREATE TABLE IF NOT EXISTS liquidity_snapshots (
    ts_ms          INTEGER PRIMARY KEY,
    bucket_usd     REAL    NOT NULL,
    range_pct      REAL    NOT NULL,
    mid_price      REAL,
    venue_count    INTEGER NOT NULL,
    total_bid_usd  REAL    NOT NULL,
    total_ask_usd  REAL    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_liquidity_snapshots_ts
    ON liquidity_snapshots(ts_ms DESC);

-- Sel heatmap gabungan (semua bursa) per bucket harga per sisi.
-- `venue = 'all'` berarti hasil agregasi lintas bursa.
CREATE TABLE IF NOT EXISTS liquidity_cells (
    ts_ms        INTEGER NOT NULL,
    price_bucket REAL    NOT NULL,
    side         TEXT    NOT NULL,   -- 'bid' | 'ask'
    venue        TEXT    NOT NULL,   -- 'all' | nama bursa
    notional_usd REAL    NOT NULL,
    PRIMARY KEY (ts_ms, price_bucket, side, venue),
    FOREIGN KEY (ts_ms) REFERENCES liquidity_snapshots(ts_ms) ON DELETE CASCADE
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_liquidity_cells_ts
    ON liquidity_cells(ts_ms DESC);

-- Kontribusi tiap bursa pada satu putaran, agar angka gabungan bisa diaudit.
CREATE TABLE IF NOT EXISTS liquidity_venue_totals (
    ts_ms              INTEGER NOT NULL,
    venue              TEXT    NOT NULL,
    mid_price          REAL    NOT NULL,
    total_notional_usd REAL    NOT NULL,
    PRIMARY KEY (ts_ms, venue),
    FOREIGN KEY (ts_ms) REFERENCES liquidity_snapshots(ts_ms) ON DELETE CASCADE
) WITHOUT ROWID;

-- Peristiwa likuidasi yang BENAR-BENAR dieksekusi bursa.
--
-- Kunci primer gabungan mencegah duplikat saat REST polling dan WebSocket stream
-- melaporkan peristiwa yang sama.
CREATE TABLE IF NOT EXISTS liquidation_events (
    venue           TEXT    NOT NULL,
    ts_ms           INTEGER NOT NULL,
    price           REAL    NOT NULL,
    size_btc        REAL    NOT NULL,
    liquidated_side TEXT    NOT NULL,   -- 'long' | 'short'
    notional_usd    REAL    NOT NULL,
    PRIMARY KEY (venue, ts_ms, price, size_btc)
) WITHOUT ROWID;

CREATE INDEX IF NOT EXISTS idx_liquidation_events_ts
    ON liquidation_events(ts_ms DESC);

-- Snapshot data posisi futures (OI, funding, long/short).
-- Disimpan sebagai kolom eksplisit supaya bisa di-query untuk analisis tren,
-- bukan sekadar blob JSON yang tidak bisa diagregasi.
CREATE TABLE IF NOT EXISTS positioning_snapshots (
    ts_ms                       INTEGER PRIMARY KEY,
    binance_oi_btc              REAL,
    binance_oi_usd              REAL,
    binance_mark_price          REAL,
    binance_index_price         REAL,
    binance_funding_rate        REAL,
    binance_next_funding_ms     INTEGER,
    binance_ls_account_ratio    REAL,
    binance_long_account_pct    REAL,
    binance_top_pos_ratio       REAL,
    binance_taker_buy_sell_ratio REAL,
    hyperliquid_oi_btc          REAL,
    hyperliquid_oi_usd          REAL,
    hyperliquid_funding_1h      REAL,
    hyperliquid_day_volume_usd  REAL,
    error_count                 INTEGER NOT NULL DEFAULT 0,
    errors_json                 TEXT
);

-- Status kesehatan tiap bursa agar UI dapat melaporkan kegagalan secara transparan
-- (bursa mana yang gagal, sejak kapan, pesan aslinya).
CREATE TABLE IF NOT EXISTS liquidity_venue_status (
    venue         TEXT PRIMARY KEY,
    last_ok_ms    INTEGER,
    last_error    TEXT,
    last_error_ms INTEGER,
    updated_at    TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%SZ','now'))
);
