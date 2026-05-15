CREATE TABLE IF NOT EXISTS stock_ma (
    window_start TIMESTAMP,
    window_end TIMESTAMP,
    ticker VARCHAR(10),
    moving_avg DOUBLE PRECISION
);
