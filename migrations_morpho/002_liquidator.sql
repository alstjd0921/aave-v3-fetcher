-- Record who executed each liquidation (Liquidate events only; NULL otherwise
-- and for rows synced before this migration). Enables downstream win-rate
-- analysis (defi-position-explorer).
ALTER TABLE events ADD COLUMN liquidator TEXT;
