-- Partial index matching the consumer query used by b-arb-artemis:
--   SELECT DISTINCT user_address FROM positions WHERE borrow_balance != '0'
CREATE INDEX IF NOT EXISTS idx_positions_borrowers ON positions(user_address)
    WHERE borrow_balance != '0';
