BEGIN;

-- =====================================================
-- Insert 2 new customers
-- =====================================================

INSERT INTO customers (
    customer_id,
    first_name,
    last_name,
    gender,
    age,
    city,
    state,
    country,
    annual_income,
    customer_segment,
    account_open_date,
    risk_score,
    preferred_spending_min,
    preferred_spending_max,
    preferred_city,
    preferred_country,
    trusted_device_id,
    card_number,
    card_type,
    email,
    transaction_limit,
    update_timestamp
)
VALUES
(
    'CUST001001',
    'Michael',
    'Thompson',
    'Male',
    31,
    'Dallas',
    'Texas',
    'United States',
    145000.00,
    'Gold',
    '2026-07-02',
    12,
    500.00,
    2500.00,
    'Houston',
    'United States',
    'DEV-1001',
    '4532123412345678',
    'Visa',
    'p55146824@gmail.com',
    10000,
    CURRENT_TIMESTAMP
),
(
    'CUST001002',
    'Emily',
    'Carter',
    'Female',
    28,
    'Austin',
    'Texas',
    'United States',
    98000.00,
    'Silver',
    '2026-07-02',
    8,
    300.00,
    1500.00,
    'Austin',
    'United States',
    'DEV-1002',
    '5212345678901234',
    'MasterCard',
    'p55146824@gmail.com',
    10000,
    CURRENT_TIMESTAMP
);

-- =====================================================
-- Update an existing customer
-- =====================================================

UPDATE customers
SET
    annual_income = 185000.00,
    risk_score = 5,
    city = 'Chicago',
    state = 'Illinois',
    update_timestamp = CURRENT_TIMESTAMP
WHERE customer_id = 'CUST000001';

COMMIT;