-- FedNow & TCH RTP Platform Schema (BR-004, BR-007, BR-022, BR-026)

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key TEXT PRIMARY KEY,
    msg_id          TEXT,
    end_to_end_id   TEXT,
    uetr            TEXT,
    operation       TEXT NOT NULL,
    status_code     INT NOT NULL,
    response_body   JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at      TIMESTAMPTZ NOT NULL DEFAULT (NOW() + INTERVAL '7 days')
);

CREATE INDEX IF NOT EXISTS idx_idempotency_msg_id ON idempotency_keys(msg_id);
CREATE INDEX IF NOT EXISTS idx_idempotency_e2e ON idempotency_keys(end_to_end_id);
CREATE INDEX IF NOT EXISTS idx_idempotency_uetr ON idempotency_keys(uetr);

CREATE TABLE IF NOT EXISTS ledger_accounts (
    account_id        TEXT PRIMARY KEY,
    routing_number    TEXT NOT NULL,
    customer_name     TEXT NOT NULL,
    tier              TEXT NOT NULL CHECK (tier IN ('CONSUMER','SMB','CORPORATE')),
    account_type      TEXT NOT NULL CHECK (account_type IN ('DDA','SAVINGS','GL')),
    currency          TEXT NOT NULL DEFAULT 'USD',
    status            TEXT NOT NULL CHECK (status IN ('ACTIVE','CLOSED','FROZEN','POST_NO_CREDITS')),
    available_balance NUMERIC(18,2) NOT NULL DEFAULT 0.00,
    ledger_balance    NUMERIC(18,2) NOT NULL DEFAULT 0.00,
    held_balance      NUMERIC(18,2) NOT NULL DEFAULT 0.00,
    daily_sent        NUMERIC(18,2) NOT NULL DEFAULT 0.00,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS payments (
    uetr              TEXT PRIMARY KEY,
    msg_id            TEXT NOT NULL,
    instr_id          TEXT NOT NULL,
    end_to_end_id     TEXT NOT NULL,
    direction         TEXT NOT NULL CHECK (direction IN ('OUTBOUND','INBOUND')),
    rail              TEXT NOT NULL DEFAULT 'FEDNOW',
    status            TEXT NOT NULL,
    reason_code       TEXT,
    reason_detail     TEXT,
    amount            NUMERIC(18,2) NOT NULL,
    currency          TEXT NOT NULL DEFAULT 'USD',
    debtor_name       TEXT NOT NULL,
    debtor_account    TEXT NOT NULL,
    debtor_rtn        TEXT NOT NULL,
    creditor_name     TEXT NOT NULL,
    creditor_account  TEXT NOT NULL,
    creditor_rtn      TEXT NOT NULL,
    remittance_info   TEXT,
    related_rfp_id    TEXT,
    original_uetr     TEXT,
    raw_xml           TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_payments_msg_id ON payments(msg_id);
CREATE INDEX IF NOT EXISTS idx_payments_e2e ON payments(end_to_end_id);

CREATE TABLE IF NOT EXISTS ledger_entries (
    entry_id          TEXT PRIMARY KEY,
    idempotency_key   TEXT UNIQUE NOT NULL,
    uetr              TEXT NOT NULL,
    account_id        TEXT NOT NULL REFERENCES ledger_accounts(account_id),
    entry_type        TEXT NOT NULL CHECK (entry_type IN ('MEMO_HOLD','HARD_POST_DEBIT','RELEASE_HOLD','MEMO_CREDIT','HARD_POST_CREDIT','RETURN_DEBIT','RETURN_CREDIT')),
    amount            NUMERIC(18,2) NOT NULL,
    currency          TEXT NOT NULL DEFAULT 'USD',
    status            TEXT NOT NULL,
    gl_code           TEXT NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS gl_entries (
    gl_entry_id       TEXT PRIMARY KEY,
    uetr              TEXT NOT NULL,
    rail              TEXT NOT NULL,
    gl_account        TEXT NOT NULL,
    dc_indicator      TEXT NOT NULL CHECK (dc_indicator IN ('DR','CR')),
    amount            NUMERIC(18,2) NOT NULL,
    accounting_date   DATE NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS rfp_requests (
    rfp_id            TEXT PRIMARY KEY,
    msg_id            TEXT NOT NULL,
    instr_id          TEXT NOT NULL,
    direction         TEXT NOT NULL CHECK (direction IN ('OUTBOUND','INBOUND')),
    rail              TEXT NOT NULL,
    status            TEXT NOT NULL,
    reason_code       TEXT,
    amount            NUMERIC(18,2) NOT NULL,
    paid_amount       NUMERIC(18,2) NOT NULL DEFAULT 0.00,
    allow_partial     BOOLEAN NOT NULL DEFAULT FALSE,
    creditor_name     TEXT NOT NULL,
    creditor_account  TEXT NOT NULL,
    creditor_rtn      TEXT NOT NULL,
    debtor_name       TEXT NOT NULL,
    debtor_account    TEXT NOT NULL,
    debtor_rtn        TEXT NOT NULL,
    remittance_info   TEXT,
    due_date          TIMESTAMPTZ NOT NULL,
    expires_at        TIMESTAMPTZ NOT NULL,
    linked_uetr       TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS investigations (
    case_id           TEXT PRIMARY KEY,
    case_type         TEXT NOT NULL CHECK (case_type IN ('RFI_CAMT026','RECALL_CAMT056','INQUIRY_PACS028')),
    direction         TEXT NOT NULL CHECK (direction IN ('OUTBOUND','INBOUND')),
    rail              TEXT NOT NULL,
    original_uetr     TEXT NOT NULL,
    status            TEXT NOT NULL,
    reason_code       TEXT,
    additional_info   TEXT,
    return_uetr       TEXT,
    sla_due_at        TIMESTAMPTZ,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit_events (
    event_id          TEXT PRIMARY KEY,
    uetr              TEXT,
    rail              TEXT,
    message_type      TEXT NOT NULL,
    direction         TEXT NOT NULL,
    actor             TEXT NOT NULL,
    payload           JSONB NOT NULL,
    raw_xml           TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS payment_touchpoints (
    event_id          TEXT PRIMARY KEY,
    trace_id          TEXT,
    uetr              TEXT,
    msg_id            TEXT,
    instr_id          TEXT,
    end_to_end_id     TEXT,
    idempotency_key   TEXT,
    service           TEXT NOT NULL,
    touchpoint        TEXT NOT NULL,
    rail              TEXT,
    direction         TEXT,
    status            TEXT NOT NULL,
    level             TEXT NOT NULL DEFAULT 'DEBUG',
    latency_ms        BIGINT NOT NULL DEFAULT 0,
    summary           TEXT,
    payload           JSONB,
    error_msg         TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tp_e2e ON payment_touchpoints(end_to_end_id);
CREATE INDEX IF NOT EXISTS idx_tp_uetr ON payment_touchpoints(uetr);
CREATE INDEX IF NOT EXISTS idx_tp_service ON payment_touchpoints(service);
CREATE INDEX IF NOT EXISTS idx_tp_created ON payment_touchpoints(created_at DESC);

CREATE TABLE IF NOT EXISTS directory_participants (
    routing_number    TEXT PRIMARY KEY,
    institution_name  TEXT NOT NULL,
    fednow_enabled    BOOLEAN NOT NULL DEFAULT FALSE,
    fednow_send       BOOLEAN NOT NULL DEFAULT FALSE,
    fednow_receive    BOOLEAN NOT NULL DEFAULT FALSE,
    fednow_rfp        BOOLEAN NOT NULL DEFAULT FALSE,
    rtp_enabled       BOOLEAN NOT NULL DEFAULT FALSE,
    rtp_send          BOOLEAN NOT NULL DEFAULT FALSE,
    rtp_receive       BOOLEAN NOT NULL DEFAULT FALSE,
    rtp_rfp           BOOLEAN NOT NULL DEFAULT FALSE,
    unit_cost_fednow  NUMERIC(8,4) NOT NULL DEFAULT 0.0450,
    unit_cost_rtp     NUMERIC(8,4) NOT NULL DEFAULT 0.0450,
    synced_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS liquidity_positions (
    rail              TEXT PRIMARY KEY,
    account_name      TEXT NOT NULL,
    balance           NUMERIC(18,2) NOT NULL,
    yellow_threshold  NUMERIC(18,2) NOT NULL,
    red_threshold     NUMERIC(18,2) NOT NULL,
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dispute_cases (
    dispute_id         TEXT PRIMARY KEY,
    uetr               TEXT NOT NULL,
    regime             TEXT NOT NULL CHECK (regime IN ('REG_E','UCC_4A')),
    status             TEXT NOT NULL,
    provisional_credit BOOLEAN NOT NULL DEFAULT FALSE,
    statutory_due_at   TIMESTAMPTZ NOT NULL,
    notes              TEXT,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Seed reference accounts (idempotent)
INSERT INTO ledger_accounts (account_id, routing_number, customer_name, tier, account_type, currency, status, available_balance, ledger_balance) VALUES
  ('ACC-1001', '021000021', 'Alice Johnson', 'CONSUMER', 'DDA', 'USD', 'ACTIVE', 100000.00, 100000.00),
  ('ACC-1002', '021000021', 'Bob Smith', 'CONSUMER', 'DDA', 'USD', 'ACTIVE', 5000.00, 5000.00),
  ('ACC-SMB1', '021000021', 'Acme Supply LLC', 'SMB', 'DDA', 'USD', 'ACTIVE', 1000000.00, 1000000.00),
  ('ACC-CORP1', '021000021', 'Global Treasury Corp', 'CORPORATE', 'DDA', 'USD', 'ACTIVE', 50000000.00, 50000000.00),
  ('ACC-LOW', '021000021', 'Low Balance User', 'CONSUMER', 'DDA', 'USD', 'ACTIVE', 10.00, 10.00),
  ('ACC-CLOSED', '021000021', 'Closed Account Holder', 'CONSUMER', 'DDA', 'USD', 'CLOSED', 0.00, 0.00),
  ('ACC-FROZEN', '021000021', 'Frozen Account Holder', 'CONSUMER', 'DDA', 'USD', 'FROZEN', 2500.00, 2500.00),
  ('ACC-NOCREDIT', '021000021', 'Restricted Credit User', 'CONSUMER', 'DDA', 'USD', 'POST_NO_CREDITS', 500.00, 500.00)
ON CONFLICT (account_id) DO NOTHING;

-- Seed participant directory (idempotent)
INSERT INTO directory_participants (routing_number, institution_name, fednow_enabled, fednow_send, fednow_receive, fednow_rfp, rtp_enabled, rtp_send, rtp_receive, rtp_rfp, unit_cost_fednow, unit_cost_rtp) VALUES
  ('021000021', 'Our Bank NA', true, true, true, true, true, true, true, true, 0.0450, 0.0450),
  ('026009593', 'Bank of America NA', true, true, true, true, true, true, true, true, 0.0450, 0.0350),
  ('071000013', 'FedNow Only Bank', true, true, true, true, false, false, false, false, 0.0400, 0.0000),
  ('121000358', 'RTP Only Bank', false, false, false, false, true, true, true, true, 0.0000, 0.0400),
  ('999999999', 'Legacy Non-Instant Bank', false, false, false, false, false, false, false, false, 0.0000, 0.0000)
ON CONFLICT (routing_number) DO NOTHING;

-- Seed liquidity positions (idempotent)
INSERT INTO liquidity_positions (rail, account_name, balance, yellow_threshold, red_threshold) VALUES
  ('FEDNOW', 'FedMaster Account', 50000000.00, 15000000.00, 10000000.00),
  ('RTP', 'TCH RTP Prefunded Joint Account (FRBNY)', 40000000.00, 15000000.00, 10000000.00)
ON CONFLICT (rail) DO NOTHING;
