-- post_transfer(transfer_id, asset_code, legs jsonb, metadata jsonb)
--
-- legs: [{"account_id":"<uuid>","amount":<int64 minor units>}, ...]
--   debit legs have negative amount, credit legs positive. Per-asset
--   sum(amount) MUST be 0 (invariant I1). The function verifies this
--   server-side; clients cannot violate it even with crafted input.
--
-- Locking: the function locks the touched accounts in ascending UUID
-- byte order (canonical), then validates balances + invariants, then
-- INSERTs entries with posted_at=now() and updates account.balance and
-- account.version atomically. All in one Postgres transaction.
--
-- Errors raised (SQLSTATEs chosen so callers can map them):
--   'P0001' (raise_exception) — invariant violation, business rule
--   '23514' (check_violation) — schema-level
--   '40P01' (deadlock_detected) — should not happen given lock order
-- The Go layer maps P0001 messages to typed errors.

CREATE OR REPLACE FUNCTION post_transfer(
    p_transfer_id UUID,
    p_asset_code  TEXT,
    p_legs        JSONB,
    p_metadata    JSONB
) RETURNS UUID LANGUAGE plpgsql AS $$
DECLARE
    v_account_ids UUID[];
    v_id          UUID;
    v_sum         BIGINT;
    v_leg         JSONB;
    v_amount      BIGINT;
    v_account_id  UUID;
    v_acct        accounts%ROWTYPE;
BEGIN
    IF jsonb_typeof(p_legs) <> 'array' OR jsonb_array_length(p_legs) < 2 THEN
        RAISE EXCEPTION 'transfer must have at least 2 legs' USING ERRCODE = 'P0001';
    END IF;

    SELECT ARRAY(
        SELECT DISTINCT (leg->>'account_id')::uuid
        FROM jsonb_array_elements(p_legs) leg
        ORDER BY (leg->>'account_id')::uuid
    ) INTO v_account_ids;

    PERFORM 1 FROM accounts
        WHERE id = ANY(v_account_ids)
        ORDER BY id
        FOR UPDATE;

    SELECT COALESCE(SUM((leg->>'amount')::bigint), 0)
        INTO v_sum
        FROM jsonb_array_elements(p_legs) leg;

    IF v_sum <> 0 THEN
        RAISE EXCEPTION 'transfer legs do not sum to zero (sum=%)', v_sum
            USING ERRCODE = 'P0001';
    END IF;

    FOR v_leg IN SELECT * FROM jsonb_array_elements(p_legs) LOOP
        v_account_id := (v_leg->>'account_id')::uuid;
        v_amount     := (v_leg->>'amount')::bigint;

        IF v_amount = 0 THEN
            RAISE EXCEPTION 'leg amount cannot be zero' USING ERRCODE = 'P0001';
        END IF;

        SELECT * INTO v_acct FROM accounts WHERE id = v_account_id;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'account % not found', v_account_id USING ERRCODE = 'P0001';
        END IF;
        IF v_acct.asset_code <> p_asset_code THEN
            RAISE EXCEPTION 'account % asset_code mismatch (% vs %)',
                v_account_id, v_acct.asset_code, p_asset_code USING ERRCODE = 'P0001';
        END IF;
        IF NOT v_acct.allow_negative AND (v_acct.balance + v_amount) < 0 THEN
            RAISE EXCEPTION 'insufficient funds: account=% balance=% delta=%',
                v_account_id, v_acct.balance, v_amount USING ERRCODE = 'P0001';
        END IF;
    END LOOP;

    INSERT INTO transfers (id, status, asset_code, metadata, posted_at)
        VALUES (p_transfer_id, 'posted', p_asset_code, COALESCE(p_metadata, '{}'::jsonb), now())
        RETURNING id INTO v_id;

    FOR v_leg IN SELECT * FROM jsonb_array_elements(p_legs) LOOP
        v_account_id := (v_leg->>'account_id')::uuid;
        v_amount     := (v_leg->>'amount')::bigint;
        INSERT INTO entries (transfer_id, account_id, asset_code, amount, direction, posted_at)
            VALUES (
                v_id, v_account_id, p_asset_code, v_amount,
                CASE WHEN v_amount > 0 THEN 1 ELSE -1 END,
                now()
            );
        UPDATE accounts
            SET balance = balance + v_amount,
                version = version + 1
            WHERE id = v_account_id;
    END LOOP;

    INSERT INTO outbox (aggregate_id, event_type, payload)
        VALUES (
            v_id,
            'transfer.posted',
            jsonb_build_object(
                'transfer_id', v_id,
                'asset_code',  p_asset_code,
                'legs',        p_legs,
                'metadata',    COALESCE(p_metadata, '{}'::jsonb)
            )
        );

    RETURN v_id;
END $$;

CREATE OR REPLACE FUNCTION reverse_transfer(p_original UUID, p_new_id UUID)
    RETURNS UUID LANGUAGE plpgsql AS $$
DECLARE
    v_orig       transfers%ROWTYPE;
    v_legs       JSONB;
    v_reversed   JSONB;
BEGIN
    SELECT * INTO v_orig FROM transfers WHERE id = p_original;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'transfer % not found', p_original USING ERRCODE = 'P0001';
    END IF;
    IF v_orig.status <> 'posted' THEN
        RAISE EXCEPTION 'only posted transfers can be reversed (status=%)', v_orig.status
            USING ERRCODE = 'P0001';
    END IF;

    SELECT jsonb_agg(jsonb_build_object(
            'account_id', account_id,
            'amount',     -amount
        ) ORDER BY id)
        INTO v_legs
        FROM entries WHERE transfer_id = p_original;

    PERFORM post_transfer(
        p_new_id,
        v_orig.asset_code,
        v_legs,
        jsonb_build_object('reverses', p_original)
    );

    UPDATE transfers SET reverses = p_original WHERE id = p_new_id;
    RETURN p_new_id;
END $$;
