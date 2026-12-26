-- `TRUNCATE` bypasses the row-level ban on `DELETE` (`rule_before_delete`): `FOR EACH ROW` triggers
-- do not fire on it. Without this ban the system rules would be lost, and the `id` of deleted rules
-- would become free again, mixing the history of two rules under one `id`.
CREATE FUNCTION rule_before_truncate() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'rule: rows are never deleted, ids must not be reused'
        USING HINT = 'UPDATE rule SET deleted_at = now()';
END
$$;

CREATE TRIGGER rule_before_truncate BEFORE TRUNCATE ON rule
    FOR EACH STATEMENT EXECUTE FUNCTION rule_before_truncate();
