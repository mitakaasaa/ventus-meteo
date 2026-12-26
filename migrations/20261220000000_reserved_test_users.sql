-- Names `test_*` are reserved (`UserName::new`): `test_alice` and `test_bob` are test users of the
-- broker from deploy/docker-compose.yml whose password everyone knows, and an owner with such a
-- name would give away their `users/{name}/...` to anyone. This is the same ban in the table.
--
-- NOT VALID: a `test_*` user created earlier cannot be deleted (their rules refer to them, and
-- rules are not deleted), and a check of all rows would stop the migration and, with it, the
-- startup. Their keys are revoked instead: without a valid key their rules stop being checked after
-- 30 minutes (`OWNER_GRACE`) and are closed with `rule_disabled`, and nothing more arrives in
-- `users/test_*/...`. New rows and changes of old ones are checked.
ALTER TABLE api_user
    ADD CONSTRAINT api_user_name_not_test CHECK (NOT starts_with(name, 'test_')) NOT VALID;

UPDATE api_key SET revoked_at = now()
WHERE revoked_at IS NULL AND expires_at > now() AND starts_with(user_name, 'test_');
