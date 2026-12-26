-- Users, their API keys and the ownership of rules.

CREATE TABLE api_user (
    -- = UserName: part of rule ids (`alice-gale`) and of MQTT topics (`users/alice/...`). No
    -- hyphen: it separates the name from the rest of the rule id. `weatherd` is the service's own
    -- login at the broker. The name of a user who has ever had a rule is never released: rows of
    -- `rule` are not deleted and refer to this table, otherwise a new owner of the name would see
    -- someone else's events.
    name        TEXT PRIMARY KEY
                CHECK (name ~ '^[a-z0-9_]{1,16}$' AND name NOT IN ('weatherd', 'system')),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE api_key (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,  -- not a secret: used to revoke the key
    user_name   TEXT NOT NULL REFERENCES api_user (name),
    -- SHA-256 of the key. The key itself is not in the database: a leaked dump gives no access. A
    -- slow hash (argon2) is not needed: it protects weak passwords, and the key has 256 random
    -- bits.
    key_hash    BYTEA NOT NULL UNIQUE CHECK (octet_length(key_hash) = 32),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    -- No key lasts forever: an owner's rules are checked while the owner has a valid key (and for
    -- half an hour after that), otherwise the rules of those who never come back would be evaluated
    -- forever.
    expires_at  TIMESTAMPTZ NOT NULL CHECK (expires_at > created_at),
    revoked_at  TIMESTAMPTZ                                       -- revoked or logged out
);

CREATE INDEX api_key_user_name_idx ON api_key (user_name);

-- The owner is visible from the rule id itself: system ids have no hyphen, in user ids the part
-- before the first hyphen is the owner's name. The privacy of events rests on this: `event` has
-- only `rule`.
--
-- If there is a system rule of your own with a hyphen in its id (even a deleted one), the
-- migration stops here with the error `rule_id_shows_owner`. Stop weatherd, rename the rule
-- together with its events and start again:
--   BEGIN;
--   ALTER TABLE rule DISABLE TRIGGER rule_before_update;
--   UPDATE rule  SET id   = 'deep_frost' WHERE id   = 'deep-frost';
--   UPDATE event SET rule = 'deep_frost' WHERE rule = 'deep-frost';
--   ALTER TABLE rule ENABLE TRIGGER rule_before_update;
--   COMMIT;
ALTER TABLE rule
    ADD CONSTRAINT rule_owner_fkey FOREIGN KEY (owner) REFERENCES api_user (name),
    ADD CONSTRAINT rule_id_shows_owner CHECK (
        CASE WHEN owner IS NULL THEN position('-' IN id) = 0
             ELSE starts_with(id, owner || '-') AND length(id) > length(owner) + 1
        END
    );

CREATE INDEX rule_owner_idx ON rule (owner) WHERE owner IS NOT NULL;
