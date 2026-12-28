-- v2.14 Rev.2 Phase 2: Federation Hub-Initiated On-Demand Channel & 4 Asset Families

-- Local cluster federation role and immutable cluster_id (defaults to STANDALONE)
CREATE TABLE IF NOT EXISTS federation_local_config (
    singleton_id              INTEGER PRIMARY KEY CHECK (singleton_id = 1),
    cluster_id                TEXT NOT NULL UNIQUE,
    cluster_name              TEXT NOT NULL,
    role                      TEXT NOT NULL DEFAULT 'STANDALONE', -- STANDALONE | HUB | MEMBER
    member_enabled            INTEGER NOT NULL DEFAULT 0,         -- MEMBER passive managed master switch
    default_channel_idle_secs INTEGER NOT NULL DEFAULT 900,       -- default 15 min idle auto-close
    updated_at                TEXT NOT NULL
);

-- Hub-side registered member clusters (Peer Token encrypted via Hub MasterKey AEAD; zero plaintext echo)
CREATE TABLE IF NOT EXISTS federation_members (
    member_id                  TEXT PRIMARY KEY,
    remote_cluster_id          TEXT NULL UNIQUE,
    name                       TEXT NOT NULL,
    endpoint_url               TEXT NOT NULL,
    peer_token_nonce           BLOB NOT NULL,
    peer_token_cipher          BLOB NOT NULL,
    master_key_id              TEXT NOT NULL DEFAULT 'v1',
    token_scope_cached         TEXT NULL,                        -- CATALOG_ONLY | ASSETS_SYNC | FULL_MIGRATE
    allow_insecure_loopback    INTEGER NOT NULL DEFAULT 0,       -- explicit dev/test flag only
    active_channel_session_id  TEXT NULL,
    last_catalog_snapshot_json TEXT NULL,                        -- honest last-synced snapshot only
    last_synced_at             TEXT NULL,
    last_error                 TEXT NULL,
    created_at                 TEXT NOT NULL,
    updated_at                 TEXT NOT NULL
);

-- Member-side issued peer tokens (SHA-256 hash only; optional window TTL and CIDR whitelist)
CREATE TABLE IF NOT EXISTS federation_member_tokens (
    token_id            TEXT PRIMARY KEY,
    label               TEXT NOT NULL,
    token_sha256        CHAR(64) NOT NULL UNIQUE,
    scope               TEXT NOT NULL DEFAULT 'CATALOG_ONLY', -- CATALOG_ONLY | ASSETS_SYNC | FULL_MIGRATE
    allowed_cidrs_json  TEXT NOT NULL DEFAULT '[]',
    window_expires_at   TEXT NULL,
    revoked_at          TEXT NULL,
    last_used_at        TEXT NULL,
    created_at          TEXT NOT NULL
);

-- Channel session metadata on both sides (ephemeral session keys live strictly in memory)
CREATE TABLE IF NOT EXISTS federation_channel_sessions (
    channel_session_id  TEXT PRIMARY KEY,
    side                TEXT NOT NULL, -- HUB | MEMBER
    peer_member_id      TEXT NULL,     -- Hub side references federation_members.member_id
    peer_cluster_id     TEXT NULL,
    token_id            TEXT NULL,     -- Member side references federation_member_tokens.token_id
    scope               TEXT NOT NULL,
    status              TEXT NOT NULL, -- OPEN | CLOSED | EXPIRED
    idle_timeout_secs   INTEGER NOT NULL DEFAULT 900,
    opened_at           TEXT NOT NULL,
    last_activity_at    TEXT NOT NULL,
    closed_at           TEXT NULL
);
CREATE INDEX IF NOT EXISTS idx_fed_channels_status
    ON federation_channel_sessions(side, status, last_activity_at);

-- Federation asset & credential ownership/sync links
CREATE TABLE IF NOT EXISTS federation_asset_links (
    link_id              TEXT PRIMARY KEY,
    side                 TEXT NOT NULL,          -- HUB | MEMBER
    peer_member_id       TEXT NULL,              -- Hub side populated
    remote_cluster_id    TEXT NOT NULL,
    asset_kind           TEXT NOT NULL,          -- CREDENTIAL | SHARED_RESOURCE | GOVERNANCE_PROFILE | SHARED_KNOWLEDGE_PACK
    hub_asset_id         TEXT NOT NULL,
    member_asset_id      TEXT NOT NULL,
    ownership_mode       TEXT NOT NULL,          -- HUB_MANAGED | DETACHED_COPY | COPY_TO_HUB
    sync_status          TEXT NOT NULL,          -- IN_SYNC | PENDING_PUSH | DRIFTED | DETACHED
    synced_revision      INTEGER NOT NULL DEFAULT 1,
    synced_digest        TEXT NULL,
    last_synced_at       TEXT NOT NULL,
    updated_at           TEXT NOT NULL,
    UNIQUE (side, remote_cluster_id, asset_kind, hub_asset_id, member_asset_id)
);
CREATE INDEX IF NOT EXISTS idx_fed_asset_links_local
    ON federation_asset_links(side, asset_kind, member_asset_id);

-- Federation operation audits (zero plaintext)
CREATE TABLE IF NOT EXISTS federation_operation_audits (
    audit_id             TEXT PRIMARY KEY,
    channel_session_id   TEXT NULL,
    direction            TEXT NOT NULL, -- CHANNEL | DISTRIBUTE | ABSORB | ROTATE_PUSH | DETACH | WS_TRANSFER
    remote_cluster_id    TEXT NULL,
    asset_kind           TEXT NULL,
    summary              TEXT NOT NULL,
    detail_json          TEXT NOT NULL DEFAULT '{}',
    result_status        TEXT NOT NULL, -- SUCCEEDED | FAILED
    error_message        TEXT NULL,
    created_at           TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_fed_op_audits_created
    ON federation_operation_audits(created_at DESC);
