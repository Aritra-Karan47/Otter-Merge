-- Idempotent: safe to run on every cold start.

CREATE TABLE IF NOT EXISTS users (
    id            UUID PRIMARY KEY,
    email         TEXT UNIQUE NOT NULL,
    password_hash TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS rooms (
    id         UUID PRIMARY KEY,
    code       TEXT UNIQUE NOT NULL,
    name       TEXT NOT NULL,
    created_by UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_rooms_expires_at ON rooms (expires_at);

CREATE TABLE IF NOT EXISTS room_members (
    room_id   UUID NOT NULL REFERENCES rooms(id) ON DELETE CASCADE,
    user_id   UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    role      TEXT NOT NULL DEFAULT 'member',
    joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (room_id, user_id)
);
CREATE INDEX IF NOT EXISTS idx_room_members_user ON room_members (user_id);

CREATE TABLE IF NOT EXISTS uploaded_files (
    id                UUID PRIMARY KEY,
    user_id           UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    room_id           UUID REFERENCES rooms(id) ON DELETE CASCADE,
    position          INT  NOT NULL DEFAULT 0,
    uploaded_by_email TEXT,
    filename          TEXT NOT NULL,
    file_size         INT  NOT NULL,
    page_count        INT  NOT NULL,
    content_hash      TEXT,
    s3_key            TEXT NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at        TIMESTAMPTZ NOT NULL
);
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'uploaded_files' AND column_name = 's3_key'
    ) THEN
        ALTER TABLE uploaded_files ADD COLUMN s3_key TEXT;
        DELETE FROM uploaded_files WHERE s3_key IS NULL;
        ALTER TABLE uploaded_files ALTER COLUMN s3_key SET NOT NULL;
    END IF;
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'uploaded_files' AND column_name = 'pdf_data'
    ) THEN
        ALTER TABLE uploaded_files DROP COLUMN pdf_data;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'uploaded_files' AND column_name = 'user_id'
    ) THEN
        ALTER TABLE uploaded_files ADD COLUMN user_id UUID REFERENCES users(id) ON DELETE CASCADE;
        DELETE FROM uploaded_files WHERE user_id IS NULL;
        ALTER TABLE uploaded_files ALTER COLUMN user_id SET NOT NULL;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'uploaded_files' AND column_name = 'content_hash'
    ) THEN
        ALTER TABLE uploaded_files ADD COLUMN content_hash TEXT;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'uploaded_files' AND column_name = 'room_id'
    ) THEN
        ALTER TABLE uploaded_files ADD COLUMN room_id UUID REFERENCES rooms(id) ON DELETE CASCADE;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'uploaded_files' AND column_name = 'position'
    ) THEN
        ALTER TABLE uploaded_files ADD COLUMN position INT NOT NULL DEFAULT 0;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'uploaded_files' AND column_name = 'uploaded_by_email'
    ) THEN
        ALTER TABLE uploaded_files ADD COLUMN uploaded_by_email TEXT;
    END IF;
END $$;
CREATE INDEX IF NOT EXISTS idx_uploaded_files_expires_at ON uploaded_files (expires_at);
CREATE INDEX IF NOT EXISTS idx_uploaded_files_user_expires ON uploaded_files (user_id, expires_at);
CREATE INDEX IF NOT EXISTS idx_uploaded_files_user_hash ON uploaded_files (user_id, content_hash);
CREATE INDEX IF NOT EXISTS idx_uploaded_files_room_pos ON uploaded_files (room_id, position, created_at);

CREATE TABLE IF NOT EXISTS merged_files (
    id          UUID PRIMARY KEY,
    user_id     UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    room_id     UUID REFERENCES rooms(id) ON DELETE CASCADE,
    source_hash TEXT NOT NULL,
    filename    TEXT NOT NULL,
    file_size   INT  NOT NULL,
    page_count  INT  NOT NULL,
    s3_key      TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at  TIMESTAMPTZ NOT NULL,
    CONSTRAINT uq_merged_files_user_source_hash UNIQUE (user_id, source_hash)
);
DO $$
DECLARE
    old_con RECORD;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'merged_files' AND column_name = 's3_key'
    ) THEN
        ALTER TABLE merged_files ADD COLUMN s3_key TEXT;
        DELETE FROM merged_files WHERE s3_key IS NULL;
        ALTER TABLE merged_files ALTER COLUMN s3_key SET NOT NULL;
    END IF;
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'merged_files' AND column_name = 'pdf_data'
    ) THEN
        ALTER TABLE merged_files DROP COLUMN pdf_data;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'merged_files' AND column_name = 'user_id'
    ) THEN
        ALTER TABLE merged_files ADD COLUMN user_id UUID REFERENCES users(id) ON DELETE CASCADE;
        DELETE FROM merged_files WHERE user_id IS NULL;
        ALTER TABLE merged_files ALTER COLUMN user_id SET NOT NULL;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'merged_files' AND column_name = 'room_id'
    ) THEN
        ALTER TABLE merged_files ADD COLUMN room_id UUID REFERENCES rooms(id) ON DELETE CASCADE;
    END IF;
    FOR old_con IN
        SELECT c.conname
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
        WHERE c.conrelid = 'public.merged_files'::regclass
          AND c.contype = 'u'
          AND array_length(c.conkey, 1) = 1
          AND a.attname = 'source_hash'
    LOOP
        EXECUTE format('ALTER TABLE merged_files DROP CONSTRAINT IF EXISTS %I', old_con.conname);
    END LOOP;
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'public.merged_files'::regclass
          AND conname = 'uq_merged_files_user_source_hash'
    ) THEN
        ALTER TABLE merged_files
            ADD CONSTRAINT uq_merged_files_user_source_hash UNIQUE (user_id, source_hash);
    END IF;
END $$;
CREATE INDEX IF NOT EXISTS idx_merged_files_expires_at ON merged_files (expires_at);
CREATE INDEX IF NOT EXISTS idx_merged_files_user_expires ON merged_files (user_id, expires_at);
CREATE INDEX IF NOT EXISTS idx_merged_files_room_expires ON merged_files (room_id, expires_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_merged_files_room_source
    ON merged_files (room_id, source_hash) WHERE room_id IS NOT NULL;
