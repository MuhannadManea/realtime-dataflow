-- init/init.sql
-- Content catalogue ----------------------------------------------
CREATE TABLE content (
    id              UUID PRIMARY KEY,
    slug            TEXT UNIQUE NOT NULL,
    title           TEXT        NOT NULL,
    content_type    TEXT CHECK (content_type IN ('podcast', 'newsletter', 'video')),
    length_seconds  INTEGER, 
    publish_ts      TIMESTAMPTZ NOT NULL
);

-- Raw engagement telemetry ---------------------------------------
CREATE TABLE engagement_events (
    id           BIGSERIAL PRIMARY KEY,
    content_id   UUID REFERENCES content(id),
    user_id      UUID,
    event_type   TEXT CHECK (event_type IN ('play', 'pause', 'finish', 'click')),
    event_ts     TIMESTAMPTZ NOT NULL,
    duration_ms  INTEGER,      -- nullable for events without duration
    device       TEXT,         -- e.g. "ios", "web‑safari"
    raw_payload  JSONB         -- anything extra the client sends
);

--------------------------------------------- seed data -----------------------------------

INSERT INTO content (id, slug, title, content_type, length_seconds, publish_ts)
SELECT
    gen_random_uuid(),
    'slug-' || i,
    'Sample Title ' || i,
    (ARRAY['podcast', 'newsletter', 'video'])[floor(random() * 3 + 1)],
    floor(random() * 3600)::int,
    NOW() - (i || ' days')::interval
FROM generate_series(1, 2500) AS s(i);

   ---------------------------

INSERT INTO engagement_events (
    content_id, user_id, event_type, event_ts, duration_ms, device, raw_payload
)
SELECT
    c.id,
    gen_random_uuid(),
    (ARRAY['play', 'pause', 'finish', 'click'])[floor(random() * 4 + 1)],
    NOW() - (floor(random() * 30) || ' minutes')::interval,
    CASE WHEN random() < 0.8 THEN floor(random() * 10000)::int ELSE NULL END,
    (ARRAY['ios', 'android', 'web-chrome', 'web-safari'])[floor(random() * 4 + 1)],
    jsonb_build_object(
        'ip', '192.168.' || floor(random()*255)::int || '.' || floor(random()*255)::int,
        'session', gen_random_uuid()
    )
FROM
    (SELECT id FROM content ORDER BY random() LIMIT 10) AS c,
    generate_series(1, 15000);
   

   ---------------------------