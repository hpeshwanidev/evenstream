create table payments (
    id              uuid primary key,
    client_id       text        not null,
    idempotency_key text        not null,
    request_hash    text        not null,
    amount_cents    bigint      not null check (amount_cents > 0),
    currency        text        not null check (currency = 'CAD'),
    status          text        not null check (status in ('PROCESSING', 'SETTLED', 'REJECTED')),
    failure_reason  text,
    created_at      timestamptz not null default now(),
    completed_at    timestamptz,
    unique (client_id, idempotency_key)
);

create table outbox (
    id           bigint generated always as identity primary key,
    event_id     uuid        not null unique,
    payment_id   uuid        not null,
    topic        text        not null,
    payload      text        not null,
    created_at   timestamptz not null default now(),
    published_at timestamptz
);

create index outbox_unpublished on outbox (id) where published_at is null;

create table processed_events (
    event_id     uuid primary key,
    processed_at timestamptz not null default now()
);
