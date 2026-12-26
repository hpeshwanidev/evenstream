create table settlements (
    payment_id      uuid primary key,
    client_id       text        not null,
    amount_cents    bigint      not null check (amount_cents > 0),
    currency        text        not null,
    status          text        not null
        check (status in ('PENDING', 'IN_FLIGHT', 'SETTLED', 'REJECTED', 'NEEDS_REVIEW')),
    attempts        int         not null default 0,
    next_attempt_at timestamptz not null default now(),
    lease_id        uuid,
    lease_until     timestamptz,
    failure_reason  text,
    created_at      timestamptz not null default now(),
    updated_at      timestamptz not null default now()
);

create index settlements_due on settlements (next_attempt_at) where status = 'PENDING';
create index settlements_leased on settlements (lease_until) where status = 'IN_FLIGHT';

create table outbox (
    id           bigint generated always as identity primary key,
    event_id     uuid        not null unique,
    -- one result per payment, whatever else goes wrong
    payment_id   uuid        not null unique,
    topic        text        not null,
    payload      text        not null,
    created_at   timestamptz not null default now(),
    published_at timestamptz
);

create index outbox_unpublished on outbox (id) where published_at is null;
