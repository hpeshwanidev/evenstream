create table webhook_deliveries (
    event_id        uuid primary key,
    payment_id      uuid        not null,
    payload         text        not null,
    status          text        not null default 'PENDING' check (status in ('PENDING', 'DELIVERED', 'FAILED')),
    attempts        int         not null default 0,
    next_attempt_at timestamptz not null default now(),
    last_error      text,
    created_at      timestamptz not null default now(),
    delivered_at    timestamptz
);

create index webhook_deliveries_due on webhook_deliveries (next_attempt_at) where status = 'PENDING';
