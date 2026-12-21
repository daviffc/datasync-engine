create table datasync.pipelines (
    id          bigserial primary key,
    name        varchar(63) not null unique,
    definition  jsonb       not null,
    created_at  timestamptz not null default now(),
    updated_at  timestamptz not null default now()
);
