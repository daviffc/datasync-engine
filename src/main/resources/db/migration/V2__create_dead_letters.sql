create table datasync.dead_letters (
    id             bigserial   primary key,
    pipeline_name  varchar(63) not null,
    run_id         bigint,
    stage          varchar(16) not null,
    reason         text        not null,
    payload        jsonb,
    created_at     timestamptz not null default now()
);

create index dead_letters_pipeline_created_idx on datasync.dead_letters (pipeline_name, created_at desc);
