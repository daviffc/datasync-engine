create table datasync.sync_state (
    pipeline_name  varchar(63) primary key references datasync.pipelines (name) on delete cascade,
    cursor_field   text        not null,
    watermark      text        not null,
    updated_at     timestamptz not null default now()
);
