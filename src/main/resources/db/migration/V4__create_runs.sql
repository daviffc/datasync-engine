create table datasync.runs (
    id             bigserial   primary key,
    pipeline_name  varchar(63) not null references datasync.pipelines (name) on delete cascade,
    trigger_type   varchar(16) not null,
    status         varchar(16) not null,
    started_at     timestamptz not null default now(),
    finished_at    timestamptz,
    duration_ms    bigint,
    rows_read      bigint      not null default 0,
    rows_loaded    bigint      not null default 0,
    rows_rejected  bigint      not null default 0,
    rows_filtered  bigint      not null default 0,
    rows_skipped   bigint      not null default 0,
    watermark      text,
    error          text
);

-- At most one active run per pipeline, enforced by the database rather than by application locks,
-- so it also holds across threads and across engine instances sharing the database.
create unique index runs_one_running_per_pipeline on datasync.runs (pipeline_name) where status = 'RUNNING';

create index runs_pipeline_id_idx on datasync.runs (pipeline_name, id desc);
