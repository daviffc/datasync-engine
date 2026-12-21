-- Fictitious source data for the shop-products pipeline. Runs once, when the container is created.
create schema demo_shop;

create table demo_shop.products (
    id          integer primary key,
    sku         text           not null,
    name        text           not null,
    price       numeric(10, 2) not null,
    stock       integer        not null,
    active      boolean        not null default true,
    updated_at  timestamptz    not null
);

insert into demo_shop.products (id, sku, name, price, stock, active, updated_at) values
    (1, 'FIC-001', 'Fictitious Coffee Mug',       39.90, 120, true,  '2026-03-01T08:00:00Z'),
    (2, 'FIC-002', 'Fictitious Notebook',         24.50, 300, true,  '2026-03-01T09:00:00Z'),
    (3, 'FIC-003', 'Fictitious Desk Lamp',       129.00,  15, true,  '2026-03-02T10:00:00Z'),
    (4, 'FIC-004', 'Fictitious Discontinued Pen',  5.00,   0, false, '2026-03-02T11:00:00Z'),
    (5, 'FIC-005', 'Fictitious Backpack',        199.90,  42, true,  '2026-03-03T12:00:00Z');
