CREATE TABLE public.orders (
	id integer,
	created_at date NOT NULL,
	amount numeric(10,2) NOT NULL
)
PARTITION BY RANGE (created_at);

ALTER TABLE public.orders OWNER TO test;

CREATE TABLE public.orders_2026_03 PARTITION OF public.orders
FOR VALUES FROM ('2026-03-01') TO ('2026-04-01');

ALTER TABLE public.orders_2026_03 OWNER TO test;

CREATE TABLE public.orders_2026_04 PARTITION OF public.orders
FOR VALUES FROM ('2026-04-01') TO ('2026-05-01');

ALTER TABLE public.orders_2026_04 OWNER TO test;

