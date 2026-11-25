CREATE TABLE public.orders (
	id integer,
	created_at date NOT NULL,
	amount numeric(10,2) NOT NULL
)
PARTITION BY RANGE (created_at);

ALTER TABLE public.orders OWNER TO test;

ALTER TABLE public.orders
	ADD CONSTRAINT chk_amount_positive CHECK ((amount > (0)::numeric));

CREATE TABLE public.orders_2026_03 PARTITION OF public.orders
FOR VALUES FROM ('2026-03-01') TO ('2026-04-01');

ALTER TABLE public.orders_2026_03 OWNER TO test;

ALTER TABLE public.orders_2026_03
	ADD CONSTRAINT chk_march_amount_limit CHECK ((amount <= (100000)::numeric));

CREATE TABLE public.orders_2026_04 PARTITION OF public.orders
FOR VALUES FROM ('2026-04-01') TO ('2026-05-01');

ALTER TABLE public.orders_2026_04 OWNER TO test;
