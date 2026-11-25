SET search_path = pg_catalog;

ALTER TABLE public.orders
	ADD CONSTRAINT chk_amount_positive CHECK ((amount > (0)::numeric));

ALTER TABLE public.orders_2026_03
	ADD CONSTRAINT chk_march_amount_limit CHECK ((amount <= (100000)::numeric));