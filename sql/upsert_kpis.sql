BEGIN;

CREATE TABLE IF NOT EXISTS public.nyc_taxi_daily_kpis (
  pickup_date date PRIMARY KEY,
  total_trips bigint NOT NULL,
  total_revenue numeric(18,2) NOT NULL,
  avg_trip_distance numeric(10,2) NOT NULL,
  avg_fare numeric(10,2) NOT NULL,
  loaded_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO public.nyc_taxi_daily_kpis (pickup_date, total_trips, total_revenue, avg_trip_distance, avg_fare)
SELECT pickup_date, total_trips, total_revenue, avg_trip_distance, avg_fare
FROM public.nyc_taxi_daily_kpis_stg
ON CONFLICT (pickup_date) DO UPDATE SET
  total_trips = EXCLUDED.total_trips,
  total_revenue = EXCLUDED.total_revenue,
  avg_trip_distance = EXCLUDED.avg_trip_distance,
  avg_fare = EXCLUDED.avg_fare,
  loaded_at = now();

DROP TABLE IF EXISTS public.nyc_taxi_daily_kpis_stg;

COMMIT;
