CREATE TABLE cars (
  timestamp TIMESTAMP,
  driver_id BIGINT,
  event_type TEXT,
  location TEXT
) WITH (
  connector = 'single_file',
  path = '$input_dir/cars.json',
  format = 'json',
  type = 'source',
  event_time_field = 'timestamp'
);

CREATE TABLE hourly_drivers (
  hour TIMESTAMP,
  drivers BIGINT,
  pickups BIGINT,
  dropoffs BIGINT
) WITH (
  connector = 'single_file',
  path = '$output_path',
  format = 'json',
  type = 'sink'
);

CREATE VIEW driver_hours AS (
  SELECT pickups.window as window, pickups.driver_id as driver_id, pickup_count, dropoff_count
  FROM (
    SELECT TUMBLE(INTERVAL '1' hour) as window, driver_id, COUNT(*) as pickup_count
    FROM cars WHERE event_type = 'pickup'
    GROUP BY 1, 2
  ) pickups
  INNER JOIN (
    SELECT TUMBLE(INTERVAL '1' hour) as window, driver_id, COUNT(*) as dropoff_count
    FROM cars WHERE event_type = 'dropoff'
    GROUP BY 1, 2
  ) dropoffs
  ON pickups.window = dropoffs.window AND pickups.driver_id = dropoffs.driver_id
);

INSERT INTO hourly_drivers
SELECT window.start as hour, drivers, pickups, dropoffs FROM (
  SELECT window, COUNT(*) as drivers, SUM(pickup_count) as pickups, SUM(dropoff_count) as dropoffs
  FROM driver_hours
  GROUP BY 1
);
