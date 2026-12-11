CREATE TABLE logs2 (
    attacker_ip TEXT,
    victim_ip TEXT,
    vuln_type TEXT,
    occur_time TIMESTAMP,
    WATERMARK FOR occur_time
) WITH (
    connector = 'single_file',
    path = '/tmp/logs.json',
    format = 'json',
    type = 'source'
);

CREATE VIEW hits AS (
  SELECT l.window_time as window_time, l.attacker_ip as attacker_ip, l.occur_time as occur_time
  FROM (SELECT tumble(interval '10 second') as window_time, attacker_ip, victim_ip, occur_time
        FROM logs2 WHERE vuln_type = 'A' GROUP BY 1, 2, 3, 4) l
  JOIN (SELECT tumble(interval '10 second') as window_time, attacker_ip, victim_ip, occur_time
        FROM logs2 WHERE vuln_type = 'B' GROUP BY 1, 2, 3, 4) r
  ON l.attacker_ip = r.attacker_ip AND l.victim_ip = r.victim_ip
);

SELECT window_time, max(occur_time) as end_time, count(*) as c FROM hits GROUP BY 1;
