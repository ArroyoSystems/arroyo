CREATE TABLE events (
    value TEXT,
    partition INT METADATA FROM 'partition',
    offset_id BIGINT METADATA FROM 'offset_id'
) WITH (
    connector = 'iggy',
    type = 'source',
    endpoint = 'localhost:8090',
    'auth.username' = 'iggy',
    'auth.password' = '{{ IGGY_PASSWORD }}',
    stream = 'my-stream',
    topic = 'events',
    'source.offset' = 'earliest',
    format = 'raw_string'
);

CREATE TABLE results (
    value TEXT,
    partition INT,
    offset_id BIGINT
) WITH (
    connector = 'iggy',
    type = 'sink',
    endpoint = 'localhost:8090',
    'auth.username' = 'iggy',
    'auth.password' = '{{ IGGY_PASSWORD }}',
    'tls.enabled' = 'true',
    'tls.ca' = '/etc/ssl/iggy-ca.pem',
    stream = 'my-stream',
    topic = 'results',
    'sink.partition_id' = 1,
    format = 'json'
);

INSERT INTO results SELECT value, partition, offset_id FROM events;
