use std::time::{Duration, Instant};

use rdkafka::ClientContext;
use rdkafka::admin::AdminClient;

/// Waits until the broker lists a new topic. The topic exists once the controller has created it, but
/// it can take the broker a second or so to find out, especially if it has just started; until then,
/// a source finds no partitions to read.
pub async fn wait_for_topic(client: &AdminClient<impl ClientContext>, topic: &str) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let metadata = client
            .inner()
            .fetch_metadata(None, Duration::from_secs(10))
            .expect("fetching metadata should have worked");
        if metadata
            .topics()
            .iter()
            .any(|t| t.name() == topic && !t.partitions().is_empty())
        {
            return;
        }
        assert!(Instant::now() < deadline, "{topic} was never listed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
