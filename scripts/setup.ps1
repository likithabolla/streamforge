# One-time setup after `docker compose up -d`: creates the topics and registers the schema.
$topics = "wiki.recentchange", "wiki.recentchange.retry", "wiki.recentchange.dlq", "wiki.recentchange.replay"
foreach ($t in $topics) {
    $retention = if ($t -eq "wiki.recentchange") { "-c", "retention.ms=604800000" } else { @() }
    docker exec redpanda-0 rpk topic create $t -p 3 -r 3 @retention
}
python scripts/register_schema.py