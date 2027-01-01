# Phase 10 — BrokerStatus metrics export tests.
#
# Exercises the read-only projections BrokerStatus.to_prometheus() and
# BrokerStatus.to_json(): Prometheus exposition text, single-line JSON, and
# JSON string escaping of the node name / vhost. No broker engine involved.

from hyrxmq.status import BrokerStatus

from hyrx.testing import check


def expect_contains(haystack: String, needle: String, message: String) raises:
    check(haystack.find(needle) >= 0, message + " :: missing " + needle)


def known_status() -> BrokerStatus:
    var s = BrokerStatus()
    s.node_name = "hyrxmq@localhost"
    s.vhost = "/"
    s.uptime = True
    s.ready = True
    s.listening = False
    s.queues = 2
    s.consumers = 1
    s.messages_ready = 7
    s.messages_unacked = 3
    s.channels = 2
    s.messages_published = 42
    s.messages_delivered = 42
    s.messages_acked = 42
    s.messages_rejected = 4
    s.active_connections = 5
    s.bytes_received = 10
    s.bytes_sent = 11
    s.refused_connections = 6
    s.content_errors = 7
    s.inflight_publish_bytes = 12
    s.inflight_publish_bytes_limit = 13
    s.memory_rejections = 8
    s.queue_rejections = 2
    s.auth_failures = 9
    return s^


def test_prometheus_lines() raises:
    var s = known_status()
    var text = s.to_prometheus()

    check(text.find("hyrxmq_queues 2") >= 0, "queues gauge value")
    check(text.find("hyrxmq_messages_ready 7") >= 0, "ready message gauge")
    check(text.find("hyrxmq_messages_unacked 3") >= 0, "unacked message gauge")
    check(text.find("hyrxmq_channels 2") >= 0, "channel gauge")
    check(text.find("hyrxmq_consumers 1") >= 0, "consumers gauge value")
    check(text.find("hyrxmq_messages_rejected 4") >= 0, "rejected message counter")
    check(text.find("hyrxmq_active_connections 5") >= 0, "active connection gauge")
    check(text.find("hyrxmq_bytes_received_total 10") >= 0, "received AMQP byte counter")
    check(text.find("hyrxmq_bytes_sent_total 11") >= 0, "sent AMQP byte counter")
    check(text.find("hyrxmq_inflight_publish_bytes 12") >= 0, "in-flight publish memory gauge")
    check(text.find("hyrxmq_inflight_publish_bytes_limit 13") >= 0, "in-flight publish memory limit gauge")
    check(text.find("hyrxmq_refused_connections 6") >= 0, "refused connection counter")
    check(text.find("hyrxmq_content_errors 7") >= 0, "content error counter")
    check(text.find("hyrxmq_memory_rejections 8") >= 0, "memory admission rejection counter")
    check(text.find("hyrxmq_queue_rejections 2") >= 0, "queue capacity rejection counter")
    check(text.find("hyrxmq_auth_failures 9") >= 0, "authentication failure counter")
    check(text.find("# TYPE hyrxmq_queue_rejections counter") >= 0, "queue rejection counter type")
    check(text.find("# TYPE hyrxmq_auth_failures counter") >= 0, "auth failure counter type")
    check(text.find("# TYPE hyrxmq_memory_rejections counter") >= 0, "memory rejection counter type")
    check(text.find("# TYPE hyrxmq_refused_connections counter") >= 0, "refused connection counter type")
    check(
        text.find("hyrxmq_messages_published 42") >= 0,
        "published counter value",
    )
    check(
        text.find("hyrxmq_messages_delivered 42") >= 0,
        "delivered counter value",
    )
    check(
        text.find("hyrxmq_messages_acked 42") >= 0, "acked counter value"
    )
    check(text.find("hyrxmq_up 1") >= 0, "up gauge reflects ready")
    check(text.find("hyrxmq_uptime 1") >= 0, "uptime gauge true -> 1")
    check(text.find("hyrxmq_ready 1") >= 0, "ready gauge true -> 1")
    check(text.find("hyrxmq_listening 0") >= 0, "listening gauge false -> 0")

    check(
        text.find("# TYPE hyrxmq_queues gauge") >= 0, "queues declared gauge"
    )
    check(
        text.find("# TYPE hyrxmq_consumers gauge") >= 0,
        "consumers declared gauge",
    )
    check(
        text.find("# TYPE hyrxmq_messages_published counter") >= 0,
        "published declared counter",
    )
    check(
        text.find("# TYPE hyrxmq_messages_delivered counter") >= 0,
        "delivered declared counter",
    )
    check(
        text.find("# TYPE hyrxmq_messages_acked counter") >= 0,
        "acked declared counter",
    )
    check(text.find("# TYPE hyrxmq_up gauge") >= 0, "up declared gauge")

    check(text.find("# HELP hyrxmq_queues") >= 0, "queues HELP line")


def test_histogram_prometheus_buckets_are_cumulative() raises:
    var s = BrokerStatus()
    s.publish_latency.observe(50)
    s.publish_latency.observe(200)
    s.publish_latency.observe(700)
    s.publish_latency.observe(2000)
    s.publish_latency.observe(7000)
    s.publish_latency.observe(20000)
    s.publish_latency.observe(70000)
    s.publish_latency.observe(200000)
    s.publish_latency.observe(2000000)
    var text = s.to_prometheus()
    check(text.find("hyrxmq_publish_latency_us_bucket{le=\"100\"} 1") >= 0,
          "first bucket count")
    check(text.find("hyrxmq_publish_latency_us_bucket{le=\"500\"} 2") >= 0,
          "500us bucket is cumulative")
    check(text.find("hyrxmq_publish_latency_us_bucket{le=\"1000\"} 3") >= 0,
          "1ms bucket is cumulative")
    check(text.find("hyrxmq_publish_latency_us_bucket{le=\"5000\"} 4") >= 0,
          "5ms bucket is cumulative")
    check(text.find("hyrxmq_publish_latency_us_bucket{le=\"10000\"} 5") >= 0,
          "10ms bucket is cumulative")
    check(text.find("hyrxmq_publish_latency_us_bucket{le=\"50000\"} 6") >= 0,
          "50ms bucket is cumulative")
    check(text.find("hyrxmq_publish_latency_us_bucket{le=\"100000\"} 7") >= 0,
          "100ms bucket is cumulative")
    check(text.find("hyrxmq_publish_latency_us_bucket{le=\"1000000\"} 8") >= 0,
          "1s bucket is cumulative")
    check(text.find("hyrxmq_publish_latency_us_bucket{le=\"+Inf\"} 9") >= 0,
          "infinite bucket equals total sample count")


def test_json_fields() raises:
    var s = known_status()
    var json = s.to_json()
    var want = "{\"node_name\":\"hyrxmq@localhost\",\"vhost\":\"/\","
    want += "\"uptime\":true,\"ready\":true,\"listening\":false,"
    want += "\"queues\":2,\"consumers\":1,\"messages_ready\":7,"
    want += "\"messages_unacked\":3,\"channels\":2,\"messages_published\":42,"
    want += "\"messages_delivered\":42,\"messages_acked\":42,"
    want += "\"messages_rejected\":4,\"active_connections\":5,"
    want += "\"bytes_received\":10,\"bytes_sent\":11,"
    want += "\"refused_connections\":6,\"content_errors\":7,"
    want += "\"inflight_publish_bytes\":12,\"inflight_publish_bytes_limit\":13,"
    want += "\"memory_rejections\":8,\"queue_rejections\":2,"
    want += "\"auth_failures\":9,"
    want += "\"pool_stats\":{\"allocations\":0,"
    want += "\"reuses\":0,\"capacity\":0,\"in_use\":0},"
    want += "\"publish_latency\":{\"le_100us\":0,\"le_500us\":0,\"le_1ms\":0,"
    want += "\"le_5ms\":0,\"le_10ms\":0,\"le_50ms\":0,\"le_100ms\":0,"
    want += "\"le_1s\":0,\"gt_1s\":0,\"total\":0,\"mean_us\":0},"
    want += "\"consume_latency\":{\"le_100us\":0,\"le_500us\":0,\"le_1ms\":0,"
    want += "\"le_5ms\":0,\"le_10ms\":0,\"le_50ms\":0,\"le_100ms\":0,"
    want += "\"le_1s\":0,\"gt_1s\":0,\"total\":0,\"mean_us\":0}}"
    check(json == want, "json exact serialization")

    expect_contains(json, "\"node_name\":\"hyrxmq@localhost\"", "node name")
    expect_contains(json, "\"vhost\":\"/\"", "vhost")
    expect_contains(json, "\"listening\":false", "listening false")
    expect_contains(json, "\"messages_published\":42", "published number")
    expect_contains(json, "\"messages_delivered\":42", "delivered number")
    expect_contains(json, "\"messages_acked\":42", "acked number")
    check(json.find("\n") < 0, "json must be a single line")


def test_json_escaping() raises:
    var s = BrokerStatus()
    s.node_name = "a\"b\\c"
    s.vhost = "v\\\"x"
    s.uptime = True
    s.ready = False
    s.listening = True
    s.queues = 0
    s.consumers = 0
    s.messages_published = 0
    s.messages_delivered = 0
    s.messages_acked = 0
    var json = s.to_json()
    expect_contains(json, "\"node_name\":\"a\\\"b\\\\c\"", "quote/backslash escape")
    expect_contains(json, "\"vhost\":\"v\\\\\\\"x\"", "vhost escape")
    expect_contains(json, "\"uptime\":true", "escaping keeps bools")
    expect_contains(json, "\"listening\":true", "escaping keeps listening bool")


def test_boolean_values() raises:
    var s = BrokerStatus()
    s.uptime = True
    s.ready = False
    s.listening = True
    var text = s.to_prometheus()
    check(text.find("hyrxmq_up 0") >= 0, "up 0 when not ready")
    check(text.find("hyrxmq_ready 0") >= 0, "ready 0 when not ready")
    check(text.find("hyrxmq_uptime 1") >= 0, "uptime 1")
    check(text.find("hyrxmq_listening 1") >= 0, "listening 1")
    var json = s.to_json()
    expect_contains(json, "\"uptime\":true", "json uptime true")
    expect_contains(json, "\"ready\":false", "json ready false")


def main() raises:
    test_prometheus_lines()
    test_histogram_prometheus_buckets_are_cumulative()
    test_json_fields()
    test_json_escaping()
    test_boolean_values()
    print("PHASE10_METRICS_EXPORT_TEST=PASS")
