"""Failure injector for AMQP stress testing.

Simulates production failure conditions to measure broker resilience:
- Network interruptions (TCP reset, partition simulation)
- Connection drops mid-publish
- Channel errors (publish to non-existent exchange, bad routing)
- Queue exhaustion / memory pressure
- Consumer cancellation storms
- Rapid connect/disconnect cycles
- Malformed AMQP frames (via raw socket)

Each failure scenario runs as an independent test, recording:
- Recovery time (time from fault to broker accepting work again)
- Error rate during fault
- Data loss (messages published but not consumed)
- Broker stability (did it crash? OOM? deadlock?)
"""
import os
import socket
import struct
import sys
import threading
import time

import pika
import pika.exceptions


def _connect(url, heartbeat=0):
    params = pika.URLParameters(url)
    params.heartbeat = heartbeat
    return pika.BlockingConnection(params)


def _make_body(size):
    return os.urandom(size)


# ---------------------------------------------------------------------------
# Scenario: connection drop mid-publish
# ---------------------------------------------------------------------------
def scenario_connection_drop(url, queue_name, body_size, num_messages,
                             drop_at, metrics):
    """Publish drop_at messages, kill the connection, reconnect, continue.

    drop_at: index of message where connection is severed.
    """
    body = _make_body(body_size)

    # Phase 1: publish up to drop_at
    conn = _connect(url)
    ch = conn.channel()
    ch.queue_declare(queue=queue_name, durable=False, auto_delete=True)

    published = 0
    for i in range(drop_at):
        ch.basic_publish(exchange='', routing_key=queue_name, body=body)
        published += 1

    # Phase 2: kill connection without clean close
    t_kill = time.monotonic()
    try:
        conn._impl._transport._writer.close()
    except Exception:
        pass
    try:
        conn.close()
    except Exception:
        pass

    # Phase 3: wait, then reconnect and continue
    time.sleep(0.5)
    t_reconnect_start = time.monotonic()
    reconnected = False
    for attempt in range(20):
        try:
            conn = _connect(url)
            ch = conn.channel()
            ch.queue_declare(queue=queue_name, durable=False, auto_delete=True)
            reconnected = True
            break
        except Exception:
            time.sleep(0.5)

    t_reconnected = time.monotonic()
    recovery_ms = (t_reconnected - t_reconnect_start) * 1000

    remaining = num_messages - published
    for i in range(max(0, remaining)):
        try:
            ch.basic_publish(exchange='', routing_key=queue_name, body=body)
            published += 1
        except Exception:
            break

    try:
        conn.close()
    except Exception:
        pass

    metrics.record_scenario('connection_drop', {
        'published_before': drop_at,
        'published_after': published - drop_at,
        'total_published': published,
        'target': num_messages,
        'recovery_ms': round(recovery_ms, 2),
        'reconnected': reconnected,
    })


# ---------------------------------------------------------------------------
# Scenario: channel error (invalid exchange)
# ---------------------------------------------------------------------------
def scenario_channel_error(url, body_size, num_messages, error_at, metrics):
    """Publish to a non-existent exchange at error_at, causing channel close."""
    body = _make_body(body_size)
    conn = _connect(url)
    ch = conn.channel()

    published = 0
    for i in range(num_messages):
        if i == error_at:
            try:
                ch.basic_publish(exchange='nonexistent_exchange',
                                 routing_key='key', body=body)
            except Exception:
                pass
            # channel is now closed — reopen
            try:
                ch = conn.channel()
            except Exception:
                break
        else:
            try:
                ch.basic_publish(exchange='', routing_key='test_queue',
                                 body=body)
                published += 1
            except Exception:
                try:
                    ch = conn.channel()
                except Exception:
                    break

    try:
        conn.close()
    except Exception:
        pass

    metrics.record_scenario('channel_error', {
        'published': published,
        'target': num_messages,
        'error_at': error_at,
    })


# ---------------------------------------------------------------------------
# Scenario: rapid connect/disconnect
# ---------------------------------------------------------------------------
def scenario_rapid_reconnect(url, queue_name, num_cycles, metrics):
    """Open connection, declare queue, close. Repeat num_cycles times."""
    start = time.monotonic()
    successes = 0
    failures = 0

    for i in range(num_cycles):
        try:
            conn = _connect(url)
            ch = conn.channel()
            ch.queue_declare(queue=queue_name, durable=False, auto_delete=True)
            ch.queue_delete(queue=queue_name)
            conn.close()
            successes += 1
        except Exception:
            failures += 1
            time.sleep(0.1)

    elapsed = time.monotonic() - start
    metrics.record_scenario('rapid_reconnect', {
        'cycles': num_cycles,
        'successes': successes,
        'failures': failures,
        'elapsed_s': round(elapsed, 3),
        'cycles_per_s': round(num_cycles / elapsed, 1) if elapsed > 0 else 0,
    })


# ---------------------------------------------------------------------------
# Scenario: consumer cancellation storm
# ---------------------------------------------------------------------------
def scenario_consumer_storm(url, queue_name, body_size, num_consumers,
                            num_messages, metrics):
    """Cancel live consumers independently, then drain the remaining queue.

    Each BlockingConnection is owned by its consumer thread. Cancellation is
    performed by that same thread (Pika connections are not thread-safe), not
    by sending another connection's consumer tag on the publisher channel.
    """
    body = _make_body(body_size)
    publisher = _connect(url)
    publisher_ch = publisher.channel()
    # Keep the queue alive after the final consumer is cancelled so the
    # second publish batch can be accounted for by a later basic.get drain.
    publisher_ch.queue_declare(queue=queue_name, durable=False, auto_delete=False)

    consumed = [0] * num_consumers
    consumer_tags = [None] * num_consumers
    consumer_errors = []
    stop = threading.Event()
    cancel = threading.Event()
    lock = threading.Lock()
    ready = threading.Event()
    cancelled = threading.Event()
    ready_count = 0
    cancelled_count = 0

    def consumer_fn(index):
        nonlocal ready_count, cancelled_count
        conn = None
        try:
            conn = _connect(url)
            ch = conn.channel()
            ch.basic_qos(prefetch_count=10)

            def on_message(channel, method, properties, message_body):
                with lock:
                    consumed[index] += 1
                channel.basic_ack(delivery_tag=method.delivery_tag)

            tag = ch.basic_consume(
                queue=queue_name, on_message_callback=on_message, auto_ack=False
            )
            with lock:
                consumer_tags[index] = tag
                ready_count += 1
                if ready_count == num_consumers:
                    ready.set()

            did_cancel = False
            while not stop.is_set():
                conn.process_data_events(time_limit=0.05)
                if cancel.is_set() and not did_cancel:
                    ch.basic_cancel(tag)
                    did_cancel = True
                    with lock:
                        cancelled_count += 1
                        if cancelled_count == num_consumers:
                            cancelled.set()
        except Exception as exc:
            with lock:
                consumer_errors.append(f"consumer-{index}: {type(exc).__name__}: {exc}")
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    pass

    threads = [
        threading.Thread(target=consumer_fn, args=(i,), daemon=True)
        for i in range(num_consumers)
    ]
    for thread in threads:
        thread.start()

    if not ready.wait(timeout=10):
        stop.set()
        for thread in threads:
            thread.join(timeout=3)
        publisher.close()
        raise TimeoutError(
            f"only {ready_count}/{num_consumers} consumers registered"
        )

    first_batch = num_messages // 2
    second_batch = num_messages - first_batch
    for _ in range(first_batch):
        publisher_ch.basic_publish("", queue_name, body)

    # Wait for active consumers to take some work, but do not require every
    # first-batch message to be consumed before issuing cancellation.
    first_deadline = time.monotonic() + 2.0
    while time.monotonic() < first_deadline:
        with lock:
            current = sum(consumed)
        if current >= min(first_batch, num_consumers):
            break
        time.sleep(0.02)

    cancel.set()
    if not cancelled.wait(timeout=10):
        stop.set()
        for thread in threads:
            thread.join(timeout=3)
        publisher.close()
        raise TimeoutError(
            f"only {cancelled_count}/{num_consumers} consumers acknowledged cancellation"
        )

    # All consumer subscriptions are now cancelled. These messages must
    # remain queued and be available to a subsequent consumer/get operation.
    for _ in range(second_batch):
        publisher_ch.basic_publish("", queue_name, body)

    stop.set()
    for thread in threads:
        thread.join(timeout=5)

    # Drain what remains through basic.get on the publisher's own channel.
    drained = 0
    while True:
        method, _properties, received_body = publisher_ch.basic_get(
            queue=queue_name, auto_ack=False
        )
        if method is None:
            break
        if received_body != body:
            publisher.close()
            raise AssertionError("consumer-storm drain returned a corrupt body")
        publisher_ch.basic_ack(method.delivery_tag)
        drained += 1

    total_consumed = sum(consumed) + drained
    publisher.close()
    if consumer_errors:
        raise RuntimeError("; ".join(consumer_errors))
    if total_consumed != num_messages:
        raise AssertionError(
            f"consumer storm lost/duplicated work: consumed={sum(consumed)} "
            f"drained={drained} target={num_messages}"
        )

    metrics.record_scenario('consumer_storm', {
        'consumers': num_consumers,
        'registered': len([tag for tag in consumer_tags if tag is not None]),
        'cancelled': cancelled_count,
        'messages_published': num_messages,
        'messages_consumed_before_cancel': sum(consumed),
        'messages_drained_after_cancel': drained,
        'messages_accounted': total_consumed,
        'per_consumer': consumed,
    })


# ---------------------------------------------------------------------------
# Scenario: queue exhaustion (backpressure)
# ---------------------------------------------------------------------------
def scenario_queue_exhaustion(url, queue_name, body_size, publish_count,
                              prefetch, metrics):
    """Publish many messages, single slow consumer. Measures backpressure."""
    body = _make_body(body_size)
    conn = _connect(url)
    ch = conn.channel()
    ch.queue_declare(queue=queue_name, durable=False, auto_delete=True)
    ch.basic_qos(prefetch_count=prefetch)

    # publish burst
    t0 = time.monotonic()
    published = 0
    blocked = False
    for _ in range(publish_count):
        try:
            ch.basic_publish(exchange='', routing_key=queue_name, body=body)
            published += 1
        except pika.exceptions.ChannelClosed as e:
            metrics.record_error('exhaustion', str(e),
                                 time.monotonic() - t0)
            blocked = True
            try:
                ch = conn.channel()
            except Exception:
                break
        except Exception as e:
            metrics.record_error('exhaustion', str(e),
                                 time.monotonic() - t0)
            blocked = True
            break

    t_publish_done = time.monotonic()
    publish_time_ms = (t_publish_done - t0) * 1000

    # slow consumer: take 10ms per message
    consumed = 0
    def on_msg(c_, m, p, b_):
        nonlocal consumed
        consumed += 1
        time.sleep(0.01)
        c_.basic_ack(delivery_tag=m.delivery_tag)

    ch.basic_consume(queue=queue_name, on_message_callback=on_msg)
    t_drain_start = time.monotonic()
    while consumed < published:
        try:
            conn.process_data_events(time_limit=0.1)
        except Exception:
            break
    t_drain_done = time.monotonic()
    drain_time_ms = (t_drain_done - t_drain_start) * 1000

    try:
        conn.close()
    except Exception:
        pass

    metrics.record_scenario('queue_exhaustion', {
        'published': published,
        'target': publish_count,
        'consumed': consumed,
        'blocked': blocked,
        'publish_time_ms': round(publish_time_ms, 2),
        'drain_time_ms': round(drain_time_ms, 2),
        'prefetch': prefetch,
    })


# ---------------------------------------------------------------------------
# Scenario: malformed AMQP frame (raw socket)
# ---------------------------------------------------------------------------
def scenario_malformed_frame(host, port, num_frames, metrics):
    """Inject malformed frames after a valid AMQP protocol-header handshake.

    A fresh connection is used for each hostile frame because a correct broker
    is expected to close the offending connection. After the complete input
    budget, a final valid AMQP header proves that the broker is still serving.
    """
    amqp_header = b"AMQP\\x00\\x00\\x09\\x01"
    start = time.monotonic()
    attempted = 0
    sent = 0
    send_errors = 0
    handshake_errors = 0
    connections = 0

    def malformed_payload(index):
        if index % 4 == 0:
            # Invalid frame-type octet, otherwise complete frame envelope.
            body = os.urandom(16)
            return struct.pack(">BHI", 99, 0, len(body)) + body + b"\\xCE"
        if index % 4 == 1:
            # Legal frame type, impossible channel/payload layout.
            body = b"\\x00\\x3C"  # too short to hold class + method + args
            return struct.pack(">BHI", 1, 1, len(body)) + body + b"\\xCE"
        if index % 4 == 2:
            # Complete zero-body heartbeat with invalid frame-end marker.
            return struct.pack(">BHI", 8, 0, 0) + b"\\x00"
        # Truncated declared body: declared 64 bytes, send only 7.
        body = os.urandom(7)
        return struct.pack(">BHI", 1, 1, 64) + body

    for index in range(num_frames):
        sock = None
        try:
            sock = socket.create_connection((host, port), timeout=2.0)
            sock.settimeout(2.0)
            sock.sendall(amqp_header)
            response = sock.recv(4096)
            if not response:
                handshake_errors += 1
                continue
            connections += 1

            payload = malformed_payload(index)
            attempted += 1
            try:
                sock.sendall(payload)
                sent += 1
            except (OSError, BrokenPipeError, ConnectionResetError):
                # The peer may reject the frame as soon as its header arrives;
                # this is an expected transport outcome for malformed input.
                send_errors += 1
        except (OSError, TimeoutError, ConnectionError):
            handshake_errors += 1
        finally:
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass

    # Confirm the broker did not merely survive by refusing all subsequent
    # clients. The final well-formed header must receive an AMQP start frame.
    survived = False
    probe = None
    try:
        probe = socket.create_connection((host, port), timeout=3.0)
        probe.settimeout(3.0)
        probe.sendall(amqp_header)
        survived = bool(probe.recv(4096))
    except OSError:
        survived = False
    finally:
        if probe is not None:
            probe.close()

    elapsed = time.monotonic() - start
    metrics.record_scenario('malformed_frame', {
        'frames_attempted': attempted,
        'frames_sent': sent,
        'target': num_frames,
        'connections_handshaken': connections,
        'handshake_errors': handshake_errors,
        'send_errors': send_errors,
        'broker_survived': survived,
        'elapsed_s': round(elapsed, 3),
    })
    if attempted != num_frames:
        raise AssertionError(
            f"only {attempted}/{num_frames} malformed frame cases reached "
            f"the established protocol state"
        )
    if not survived:
        raise AssertionError("broker did not accept a fresh AMQP connection after malformed frames")


# ---------------------------------------------------------------------------
# Scenario: sustained heartbeat starvation
# ---------------------------------------------------------------------------
def scenario_heartbeat_starve(url, queue_name, body_size, duration_s,
                              metrics):
    """Establish connection, then stall the event loop (simulate slow consumer).
    Broker should either close the connection or keep it alive per heartbeat."""
    body = _make_body(body_size)
    conn = _connect(url, heartbeat=5)
    ch = conn.channel()
    ch.queue_declare(queue=queue_name, durable=False, auto_delete=True)

    start = time.monotonic()
    published = 0
    heartbeat_ok = True

    try:
        while time.monotonic() - start < duration_s:
            try:
                ch.basic_publish(exchange='', routing_key=queue_name,
                                 body=body)
                published += 1
            except Exception:
                heartbeat_ok = False
                break
            # intentionally stall: do NOT process events
            time.sleep(0.5)

        # try to recover
        ch2 = conn.channel()
        ch2.queue_declare(queue=queue_name, durable=False, auto_delete=True)
    except Exception:
        heartbeat_ok = False

    try:
        conn.close()
    except Exception:
        pass

    metrics.record_scenario('heartbeat_starve', {
        'duration_s': duration_s,
        'published': published,
        'heartbeat_ok': heartbeat_ok,
    })


SCENARIOS = {
    'connection_drop': scenario_connection_drop,
    'channel_error': scenario_channel_error,
    'rapid_reconnect': scenario_rapid_reconnect,
    'consumer_storm': scenario_consumer_storm,
    'queue_exhaustion': scenario_queue_exhaustion,
    'malformed_frame': scenario_malformed_frame,
    'heartbeat_starve': scenario_heartbeat_starve,
}
