#!/usr/bin/env python3
"""RabbitMQ reference baseline for the HyrxMQ real-client interop gate (audit 11/12).

Exercises the AMQP lifecycle a real client performs and prints a per-step
PASS/FAIL table. This is the REFERENCE behavior capture: it MUST pass against
the running RabbitMQ, validating the harness itself and recording what
"correct AMQP" looks like for the differential matrix.

Run:
    /tmp/amqp-venv/bin/python scripts/interop/pika_lifecycle.py
Defaults: 127.0.0.1:5672 admin/password (override via RABBIT_HOST/RABBIT_PORT/
RABBIT_USER/RABBIT_PASS env).

Exit 0 iff every recorded step is PASS (a real gate, not a print-and-hope).
"""
import os
import sys
import time
import traceback

import pika

HOST = os.environ.get("RABBIT_HOST", "127.0.0.1")
PORT = int(os.environ.get("RABBIT_PORT", "5672"))
USER = os.environ.get("RABBIT_USER", "admin")
PW = os.environ.get("RABBIT_PASS", "password")
VHOST = "/"
EXCH = "hyrx.interop.x"
Q = "hyrx.interop.q"
RK = "hyrx.key"

STEPS = []


def record(name, ok, detail=""):
    STEPS.append((name, "PASS" if ok else "FAIL", detail))
    print("[%s] %s%s" % ("PASS" if ok else "FAIL", name,
                          ("  :: " + detail) if detail else ""))
    return ok


def new_conn(vhost=VHOST, user=USER, pw=PW, timeout=6):
    creds = pika.PlainCredentials(user, pw)
    params = pika.ConnectionParameters(
        host=HOST, port=PORT, virtual_host=vhost, credentials=creds,
        connection_attempts=1, retry_delay=0.2, socket_timeout=timeout,
        blocked_connection_timeout=timeout, heartbeat=2,
    )
    return pika.BlockingConnection(params)


def main():
    print("HyrxMQ interop REFERENCE baseline")
    print("  client : pika %s" % pika.__version__)
    print("  broker : %s:%d vhost=%r" % (HOST, PORT, VHOST))
    conn = None
    ch = None
    gen = None
    try:
        # 1 connect + 2 authenticate (successful PLAIN handshake)
        try:
            t0 = time.monotonic()
            conn = new_conn()
            sp = conn._impl.server_properties
            record("connect", True, "in %.0f ms; server=%s v%s (%s)" % (
                (time.monotonic() - t0) * 1000, sp.get("product"),
                sp.get("version"), sp.get("platform")))
        except Exception as e:
            record("connect", False, "%s: %s" % (type(e).__name__, e))
            raise

        # 2b authenticate is actually enforced: wrong creds must be refused
        try:
            bad = new_conn(user=USER, pw="definitely-wrong-" + USER)
            record("authenticate (negative)", False, "bad password accepted")
            bad.close()
        except Exception as e:
            accepted = "ProbableAuthenticationError" in type(e).__name__ or \
                "ACCESS_REFUSED" in str(e) or "403" in str(e)
            record("authenticate (negative)", accepted,
                   "refused via %s" % type(e).__name__)

        # 3 open vhost "/"
        cur_vhost = conn._impl.params.virtual_host
        record("open vhost '/'", bool(conn.is_open) and cur_vhost == VHOST,
               "vhost=%r" % cur_vhost)

        # 4 open channel
        try:
            ch = conn.channel()
            record("channel.open", ch.is_open, "channel_number=%s" % ch.channel_number)
            # Create a dedicated probe queue before the idle interval; the
            # lifecycle queue Q is declared later in the normal test sequence.
            heartbeat_queue = "hyrx.heartbeat.probe"
            ch.queue_declare(queue=heartbeat_queue, exclusive=True, auto_delete=True)
            # Keep Pika's I/O loop active across >2 negotiated heartbeat
            # intervals, then issue a passive RPC on the same channel.
            until = time.monotonic() + 5.5
            while time.monotonic() < until:
                conn.process_data_events(time_limit=0.5)
            ch.queue_declare(queue=heartbeat_queue, passive=True)
            record("heartbeat liveness", conn.is_open and ch.is_open,
                   "2s negotiated; 5.5s idle; passive queue declare succeeded")
        except Exception as e:
            record("channel.open", False, "%s: %s" % (type(e).__name__, e))

        # 5 exchange.declare (direct)
        try:
            ch.exchange_declare(exchange=EXCH, exchange_type="direct",
                                durable=False, auto_delete=True)
            record("exchange.declare", True, "direct '%s'" % EXCH)
        except Exception as e:
            record("exchange.declare", False, "%s: %s" % (type(e).__name__, e))

        # 6 queue.declare
        # NOTE (real broker behavior captured): RabbitMQ 4.3.5 rejects
        # transient NON-exclusive queues by default (541 INTERNAL_ERROR,
        # feature `transient_nonexcl_queues` deprecated). An EXCLUSIVE queue is
        # the correct way to get a short-lived, auto-cleaned-up test queue.
        try:
            qd = ch.queue_declare(queue=Q, durable=False, exclusive=True)
            record("queue.declare", True,
                   "msg_count=%s consumer_count=%s (exclusive)" % (qd.method.message_count,
                                                                    qd.method.consumer_count))
        except Exception as e:
            record("queue.declare", False, "%s: %s" % (type(e).__name__, e))

        # 7 queue.bind
        try:
            ch.queue_bind(queue=Q, exchange=EXCH, routing_key=RK)
            record("queue.bind", True, "%s -[%s]-> %s" % (EXCH, RK, Q))
        except Exception as e:
            record("queue.bind", False, "%s: %s" % (type(e).__name__, e))

        # 8 basic.publish (message A)
        try:
            ch.basic_publish(exchange=EXCH, routing_key=RK, body=b"body-A",
                             properties=pika.BasicProperties(delivery_mode=1))
            conn.process_data_events(time_limit=1)
            record("basic.publish", True, "body-A")
        except Exception as e:
            record("basic.publish", False, "%s: %s" % (type(e).__name__, e))

        # 9 basic.consume (register a manual-ack pull generator)
        try:
            gen = iter(ch.consume(queue=Q, auto_ack=False,
                                  inactivity_timeout=3))
            record("basic.consume", True, "auto_ack=False, inactivity_timeout=3s")
        except Exception as e:
            record("basic.consume", False, "%s: %s" % (type(e).__name__, e))

        # 10 delivery received (pull A)
        delivery_A = None
        try:
            got = next(gen)
            assert got is not None, "no delivery (timed out)"
            method, props, body = got
            delivery_A = method
            ok = body == b"body-A" and method.routing_key == RK
            record("delivery received", ok,
                   "body=%r exchange=%r rk=%r redelivered=%s" %
                   (body, method.exchange, method.routing_key, method.redelivered))
        except Exception as e:
            record("delivery received", False, "%s: %s" % (type(e).__name__, e))

        # 11 basic.ack (A)
        try:
            ch.basic_ack(delivery_A.delivery_tag)
            conn.process_data_events(time_limit=1)
            record("basic.ack", True, "delivery_tag=%s" % delivery_A.delivery_tag)
        except Exception as e:
            record("basic.ack", False, "%s: %s" % (type(e).__name__, e))

        # 12 prefetch / QoS
        try:
            ch.basic_qos(prefetch_count=10)
            record("prefetch/QoS (basic.qos)", True, "prefetch_count=10")
        except Exception as e:
            record("prefetch/QoS (basic.qos)", False, "%s: %s" % (type(e).__name__, e))

        # publish message B to exercise nack/redelivery, then pull it
        delivery_B = None
        try:
            ch.basic_publish(exchange=EXCH, routing_key=RK, body=b"body-B")
            got = next(gen)
            assert got is not None, "no delivery for B (timed out)"
            delivery_B = got[0]
            record("delivery received (B, pre-nack)", True,
                   "body=%r" % got[2])
        except Exception as e:
            record("delivery received (B, pre-nack)", False,
                   "%s: %s" % (type(e).__name__, e))

        # 13 basic.nack(requeue=True) on B
        try:
            ch.basic_nack(delivery_B.delivery_tag, requeue=True)
            conn.process_data_events(time_limit=1)
            record("basic.nack(requeue=True)", True,
                   "delivery_tag=%s" % delivery_B.delivery_tag)
        except Exception as e:
            record("basic.nack(requeue=True)", False,
                   "%s: %s" % (type(e).__name__, e))

        # 14 redelivery observed (B again, redelivered flag set)
        try:
            got = next(gen)
            assert got is not None, "no redelivery (timed out)"
            method2, _p2, body2 = got
            ok = body2 == b"body-B" and method2.redelivered is True
            record("redelivery observed", ok,
                   "body=%r redelivered=%s" % (body2, method2.redelivered))
            ch.basic_ack(method2.delivery_tag)  # settle B
            conn.process_data_events(time_limit=1)
        except Exception as e:
            record("redelivery observed", False, "%s: %s" % (type(e).__name__, e))

        # 14 basic.reject(requeue=True) on C, then verify redelivery flag.
        try:
            ch.basic_publish(exchange=EXCH, routing_key=RK, body=b"body-C")
            got = next(gen)
            assert got is not None, "no delivery for C (timed out)"
            delivery_C = got[0]
            assert got[2] == b"body-C", "body-C mismatch before reject"
            ch.basic_reject(delivery_C.delivery_tag, requeue=True)
            got2 = next(gen)
            assert got2 is not None, "no redelivery after basic.reject"
            method3, _p3, body3 = got2
            ok = body3 == b"body-C" and method3.redelivered is True
            record("basic.reject(requeue=True) redelivery", ok,
                   "body=%r redelivered=%s" % (body3, method3.redelivered))
            if ok:
                ch.basic_ack(method3.delivery_tag)
                conn.process_data_events(time_limit=1)
        except Exception as e:
            record("basic.reject(requeue=True) redelivery", False,
                   "%s: %s" % (type(e).__name__, e))

        # 15 basic.qos prefetch=1: one outstanding delivery until ack.
        try:
            ch.basic_qos(prefetch_count=1)
            for body in (b"body-D1", b"body-D2", b"body-D3"):
                ch.basic_publish(exchange=EXCH, routing_key=RK, body=body)
            first = next(gen)
            assert first is not None and first[0] is not None, "no first QoS delivery"
            first_method, _first_props, first_body = first
            assert first_body == b"body-D1", "first QoS body mismatch"
            blocked = next(gen)
            if blocked is not None and blocked[0] is not None:
                ch.basic_ack(blocked[0].delivery_tag)
                raise AssertionError("prefetch=1 allowed second unacked delivery")
            ch.basic_ack(first_method.delivery_tag)
            second = next(gen)
            assert second is not None and second[0] is not None, "second delivery not released after ack"
            assert second[2] == b"body-D2", "second QoS body mismatch"
            ch.basic_ack(second[0].delivery_tag)
            third = next(gen)
            assert third is not None and third[0] is not None, "third delivery not released after ack"
            assert third[2] == b"body-D3", "third QoS body mismatch"
            ch.basic_ack(third[0].delivery_tag)
            conn.process_data_events(time_limit=0.5)
            record("basic.qos prefetch=1 enforcement", True,
                   "one unacked delivery at a time; each ack released the next")
        except Exception as e:
            record("basic.qos prefetch=1 enforcement", False,
                   "%s: %s" % (type(e).__name__, e))

        # 16 publisher confirms and mandatory basic.return (separate channel:
        # AMQP confirm mode and transactions are mutually exclusive).
        try:
            confirm_ch = conn.channel()
            confirm_ch.confirm_delivery()
            confirm_queue = "hyrx.pika.confirm.q"
            confirm_ch.queue_declare(queue=confirm_queue, exclusive=True, auto_delete=True)
            # Pika's BlockingChannel.basic_publish() returns None on ACK;
            # it raises NackError/UnroutableError on a negative outcome.
            # A truthy return value is not part of Pika's confirm API.
            confirm_ch.basic_publish(
                exchange="", routing_key=confirm_queue, body=b"pika-confirmed",
                mandatory=True,
            )
            got_confirmed = confirm_ch.basic_get(confirm_queue, auto_ack=False)
            ok = (
                got_confirmed[0] is not None
                and got_confirmed[2] == b"pika-confirmed"
            )
            if got_confirmed[0] is not None:
                confirm_ch.basic_ack(got_confirmed[0].delivery_tag)
            record("publisher confirms", ok, "routed publish acknowledged and body retrievable")
            try:
                confirm_ch.basic_publish(
                    exchange=EXCH, routing_key="hyrx.pika.unroutable",
                    body=b"pika-unroutable", mandatory=True,
                )
                record("mandatory basic.return", False, "unroutable mandatory publish was not returned")
            except pika.exceptions.UnroutableError as e:
                returned = getattr(e, "messages", [])
                reply_code = returned[0].method.reply_code if returned else None
                record("mandatory basic.return", reply_code == 312,
                       "basic.return replyCode=%s" % reply_code)
            confirm_ch.close()
        except Exception as e:
            record("publisher confirms / mandatory return", False,
                   "%s: %s" % (type(e).__name__, e))

        # 17 two independent consumers on one channel/connection.
        try:
            mc_ch = conn.channel()
            mc_queue = "hyrx.pika.multiple-consumers"
            mc_ch.queue_declare(queue=mc_queue, exclusive=True, auto_delete=True)
            seen = {"a": 0, "b": 0}
            consumer_tags = []

            def on_mc_delivery(channel, method, properties, body):
                key = "a" if method.consumer_tag == consumer_tags[0] else "b"
                seen[key] += 1
                channel.basic_ack(method.delivery_tag)
                if seen["a"] + seen["b"] == 6:
                    channel.stop_consuming()

            consumer_tags.append(mc_ch.basic_consume(
                queue=mc_queue, on_message_callback=on_mc_delivery, auto_ack=False
            ))
            consumer_tags.append(mc_ch.basic_consume(
                queue=mc_queue, on_message_callback=on_mc_delivery, auto_ack=False
            ))
            for i in range(6):
                mc_ch.basic_publish("", mc_queue, ("pika-mc-%d" % i).encode("ascii"))
            mc_ch.start_consuming()
            ok = seen["a"] > 0 and seen["b"] > 0 and seen["a"] + seen["b"] == 6
            record("multiple consumers per connection", ok,
                   "one channel, two tags, deliveries=%s" % seen)
            mc_ch.close()
        except Exception as e:
            record("multiple consumers per connection", False,
                   "%s: %s" % (type(e).__name__, e))

        # 18 channel transactions: staging, commit visibility and rollback.
        try:
            tx_ch = conn.channel()
            tx_ch.tx_select()
            tx_queue = "hyrx.pika.transactions"
            tx_ch.queue_declare(queue=tx_queue, exclusive=True, auto_delete=True)
            tx_ch.basic_publish("", tx_queue, b"pika-tx-commit")
            staged = tx_ch.basic_get(tx_queue, auto_ack=False)
            staged_hidden = staged[0] is None
            tx_ch.tx_commit()
            committed = tx_ch.basic_get(tx_queue, auto_ack=False)
            commit_ok = committed[0] is not None and committed[2] == b"pika-tx-commit"
            if committed[0] is not None:
                tx_ch.basic_ack(committed[0].delivery_tag)
            tx_ch.basic_publish("", tx_queue, b"pika-tx-rollback")
            tx_ch.tx_rollback()
            rolled_back = tx_ch.basic_get(tx_queue, auto_ack=False)
            rollback_ok = rolled_back[0] is None
            record("transactions", staged_hidden and commit_ok and rollback_ok,
                   "uncommitted hidden; commit visible; rollback discarded")
            tx_ch.close()
        except Exception as e:
            record("transactions", False, "%s: %s" % (type(e).__name__, e))

        # 19 channel close
        # 16 channel close
        try:
            if ch.is_open:
                ch.close()
            record("channel.close", not ch.is_open, "closed")
        except Exception as e:
            record("channel.close", not ch.is_open, "%s (state=%s)" % (
                type(e).__name__, "closed" if not ch.is_open else "open"))

        # 16 connection close
        try:
            if conn.is_open:
                conn.close()
            record("connection.close", not conn.is_open, "closed")
        except Exception as e:
            record("connection.close", not conn.is_open, "%s (state=%s)" % (
                type(e).__name__, "closed" if not conn.is_open else "open"))

        # 17 reconnect (fresh connection + channel + passive declare works)
        try:
            c2 = new_conn()
            ch2 = c2.channel()
            ch2.queue_declare(queue=Q, passive=True)  # queue gone (auto_delete) -> may fail; tolerate by direct declare
            record("reconnect", c2.is_open and ch2.is_open, "reconnected + new channel")
            ch2.close()
            c2.close()
        except Exception:
            # passive may raise NotFound if auto_delete already removed Q; retry with plain reconnect
            try:
                c2 = new_conn()
                ch2 = c2.channel()
                ok = c2.is_open and ch2.is_open
                record("reconnect", ok, "reconnected (fresh conn+channel)")
                ch2.close()
                c2.close()
            except Exception as e:
                record("reconnect", False, "%s: %s" % (type(e).__name__, e))
                traceback.print_exc()

    finally:
        # best-effort teardown; never mask the recorded outcome
        for closer in (lambda: ch and ch.is_open and ch.close(),
                       lambda: conn and conn.is_open and conn.close()):
            try:
                closer()
            except Exception:
                pass

    # ---- table ----
    print("\n===================== BASELINE RESULT TABLE =====================")
    print("%-32s  %-5s  %s" % ("STEP", "STATE", "DETAIL"))
    print("-" * 78)
    fails = 0
    for name, st, detail in STEPS:
        if st == "FAIL":
            fails += 1
        print("%-32s  %-5s  %s" % (name, st, detail))
    print("-" * 78)
    total = len(STEPS)
    print("TOTAL %d   PASS %d   FAIL %d" % (total, total - fails, fails))
    verdict = "PASS" if fails == 0 else "FAIL"
    print("BASELINE VERDICT: %s" % verdict)
    return 0 if fails == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
