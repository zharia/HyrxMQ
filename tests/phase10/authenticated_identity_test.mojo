# Phase 10 — authenticated AMQP identity binding tests.
#
# Verifies strict BasicProperties.user_id decoding, absent-property compatibility,
# and the service-owned per-connection SASL identity lifecycle.

from std.collections import List

from hyrxmq.amqp_service import (
    AMQPService,
    decode_user_id_property,
)
from hyrxmq.config import HyrxMQConfig
from hyrx.testing import check


def test_user_id_only() raises:
    var props = List[UInt8]()
    props.append(3)
    props.append(UInt8(ord("b")))
    props.append(UInt8(ord("o")))
    props.append(UInt8(ord("b")))
    var malformed = False
    var value = decode_user_id_property(UInt16(0x0010), props, malformed)
    check(not malformed, "valid user_id property is well formed")
    check(value.__bool__(), "user_id property is present")
    check(value.value() == "bob", "user_id is decoded exactly")


def test_user_id_after_preceding_properties() raises:
    var props = List[UInt8]()
    # content-type = "app"
    props.append(3)
    props.append(UInt8(ord("a")))
    props.append(UInt8(ord("p")))
    props.append(UInt8(ord("p")))
    # delivery-mode = 2
    props.append(2)
    # correlation-id = "c"
    props.append(1)
    props.append(UInt8(ord("c")))
    # type = "t" (AMQP BasicProperties order places type before timestamp)
    props.append(1)
    props.append(UInt8(ord("t")))
    # timestamp = 8 bytes
    for _ in range(8):
        props.append(0)
    # user_id = "alice"
    props.append(5)
    props.append(UInt8(ord("a")))
    props.append(UInt8(ord("l")))
    props.append(UInt8(ord("i")))
    props.append(UInt8(ord("c")))
    props.append(UInt8(ord("e")))
    var flags = UInt16(0x9470)
    var malformed = False
    var value = decode_user_id_property(flags, props, malformed)
    check(not malformed, "preceding AMQP properties are well formed")
    check(value.__bool__(), "user_id follows preceding AMQP properties")
    check(value.value() == "alice", "preceding fields are skipped correctly")


def test_absent_user_id_is_compatible() raises:
    var props = List[UInt8]()
    var malformed = False
    var value = decode_user_id_property(UInt16(0), props, malformed)
    check(not malformed, "absent user_id is not malformed")
    check(not value.__bool__(), "missing user_id remains valid and absent")


def test_malformed_user_id_fails_closed() raises:
    var props = List[UInt8]()
    props.append(4)
    props.append(UInt8(ord("b")))
    props.append(UInt8(ord("o")))
    var malformed = False
    var value = decode_user_id_property(UInt16(0x0010), props, malformed)
    check(malformed, "truncated user_id is rejected")
    check(not value.__bool__(), "malformed user_id is never accepted")


def test_connection_identity_lifecycle() raises:
    var cfg = HyrxMQConfig()
    var svc = AMQPService(cfg^)
    var absent = svc.authenticated_username(77)
    check(not absent.__bool__(), "identity absent before successful authentication")
    svc._conn_username[77] = "alice"
    var present = svc.authenticated_username(77)
    check(present.__bool__(), "authenticated identity is available")
    check(present.value() == "alice", "identity accessor returns server-owned username")
    svc._cleanup_connection(77)
    var cleared = svc.authenticated_username(77)
    check(not cleared.__bool__(), "connection cleanup clears authenticated identity")


def main() raises:
    test_user_id_only()
    test_user_id_after_preceding_properties()
    test_absent_user_id_is_compatible()
    test_malformed_user_id_fails_closed()
    test_connection_identity_lifecycle()
    print("AUTHENTICATED_IDENTITY_TEST=PASS")
