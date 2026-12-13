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
    var value = decode_user_id_property(UInt16(0x0010), props)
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
    # timestamp = 8 bytes
    for _ in range(8):
        props.append(0)
    # type = "t"
    props.append(1)
    props.append(UInt8(ord("t")))
    # user_id = "alice"
    props.append(5)
    props.append(UInt8(ord("a")))
    props.append(UInt8(ord("l")))
    props.append(UInt8(ord("i")))
    props.append(UInt8(ord("c")))
    props.append(UInt8(ord("e")))
    var flags = UInt16(0x9470)
    var value = decode_user_id_property(flags, props)
    check(value.__bool__(), "user_id follows preceding AMQP properties")
    check(value.value() == "alice", "preceding fields are skipped correctly")


def test_absent_user_id_is_compatible() raises:
    var props = List[UInt8]()
    var value = decode_user_id_property(UInt16(0), props)
    check(not value.__bool__(), "missing user_id remains valid and absent")



def _contains_error_fragment(var value: String) -> Bool:
    var target = List[UInt8]()
    target.append(UInt8(116))  # t
    target.append(UInt8(114))  # r
    target.append(UInt8(117))  # u
    target.append(UInt8(110))  # n
    target.append(UInt8(99))   # c
    target.append(UInt8(97))   # a
    target.append(UInt8(116))  # t
    target.append(UInt8(101))  # e
    target.append(UInt8(100))  # d
    target.append(UInt8(32))   # space
    target.append(UInt8(65))   # A
    target.append(UInt8(77))   # M
    target.append(UInt8(81))   # Q
    target.append(UInt8(80))   # P
    target.append(UInt8(32))   # space
    target.append(UInt8(117))  # u
    target.append(UInt8(115))  # s
    target.append(UInt8(101))  # e
    target.append(UInt8(114))  # r
    target.append(UInt8(45))   # -
    target.append(UInt8(105))  # i
    target.append(UInt8(100))  # d
    target.append(UInt8(32))   # space
    target.append(UInt8(118))  # v
    target.append(UInt8(97))   # a
    target.append(UInt8(108))  # l
    target.append(UInt8(117))  # u
    target.append(UInt8(101))  # e
    var n = value.byte_length()
    var m = len(target)
    if n < m:
        return False
    var ptr = value.unsafe_ptr()
    for i in range(n - m + 1):
        var matched = True
        for j in range(m):
            if ptr[i + j] != target[j]:
                matched = False
                break
        if matched:
            return True
    return False

def test_malformed_user_id_fails_closed() raises:
    var props = List[UInt8]()
    props.append(4)
    props.append(UInt8(ord("b")))
    props.append(UInt8(ord("o")))
    var raised = False
    var message = String()
    try:
        var value = decode_user_id_property(UInt16(0x0010), props)
    except e:
        raised = True
        message = String(e)
    check(raised, "truncated user_id is rejected")
    check(_contains_error_fragment(message), "malformed property reports the expected error")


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
