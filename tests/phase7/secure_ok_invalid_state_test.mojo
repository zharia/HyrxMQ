# M3.3 — unsolicited connection.secure-ok is an invalid connection command.
#
# HyrxMQ advertises SASL PLAIN and never sends connection.secure challenges.
# A client may only send secure-ok in response to such a challenge. The broker
# must close with 503 COMMAND_INVALID and identify (10,21), never silently
# ignore the method or fabricate a secure challenge.

from std.collections import List, Optional

from hyrxmq.config import HyrxMQConfig
from hyrxmq.amqp_service import AMQPService, write_u32
from hyrx.amqp.constants import MethodID, CONNECTION_CLOSE
from hyrx.amqp.frame_codec import AMQPFrameCodec
from hyrx.testing import check


def send_secure_ok(mut svc: AMQPService, conn_id: UInt64) raises -> List[UInt8]:
    var args = List[UInt8]()
    write_u32(args, 3)
    args.append(0x61)
    args.append(0x62)
    args.append(0x63)
    var wire = AMQPFrameCodec.encode_method_frame(0, 10, 21, args^)
    var codec = AMQPFrameCodec()
    codec.feed_bytes(wire^)
    var frame = codec.try_parse_frame()
    if not frame.__bool__():
        raise "secure-ok test frame failed to decode"
    var response = svc.handle_frame(conn_id, frame.value())
    if not response.__bool__():
        raise "unsolicited secure-ok must receive a connection.close"
    return response.value().copy()


def test_unsolicited_secure_ok_is_rejected() raises:
    var svc = AMQPService(HyrxMQConfig()^)
    svc.start()
    var wire = send_secure_ok(svc, UInt64(91))
    check(wire[0] == 1, "response is a method frame")
    check(
        MethodID(
            (UInt16(wire[7]) << 8) | UInt16(wire[8]),
            (UInt16(wire[9]) << 8) | UInt16(wire[10]),
        ) == CONNECTION_CLOSE(),
        "unsolicited secure-ok returns connection.close",
    )
    check(
        (UInt16(wire[11]) << 8) | UInt16(wire[12]) == 503,
        "connection.close reply-code is 503 COMMAND_INVALID",
    )
    var text_len = Int(wire[13])
    var fail_offset = 14 + text_len
    check(
        (UInt16(wire[fail_offset]) << 8) | UInt16(wire[fail_offset + 1]) == 10,
        "connection.close identifies failing class 10",
    )
    check(
        (UInt16(wire[fail_offset + 2]) << 8)
            | UInt16(wire[fail_offset + 3]) == 21,
        "connection.close identifies failing method 21",
    )
    check(wire[len(wire) - 1] == 0xCE, "connection.close frame terminates correctly")


def main() raises:
    test_unsolicited_secure_ok_is_rejected()
    print("SECURE_OK_INVALID_STATE_TEST=PASS")
