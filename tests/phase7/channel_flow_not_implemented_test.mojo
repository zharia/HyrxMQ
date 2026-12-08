# M3.3 — unsupported channel.flow must fail explicitly, not hang the peer.
#
# channel.flow is synchronous. Since HyrxMQ does not implement a flow-control
# state machine, the server must not leave the client waiting for a response
# and must not fabricate channel.flow-ok. It closes the channel with
# 540 NOT_IMPLEMENTED and the failing method id (20,20).

from std.collections import List

from hyrxmq.config import HyrxMQConfig
from hyrxmq.amqp_service import AMQPService
from hyrx.amqp.constants import MethodID
from hyrx.amqp.frame_codec import AMQPFrame, AMQPFrameCodec
from hyrx.testing import check


def send_method(
    mut svc: AMQPService,
    conn_id: UInt64,
    chan: UInt16,
    class_id: UInt16,
    method_id: UInt16,
    var args: List[UInt8],
) raises -> Optional[List[UInt8]]:
    var wire = AMQPFrameCodec.encode_method_frame(chan, class_id, method_id, args^)
    var codec = AMQPFrameCodec()
    codec.feed_bytes(wire^)
    var frame = codec.try_parse_frame()
    if not frame.__bool__():
        raise "send_method: encoded frame did not decode"
    return svc.handle_frame(conn_id, frame.value())


def method_id_at(ref wire: List[UInt8]) -> MethodID:
    if len(wire) < 12 or wire[0] != 1:
        return MethodID(0, 0)
    return MethodID(
        (UInt16(wire[7]) << 8) | UInt16(wire[8]),
        (UInt16(wire[9]) << 8) | UInt16(wire[10]),
    )


def test_channel_flow_returns_not_implemented_close() raises:
    var cfg = HyrxMQConfig()
    var svc = AMQPService(cfg^)
    svc.start()

    # Open channel 1 before exercising a channel-class method.
    var open_args = List[UInt8]()
    var opened = send_method(
        svc, UInt64(71), UInt16(1), UInt16(20), UInt16(10), open_args^
    )
    check(opened.__bool__(), "channel.open receives a synchronous reply")
    check(
        method_id_at(opened.value().copy()) == MethodID(20, 11),
        "channel.open reply is channel.open-ok",
    )

    # channel.flow(active=1). The only valid response in this implementation
    # is a server-side channel.close; channel.flow-ok would be a false reply.
    var flow_args = List[UInt8]()
    flow_args.append(1)
    var response = send_method(
        svc, UInt64(71), UInt16(1), UInt16(20), UInt16(20), flow_args^
    )
    check(response.__bool__(), "unsupported synchronous channel.flow must reply")
    var wire = response.value().copy()
    check(
        method_id_at(wire) == MethodID(20, 40),
        "unsupported channel.flow returns channel.close, never flow-ok",
    )
    check(
        wire[11] == 2 and wire[12] == 28,
        "channel.close reply-code is 540 NOT_IMPLEMENTED",
    )
    var text_len = Int(wire[13])
    var fail_class_offset = 14 + text_len
    check(
        (UInt16(wire[fail_class_offset]) << 8)
            | UInt16(wire[fail_class_offset + 1]) == 20,
        "channel.close identifies failing class 20",
    )
    check(
        (UInt16(wire[fail_class_offset + 2]) << 8)
            | UInt16(wire[fail_class_offset + 3]) == 20,
        "channel.close identifies failing method 20",
    )
    check(wire[len(wire) - 1] == 0xCE, "channel.close frame terminates correctly")


def main() raises:
    test_channel_flow_returns_not_implemented_close()
    print("CHANNEL_FLOW_NOT_IMPLEMENTED_TEST=PASS")
