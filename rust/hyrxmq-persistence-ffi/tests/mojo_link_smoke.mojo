from std.ffi import c_int, external_call


def main() raises:
    var status = external_call["hyrxmq_persistence_link_smoke", c_int]()
    if status != 0:
        raise "Mojo-to-Rust persistence link smoke failed"
    print("Mojo/Rust persistence link smoke passed")
