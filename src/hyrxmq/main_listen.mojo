# HyrxMQ listen-mode entry point (Phase 7 unblock).

# SEPARATE entry point from main.mojo so the network-serving binary and the
# non-hanging self-check binary are distinct build targets:
#   mojo build -I src -I vendor/flare src/hyrxmq/main.mojo        -o build/hyrxmq
#   mojo build -I src -I vendor/flare src/hyrxmq/main_listen.mojo -o build/hyrxmq-listen
# The systemd ExecStart path uses the listen binary (packaging/systemd);
# no test ever runs this main().

# The socket comes from AMQPListener (TCP) / UDSAMQPListener (UDS), both on
# hyrx.transport (flare-backed transport contract, ADR-0005); this file must not
# import flare directly.
# std.os / std.sys are Mojo stdlib (getenv / argv), not flare.

# Listen endpoint override (interop audit §11/§12/§17): the reference
# RabbitMQ owns TCP 5672, so this binary must be able to bind elsewhere
# WITHOUT editing config.mojo. Precedence:
#   transport: $HYRXMQ_UDS_PATH non-empty -> UDS front end; else TCP (default)
#   port: $HYRXMQ_PORT  ->  argv[1] int  ->  5673 (hardcoded fallback)
#   host: $HYRXMQ_HOST  ->  127.0.0.1    (loopback default; config.mojo's
#                                          0.0.0.0 default is intentionally
#                                          narrowed here so the probe client
#                                          reaches it on 127.0.0.1)
#   auth: $HYRXMQ_USERS ->  comma-separated `username:password[:vhost
#                                          [:configure,write,read]]` entries;
#                                          non-empty REPLACES the default
#                                          admin/password table (empty/absent
#                                          keeps it). A malformed entry raises.
# This env override also serves §17 (environment-driven configuration).
#
# The UDS cell exists so a Unix-domain-socket connection can be benchmarked
# against TCP through the SAME connection-negotiation + content-frame serving
# path (both delegate to AMQPConnServing). The TCP default is unchanged.

from std.os import getenv
from std.sys import argv

from hyrx.core.storage import (
    MessageJournal,
    SystemFileSystemOps,
    STORAGE_MODE_DISABLED,
    STORAGE_MODE_FILE,
    STORAGE_MODE_MEMORY,
    STORAGE_MODE_RUST_WAL,
)
from hyrxmq.config import HyrxMQConfig
from hyrxmq.listener import AMQPListener, UDSAMQPListener, WSSAMQPListener
from hyrxmq.shutdown import (
    install_shutdown_signal_handler,
    install_shutdown_signal_handler_exit,
)
from hyrxmq.logging import emit_log, log_level_rank
from hyrx.core.storage import FileSystemOps


# _resolve_port: env HYRXMQ_PORT, else argv[1] (when present and non-empty),
# else 5673. Malformed numeric input raises (fail loud, never silently bind
# the wrong port).
def _resolve_port(fallback_port: Int, ignore_cli_args: Bool = False) raises -> Int:
    var env = getenv("HYRXMQ_PORT", "")
    if len(env.bytes()) > 0:
        return Int(env)
    if not ignore_cli_args:
        var args = argv()
        if len(args) > 1 and len(args[1].bytes()) > 0:
            return Int(args[1])
    return fallback_port


def _resolve_storage_mode(mut cfg: HyrxMQConfig) raises -> Int:
    """Resolve the broker's explicit persistence policy.

    HyrxMQ is a complete broker: persistence is supported and opt-in/out is
    an operator decision. The default remains explicitly disabled.
    Environment values override the versioned configuration file.
    """
    var configured = getenv("HYRXMQ_STORAGE_MODE", "")
    if len(configured.bytes()) > 0:
        cfg.storage_mode = configured
    var storage_path = getenv("HYRXMQ_STORAGE_PATH", "")
    if len(storage_path.bytes()) > 0:
        cfg.storage_path = storage_path
    var checkpoint_records = getenv("HYRXMQ_CHECKPOINT_RECORDS", "")
    var segment_bytes = getenv("HYRXMQ_WAL_SEGMENT_BYTES", "")
    if cfg.storage_mode == "disabled" or cfg.storage_mode == "memory":
        # An explicit volatile override suppresses inherited WAL tuning,
        # including malformed dormant values; no persistence configuration
        # is parsed or opened in these modes.
        cfg.storage_checkpoint_records = 0
    elif cfg.storage_mode == "file":
        if len(checkpoint_records.bytes()) > 0:
            cfg.storage_checkpoint_records = _int_env_override(
                "HYRXMQ_CHECKPOINT_RECORDS", cfg.storage_checkpoint_records
            )
        if len(segment_bytes.bytes()) > 0:
            raise "main_listen: HYRXMQ_WAL_SEGMENT_BYTES is only valid with rust-wal storage"
    elif cfg.storage_mode == "rust-wal":
        if len(checkpoint_records.bytes()) > 0:
            cfg.storage_checkpoint_records = _int_env_override(
                "HYRXMQ_CHECKPOINT_RECORDS", cfg.storage_checkpoint_records
            )
        if len(segment_bytes.bytes()) > 0:
            if _int_env_override("HYRXMQ_WAL_SEGMENT_BYTES", 67108864) <= 0:
                raise "main_listen: HYRXMQ_WAL_SEGMENT_BYTES must be positive"
    if cfg.storage_mode == "disabled":
        return STORAGE_MODE_DISABLED()
    if cfg.storage_mode == "memory":
        return STORAGE_MODE_MEMORY()
    if cfg.storage_mode == "file":
        if len(cfg.storage_path.strip().bytes()) == 0:
            raise "main_listen: HYRXMQ_STORAGE_MODE=file requires HYRXMQ_STORAGE_PATH"
        return STORAGE_MODE_FILE()
    if cfg.storage_mode == "rust-wal":
        if len(cfg.storage_path.strip().bytes()) == 0:
            raise "main_listen: HYRXMQ_STORAGE_MODE=rust-wal requires HYRXMQ_STORAGE_PATH"
        return STORAGE_MODE_RUST_WAL()
    raise "main_listen: invalid HYRXMQ_STORAGE_MODE '" + cfg.storage_mode + "' (disabled|memory|file|rust-wal)"

def _attach_storage_journal(mut listener: AMQPListener, mode: Int, storage_path: String) raises:
    """Wire the storage journal into the TCP listener (the bootstrap wire).

    disabled = NO storage class at all (zero fs activity — the default tier
    is untouched); memory = the RAM WAL; file = the WAL through the supplied
    SystemFileSystemOps. Recovery replays file and rust-wal journals; disabled
    and memory modes are process-local and do not survive a restart."""
    if mode == STORAGE_MODE_DISABLED():
        return
    if mode == STORAGE_MODE_MEMORY():
        listener.attach_journal(MessageJournal.memory())
        return
    var path = storage_path.copy()
    if mode == STORAGE_MODE_RUST_WAL():
        var segment_limit = getenv("HYRXMQ_WAL_SEGMENT_BYTES", "67108864")
        listener.attach_journal(MessageJournal.rust_wal(path^, UInt64(Int(segment_limit))))
    else:
        var ops = SystemFileSystemOps()
        listener.attach_journal(MessageJournal.file(path^, ops^))
    _ = listener.recover_journal()


def _attach_storage_journal_uds(mut listener: UDSAMQPListener, mode: Int, storage_path: String) raises:
    """UDS twin of _attach_storage_journal (the SAME knobs/semantics)."""
    if mode == STORAGE_MODE_DISABLED():
        return
    if mode == STORAGE_MODE_MEMORY():
        listener.attach_journal(MessageJournal.memory())
        return
    var path = storage_path.copy()
    if mode == STORAGE_MODE_RUST_WAL():
        var segment_limit = getenv("HYRXMQ_WAL_SEGMENT_BYTES", "67108864")
        listener.attach_journal(MessageJournal.rust_wal(path^, UInt64(Int(segment_limit))))
    else:
        var ops = SystemFileSystemOps()
        listener.attach_journal(MessageJournal.file(path^, ops^))
    _ = listener.recover_journal()


def _attach_storage_journal_wss(
    mut listener: WSSAMQPListener[SystemFileSystemOps], mode: Int, storage_path: String
) raises:
    """WSS twin of _attach_storage_journal (the SAME knobs/semantics)."""
    if mode == STORAGE_MODE_DISABLED():
        return
    if mode == STORAGE_MODE_MEMORY():
        listener.attach_journal(MessageJournal.memory())
        return
    var path = storage_path.copy()
    if mode == STORAGE_MODE_RUST_WAL():
        var segment_limit = getenv("HYRXMQ_WAL_SEGMENT_BYTES", "67108864")
        listener.attach_journal(MessageJournal.rust_wal(path^, UInt64(Int(segment_limit))))
    else:
        var ops = SystemFileSystemOps()
        listener.attach_journal(MessageJournal.file(path^, ops^))
    _ = listener.recover_journal()


def _resolve_tls_config(mut cfg: HyrxMQConfig) raises:
    """The TCP-tier TLS env overrides (additive, OFF by default).

    - HYRXMQ_TLS_ENABLED : true|false|1|0 (default absent = OFF, so an
      unconfigured boot is byte-identical to before);
    - HYRXMQ_TLS_CERT    : path to the server certificate chain PEM;
    - HYRXMQ_TLS_KEY     : path to the server private key PEM;
    - HYRXMQ_TLS_VERIFY_PEER : require and verify client certificates (mTLS);
    - HYRXMQ_TLS_CA_PATH : PEM trust bundle for client certificates;
    - HYRXMQ_TLS_ALLOW_SELF_SIGNED : additionally trust the server certificate.
    Peer verification defaults to True; set it to false for ordinary
    server-authenticated TLS without client certificates. Enabling TLS
    requires both server certificate paths.
    """
    var enabled = getenv("HYRXMQ_TLS_ENABLED", "")
    if len(enabled.bytes()) > 0:
        if enabled == "true" or enabled == "1":
            cfg.tls_enabled = True
        elif enabled == "false" or enabled == "0":
            cfg.tls_enabled = False
        else:
            raise "main_listen: invalid HYRXMQ_TLS_ENABLED '" + enabled + "' (true|false|1|0)"
    var cert_path = getenv("HYRXMQ_TLS_CERT", "")
    if len(cert_path.bytes()) > 0:
        cfg.tls_cert_path = cert_path
    var key_path = getenv("HYRXMQ_TLS_KEY", "")
    if len(key_path.bytes()) > 0:
        cfg.tls_key_path = key_path
    var verify_peer = getenv("HYRXMQ_TLS_VERIFY_PEER", "")
    if len(verify_peer.bytes()) > 0:
        if verify_peer == "true" or verify_peer == "1":
            cfg.tls_verify_peer = True
        elif verify_peer == "false" or verify_peer == "0":
            cfg.tls_verify_peer = False
        else:
            raise "main_listen: invalid HYRXMQ_TLS_VERIFY_PEER '" + verify_peer + "' (true|false|1|0)"
    var allow_self_signed = getenv("HYRXMQ_TLS_ALLOW_SELF_SIGNED", "")
    if len(allow_self_signed.bytes()) > 0:
        if allow_self_signed == "true" or allow_self_signed == "1":
            cfg.tls_allow_self_signed = True
        elif allow_self_signed == "false" or allow_self_signed == "0":
            cfg.tls_allow_self_signed = False
        else:
            raise "main_listen: invalid HYRXMQ_TLS_ALLOW_SELF_SIGNED '" + allow_self_signed + "' (true|false|1|0)"
    var ca_path = getenv("HYRXMQ_TLS_CA_PATH", "")
    if len(ca_path.bytes()) > 0:
        cfg.tls_ca_path = ca_path


def _resolve_wss_config(mut cfg: HyrxMQConfig) raises:
    """The 0023 WSS env overrides (additive to the storage bootstrap).

    - HYRXMQ_WSS_LISTEN  : port; 0/absent = tier OFF (byte-identical
                           boot with it unset);
    - HYRXMQ_WSS_TLS_MODE: none|injected|path (default none = no cert
      source => the tier refuses to start when the port is open);
    - HYRXMQ_WSS_TLS_PATH / HYRXMQ_WSS_TLS_KEY: path-model cert chain
      and key files;
    - HYRXMQ_WSS_TLS_CERT_PEM / HYRXMQ_WSS_TLS_KEY_PEM: injected PEM
      values (raw PEM text; supply through a Kubernetes Secret).
    - HYRXMQ_WSS_ORIGIN  : comma-separated allowlist (0023: EXTENSIBLE
      origin policy — absent = allow-all DEFAULT, an active list
      restricts to it).
    Malformed numbers / unknown modes raise (fail loud).
    """
    var wssl = getenv("HYRXMQ_WSS_LISTEN", "")
    if len(wssl.bytes()) > 0:
        cfg.wss_listen = Int(wssl)
    var tls_mode = getenv("HYRXMQ_WSS_TLS_MODE", "")
    if len(tls_mode.bytes()) > 0:
        cfg.wss_tls_mode = tls_mode
    if (
        cfg.wss_tls_mode != "none"
        and cfg.wss_tls_mode != "injected"
        and cfg.wss_tls_mode != "path"
    ):
        raise (
            "main_listen: invalid HYRXMQ_WSS_TLS_MODE '"
            + cfg.wss_tls_mode
            + "' (none|injected|path)"
        )
    var wss_cert_path = getenv("HYRXMQ_WSS_TLS_PATH", "")
    if len(wss_cert_path.bytes()) > 0:
        cfg.wss_tls_path = wss_cert_path
    var wss_key_path = getenv("HYRXMQ_WSS_TLS_KEY", "")
    if len(wss_key_path.bytes()) > 0:
        cfg.wss_tls_key_path = wss_key_path
    var wss_cert_pem = getenv("HYRXMQ_WSS_TLS_CERT_PEM", "")
    if len(wss_cert_pem.bytes()) > 0:
        cfg.wss_tls_cert_pem = wss_cert_pem
    var wss_key_pem = getenv("HYRXMQ_WSS_TLS_KEY_PEM", "")
    if len(wss_key_pem.bytes()) > 0:
        cfg.wss_tls_key_pem = wss_key_pem
    var origins = getenv("HYRXMQ_WSS_ORIGIN", "")
    if len(origins.bytes()) > 0:
        cfg.wss_origin_allowlist = List[String]()
        var items = origins.split(",")
        for i in range(len(items)):
            var t = String(items[i].strip())
            if len(t.bytes()) != 0:
                cfg.wss_origin_allowlist.append(t)


def _resolve_admin_http(mut cfg: HyrxMQConfig) raises:
    """The 0023 T3 admin-HTTP env override (additive to the WSS one).

    - HYRXMQ_ADMIN_HTTP: port; 0/absent = tier OFF (byte-identical boot
      with it unset; the plan default port 25673 must be written
      EXPLICITLY to turn the tier on).
    Malformed numbers raise (fail loud, never silently bind elsewhere).
    The config-file key (admin_http_port) is the T1/T2 surface; this env
    var is the entry-point override, the same pairing as HYRXMQ_WSS_LISTEN.
    """
    var admin = getenv("HYRXMQ_ADMIN_HTTP", "")
    if len(admin.bytes()) > 0:
        cfg.admin_http_port = Int(admin)


def _int_env_override(key: String, default_value: Int) raises -> Int:
    var value = getenv(key, "")
    if len(value.bytes()) == 0:
        return default_value
    try:
        return Int(value)
    except:
        raise "main_listen: invalid " + key


def _apply_environment_config(mut cfg: HyrxMQConfig) raises:
    """Apply typed scalar environment overrides over the versioned file."""
    var node_name = getenv("HYRXMQ_NODE_NAME", "")
    if len(node_name.bytes()) > 0:
        cfg.node_name = node_name
    var vhost = getenv("HYRXMQ_VHOST", "")
    if len(vhost.bytes()) > 0:
        cfg.vhost = vhost

    cfg.max_connections = _int_env_override("HYRXMQ_MAX_CONNECTIONS", cfg.max_connections)
    cfg.frame_max = _int_env_override("HYRXMQ_FRAME_MAX", cfg.frame_max)
    cfg.heartbeat_secs = _int_env_override("HYRXMQ_HEARTBEAT_SECS", cfg.heartbeat_secs)
    cfg.default_queue_capacity = _int_env_override(
        "HYRXMQ_DEFAULT_QUEUE_CAPACITY", cfg.default_queue_capacity
    )
    cfg.max_message_size = _int_env_override("HYRXMQ_MAX_MESSAGE_SIZE", cfg.max_message_size)
    cfg.max_queues = _int_env_override("HYRXMQ_MAX_QUEUES", cfg.max_queues)
    cfg.max_exchanges = _int_env_override("HYRXMQ_MAX_EXCHANGES", cfg.max_exchanges)
    cfg.max_channels_per_connection = _int_env_override(
        "HYRXMQ_MAX_CHANNELS_PER_CONNECTION", cfg.max_channels_per_connection
    )
    cfg.idle_timeout_secs = _int_env_override(
        "HYRXMQ_IDLE_TIMEOUT_SECS", cfg.idle_timeout_secs
    )
    cfg.max_memory_bytes = _int_env_override("HYRXMQ_MAX_MEMORY_BYTES", cfg.max_memory_bytes)
    cfg.max_unacked = _int_env_override("HYRXMQ_MAX_UNACKED", cfg.max_unacked)
    cfg.max_auth_failures_per_minute = _int_env_override(
        "HYRXMQ_MAX_AUTH_FAILURES_PER_MINUTE", cfg.max_auth_failures_per_minute
    )
    if cfg.frame_max < 4096:
        raise "main_listen: HYRXMQ_FRAME_MAX/frame_max below the AMQP frame_min 4096"


def _require_config_file(path: String, setting: String) raises:
    """Fail before listener bind when a configured certificate file is unreadable."""
    try:
        var contents = open(path, "r").read()
        if len(contents.bytes()) == 0:
            raise "config: " + setting + " file is empty"
    except:
        raise "config: " + setting + " file is not readable"


def _validate_config_files(ref cfg: HyrxMQConfig) raises:
    """Check external file references without exposing their contents."""
    if cfg.tls_enabled:
        _require_config_file(cfg.tls_cert_path, "tls_cert_path")
        _require_config_file(cfg.tls_key_path, "tls_key_path")
        if cfg.tls_verify_peer and len(cfg.tls_ca_path.bytes()) > 0:
            _require_config_file(cfg.tls_ca_path, "tls_ca_path")
    if cfg.wss_tls_mode == "path":
        _require_config_file(cfg.wss_tls_path, "wss_tls_path")
        _require_config_file(cfg.wss_tls_key_path, "wss_tls_key_path")


def _build_config(ignore_cli_args: Bool = False) raises -> HyrxMQConfig:
    """Build the effective config in deterministic precedence order.

    Versioned file values are the baseline; non-empty environment variables
    override them; the positional port remains a developer convenience when
    no environment port is set. Credentials are always supplied separately.
    """
    var config_path = getenv("HYRXMQ_CONFIG_FILE", "")
    var has_config_file = len(config_path.bytes()) > 0
    var cfg = HyrxMQConfig()
    if has_config_file:
        cfg = HyrxMQConfig.from_versioned_file(config_path)
    else:
        # Preserve the historical development listener loopback default.
        cfg.listen_host = "127.0.0.1"

    var host = getenv("HYRXMQ_HOST", "")
    if len(host.bytes()) > 0:
        cfg.listen_host = host

    var fallback_port = 5673
    if has_config_file:
        fallback_port = cfg.port
    # A versioned file is the configuration authority; positional port is
    # retained only for the no-file development invocation. Environment PORT
    # remains the explicit override for either mode.
    cfg.port = _resolve_port(fallback_port, ignore_cli_args or has_config_file)

    var log_level = getenv("HYRXMQ_LOG_LEVEL", "INFO")
    if log_level_rank(log_level) < 0:
        raise "main_listen: invalid HYRXMQ_LOG_LEVEL (DEBUG|INFO|WARN|ERROR)"

    _apply_environment_config(cfg)

    # Resolve persistence settings from the versioned file and environment.
    _ = _resolve_storage_mode(cfg)
    _resolve_tls_config(cfg)
    _resolve_wss_config(cfg)
    _resolve_admin_http(cfg)

    var users_file = getenv("HYRXMQ_USERS_FILE", "")
    var users_env = getenv("HYRXMQ_USERS", "")
    if len(users_file.bytes()) > 0:
        cfg.parse_users_file(users_file)
    else:
        cfg.parse_users_env(users_env)

    cfg.validate()
    _validate_config_files(cfg)

    var require_explicit_auth = getenv("HYRXMQ_REQUIRE_EXPLICIT_AUTH", "false")
    if require_explicit_auth == "true" or require_explicit_auth == "1":
        if len(users_file.bytes()) == 0 and len(users_env.strip().bytes()) == 0:
            raise "main_listen: explicit production credentials are required"
        cfg.validate_production_auth()
    elif require_explicit_auth != "false" and require_explicit_auth != "0":
        raise "main_listen: invalid HYRXMQ_REQUIRE_EXPLICIT_AUTH (true|false|1|0)"
    return cfg^


def _run_config_validate() raises:
    """Validation-only command; it never installs signals or binds sockets."""
    var cfg = _build_config(True)
    if _admin_http_requested(cfg):
        _refuse_admin_http(cfg)
    var source = "defaults+environment"
    if len(getenv("HYRXMQ_CONFIG_FILE", "").bytes()) > 0:
        source = "versioned-file+environment"
    print("HYRXMQ_CONFIG_VALID=PASS")
    print("config_source=" + source)
    print("listen_host=" + cfg.listen_host)
    print("port=" + String(cfg.port))
    print("node_name=" + cfg.node_name)
    print("vhost=" + cfg.vhost)
    print("tls_enabled=" + ("true" if cfg.tls_enabled else "false"))
    print("storage_mode=" + cfg.storage_mode)
    print("storage_path_configured=" + ("true" if len(cfg.storage_path.bytes()) > 0 else "false"))
    print("storage_checkpoint_records=" + String(cfg.storage_checkpoint_records))
    print("configured_users=" + String(len(cfg.users)))
    print("max_connections=" + String(cfg.max_connections))
    print("frame_max=" + String(cfg.frame_max))
    print("heartbeat_secs=" + String(cfg.heartbeat_secs))
    print("default_queue_capacity=" + String(cfg.default_queue_capacity))
    print("max_message_size=" + String(cfg.max_message_size))
    print("max_queues=" + String(cfg.max_queues))
    print("max_exchanges=" + String(cfg.max_exchanges))
    print("max_channels_per_connection=" + String(cfg.max_channels_per_connection))
    print("idle_timeout_secs=" + String(cfg.idle_timeout_secs))
    print("max_memory_bytes=" + String(cfg.max_memory_bytes))
    print("max_unacked=" + String(cfg.max_unacked))
    print("max_auth_failures_per_minute=" + String(cfg.max_auth_failures_per_minute))


def _admin_http_requested(ref cfg: HyrxMQConfig) -> Bool:
    """True when the admin-HTTP tier is configured (port != 0). Called
    BEFORE any bind so the legacy tiers keep their byte path."""
    return cfg.admin_http_port != 0


def _refuse_admin_http(ref cfg: HyrxMQConfig) raises:
    """The 0023 T3 HONEST NOT-YET boot state: fail loud, bind nothing.

    Why the configured admin tier cannot start in this build (the SAME
    single-loop reality the WSS tier declared): the binary serves ONE
    blocking serving loop per process (TCP OR UDS OR WSS), and the
    broker's live counters (messages/queues/consumers) live inside that
    loop's AMQPService with no synchronized cross-loop read. Serving the
    admin reactor concurrently needs the thread model + a synchronized
    snapshot handoff — a needs-probe item, recorded in the T3 receipt,
    never faked here (no bound-but-unserved port, no multi-listener
    passthrough). The AdminHttpListener surface
    (src/hyrx/transport/http_admin.mojo) is complete and is exercised
    standalone by the T4 conformance rows."""
    raise (
        "main_listen: admin-HTTP tier configured (port "
        + String(cfg.admin_http_port)
        + ") but the serving loop is single-tier in this build; "
        "concurrent admin-HTTP + primary serving is NOT-YET (0023 T3 "
        "receipt). Nothing was bound."
    )


def _wss_requested(ref cfg: HyrxMQConfig) -> Bool:
    """True when the WSS tier is configured (port != 0). Called BEFORE
    any ownership transfer so the legacy tiers keep their byte path."""
    return cfg.wss_listen != 0


def _run_wss_maybe(var cfg: HyrxMQConfig, storage_mode: Int) raises -> Bool:
    """Start + serve the WSS tier when _wss_requested(cfg) held. Returns
    whether the tier took over the serving loop.

    Boot shape (0023, HONEST): today's binary serves ONE transport loop
    at a time (UDS OR TCP); multi-tier concurrency needs a thread model
    that does not exist on the serving path, so when WSS is configured
    it becomes the primary (the frontend loop is over WSS, not the TCP
    default). NOT-YET: running TCP -AND- WSS concurrently — declared in
    the 0023 receipt, never faked."""
    var node = cfg.node_name
    var host = cfg.listen_host
    var storage_label = cfg.storage_mode
    var storage_path = cfg.storage_path.copy()
    var journal_enabled_json = "false"
    var storage_enabled_json = "false"
    if storage_mode != STORAGE_MODE_DISABLED():
        journal_enabled_json = "true"
    if storage_mode == STORAGE_MODE_FILE() or storage_mode == STORAGE_MODE_RUST_WAL():
        storage_enabled_json = "true"
    var ops = SystemFileSystemOps()
    var wlistener = WSSAMQPListener[SystemFileSystemOps](cfg^, ops^)
    _attach_storage_journal_wss(wlistener, storage_mode, storage_path)
    if not wlistener.start():
        raise "main_listen: wss listener failed to start"
    emit_log(
        "INFO", "listener", "listener.started",
        "\"transport\":\"wss\",\"port\":" + String(wlistener.port())
        + ",\"storage_mode\":\"" + storage_label + "\""
        + ",\"journal_enabled\":" + journal_enabled_json
        + ",\"persistence_enabled\":" + storage_enabled_json,
        "process",
    )
    wlistener.serve_forever()
    _ = wlistener.checkpoint_storage()
    return True


def main() raises:
    var args = argv()
    if len(args) > 1 and args[1] == "config":
        if len(args) > 2 and args[2] == "validate":
            _run_config_validate()
            return
        raise "usage: hyrxmq-listen config validate"

    var cfg = _build_config(False)
    # TLS uses the serial OpenSSL blocking-read path, so the serving thread
    # cannot poll the graceful-shutdown flag while a peer is stalled. Select
    # the async-signal-safe immediate-exit handler for TLS listeners: the OS
    # closes the volatile process and all sockets promptly. Plaintext retains
    # the poll-driven close-all path and its active-peer teardown guarantee.
    var tls_on = cfg.tls_enabled
    var storage_mode = _resolve_storage_mode(cfg)
    var storage_label = cfg.storage_mode
    var storage_path = cfg.storage_path.copy()
    var journal_enabled_json = "false"
    var storage_enabled_json = "false"
    if storage_mode != STORAGE_MODE_DISABLED():
        journal_enabled_json = "true"
    if storage_mode == STORAGE_MODE_FILE() or storage_mode == STORAGE_MODE_RUST_WAL():
        storage_enabled_json = "true"
    emit_log(
        "INFO", "storage", "storage.mode.selected",
        "\"storage_mode\":\"" + storage_label + "\","
        + "\"journal_enabled\":" + journal_enabled_json
        + ",\"persistence_enabled\":" + storage_enabled_json,
        "process",
    )
    if tls_on:
        if not install_shutdown_signal_handler_exit():
            raise "main_listen: failed to install bounded TLS SIGTERM/SIGINT handlers"
    else:
        if not install_shutdown_signal_handler():
            raise "main_listen: failed to install SIGTERM/SIGINT handlers"
    var node = cfg.node_name
    # 0023 T3: the admin-HTTP tier, when configured, FAILS LOUD here —
    # before ANY bind (including the WSS tier's) — because the serving
    # loop is single-tier in this build (see _refuse_admin_http and the
    # T3 receipt). Unconfigured => the tiers below behave byte-identically
    # to before.
    if _admin_http_requested(cfg):
        _refuse_admin_http(cfg)
    # 0023: the WSS tier, when configured, takes the serving loop (the
    # ONE serving loop per process; see _run_wss_if_configured and the
    # NOT-YET multi-tier declaration there). Unconfigured => the tiers
    # below behave byte-identically to before.
    if _wss_requested(cfg):
        _ = _run_wss_maybe(cfg^, storage_mode)
        return
    # Storage journal (0018): wired ONLY when configured; disabled = no
    # storage class at ALL (both bootstrap branches stay byte-identical).
    # Transport selection (fair UDS benchmark cell): a non-empty
    # $HYRXMQ_UDS_PATH binds the UDS front end; otherwise TCP exactly as before.
    var uds_path = getenv("HYRXMQ_UDS_PATH", "")
    if len(uds_path.bytes()) > 0:
        var ulistener = UDSAMQPListener(uds_path^, cfg^)
        _attach_storage_journal_uds(ulistener, storage_mode, storage_path.copy())
        if not ulistener.start():
            raise "main_listen: uds listener failed to start"
        emit_log(
            "INFO", "listener", "listener.started",
            "\"transport\":\"uds\",\"storage_mode\":\"" + storage_label + "\""
            + ",\"journal_enabled\":" + journal_enabled_json
            + ",\"persistence_enabled\":" + storage_enabled_json,
            "process",
        )
        ulistener.serve_forever()
        _ = ulistener.checkpoint_storage()
        return
    var host = cfg.listen_host
    # Read the TLS settings BEFORE cfg is consumed by the listener ctor.
    var tls_cert = cfg.tls_cert_path.copy()
    var tls_key = cfg.tls_key_path.copy()
    var tls_verify_peer = cfg.tls_verify_peer
    var tls_allow_self_signed = cfg.tls_allow_self_signed
    var tls_ca_path = cfg.tls_ca_path.copy()
    var listener = AMQPListener(cfg^)
    _attach_storage_journal(listener, storage_mode, storage_path.copy())
    # TCP-tier TLS (optional): enabled via config tls_enabled + cert/key
    # paths. Plaintext remains the default (unconfigured => byte-identical).
    if tls_on:
        listener.configure_tls(
            tls_cert,
            tls_key,
            tls_verify_peer,
            tls_allow_self_signed,
            tls_ca_path,
        )
        var mtls_json = "false"
        if tls_verify_peer:
            mtls_json = "true"
        emit_log(
            "INFO", "listener", "listener.tls.enabled",
            "\"transport\":\"tcp\",\"mutual_tls_required\":"
            + mtls_json,
            "process",
        )
    if not listener.start():
        raise "main_listen: listener failed to start"
    var tls_enabled_json = "false"
    if tls_on:
        tls_enabled_json = "true"
    emit_log(
        "INFO", "listener", "listener.started",
        "\"transport\":\"tcp\",\"port\":" + String(listener.port())
        + ",\"tls_enabled\":" + tls_enabled_json
        + ",\"storage_mode\":\"" + storage_label + "\""
        + ",\"journal_enabled\":" + journal_enabled_json
        + ",\"persistence_enabled\":" + storage_enabled_json,
        "process",
    )
    listener.serve_forever()
    # Publish the topology checkpoint before reclaiming the covered Rust WAL
    # prefix; then flush and release the listener/service.
    _ = listener.checkpoint_storage()
    listener.flush_storage()
    listener.stop()
    emit_log(
        "INFO", "listener", "broker.process.stopped",
        "\"exit_code\":0",
        "process",
    )
