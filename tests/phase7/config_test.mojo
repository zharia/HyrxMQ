# Phase 7 — HyrxMQ configuration tests.

from std.collections import List

from hyrxmq.config import HyrxMQConfig, KeyValuePair, parse_config_line


from hyrx.testing import check

def test_defaults() raises:
    var cfg = HyrxMQConfig()
    check((cfg.port == 5672), "default port")
    check((cfg.frame_max == 131072), "default frame_max")
    check((cfg.max_connections == 1024), "default max_connections")
    check((cfg.heartbeat_secs == 60), "default heartbeat")
    check((cfg.default_queue_capacity == 1024), "default queue capacity")
    check((cfg.listen_host == "0.0.0.0"), "default listen_host")
    check((cfg.vhost == "/"), "default vhost")
    check((cfg.node_name == "hyrxmq@localhost"), "default node_name")


def test_parse_line() raises:
    var kv = parse_config_line("port = 5672")
    check((kv.key == "port"), "parse key")
    check((kv.value == "5672"), "parse value")

    var kv2 = parse_config_line("node_name=hyrx1")
    check((kv2.key == "node_name"), "parse key no-space")
    check((kv2.value == "hyrx1"), "parse value no-space")


def test_parse_invalid_raises() raises:
    var raised = False
    try:
        _ = parse_config_line("just a key without equals")
    except:
        raised = True
    check(raised, "line without '=' must raise")

    var raised2 = False
    try:
        _ = parse_config_line("   = value")
    except:
        raised2 = True
    check(raised2, "empty key must raise")


def test_from_key_values() raises:
    var entries = List[KeyValuePair]()
    entries.append(KeyValuePair("port", "9999"))
    entries.append(KeyValuePair("node_name", "alpha"))
    entries.append(KeyValuePair("frame_max", "4096"))
    var cfg = HyrxMQConfig.from_key_values(entries^)
    check((cfg.port == 9999), "from_kv port")
    check((cfg.node_name == "alpha"), "from_kv node_name")
    check((cfg.frame_max == 4096), "from_kv frame_max")
    # unset keys keep defaults
    check((cfg.heartbeat_secs == 60), "from_kv keeps default")


def test_from_lines_and_comments() raises:
    var lines = List[String]()
    lines.append("# a comment")
    lines.append("port = 5673")
    lines.append("")
    lines.append("vhost = /prod")
    var cfg = HyrxMQConfig.from_lines(lines^)
    check((cfg.port == 5673), "from_lines port")
    check((cfg.vhost == "/prod"), "from_lines vhost")


def test_versioned_config_lines() raises:
    var lines = List[String]()
    lines.append("# HyrxMQ config schema")
    lines.append("config_version = 1")
    lines.append("port = 5678")
    lines.append("listen_host = 127.0.0.1")
    lines.append("max_connections = 64")
    var cfg = HyrxMQConfig.from_versioned_lines(lines^)
    check(cfg.port == 5678, "versioned config port")
    check(cfg.listen_host == "127.0.0.1", "versioned config host")
    check(cfg.max_connections == 64, "versioned config connection limit")
    check(cfg.frame_max == 131072, "versioned config preserves defaults")


def test_versioned_config_rejects_missing_or_unknown_schema() raises:
    var missing = List[String]()
    missing.append("port = 5678")
    var missing_raised = False
    try:
        _ = HyrxMQConfig.from_versioned_lines(missing^)
    except:
        missing_raised = True
    check(missing_raised, "version marker is mandatory")

    var unsupported = List[String]()
    unsupported.append("config_version = 2")
    unsupported.append("port = 5678")
    var version_raised = False
    try:
        _ = HyrxMQConfig.from_versioned_lines(unsupported^)
    except:
        version_raised = True
    check(version_raised, "unsupported config schema version is rejected")

    var duplicate = List[String]()
    duplicate.append("config_version = 1")
    duplicate.append("config_version = 1")
    var duplicate_raised = False
    try:
        _ = HyrxMQConfig.from_versioned_lines(duplicate^)
    except:
        duplicate_raised = True
    check(duplicate_raised, "duplicate config version marker is rejected")

    var unknown = List[String]()
    unknown.append("config_version = 1")
    unknown.append("mystery_setting = true")
    var unknown_raised = False
    try:
        _ = HyrxMQConfig.from_versioned_lines(unknown^)
    except:
        unknown_raised = True
    check(unknown_raised, "versioned config rejects unknown settings")


def test_bad_int_raises() raises:
    var lines = List[String]()
    lines.append("port = notanumber")
    var raised = False
    try:
        var cfg = HyrxMQConfig.from_lines(lines^)
    except:
        raised = True
    check(raised, "non-integer port must raise")


def test_validate() raises:
    var entries = List[KeyValuePair]()
    entries.append(KeyValuePair("port", "99999"))
    var cfg = HyrxMQConfig.from_key_values(entries^)
    var raised = False
    try:
        cfg.validate()
    except:
        raised = True
    check(raised, "out-of-range port must fail validate")


def test_production_auth_policy() raises:
    var default_cfg = HyrxMQConfig()
    var rejected_default = False
    try:
        default_cfg.validate_production_auth()
    except:
        rejected_default = True
    check(rejected_default, "production auth must reject built-in admin/password")

    var explicit_cfg = HyrxMQConfig()
    explicit_cfg.parse_users_env("hyrxmq:non-default-test-secret")
    explicit_cfg.validate_production_auth()
    check(True, "production auth accepts explicitly configured non-default credentials")


def test_storage_modes_are_supported_and_validated() raises:
    var disabled = HyrxMQConfig()
    disabled.validate()
    check(disabled.storage_mode == "disabled", "persistence disabled by default")

    var memory_entries = List[KeyValuePair]()
    memory_entries.append(KeyValuePair("storage_mode", "memory"))
    var memory_cfg = HyrxMQConfig.from_key_values(memory_entries^)
    memory_cfg.validate()
    check(memory_cfg.storage_mode == "memory", "memory journal mode is accepted")

    for mode in ["file", "rust-wal"]:
        var entries = List[KeyValuePair]()
        entries.append(KeyValuePair("storage_mode", mode))
        entries.append(KeyValuePair("storage_path", "build/test-storage"))
        var cfg = HyrxMQConfig.from_key_values(entries^)
        if mode == "rust-wal":
            cfg.storage_checkpoint_records = 3
        cfg.validate()
        check(cfg.storage_mode == mode, "persistent backend is accepted: " + mode)
        if mode == "rust-wal":
            check(cfg.storage_checkpoint_records == 3, "Rust WAL checkpoint cadence is accepted")

    var missing_path = HyrxMQConfig()
    missing_path.storage_mode = "file"
    var rejected = False
    try:
        missing_path.validate()
    except:
        rejected = True
    check(rejected, "file mode requires a storage path")

    var file_checkpoint = HyrxMQConfig()
    file_checkpoint.storage_mode = "file"
    file_checkpoint.storage_path = "build/test-storage.wal"
    file_checkpoint.storage_checkpoint_records = 3
    var file_checkpoint_rejected = False
    try:
        file_checkpoint.validate()
    except:
        file_checkpoint_rejected = True
    check(file_checkpoint_rejected, "checkpoint cadence is rejected for native file mode")

    var disabled_override = HyrxMQConfig()
    disabled_override.storage_path = "build/configured-but-disabled"
    disabled_override.validate()
    check(disabled_override.storage_mode == "disabled", "disabled mode ignores a dormant storage path")


def main() raises:
    test_defaults()
    test_parse_line()
    test_parse_invalid_raises()
    test_from_key_values()
    test_from_lines_and_comments()
    test_versioned_config_lines()
    test_versioned_config_rejects_missing_or_unknown_schema()
    test_bad_int_raises()
    test_validate()
    test_storage_modes_are_supported_and_validated()
    test_production_auth_policy()
    print("PHASE7_CONFIG_TEST=PASS")
