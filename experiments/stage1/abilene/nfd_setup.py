"""Start isolated NFD instances and install /rv routes plus TraceForwarding."""

import os
import signal
import time

from abilene import (
    CONSUMER_NAME,
    DATA_PREFIX,
    PRODUCER_NAME,
    ROUTER_BY_ID,
    RV_NAME,
    RV_PREFIX,
    rv_next_hops,
)

TRACE_STRATEGY = "/localhost/nfd/strategy/trace-forwarding"
SIGTERM = getattr(signal, "SIGTERM", 15)
SIGKILL = getattr(signal, "SIGKILL", 9)
STARTUP_IDENTITY_TIMEOUT_S = 2.0
STARTUP_IDENTITY_POLL_S = 0.05


def require_isolated_binaries():
    required = {
        "KITE_NFD_BIN": os.environ.get("KITE_NFD_BIN"),
        "KITE_NFDC_BIN": os.environ.get("KITE_NFDC_BIN"),
        "KITEPRODUCER_BIN": os.environ.get("KITEPRODUCER_BIN"),
        "KITERV_BIN": os.environ.get("KITERV_BIN"),
    }
    missing = [name for name, value in required.items() if not value]
    if missing:
        raise RuntimeError("missing isolated binary paths: %s" % ", ".join(missing))

    nfd_bin = os.path.realpath(required["KITE_NFD_BIN"])
    if nfd_bin in ("/usr/local/bin/nfd", "/usr/bin/nfd"):
        raise RuntimeError("refusing to use installed system NFD: %s" % nfd_bin)
    for name, path in required.items():
        if not os.path.isfile(path) or not os.access(path, os.X_OK):
            raise RuntimeError("%s is not an executable file: %s" % (name, path))
    return required


def nfdc(node, binaries, args):
    return node.cmd("%s %s" % (binaries["KITE_NFDC_BIN"], args))


def write_nfd_conf(home_dir, sock_path, kite_iir):
    conf_path = os.path.join(home_dir, "nfd.conf")
    iir_value = "yes" if kite_iir else "no"
    contents = """general
{
}

log
{
  default_level INFO
  Forwarder INFO
  TraceForwardingStrategy INFO
}

forwarder
{
  default_hop_limit 0
  kite_iir %s
}

tables
{
  cs_max_packets 65536
  cs_policy lru
  cs_unsolicited_policy drop-all

  strategy_choice
  {
    /               /localhost/nfd/strategy/best-route
    /localhost      /localhost/nfd/strategy/multicast
    /localhost/nfd  /localhost/nfd/strategy/best-route
  }
}

face_system
{
  unix
  {
    path %s
  }
  tcp
  {
    listen yes
    port 6363
    enable_v4 yes
    enable_v6 yes
  }
  udp
  {
    listen yes
    port 6363
    enable_v4 yes
    enable_v6 yes
    idle_timeout 600
  }
}

authorizations
{
  authorize
  {
    certfile any
    privileges
    {
      faces
      fib
      cs
      strategy-choice
    }
  }
}

rib
{
  localhost_security
  {
    trust-anchor
    {
      type any
    }
  }
}
""" % (iir_value, sock_path)
    with open(conf_path, "w", encoding="utf-8") as handle:
        handle.write(contents)
    ndn_dir = os.path.join(home_dir, ".ndn")
    os.makedirs(ndn_dir, exist_ok=True)
    with open(os.path.join(ndn_dir, "client.conf"), "w", encoding="utf-8") as handle:
        handle.write("transport=unix://%s\n" % sock_path)
    return conf_path


def parse_pid(output):
    for token in reversed(output.replace("\r", "\n").split()):
        if token.isdigit():
            return int(token)
    return None


def read_process_identity(pid):
    """Return process identity from /proc, or None if the PID is not running."""
    proc_dir = "/proc/%d" % pid
    if not os.path.isdir(proc_dir):
        return None
    try:
        exe = os.path.realpath(os.readlink(os.path.join(proc_dir, "exe")))
        with open(os.path.join(proc_dir, "cmdline"), "rb") as handle:
            cmdline = handle.read().replace(b"\x00", b" ").decode("utf-8", "replace").strip()
        with open(os.path.join(proc_dir, "stat"), "r", encoding="utf-8") as handle:
            stat = handle.read()
    except (FileNotFoundError, ProcessLookupError, PermissionError, OSError):
        return None
    rparen = stat.rfind(")")
    starttime = None
    if rparen != -1:
        fields = stat[rparen + 2:].split()
        if len(fields) >= 20:
            starttime = fields[19]
    return {
        "pid": pid,
        "exe": exe,
        "cmdline": cmdline,
        "starttime": starttime,
    }


def identity_matches(record, identity):
    if identity is None:
        return False
    expected_exe = os.path.realpath(record["binary"])
    if identity.get("exe") != expected_exe:
        return False
    cmdline = identity.get("cmdline") or ""
    if record["conf"] not in cmdline:
        return False
    if record.get("starttime") and identity.get("starttime") != record.get("starttime"):
        return False
    return True


def find_pid_by_owned_config(binary, conf_path):
    expected_exe = os.path.realpath(binary)
    matches = []
    try:
        pids = [int(name) for name in os.listdir("/proc") if name.isdigit()]
    except OSError:
        return None
    for pid in pids:
        identity = read_process_identity(pid)
        if identity is None:
            continue
        if identity.get("exe") == expected_exe and conf_path in (identity.get("cmdline") or ""):
            matches.append(pid)
    if len(matches) == 1:
        return matches[0]
    return None


def process_alive(pid):
    return os.path.isdir("/proc/%d" % pid)


def wait_for_nfd_identity(record, timeout_s=STARTUP_IDENTITY_TIMEOUT_S,
                          poll_s=STARTUP_IDENTITY_POLL_S, read_identity=None,
                          is_alive=None, sleeper=None, clock=None):
    """Wait until the launched PID becomes the expected NFD process.

    A short-lived shell-to-NFD exec() of the same PID/starttime is allowed.
    PID reuse, a changed starttime, or a persistent foreign identity is rejected.
    """
    if read_identity is None:
        read_identity = read_process_identity
    if is_alive is None:
        is_alive = process_alive
    if sleeper is None:
        sleeper = time.sleep
    if clock is None:
        clock = time.time

    observed_starttime = None
    last_identity = None
    deadline = clock() + timeout_s
    while True:
        identity = read_identity(record["pid"])
        alive = is_alive(record["pid"])
        if identity is not None:
            last_identity = identity
            starttime = identity.get("starttime")
            if observed_starttime is None:
                observed_starttime = starttime
            elif starttime != observed_starttime:
                raise RuntimeError(
                    "NFD on %s PID %s was replaced during startup: starttime %s -> %s"
                    % (record["node"], record["pid"], observed_starttime, starttime)
                )
            probe = dict(record)
            probe["starttime"] = observed_starttime
            if identity_matches(probe, identity):
                record["starttime"] = observed_starttime
                return identity
        elif not alive:
            raise RuntimeError(
                "NFD on %s exited before identity confirmation: pid=%s last_identity=%s"
                % (record["node"], record["pid"], last_identity)
            )

        if clock() >= deadline:
            raise RuntimeError(
                "NFD on %s identity confirmation timed out: pid=%s last_identity=%s"
                % (record["node"], record["pid"], last_identity)
            )
        sleeper(poll_s)


def start_nfd(node, binaries, kite_iir, owned):
    home_dir = node.params["params"]["homeDir"]
    sock_path = os.path.join(home_dir, "nfd.sock")
    conf_path = write_nfd_conf(home_dir, sock_path, kite_iir)
    node.cmd("ndnsec-key-gen /localhost/operator | ndnsec-cert-install - >/dev/null 2>&1")
    log_path = os.path.join(home_dir, "nfd.log")
    binary = binaries["KITE_NFD_BIN"]
    # Mininet Host.cmd runs this in the node shell. $! is the background PID,
    # which may briefly still be the shell before it execs the NFD binary.
    output = node.cmd("%s --config %s > %s 2>&1 & echo $!" % (binary, conf_path, log_path))
    pid = parse_pid(output)
    if pid is None:
        pid = find_pid_by_owned_config(binary, conf_path)
    if pid is None:
        raise RuntimeError("failed to capture NFD PID on %s: %s" % (node.name, output))

    record = {
        "node": node.name,
        "pid": pid,
        "binary": binary,
        "conf": conf_path,
        "starttime": None,
    }
    # Register immediately so a later startup failure can still clean this process.
    owned.append(record)
    node.cmd("echo %d > %s" % (pid, os.path.join(home_dir, "nfd.pid")))

    wait_for_nfd_identity(record)

    return {
        "homeDir": home_dir,
        "sock": sock_path,
        "conf": conf_path,
        "log": log_path,
        "binary": binary,
        "pid": pid,
        "starttime": record["starttime"],
    }


def _signal_owned(record, sig, read_identity, send_signal):
    identity = read_identity(record["pid"])
    if identity is None:
        return "already-exited"
    if not identity_matches(record, identity):
        raise RuntimeError("refusing to signal pid %s on %s: process identity mismatch"
                           % (record["pid"], record["node"]))
    send_signal(record["pid"], sig)
    return "signalled"


def stop_owned_nfd(owned, timeout_s=5.0, kill_timeout_s=2.0,
                   read_identity=None, send_signal=None, sleeper=None):
    """Terminate only NFD processes launched by the current Abilene run."""
    if read_identity is None:
        read_identity = read_process_identity
    if send_signal is None:
        send_signal = os.kill
    if sleeper is None:
        sleeper = time.sleep

    failures = []
    pending = []
    for record in owned:
        try:
            status = _signal_owned(record, SIGTERM, read_identity, send_signal)
            if status == "signalled":
                pending.append(record)
        except ProcessLookupError:
            continue
        except Exception as exc:
            failures.append("%s pid %s: %s" % (record.get("node"), record.get("pid"), exc))

    deadline = time.time() + timeout_s
    while pending and time.time() < deadline:
        still = []
        for record in pending:
            identity = read_identity(record["pid"])
            if identity is None:
                continue
            if not identity_matches(record, identity):
                failures.append("%s pid %s changed identity after SIGTERM" % (record["node"], record["pid"]))
                continue
            still.append(record)
        pending = still
        if pending:
            sleeper(0.1)

    survivors = []
    for record in pending:
        try:
            status = _signal_owned(record, SIGKILL, read_identity, send_signal)
            if status == "signalled":
                survivors.append(record)
        except ProcessLookupError:
            continue
        except Exception as exc:
            failures.append("%s pid %s: %s" % (record.get("node"), record.get("pid"), exc))

    deadline = time.time() + kill_timeout_s
    while survivors and time.time() < deadline:
        still = []
        for record in survivors:
            identity = read_identity(record["pid"])
            if identity is None:
                continue
            if identity_matches(record, identity):
                still.append(record)
            else:
                failures.append("%s pid %s changed identity after SIGKILL" % (record["node"], record["pid"]))
        survivors = still
        if survivors:
            sleeper(0.1)

    for record in survivors:
        failures.append("%s pid %s still running after SIGKILL" % (record["node"], record["pid"]))

    if failures:
        raise RuntimeError("NFD cleanup failed: %s" % "; ".join(failures))
    return True


def wait_for_nfd(node, binaries, timeout_s=5.0):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        output = nfdc(node, binaries, "status")
        if "nfd" in output.lower() or "General Status" in output or "version" in output.lower():
            return True
        time.sleep(0.2)
    return False


def peer_ip(node, peer_name):
    for intf in node.intfList():
        link = intf.link
        if link is None:
            continue
        other = link.intf2 if link.intf1.node == node else link.intf1
        if other.node.name == peer_name:
            return other.IP()
    raise RuntimeError("%s has no interface to %s" % (node.name, peer_name))


def create_face(node, binaries, remote_ip):
    output = nfdc(node, binaries, "face create udp4://%s persistency permanent" % remote_ip)
    if "face-created" not in output and "face-exists" not in output and "face-updated" not in output:
        raise RuntimeError("face create failed on %s to %s: %s" % (node.name, remote_ip, output))
    return output


def setup_static_faces_and_rv_routes(net, binaries, consumer_node):
    hops = rv_next_hops(consumer_node)
    created = []

    def connect(left_name, right_name):
        left = net[left_name]
        right = net[right_name]
        create_face(left, binaries, peer_ip(left, right_name))
        create_face(right, binaries, peer_ip(right, left_name))
        created.append((left_name, right_name))

    from abilene import BACKBONE_LINKS
    for left, right in BACKBONE_LINKS:
        connect(left, right)
    connect(CONSUMER_NAME, ROUTER_BY_ID[consumer_node])
    connect(RV_NAME, ROUTER_BY_ID[5])

    for node_name, next_hop in hops.items():
        node = net[node_name]
        remote_ip = peer_ip(node, next_hop)
        output = nfdc(node, binaries, "route add %s udp4://%s" % (RV_PREFIX, remote_ip))
        if "error" in output.lower() and "exist" not in output.lower():
            raise RuntimeError("route add /rv failed on %s: %s" % (node_name, output))

    # RV already owns /rv locally after kiterv registers it; still keep the
    # KansasCity attachment face available.
    return {"faces": created, "rv_next_hops": hops}


def install_trace_strategy(net, binaries):
    results = {}
    for host in net.hosts:
        if host.name == PRODUCER_NAME:
            continue
        output = nfdc(host, binaries, "strategy set / %s" % TRACE_STRATEGY)
        results[host.name] = output
        if "error" in output.lower() or "Unknown strategy" in output:
            raise RuntimeError("failed to install TraceForwarding on %s: %s" % (host.name, output))
    return results


def assert_no_data_prefix_route(net, binaries):
    leaks = {}
    for host in net.hosts:
        # The Producer is expected to register its own local data prefix.
        # That registration is not a forbidden static routing shortcut.
        if host.name == PRODUCER_NAME:
            continue
        fib = nfdc(host, binaries, "fib list")
        if DATA_PREFIX in fib:
            leaks[host.name] = fib
    if leaks:
        raise RuntimeError("unexpected /rv/alice/photo FIB state: %s" % list(leaks))
    return True
