"""Start isolated NFD instances and install /rv routes plus TraceForwarding."""

import os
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


def start_nfd(node, binaries, kite_iir):
    home_dir = node.params["params"]["homeDir"]
    sock_path = os.path.join(home_dir, "nfd.sock")
    conf_path = write_nfd_conf(home_dir, sock_path, kite_iir)
    node.cmd("ndnsec-key-gen /localhost/operator | ndnsec-cert-install - >/dev/null 2>&1")
    log_path = os.path.join(home_dir, "nfd.log")
    node.cmd("%s --config %s > %s 2>&1 &" % (binaries["KITE_NFD_BIN"], conf_path, log_path))
    return {
        "homeDir": home_dir,
        "sock": sock_path,
        "conf": conf_path,
        "log": log_path,
        "binary": binaries["KITE_NFD_BIN"],
    }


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
    # Kansas-City attachment face available.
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
