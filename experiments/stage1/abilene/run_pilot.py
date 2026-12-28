#!/usr/bin/env python3
"""Stage I Abilene Mini-NDN pilot runner for KITE vs KITE-NR."""

import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone

from abilene import (
    BACKBONE_LINKS,
    CONSUMER_NAME,
    DATA_PREFIX,
    LINK_BW_MBPS,
    LINK_DELAY,
    LINK_QUEUE,
    PRODUCER_NAME,
    PRODUCER_SUFFIX,
    ORIGINAL_BACKBONE_LINKS,
    RV_NAME,
    RV_PREFIX,
    make_topo,
    router_name_mapping,
)
from attach import attach_producer, notify_association
from collect import collect_run
from mobility import build_timeline, load_timeline, save_timeline
from nfd_setup import (
    assert_no_data_prefix_route,
    install_trace_strategy,
    require_isolated_binaries,
    setup_static_faces_and_rv_routes,
    start_nfd,
    stop_owned_nfd,
    wait_for_nfd,
)


def env_int(name, default):
    return int(os.environ.get(name, default))


def env_float(name, default):
    return float(os.environ.get(name, default))


def git_id(path):
    if not path or not os.path.isdir(path):
        return None
    try:
        return subprocess.check_output(
            ["git", "-C", path, "rev-parse", "HEAD"],
            stderr=subprocess.DEVNULL,
            text=True,
        ).strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None


def generate_timeline_only():
    timeline_path = os.environ.get("KITE_TIMELINE", "mobility-timeline.json")
    timeline = build_timeline(
        env_int("KITE_SEED", 1),
        env_float("KITE_SPEED_MPS", 5),
        env_float("KITE_DURATION_S", 40),
    )
    save_timeline(timeline_path, timeline)
    print("wrote", timeline_path)
    print("association events:", len(timeline["events"]))
    return timeline


def write_metadata(run_dir, binaries, timeline, variant, nfd_info):
    metadata = {
        "created_utc": datetime.now(timezone.utc).isoformat(),
        "variant": variant,
        "kite_iir": variant == "kite",
        "pilot": True,
        "original_sources": {
            "ndnsim_commit": "a97ff1ada6f0fa3ed9ec1c0e1719609562d9643b",
            "scenario": "examples/kite-pull-abilene-real.cpp",
            "topology": "examples/topo-abilene-mod.txt",
        },
        "validated_expected": {
            "kite_nfd": "6c9218c8",
            "kite_ndn_tools": "b97a48e",
        },
        "git": {
            "kite_nfd": git_id(os.environ.get("KITE_NFD_REPO")),
            "kite_ndn_tools": git_id(os.environ.get("KITE_NDN_TOOLS_REPO")),
        },
        "binaries": binaries,
        "consumer_bin": os.environ.get("KITE_CONSUMER_BIN"),
        "topology": {
            "routers": router_name_mapping(),
            "backbone_links": BACKBONE_LINKS,
            "original_backbone_links": ORIGINAL_BACKBONE_LINKS,
            "link_bw_mbps": LINK_BW_MBPS,
            "link_delay": LINK_DELAY,
            "link_queue": LINK_QUEUE,
            "consumer_node": env_int("KITE_CONSUMER_NODE", 0),
            "rv_node": 5,
        },
        "workload": {
            "prefix": DATA_PREFIX,
            "frequency_hz": 1.0,
            "interest_lifetime_ms": 2000,
            "trace_lifetime_ms": 2000,
            "refresh_interval_ms": 2000,
            "producer_payload": "kiteproducer echo-back; original 1024-byte payload unavailable",
        },
        "mobility": {
            "timeline": os.environ.get("KITE_TIMELINE"),
            "seed": timeline["seed"],
            "speed_mps": timeline["speed_mps"],
            "duration_s": timeline["duration_s"],
            "equivalent_to_ndnsim_wifi": False,
        },
        "nfd": nfd_info,
    }
    with open(os.path.join(run_dir, "metadata.json"), "w", encoding="utf-8") as handle:
        json.dump(metadata, handle, indent=2)
        handle.write("\n")


def _node_home(node):
    return node.params["params"]["homeDir"]


def _run_in_node_home(node, command):
    """Run a command in the node's own HOME/PIB namespace and require success."""
    home = _node_home(node)
    wrapped = "export HOME=%s && cd \"$HOME\" && %s; printf '\\n__EXIT:%%s' $?" % (home, command)
    output = node.cmd(wrapped)
    lines = output.splitlines()
    if not lines or lines[-1] != "__EXIT:0":
        raise RuntimeError("%s identity command failed: %s\n%s" % (node.name, command, output))
    return "\n".join(lines[:-1])


def _provision_signing_identity(node, identity):
    _run_in_node_home(node, "ndnsec-key-gen %s >/dev/null" % identity)
    _run_in_node_home(node, "ndnsec-set-default %s" % identity)
    default_id = _run_in_node_home(node, "ndnsec-get-default").strip()
    if default_id != identity:
        raise RuntimeError("%s default identity is %s, expected %s" % (node.name, default_id, identity))
    key = _run_in_node_home(node, "ndnsec-get-default -k -i %s" % identity).strip()
    if not key:
        raise RuntimeError("%s has no usable signing key for identity %s" % (node.name, identity))
    cert_name = _run_in_node_home(node, "ndnsec-get-default -c -i %s" % identity).strip()
    if not cert_name:
        raise RuntimeError("%s has no default certificate for identity %s" % (node.name, identity))
    cert = _run_in_node_home(node, "ndnsec-cert-dump -i %s" % identity)
    if not cert.strip():
        raise RuntimeError("%s could not dump a certificate for identity %s" % (node.name, identity))
    return cert


def prepare_identities(net, run_dir):
    producer = net[PRODUCER_NAME]
    rv = net[RV_NAME]
    producer.cmd("ndnsec-key-gen %s > producer.cert" % (RV_PREFIX + PRODUCER_SUFFIX))
    producer.cmd("ndnsec-set-default %s" % (RV_PREFIX + PRODUCER_SUFFIX))
    cert_src = os.path.join(producer.params["params"]["homeDir"], "producer.cert")
    cert_dst = os.path.join(rv.params["params"]["homeDir"], "rv.cert")
    shutil.copyfile(cert_src, cert_dst)
    conf_src = os.path.join(os.path.dirname(os.path.abspath(__file__)), "conf", "rv.conf")
    conf_dst = os.path.join(rv.params["params"]["homeDir"], "rv.conf")
    shutil.copyfile(conf_src, conf_dst)
    shutil.copyfile(cert_src, os.path.join(run_dir, "producer.cert"))

    # kiterv signs Ack and negotiation Data with identity /rv.
    _provision_signing_identity(rv, RV_PREFIX)
    rv_cert = os.path.join(run_dir, "rv-identity.cert")
    with open(rv_cert, "w", encoding="utf-8") as handle:
        handle.write(_run_in_node_home(rv, "ndnsec-cert-dump -i %s" % RV_PREFIX))
        handle.write("\n")


def start_apps(net, binaries, run_dir, duration_s):
    rv = net[RV_NAME]
    producer = net[PRODUCER_NAME]
    consumer = net[CONSUMER_NAME]
    consumer_bin = os.environ["KITE_CONSUMER_BIN"]
    consumer_log = os.path.join(run_dir, "consumer-events.jsonl")

    rv.cmd(
        "bash -lc 'export HOME=%s && cd \"$HOME\" && NDN_LOG=kite.rv=DEBUG %s -c rv.conf %s > rv.log 2>&1 &'"
        % (_node_home(rv), binaries["KITERV_BIN"], RV_PREFIX)
    )
    time.sleep(0.5)
    producer.cmd(
        "bash -lc 'NDN_LOG=kite.producer=DEBUG %s -r %s -p %s -i 2000 -l 2000 "
        "--wait-for-association > producer.log 2>&1 & echo $! > kiteproducer.pid'"
        % (binaries["KITEPRODUCER_BIN"], RV_PREFIX, PRODUCER_SUFFIX)
    )
    time.sleep(0.5)
    return consumer, consumer_bin, consumer_log, duration_s


def run_minindn():
    from mininet.log import setLogLevel, info
    from minindn.minindn import Minindn

    variant = os.environ.get("KITE_VARIANT", "kite")
    if variant not in ("kite", "kite-nr"):
        raise RuntimeError("KITE_VARIANT must be kite or kite-nr")
    kite_iir = variant == "kite"
    consumer_node = env_int("KITE_CONSUMER_NODE", 0)
    duration_s = env_float("KITE_DURATION_S", 40)
    run_dir = os.environ.get("KITE_RUN_DIR", os.path.abspath("results/adhoc-%s" % variant))
    os.makedirs(run_dir, exist_ok=True)

    timeline_path = os.environ.get("KITE_TIMELINE")
    if timeline_path and os.path.isfile(timeline_path):
        timeline = load_timeline(timeline_path)
    else:
        timeline = generate_timeline_only()
        timeline_path = os.environ.get("KITE_TIMELINE", os.path.join(run_dir, "mobility-timeline.json"))
        save_timeline(timeline_path, timeline)
    shutil.copyfile(timeline_path, os.path.join(run_dir, "mobility-timeline.json"))

    binaries = require_isolated_binaries()
    consumer_bin = os.environ.get("KITE_CONSUMER_BIN")
    if not consumer_bin or not os.path.isfile(consumer_bin):
        raise RuntimeError("KITE_CONSUMER_BIN is missing; run apps/build-consumer.sh")

    setLogLevel("info")
    Minindn.cleanUp()
    topo = make_topo(consumer_node=consumer_node)
    ndn = Minindn(topo=topo)
    ndn.start()

    nfd_info = {}
    owned_nfd = []
    experiment_error = None
    cleanup_error = None
    stop_error = None
    try:
        for host in ndn.net.hosts:
            nfd_info[host.name] = start_nfd(host, binaries, kite_iir, owned_nfd)
        time.sleep(1.0)
        for host in ndn.net.hosts:
            if not wait_for_nfd(host, binaries):
                raise RuntimeError("NFD did not become ready on %s" % host.name)

        setup_static_faces_and_rv_routes(ndn.net, binaries, consumer_node)
        install_trace_strategy(ndn.net, binaries)
        prepare_identities(ndn.net, run_dir)
        consumer, consumer_bin, consumer_log, duration_s = start_apps(
            ndn.net, binaries, run_dir, duration_s
        )

        events = [event for event in timeline["events"] if event["event"] == "associate"]
        if not events:
            raise RuntimeError("mobility timeline contains no association event")

        association_log = []
        applied = set()
        consumer_started = False
        start = time.time()
        while True:
            elapsed = time.time() - start
            if elapsed >= duration_s:
                break
            for index, event in enumerate(events):
                if index in applied or elapsed < event["t"]:
                    continue
                attach_info = attach_producer(ndn.net, binaries, event["ap_id"])
                notify_association(ndn.net[PRODUCER_NAME])
                association_log.append({
                    "t": elapsed,
                    "action": "initial-attach" if not applied else "handoff",
                    **attach_info,
                })
                applied.add(index)
            # Original consumer starts at t=1.0 s.
            if not consumer_started and elapsed >= 1.0:
                if not applied:
                    raise RuntimeError("no producer association before consumer start")
                consumer.cmd(
                    "%s --prefix %s --frequency 1 --lifetime-ms 2000 --duration-ms %d --log %s "
                    "> consumer.log 2>&1 &"
                    % (consumer_bin, DATA_PREFIX, int(max(duration_s - 1.0, 1.0) * 1000), consumer_log)
                )
                consumer_started = True
            time.sleep(0.05)
        if not consumer_started:
            raise RuntimeError("consumer did not start")

        time.sleep(2.0)
        assert_no_data_prefix_route(ndn.net, binaries)

        node_homes = {host.name: host.params["params"]["homeDir"] for host in ndn.net.hosts}
        for name, home in node_homes.items():
            dest = os.path.join(run_dir, "nodes", name)
            os.makedirs(dest, exist_ok=True)
            for filename in ("nfd.log", "nfd.conf", "producer.log", "rv.log", "consumer.log"):
                src = os.path.join(home, filename)
                if os.path.isfile(src):
                    shutil.copyfile(src, os.path.join(dest, filename))

        write_metadata(run_dir, binaries, timeline, variant, nfd_info)
        with open(os.path.join(run_dir, "association-log.json"), "w", encoding="utf-8") as handle:
            json.dump(association_log, handle, indent=2)
            handle.write("\n")
        summary = collect_run(run_dir, node_homes)
        info("pilot summary: %s\n" % json.dumps(summary))
    except Exception as exc:
        experiment_error = exc
    finally:
        # Stop owned NFD processes before Mininet host teardown. NFD treats
        # SIGHUP as a config reload, so Host.terminate() does not stop it.
        try:
            stop_owned_nfd(owned_nfd)
        except Exception as exc:
            cleanup_error = exc
        try:
            ndn.stop()
        except Exception as exc:
            stop_error = exc

    errors = []
    if experiment_error is not None:
        errors.append("experiment failed: %s" % experiment_error)
    if cleanup_error is not None:
        errors.append("NFD cleanup failed: %s" % cleanup_error)
    if stop_error is not None:
        errors.append("Mini-NDN stop failed: %s" % stop_error)
    if errors:
        raise RuntimeError("; ".join(errors))


def main():
    # Handle harness-only modes before Mini-NDN parses sys.argv.
    if "--generate-timeline-only" in sys.argv or os.environ.get("KITE_DRY_RUN") == "1":
        generate_timeline_only()
        if os.environ.get("KITE_DRY_RUN") == "1":
            from abilene import rv_next_hops
            hops = rv_next_hops(env_int("KITE_CONSUMER_NODE", 0))
            print("rv next hops:", json.dumps(hops, indent=2))
        return

    # Leave only Mini-NDN-recognized arguments.
    work_dir = "/tmp/minindn-kite-abilene"
    if "--work-dir" in sys.argv:
        idx = sys.argv.index("--work-dir")
        if idx + 1 < len(sys.argv):
            work_dir = sys.argv[idx + 1]
    sys.argv = [sys.argv[0], "--work-dir", work_dir]
    run_minindn()


if __name__ == "__main__":
    main()
