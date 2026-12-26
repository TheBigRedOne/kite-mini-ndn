"""Producer attachment adaptation using explicit Mini-NDN links and UDP faces."""

import time

from abilene import PRODUCER_NAME, ROUTER_BY_ID, RV_PREFIX
from nfd_setup import create_face, nfdc, peer_ip


def _producer_intf_to(producer, ap_name):
    for intf in producer.intfList():
        link = intf.link
        if link is None:
            continue
        other = link.intf2 if link.intf1.node == producer else link.intf1
        if other.node.name == ap_name:
            return intf, other
    raise RuntimeError("producer has no link to %s" % ap_name)


def set_attachment_links(producer, ap_name):
    for intf in producer.intfList():
        link = intf.link
        if link is None:
            continue
        other = link.intf2 if link.intf1.node == producer else link.intf1
        if other.node.name == ap_name:
            producer.cmd("ip link set %s up" % intf.name)
        elif other.node.name in ROUTER_BY_ID.values():
            producer.cmd("ip link set %s down" % intf.name)


def destroy_producer_faces(producer, binaries):
    listing = nfdc(producer, binaries, "face list")
    for line in listing.splitlines():
        if "faceid=" in line and "udp" in line:
            face_id = line.split("faceid=")[1].split()[0]
            nfdc(producer, binaries, "face destroy %s" % face_id)


def attach_producer(net, binaries, ap_id):
    if ap_id not in ROUTER_BY_ID:
        raise ValueError("invalid AP id %s" % ap_id)
    producer = net[PRODUCER_NAME]
    ap_name = ROUTER_BY_ID[ap_id]
    ap = net[ap_name]

    set_attachment_links(producer, ap_name)
    time.sleep(0.2)
    destroy_producer_faces(producer, binaries)

    producer_to_ap = peer_ip(producer, ap_name)
    ap_to_producer = peer_ip(ap, PRODUCER_NAME)
    create_face(producer, binaries, producer_to_ap)
    create_face(ap, binaries, ap_to_producer)
    route_out = nfdc(producer, binaries, "route add %s udp4://%s" % (RV_PREFIX, producer_to_ap))
    if "error" in route_out.lower() and "exist" not in route_out.lower():
        raise RuntimeError("producer /rv route failed: %s" % route_out)

    strategy_out = nfdc(producer, binaries, "strategy set / /localhost/nfd/strategy/trace-forwarding")
    if "Unknown strategy" in strategy_out or "error" in strategy_out.lower():
        raise RuntimeError("producer TraceForwarding install failed: %s" % strategy_out)

    return {
        "ap_id": ap_id,
        "ap_name": ap_name,
        "producer_face_remote": producer_to_ap,
        "ap_face_remote": ap_to_producer,
        "route": route_out,
    }


def notify_association(producer):
    pid = producer.cmd("cat kiteproducer.pid 2>/dev/null").strip()
    if pid.isdigit():
        producer.cmd("kill -USR1 %s" % pid)
        return int(pid)
    raise RuntimeError("kiteproducer pid is unavailable; refusing to guess the process")
