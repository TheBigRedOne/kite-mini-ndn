"""Original Abilene topology and addressing used by the Stage I harness."""

# Node numbering follows topo-abilene-mod.txt / kite-pull-abilene-real.cpp.
ROUTERS = [
    (0, "Seattle"),
    (1, "Sunnyvale"),
    (2, "Los-Angeles"),
    (3, "Denver"),
    (4, "Houston"),
    (5, "Kansas-City"),
    (6, "Atlanta"),
    (7, "Indianapolis"),
    (8, "Chicago"),
    (9, "Washington"),
    (10, "New-York"),
]

ROUTER_BY_ID = {node_id: name for node_id, name in ROUTERS}
ROUTER_ID_BY_NAME = {name: node_id for node_id, name in ROUTERS}

# 14 backbone links from topo-abilene-mod.txt.
BACKBONE_LINKS = [
    ("Seattle", "Sunnyvale"),
    ("Seattle", "Denver"),
    ("Sunnyvale", "Denver"),
    ("Sunnyvale", "Los-Angeles"),
    ("Los-Angeles", "Houston"),
    ("Denver", "Kansas-City"),
    ("Houston", "Kansas-City"),
    ("Houston", "Atlanta"),
    ("Kansas-City", "Indianapolis"),
    ("Atlanta", "Indianapolis"),
    ("Atlanta", "Washington"),
    ("Indianapolis", "Chicago"),
    ("Chicago", "New-York"),
    ("Washington", "New-York"),
]

# Default real=false AP coordinates from kite-pull-abilene-real.cpp.
AP_POSITIONS = {
    0: (0.0, 0.0),
    1: (0.0, 100.0),
    2: (100.0, -100.0),
    3: (100.0, 0.0),
    4: (100.0, 100.0),
    5: (100.0, 200.0),
    6: (100.0, -200.0),
    7: (200.0, 0.0),
    8: (200.0, 100.0),
    9: (200.0, -100.0),
    10: (200.0, -200.0),
}

CONSUMER_POSITION = (-190.0, -200.0)
RV_POSITION = (0.0, 50.0)

LINK_BW_MBPS = 1000
LINK_DELAY = "10ms"
LINK_QUEUE = 10000

CONSUMER_NAME = "consumer"
RV_NAME = "rv"
PRODUCER_NAME = "producer"
RV_NODE_ID = 5
RV_PREFIX = "/rv"
PRODUCER_SUFFIX = "/alice/photo"
DATA_PREFIX = RV_PREFIX + PRODUCER_SUFFIX


def link_params():
    return {
        "bw": LINK_BW_MBPS,
        "delay": LINK_DELAY,
        "max_queue_size": LINK_QUEUE,
    }


def make_topo(consumer_node=0):
    from mininet.topo import Topo

    class AbileneTopo(Topo):
        def build(self, consumer_node=0):
            if consumer_node not in ROUTER_BY_ID:
                raise ValueError("consumer_node must be an Abilene router id 0..10")

            for _, name in ROUTERS:
                self.addHost(name)
            self.addHost(CONSUMER_NAME)
            self.addHost(RV_NAME)
            self.addHost(PRODUCER_NAME)

            params = link_params()
            for left, right in BACKBONE_LINKS:
                self.addLink(left, right, **params)

            self.addLink(CONSUMER_NAME, ROUTER_BY_ID[consumer_node], **params)
            self.addLink(RV_NAME, ROUTER_BY_ID[RV_NODE_ID], **params)
            for _, name in ROUTERS:
                self.addLink(PRODUCER_NAME, name, **params)

    return AbileneTopo(consumer_node=consumer_node)


def neighbors():
    graph = {name: [] for _, name in ROUTERS}
    graph[CONSUMER_NAME] = [ROUTER_BY_ID[0]]
    graph[RV_NAME] = [ROUTER_BY_ID[RV_NODE_ID]]
    graph[ROUTER_BY_ID[0]].append(CONSUMER_NAME)
    graph[ROUTER_BY_ID[RV_NODE_ID]].append(RV_NAME)
    for left, right in BACKBONE_LINKS:
        graph[left].append(right)
        graph[right].append(left)
    return graph


def _first_hop(node, destination, prev):
    hop = prev.get(node)
    if hop is None:
        raise RuntimeError("no path from %s to %s" % (node, destination))
    return hop


def rv_next_hops(consumer_node=0):
    graph = neighbors()
    graph[ROUTER_BY_ID[0]].remove(CONSUMER_NAME)
    graph[CONSUMER_NAME] = [ROUTER_BY_ID[consumer_node]]
    graph[ROUTER_BY_ID[consumer_node]].append(CONSUMER_NAME)
    destination = RV_NAME
    prev = {destination: None}
    queue = [destination]
    while queue:
        current = queue.pop(0)
        for nxt in graph.get(current, []):
            if nxt not in prev:
                prev[nxt] = current
                queue.append(nxt)

    hops = {}
    for node in list(ROUTER_BY_ID.values()) + [CONSUMER_NAME]:
        if node not in prev:
            raise RuntimeError("no /rv path from %s" % node)
        hops[node] = _first_hop(node, destination, prev)
    return hops
