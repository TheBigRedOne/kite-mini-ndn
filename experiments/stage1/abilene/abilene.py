"""Original Abilene topology and addressing used by the Stage I harness."""

# Linux IFNAMSIZ is 16 including the trailing NUL, so interface names may use
# at most 15 bytes. Mininet names interfaces "<node>-ethN".
IFNAME_MAX_BYTES = 15

# Node numbering and city names follow topo-abilene-mod.txt /
# kite-pull-abilene-real.cpp.
ORIGINAL_ROUTERS = [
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

# Only names whose generated Mininet ifnames exceed 15 bytes are aliased.
OPERATIONAL_ALIASES = {
    "Los-Angeles": "LosAngeles",
    "Kansas-City": "KansasCity",
    "Indianapolis": "Indnapolis",
}


def operational_name(city):
    return OPERATIONAL_ALIASES.get(city, city)


ORIGINAL_CITY_BY_ID = {node_id: city for node_id, city in ORIGINAL_ROUTERS}
ROUTERS = [(node_id, operational_name(city)) for node_id, city in ORIGINAL_ROUTERS]
ROUTER_BY_ID = {node_id: name for node_id, name in ROUTERS}
ROUTER_ID_BY_NAME = {name: node_id for node_id, name in ROUTERS}

# 14 backbone links from topo-abilene-mod.txt, using operational node names.
ORIGINAL_BACKBONE_LINKS = [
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
BACKBONE_LINKS = [
    (operational_name(left), operational_name(right))
    for left, right in ORIGINAL_BACKBONE_LINKS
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


def router_name_mapping():
    return [
        {
            "id": node_id,
            "original": city,
            "operational": operational_name(city),
        }
        for node_id, city in ORIGINAL_ROUTERS
    ]


def topology_links(consumer_node=0):
    if consumer_node not in ROUTER_BY_ID:
        raise ValueError("consumer_node must be an Abilene router id 0..10")
    links = list(BACKBONE_LINKS)
    links.append((CONSUMER_NAME, ROUTER_BY_ID[consumer_node]))
    links.append((RV_NAME, ROUTER_BY_ID[RV_NODE_ID]))
    for _, name in ROUTERS:
        links.append((PRODUCER_NAME, name))
    return links


def generated_ifnames(consumer_node=0):
    """Return Mininet-style interface names and the next port number per node."""
    ports = {}
    ifnames = []
    for left, right in topology_links(consumer_node):
        for node in (left, right):
            port = ports.get(node, 0)
            ifnames.append("%s-eth%d" % (node, port))
            ports[node] = port + 1
    return ifnames, ports
