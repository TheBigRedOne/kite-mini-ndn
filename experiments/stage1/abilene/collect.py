"""Collect machine-readable Stage I evidence from one Mini-NDN run."""

import json
import os
import re
from collections import Counter


def _read(path):
    if not os.path.isfile(path):
        return ""
    with open(path, "r", encoding="utf-8", errors="replace") as handle:
        return handle.read()


def parse_consumer_log(path):
    events = []
    if not os.path.isfile(path):
        return events
    with open(path, "r", encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                events.append(json.loads(line))
    return events


def parse_nfd_log(path, node_name):
    events = []
    text = _read(path)
    for line in text.splitlines():
        if "updating TIB" in line:
            events.append({"node": node_name, "event": "tib_update", "raw": line})
        elif "Pulling..." in line or " Pull " in line or line.endswith(" Don't pull") or "Don't pull" in line:
            events.append({"node": node_name, "event": "iir", "raw": line})
    return events


def parse_producer_log(path):
    events = []
    text = _read(path)
    for line in text.splitlines():
        if "Sending KITE Request" in line:
            events.append({"event": "kite_request", "raw": line})
        elif "Received KITE Ack" in line:
            events.append({"event": "kite_ack", "raw": line})
        elif "Association completed" in line:
            events.append({"event": "association_request", "raw": line})
        elif "Received Interest" in line:
            events.append({"event": "producer_interest_rx", "raw": line})
    return events


def parse_rv_log(path):
    events = []
    text = _read(path)
    for line in text.splitlines():
        if "KITE Interest verified" in line or "Negotiation reply" in line:
            events.append({"event": "rv_accept", "raw": line})
    return events


def summarize_consumer(events):
    scheduled = [e for e in events if e.get("event") == "interest_scheduled"]
    tx = [e for e in events if e.get("event") == "interest_tx"]
    rx = [e for e in events if e.get("event") == "data_rx"]
    timeouts = [e for e in events if e.get("event") == "interest_timeout"]
    outstanding_events = [e for e in events if e.get("event") == "shutdown_outstanding"]
    unique_tx = sorted({e["seq"] for e in tx})
    unique_rx = sorted({e["seq"] for e in rx})
    unsatisfied = [seq for seq in unique_tx if seq not in set(unique_rx)]
    outstanding = sorted({e["seq"] for e in outstanding_events})
    retransmissions = [e for e in tx if e.get("retx")]
    return {
        "interest_transmissions": len(tx),
        "interest_retransmissions": len(retransmissions),
        "unique_interests_sent": len(unique_tx),
        "data_receptions": len(rx),
        "unique_data_received": len(unique_rx),
        "timeouts": len(timeouts),
        "satisfied_unique_interests": len(unique_rx),
        "unsatisfied_unique_interests": len(unsatisfied),
        "unsatisfied_sequences": unsatisfied,
        "payload_sizes": sorted({e.get("content_bytes") for e in rx if "content_bytes" in e}),
        "scheduled_sends": len(scheduled),
        "interest_expression_attempts": len(tx),
        "unique_requested_sequences": len(unique_tx),
        "retransmission_attempts": len(retransmissions),
        "unique_received_sequences": len(unique_rx),
        "unique_requested_without_data": len(unsatisfied),
        "unique_requested_without_data_sequences": unsatisfied,
        "outstanding_at_shutdown": len(outstanding),
        "outstanding_sequences": outstanding,
    }


def collect_run(run_dir, node_homes):
    consumer_events = parse_consumer_log(os.path.join(run_dir, "consumer-events.jsonl"))
    nfd_events = []
    for node_name, home in node_homes.items():
        nfd_events.extend(parse_nfd_log(os.path.join(home, "nfd.log"), node_name))
    producer_events = parse_producer_log(os.path.join(node_homes["producer"], "producer.log"))
    rv_events = parse_rv_log(os.path.join(node_homes["rv"], "rv.log"))

    summary = {
        "consumer": summarize_consumer(consumer_events),
        "tib_updates": len([e for e in nfd_events if e["event"] == "tib_update"]),
        "iir_events": len([e for e in nfd_events if e["event"] == "iir"]),
        "kite_requests_logged": len([e for e in producer_events if e["event"] == "kite_request"]),
        "kite_acks_logged": len([e for e in producer_events if e["event"] == "kite_ack"]),
        "unavailable": {
            "producer_data_tx": "kiteproducer does not emit a dedicated Data transmission log",
            "original_hop_count": "ndnSIM HopCountTag and AP-id Data suffix are absent",
            "original_1024_payload": "validated kiteproducer echo-backs the Interest",
        },
    }

    with open(os.path.join(run_dir, "nfd-events.json"), "w", encoding="utf-8") as handle:
        json.dump(nfd_events, handle, indent=2)
        handle.write("\n")
    with open(os.path.join(run_dir, "producer-events.json"), "w", encoding="utf-8") as handle:
        json.dump(producer_events, handle, indent=2)
        handle.write("\n")
    with open(os.path.join(run_dir, "rv-events.json"), "w", encoding="utf-8") as handle:
        json.dump(rv_events, handle, indent=2)
        handle.write("\n")
    with open(os.path.join(run_dir, "summary.json"), "w", encoding="utf-8") as handle:
        json.dump(summary, handle, indent=2)
        handle.write("\n")
    return summary
