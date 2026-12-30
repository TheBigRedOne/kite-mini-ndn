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
        elif "Ignoring stale KITE Ack" in line:
            events.append({"event": "kite_ack_stale", "raw": line})
        elif "Malformed KITE Ack" in line:
            events.append({"event": "kite_ack_malformed", "raw": line})
        elif "Sending negotiation Interest" in line:
            events.append({"event": "negotiation_interest", "raw": line})
        elif "Negotiation done" in line:
            events.append({"event": "negotiation_data_success", "raw": line})
        elif "Invalid negotiation Data" in line:
            events.append({"event": "negotiation_data_invalid", "raw": line})
        elif "Negotiation Data received but no negotiation is in process" in line:
            events.append({"event": "negotiation_data_unexpected", "raw": line})
        elif "Negotiation Interest timed out" in line:
            events.append({"event": "negotiation_timeout", "raw": line})
        elif "Starting negotiation after KITE Request timed out" in line:
            events.append({"event": "negotiation_start_after_timeout", "raw": line})
        elif "KITE Request timed out" in line:
            events.append({"event": "kite_request_timeout", "raw": line})
        elif "Association completed" in line:
            events.append({"event": "association_request", "raw": line})
        elif "Received Interest" in line:
            events.append({"event": "producer_interest_rx", "raw": line})
    return events


def parse_rv_log(path):
    events = []
    text = _read(path)
    for line in text.splitlines():
        if "KITE Interest verified" in line:
            rv_event = (
                "negotiation_interest_verified"
                if "negotiate" in line
                else "request_interest_verified"
            )
            events.append({"event": "rv_accept", "rv_event": rv_event, "raw": line})
        elif "Negotiation reply" in line:
            events.append({
                "event": "rv_accept",
                "rv_event": "negotiation_reply",
                "raw": line,
            })
        elif "Malformed negotiation Interest" in line:
            events.append({"event": "rv_negotiation_malformed", "raw": line})
        elif "Failed to send negotiation Data" in line:
            events.append({"event": "rv_negotiation_send_failed", "raw": line})
        elif "Malformed KITE Request" in line:
            events.append({"event": "rv_request_malformed", "raw": line})
        elif "Invalid sequence number, ignoring" in line:
            events.append({"event": "rv_request_invalid_sequence", "raw": line})
        elif "Failed to send KITE Ack" in line:
            events.append({"event": "rv_ack_send_failed", "raw": line})
        elif "KITE Request validation failed" in line:
            events.append({"event": "rv_validation_failed", "raw": line})
        elif "Request expiration=" in line:
            events.append({"event": "rv_request_expiration", "raw": line})
    return events


def _count_events(events, event_name):
    return len([e for e in events if e.get("event") == event_name])


def _count_rv_events(events, rv_event):
    return len([
        e for e in events
        if e.get("event") == "rv_accept" and e.get("rv_event") == rv_event
    ])


def summarize_producer(events, log_present):
    requests = _count_events(events, "kite_request")
    acks = _count_events(events, "kite_ack")
    stale_acks = _count_events(events, "kite_ack_stale")
    malformed_acks = _count_events(events, "kite_ack_malformed")
    negotiation_interests = _count_events(events, "negotiation_interest")
    negotiation_success = _count_events(events, "negotiation_data_success")
    negotiation_invalid = _count_events(events, "negotiation_data_invalid")
    negotiation_unexpected = _count_events(events, "negotiation_data_unexpected")
    request_timeouts = _count_events(events, "kite_request_timeout")
    negotiation_timeouts = _count_events(events, "negotiation_timeout")
    ack_callbacks = acks + stale_acks + malformed_acks
    negotiation_callbacks = (
        negotiation_success + negotiation_invalid + negotiation_unexpected
    )
    observed = {
        "kite_acks_stale_logged": stale_acks,
        "kite_acks_malformed_logged": malformed_acks,
        "negotiation_interest_sends_logged": negotiation_interests,
        "negotiation_data_success_logged": negotiation_success,
        "negotiation_data_invalid_logged": negotiation_invalid,
        "negotiation_data_unexpected_logged": negotiation_unexpected,
        "kite_request_timeouts_logged": request_timeouts,
        "negotiation_timeouts_logged": negotiation_timeouts,
        "rv_interest_events_observed": requests + negotiation_interests,
        "rv_data_callbacks_observed": ack_callbacks + negotiation_callbacks,
        "endpoint_signaling_events_observed": (
            requests + negotiation_interests + ack_callbacks + negotiation_callbacks
        ),
    }
    if not log_present:
        observed = {key: None for key in observed}
    return {
        "kite_requests_logged": requests,
        "kite_acks_logged": acks,
        **observed,
    }


def summarize_rv(events, log_present):
    verified_negotiation = _count_rv_events(events, "negotiation_interest_verified")
    verified_request = _count_rv_events(events, "request_interest_verified")
    negotiation_replies = _count_rv_events(events, "negotiation_reply")
    observed = {
        "rv_accept_logged": _count_events(events, "rv_accept"),
        "rv_interest_verified_logged": verified_negotiation + verified_request,
        "rv_negotiation_interest_verified_logged": verified_negotiation,
        "rv_request_interest_verified_logged": verified_request,
        "rv_negotiation_replies_logged": negotiation_replies,
        "rv_negotiation_malformed_logged": _count_events(events, "rv_negotiation_malformed"),
        "rv_negotiation_send_failed_logged": _count_events(events, "rv_negotiation_send_failed"),
        "rv_request_malformed_logged": _count_events(events, "rv_request_malformed"),
        "rv_request_invalid_sequence_logged": _count_events(
            events, "rv_request_invalid_sequence"
        ),
        "rv_ack_send_failed_logged": _count_events(events, "rv_ack_send_failed"),
        "rv_validation_failed_logged": _count_events(events, "rv_validation_failed"),
        "rv_request_expiration_logged": _count_events(events, "rv_request_expiration"),
    }
    if not log_present:
        return {key: None for key in observed}
    return observed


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
    hop_present = [
        e for e in rx
        if e.get("hop_count_present") is True and e.get("hop_count") is not None
    ]
    hop_missing = [
        e for e in rx
        if not (e.get("hop_count_present") is True and e.get("hop_count") is not None)
    ]
    hop_values = [e["hop_count"] for e in hop_present]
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
        "hop_count_observations_present": len(hop_present),
        "hop_count_observations_missing": len(hop_missing),
        "hop_count_average": (sum(hop_values) / len(hop_values)) if hop_values else None,
    }


def collect_run(run_dir, node_homes):
    consumer_events = parse_consumer_log(os.path.join(run_dir, "consumer-events.jsonl"))
    nfd_events = []
    for node_name, home in node_homes.items():
        nfd_events.extend(parse_nfd_log(os.path.join(home, "nfd.log"), node_name))
    producer_log = os.path.join(node_homes["producer"], "producer.log")
    rv_log = os.path.join(node_homes["rv"], "rv.log")
    producer_log_present = os.path.isfile(producer_log)
    rv_log_present = os.path.isfile(rv_log)
    producer_events = parse_producer_log(producer_log)
    rv_events = parse_rv_log(rv_log)
    producer_summary = summarize_producer(producer_events, producer_log_present)
    rv_summary = summarize_rv(rv_events, rv_log_present)

    summary = {
        "consumer": summarize_consumer(consumer_events),
        "tib_updates": len([e for e in nfd_events if e["event"] == "tib_update"]),
        "iir_events": len([e for e in nfd_events if e["event"] == "iir"]),
        "producer_log_present": producer_log_present,
        "rv_log_present": rv_log_present,
        **producer_summary,
        **rv_summary,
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
