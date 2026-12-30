import ray

def make_edge(run_id, from_id, to_id, kind, evidence):
    return {
        "run_id": run_id,
        "from_id": from_id,
        "to_id": to_id,
        "type": kind,
        "evidence": evidence,
    }


def rec_info(record):
    record_id = record.get("entity_id", record.get("id"))
    if record_id is None:
        return None, None, None

    access_hash = record.get("access_hash")
    return (
        int(record_id),
        record.get("username"),
        int(access_hash) if access_hash is not None else None,
    )


def parse_raw(raw, seen, batch_new, max_depth, min_mentions):
    parent_id = int(raw["channel"]["id"])
    parent_depth = int(raw["depth"])
    parent_name = raw["channel"].get("username")
    child_depth = parent_depth + 1
    run_id = raw["run_id"]

    edges = []
    candidates = []
    forward_counts = {}
    link_counts = {}

    for record in raw.get("recommendations", []):
        record_id, username, access_hash = rec_info(record)
        if record_id is None:
            continue

        candidates.append((record_id, username, "recommendation", access_hash))
        edges.append(make_edge(
            run_id,
            parent_id,
            record_id,
            "recommendation",
            "telegram_recommendation",
        ))

    for message in raw.get("messages", []):
        forward = message.get("forward_from")
        if forward and forward.get("id") is not None:
            forward_id = int(forward["id"])
            forward_counts.setdefault(forward_id, {
                "username": forward.get("username"),
                "access_hash": forward.get("access_hash"),
                "count": 0,
            })
            forward_counts[forward_id]["count"] += 1
            edges.append(make_edge(
                run_id,
                forward_id,
                parent_id,
                "forward",
                f"msg_{message['message_id']}",
            ))

        outbound_links = message.get("outbound_links")
        if outbound_links is None:
            outbound_links = [
                {"id": link_id, "username": username}
                for link_id, username in zip(
                    message.get("text", []),
                    message.get("name", []),
                )
            ]

        for link in outbound_links:
            link_id = int(link["id"])
            username = link.get("username")
            edges.append(make_edge(
                run_id,
                parent_id,
                link_id,
                "outbound_link",
                f"text_link_msg_{message['message_id']}",
            ))
            link_counts.setdefault(link_id, {
                "id": link_id,
                "count": 0,
                "name": username,
            })
            link_counts[link_id]["count"] += 1

    for forward_id, info in forward_counts.items():
        if info["count"] >= min_mentions:
            access_hash = info["access_hash"]
            candidates.append((
                forward_id,
                info["username"],
                "forward",
                int(access_hash) if access_hash is not None else None,
            ))

    for link_id, info in link_counts.items():
        if info["count"] >= min_mentions:
            candidates.append((
                info["id"],
                info["name"],
                "outbound_link",
                None,
            ))

    found = []
    local_new = {}

    if parent_id not in seen and parent_id not in batch_new:
        local_new[parent_id] = parent_depth

    for child_id, username, via, access_hash in candidates:
        if child_id in seen or child_id in batch_new or child_id in local_new:
            continue
        if child_depth > max_depth:
            continue

        local_new[child_id] = child_depth
        found.append({
            "run_id": run_id,
            "channel_id": child_id,
            "username": username,
            "access_hash": access_hash,
            "depth": child_depth,
            "discovered_from": parent_id,
            "found_via": via,
        })

    registry = [(parent_id, {
        "status": "crawled",
        "depth": parent_depth,
        "run_id": run_id,
        "username": parent_name,
    })]

    return found, registry, edges, local_new


def _process_batch(raw_items, seen_items, max_depth, min_mentions):
    seen = {
        int(channel_id): int(depth)
        for channel_id, depth in seen_items
    }
    batch_new = set()
    batch_new_depths = {}
    found = []
    registry = []
    edges = []

    for raw in raw_items:
        item_found, item_registry, item_edges, local_new = parse_raw(
            raw,
            seen,
            batch_new,
            max_depth,
            min_mentions,
        )
        found.extend(item_found)
        registry.extend(item_registry)
        edges.extend(item_edges)
        batch_new.update(local_new)
        batch_new_depths.update(local_new)

    registry_by_channel = dict(registry)
    return (
        found,
        list(registry_by_channel.items()),
        edges,
        batch_new_depths,
    )

@ray.remote
def process_batch(raw_items, seen_items, max_depth, min_mentions):
    return _process_batch(
        raw_items,
        seen_items,
        max_depth,
        min_mentions,
    )
