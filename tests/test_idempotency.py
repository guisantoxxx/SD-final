import concurrent.futures
import pytest


def test_idempotency_same_key_same_body(client, create_room):
    """Test same Idempotency-Key with same body returns 201 then 200."""
    room = create_room("idem_test")
    room_id = room["id"]

    key = "test-key-123"
    payload = {"user": "alice", "text": "hello"}

    # First request
    response1 = client.post(
        f"/rooms/{room_id}/messages",
        json=payload,
        headers={"Idempotency-Key": key}
    )
    assert response1.status_code == 201
    msg1 = response1.get_json()

    # Second request with same key and body
    response2 = client.post(
        f"/rooms/{room_id}/messages",
        json=payload,
        headers={"Idempotency-Key": key}
    )
    assert response2.status_code == 200  # Replayed
    msg2 = response2.get_json()

    # Should be identical
    assert msg1 == msg2
    assert msg1["seq"] == msg2["seq"]

    # Verify only one message was stored
    history_response = client.get(f"/rooms/{room_id}/messages")
    messages = history_response.get_json()
    assert len(messages) == 1


def test_idempotency_same_key_different_body(client, create_room):
    """Test same Idempotency-Key with different body returns 422."""
    room = create_room("idem_conflict_test")
    room_id = room["id"]

    key = "test-key-456"

    # First request
    response1 = client.post(
        f"/rooms/{room_id}/messages",
        json={"user": "alice", "text": "first"},
        headers={"Idempotency-Key": key}
    )
    assert response1.status_code == 201

    # Second request with same key but different body
    response2 = client.post(
        f"/rooms/{room_id}/messages",
        json={"user": "alice", "text": "second"},  # Different text
        headers={"Idempotency-Key": key}
    )
    assert response2.status_code == 422  # Conflict
    data = response2.get_json()
    assert "error" in data


def test_idempotency_different_keys(client, create_room):
    """Test different Idempotency-Keys create two messages."""
    room = create_room("idem_different_keys_test")
    room_id = room["id"]

    # First request with key1
    response1 = client.post(
        f"/rooms/{room_id}/messages",
        json={"user": "alice", "text": "message"},
        headers={"Idempotency-Key": "key-1"}
    )
    assert response1.status_code == 201
    msg1 = response1.get_json()

    # Second request with key2
    response2 = client.post(
        f"/rooms/{room_id}/messages",
        json={"user": "alice", "text": "message"},
        headers={"Idempotency-Key": "key-2"}
    )
    assert response2.status_code == 201
    msg2 = response2.get_json()

    # Should be different seqs
    assert msg1["seq"] != msg2["seq"]

    # Verify two messages were stored
    history_response = client.get(f"/rooms/{room_id}/messages")
    messages = history_response.get_json()
    assert len(messages) == 2


def test_idempotency_concurrent_requests(client, create_room):
    """Test concurrent requests with same Idempotency-Key."""
    room = create_room("idem_concurrent_test")
    room_id = room["id"]

    key = "concurrent-key-789"
    payload = {"user": "alice", "text": "concurrent message"}

    # Send ~20 concurrent requests with the same idempotency key
    def send_message():
        return client.post(
            f"/rooms/{room_id}/messages",
            json=payload,
            headers={"Idempotency-Key": key}
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as executor:
        futures = [executor.submit(send_message) for _ in range(20)]
        responses = [future.result() for future in futures]

    # Count status codes
    status_201_count = sum(1 for r in responses if r.status_code == 201)
    status_200_count = sum(1 for r in responses if r.status_code == 200)

    # Exactly one should be 201 (created), rest should be 200 (replayed)
    assert status_201_count == 1
    assert status_200_count == 19

    # All responses should have the same seq
    seqs = [r.get_json()["seq"] for r in responses]
    assert len(set(seqs)) == 1  # All the same seq

    # Verify only one message was stored
    history_response = client.get(f"/rooms/{room_id}/messages")
    messages = history_response.get_json()
    assert len(messages) == 1
    assert messages[0]["seq"] == seqs[0]
