import concurrent.futures
import pytest
from app import app as flask_app
import app as app_module


def test_parallel_sends_many_messages(client, create_room, monkeypatch):
    """Test parallel sends with many messages (> HISTORY_SIZE)."""
    # Use default HISTORY_SIZE of 100
    room = create_room("load_test_many")
    room_id = room["id"]

    num_messages = 200
    num_workers = 50

    # Send messages in parallel
    def send_message(i):
        return client.post(
            f"/rooms/{room_id}/messages",
            json={"user": f"user{i}", "text": f"message {i}"}
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(send_message, i) for i in range(num_messages)]
        responses = [future.result() for future in futures]

    # Count 201 responses (created)
    status_201_count = sum(1 for r in responses if r.status_code == 201)
    assert status_201_count == num_messages

    # Get stored history
    history_response = client.get(f"/rooms/{room_id}/messages")
    messages = history_response.get_json()

    # History should have last 100 messages (HISTORY_SIZE default is 100)
    expected_history_size = min(num_messages, 100)
    assert len(messages) == expected_history_size

    # Verify seqs have no gaps and no duplicates
    seqs = [msg["seq"] for msg in messages]
    assert len(seqs) == len(set(seqs))  # No duplicates
    assert seqs == list(range(seqs[0], seqs[-1] + 1))  # No gaps

    # Verify they are the last messages
    expected_first_seq = num_messages - expected_history_size + 1
    expected_last_seq = num_messages
    assert seqs[0] == expected_first_seq
    assert seqs[-1] == expected_last_seq


def test_parallel_sends_small_history_size(client, create_room, monkeypatch):
    """Test parallel sends with HISTORY_SIZE < num messages."""
    # Monkeypatch HISTORY_SIZE to a small value
    monkeypatch.setattr(app_module, "HISTORY_SIZE", 5)

    room = create_room("load_test_small")
    room_id = room["id"]

    num_messages = 50
    num_workers = 20

    # Send messages in parallel
    def send_message(i):
        return client.post(
            f"/rooms/{room_id}/messages",
            json={"user": f"user{i}", "text": f"message {i}"}
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(send_message, i) for i in range(num_messages)]
        responses = [future.result() for future in futures]

    # Count 201 responses
    status_201_count = sum(1 for r in responses if r.status_code == 201)
    assert status_201_count == num_messages

    # Get stored history
    history_response = client.get(f"/rooms/{room_id}/messages")
    messages = history_response.get_json()

    # History should have last 5 messages (HISTORY_SIZE = 5)
    assert len(messages) == 5

    # Verify seqs have no gaps and no duplicates
    seqs = [msg["seq"] for msg in messages]
    assert len(seqs) == len(set(seqs))  # No duplicates
    assert seqs == list(range(seqs[0], seqs[-1] + 1))  # No gaps

    # Verify they are the last messages (seqs 46-50)
    assert seqs[0] == 46
    assert seqs[-1] == 50


def test_parallel_sends_within_history_size(client, create_room):
    """Test parallel sends where total <= HISTORY_SIZE."""
    room = create_room("load_test_within")
    room_id = room["id"]

    num_messages = 50  # Less than default HISTORY_SIZE of 100
    num_workers = 20

    # Send messages in parallel
    def send_message(i):
        return client.post(
            f"/rooms/{room_id}/messages",
            json={"user": f"user{i}", "text": f"message {i}"}
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(send_message, i) for i in range(num_messages)]
        responses = [future.result() for future in futures]

    # Count 201 responses
    status_201_count = sum(1 for r in responses if r.status_code == 201)
    assert status_201_count == num_messages

    # Get stored history
    history_response = client.get(f"/rooms/{room_id}/messages")
    messages = history_response.get_json()

    # All messages should be stored
    assert len(messages) == num_messages

    # Verify seqs are 1..N
    seqs = [msg["seq"] for msg in messages]
    assert len(seqs) == len(set(seqs))  # No duplicates
    assert seqs == list(range(1, num_messages + 1))  # 1..50


def test_parallel_sends_separate_clients(client, create_room, monkeypatch):
    """Test parallel sends using separate test clients per thread."""
    monkeypatch.setattr(app_module, "HISTORY_SIZE", 10)

    room = create_room("load_test_separate_clients")
    room_id = room["id"]

    num_messages = 30
    num_workers = 10

    # Send messages in parallel using separate clients
    def send_message(i):
        # Create a new test client for this thread
        thread_client = flask_app.test_client()
        return thread_client.post(
            f"/rooms/{room_id}/messages",
            json={"user": f"user{i}", "text": f"message {i}"}
        )

    with concurrent.futures.ThreadPoolExecutor(max_workers=num_workers) as executor:
        futures = [executor.submit(send_message, i) for i in range(num_messages)]
        responses = [future.result() for future in futures]

    # Count 201 responses
    status_201_count = sum(1 for r in responses if r.status_code == 201)
    assert status_201_count == num_messages

    # Get stored history
    history_response = client.get(f"/rooms/{room_id}/messages")
    messages = history_response.get_json()

    # History should have last 10 messages (HISTORY_SIZE = 10)
    assert len(messages) == 10

    # Verify seqs have no gaps and no duplicates
    seqs = [msg["seq"] for msg in messages]
    assert len(seqs) == len(set(seqs))  # No duplicates
    assert seqs == list(range(seqs[0], seqs[-1] + 1))  # No gaps

    # Verify they are the last messages (seqs 21-30)
    assert seqs[0] == 21
    assert seqs[-1] == 30
