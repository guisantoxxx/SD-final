import pytest
import app as app_module


def test_create_room_success(client):
    """Test creating a room returns 201 with a short ID."""
    response = client.post("/rooms", json={"name": "my_room"})
    assert response.status_code == 201
    data = response.get_json()
    assert "id" in data
    assert len(data["id"]) == 8  # secrets.token_hex(4) produces 8 hex chars
    assert data["name"] == "my_room"
    assert "created_at" in data


def test_create_room_no_name(client):
    """Test creating a room without name returns 400."""
    response = client.post("/rooms", json={})
    assert response.status_code == 400
    data = response.get_json()
    assert "error" in data


def test_list_rooms_includes_created(client):
    """Test listing rooms includes a created room."""
    # Create a room
    create_response = client.post("/rooms", json={"name": "test_list"})
    assert create_response.status_code == 201
    room_id = create_response.get_json()["id"]

    # List rooms
    list_response = client.get("/rooms")
    assert list_response.status_code == 200
    rooms = list_response.get_json()

    # Check the room is in the list
    room_ids = [room["id"] for room in rooms]
    assert room_id in room_ids


def test_send_message_success(client, create_room):
    """Test sending messages returns 201 with seq 1, 2, ..."""
    room = create_room("send_test")
    room_id = room["id"]

    # Send first message
    response1 = client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": "hello"})
    assert response1.status_code == 201
    msg1 = response1.get_json()
    assert msg1["seq"] == 1
    assert msg1["user"] == "alice"
    assert msg1["text"] == "hello"

    # Send second message
    response2 = client.post(f"/rooms/{room_id}/messages", json={"user": "bob", "text": "world"})
    assert response2.status_code == 201
    msg2 = response2.get_json()
    assert msg2["seq"] == 2
    assert msg2["user"] == "bob"
    assert msg2["text"] == "world"


def test_send_message_room_not_found(client):
    """Test sending message to unknown room returns 404."""
    response = client.post("/rooms/unknown_id/messages", json={"user": "alice", "text": "hello"})
    assert response.status_code == 404
    data = response.get_json()
    assert "error" in data


def test_send_message_missing_user(client, create_room):
    """Test sending message without user returns 400."""
    room = create_room("missing_user_test")
    room_id = room["id"]

    response = client.post(f"/rooms/{room_id}/messages", json={"text": "hello"})
    assert response.status_code == 400
    data = response.get_json()
    assert "error" in data


def test_send_message_missing_text(client, create_room):
    """Test sending message without text returns 400."""
    room = create_room("missing_text_test")
    room_id = room["id"]

    response = client.post(f"/rooms/{room_id}/messages", json={"user": "alice"})
    assert response.status_code == 400
    data = response.get_json()
    assert "error" in data


def test_get_messages_ordered(client, create_room):
    """Test GET messages returns ordered list."""
    room = create_room("ordered_test")
    room_id = room["id"]

    # Send three messages
    client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": "first"})
    client.post(f"/rooms/{room_id}/messages", json={"user": "bob", "text": "second"})
    client.post(f"/rooms/{room_id}/messages", json={"user": "charlie", "text": "third"})

    # Get messages
    response = client.get(f"/rooms/{room_id}/messages")
    assert response.status_code == 200
    messages = response.get_json()

    assert len(messages) == 3
    assert messages[0]["seq"] == 1
    assert messages[1]["seq"] == 2
    assert messages[2]["seq"] == 3
    assert messages[0]["text"] == "first"
    assert messages[1]["text"] == "second"
    assert messages[2]["text"] == "third"


def test_get_messages_after_seq(client, create_room):
    """Test GET messages with after_seq parameter."""
    room = create_room("after_seq_test")
    room_id = room["id"]

    # Send three messages
    client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": "msg1"})
    client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": "msg2"})
    client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": "msg3"})

    # Get messages after seq 1
    response = client.get(f"/rooms/{room_id}/messages?after_seq=1")
    assert response.status_code == 200
    messages = response.get_json()

    assert len(messages) == 2
    assert messages[0]["seq"] == 2
    assert messages[1]["seq"] == 3


def test_get_messages_limit(client, create_room):
    """Test GET messages with limit parameter."""
    room = create_room("limit_test")
    room_id = room["id"]

    # Send five messages
    for i in range(5):
        client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": f"msg{i+1}"})

    # Get messages with limit 2
    response = client.get(f"/rooms/{room_id}/messages?limit=2")
    assert response.status_code == 200
    messages = response.get_json()

    assert len(messages) == 2
    assert messages[0]["seq"] == 1
    assert messages[1]["seq"] == 2


def test_delete_message_by_author(client, create_room):
    """Test deleting message by author returns 200 with deleted:true."""
    room = create_room("delete_test")
    room_id = room["id"]

    # Send a message
    send_response = client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": "delete me"})
    msg = send_response.get_json()
    msg_id = msg["seq"]

    # Delete the message by author
    delete_response = client.delete(f"/rooms/{room_id}/messages/{msg_id}", json={"user": "alice"})
    assert delete_response.status_code == 200
    deleted_msg = delete_response.get_json()
    assert deleted_msg["deleted"] is True
    assert deleted_msg["text"] == ""
    assert deleted_msg["seq"] == msg_id  # seq is kept

    # Verify it's still in history
    history_response = client.get(f"/rooms/{room_id}/messages")
    messages = history_response.get_json()
    assert len(messages) == 1
    assert messages[0]["deleted"] is True


def test_delete_message_by_other_user(client, create_room):
    """Test deleting message by other user returns 403."""
    room = create_room("delete_forbidden_test")
    room_id = room["id"]

    # Send a message as alice
    send_response = client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": "my message"})
    msg = send_response.get_json()
    msg_id = msg["seq"]

    # Try to delete as bob
    delete_response = client.delete(f"/rooms/{room_id}/messages/{msg_id}", json={"user": "bob"})
    assert delete_response.status_code == 403
    data = delete_response.get_json()
    assert "error" in data


def test_delete_message_not_found(client, create_room):
    """Test deleting unknown message returns 404."""
    room = create_room("delete_notfound_test")
    room_id = room["id"]

    # Try to delete non-existent message
    delete_response = client.delete(f"/rooms/{room_id}/messages/999", json={"user": "alice"})
    assert delete_response.status_code == 404
    data = delete_response.get_json()
    assert "error" in data


def test_heartbeat_and_presence(client, create_room):
    """Test heartbeat updates presence and GET presence lists user."""
    room = create_room("presence_test")
    room_id = room["id"]

    # Send heartbeat
    heartbeat_response = client.post(f"/rooms/{room_id}/heartbeat", json={"user": "alice"})
    assert heartbeat_response.status_code == 200
    heartbeat_data = heartbeat_response.get_json()
    assert "users" in heartbeat_data
    assert "alice" in heartbeat_data["users"]

    # Get presence
    presence_response = client.get(f"/rooms/{room_id}/presence")
    assert presence_response.status_code == 200
    presence_data = presence_response.get_json()
    assert "users" in presence_data
    assert "alice" in presence_data["users"]


def test_history_fixed_size(client, create_room, monkeypatch):
    """Test history maintains fixed size (HISTORY_SIZE)."""
    # Monkeypatch HISTORY_SIZE to 5
    monkeypatch.setattr(app_module, "HISTORY_SIZE", 5)

    room = create_room("history_size_test")
    room_id = room["id"]

    # Send 8 messages
    for i in range(8):
        client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": f"msg{i+1}"})

    # Get history
    response = client.get(f"/rooms/{room_id}/messages")
    assert response.status_code == 200
    messages = response.get_json()

    # Should have only the last 5 messages (seqs 4-8)
    assert len(messages) == 5
    seqs = [msg["seq"] for msg in messages]
    assert seqs == [4, 5, 6, 7, 8]


def test_sse_basic(client, create_room):
    """Test SSE endpoint returns text/event-stream and streams messages."""
    room = create_room("sse_test")
    room_id = room["id"]

    # Send 2 messages
    client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": "first"})
    client.post(f"/rooms/{room_id}/messages", json={"user": "alice", "text": "second"})

    # Connect to SSE endpoint after seq 1
    response = client.get(f"/rooms/{room_id}/events?after_seq=1", buffered=False)

    # Check Content-Type
    assert response.status_code == 200
    assert response.content_type.startswith("text/event-stream")

    # Read chunks from the response
    chunks = []
    for chunk in response.response:
        chunk_str = chunk.decode('utf-8')
        chunks.append(chunk_str)
        # Stop after we've seen enough data (seq 2 message)
        if 'id: 2' in ''.join(chunks) and 'event: message' in ''.join(chunks):
            break

    full_data = ''.join(chunks)

    # Verify seq 2 message is present
    assert 'id: 2' in full_data
    assert 'event: message' in full_data
    assert 'second' in full_data

    # Verify seq 1 message is NOT replayed (since after_seq=1)
    assert 'id: 1' not in full_data or 'first' not in full_data

    # Close the response
    response.close()
