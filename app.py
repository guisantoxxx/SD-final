import hashlib
import json
import os
import secrets
import threading
import time

import redis
from flask import Flask, Response, jsonify, request, send_from_directory

REDIS_HOST = os.environ.get("REDIS_HOST", "localhost")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
HISTORY_SIZE = int(os.environ.get("HISTORY_SIZE", "100"))
IDEMPOTENCY_TTL = int(os.environ.get("IDEMPOTENCY_TTL", "86400"))
PRESENCE_TIMEOUT = 30
PRESENCE_CHECK_INTERVAL = 5

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, decode_responses=True)
app = Flask(__name__, static_folder="static")

ROOMS_KEY = "rooms"


def seq_key(room_id):
    return f"room:{room_id}:seq"


def messages_key(room_id):
    return f"room:{room_id}:messages"


def presence_key(room_id):
    return f"room:{room_id}:presence"


def channel(room_id):
    return f"room:{room_id}:events"


def idem_key(room_id, key):
    return f"room:{room_id}:idem:{key}"


# Envio atômico: idempotência + sequência + gravação no histórico + publicação.
# Scripts Lua são executados atomicamente pelo Redis.
SEND_SCRIPT = r.register_script("""
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 0 then
  return {'not_found'}
end
if ARGV[6] ~= '' then
  local stored = redis.call('HMGET', KEYS[5], 'hash', 'message')
  if stored[1] then
    if stored[1] ~= ARGV[6] then
      return {'conflict'}
    end
    return {'replay', stored[2]}
  end
end
local seq = redis.call('INCR', KEYS[2])
local msg = cjson.encode({id = seq, seq = seq, room_id = ARGV[1], user = ARGV[2],
                          text = ARGV[3], ts = tonumber(ARGV[4]), deleted = false})
redis.call('HSET', KEYS[3], seq, msg)
local limit = tonumber(ARGV[5])
if seq > limit then
  redis.call('HDEL', KEYS[3], seq - limit)
end
redis.call('PUBLISH', KEYS[4], '{"type":"message","id":' .. seq .. ',"data":' .. msg .. '}')
if ARGV[6] ~= '' then
  redis.call('HSET', KEYS[5], 'hash', ARGV[6], 'message', msg)
  redis.call('EXPIRE', KEYS[5], tonumber(ARGV[7]))
end
return {'created', msg}
""")

# Exclusão lógica (tombstone) atômica + publicação do evento.
DELETE_SCRIPT = r.register_script("""
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then
  return {'not_found'}
end
local msg = cjson.decode(raw)
if msg.user ~= ARGV[2] then
  return {'forbidden'}
end
if msg.deleted then
  return {'ok', raw}
end
msg.deleted = true
msg.text = ''
local encoded = cjson.encode(msg)
redis.call('HSET', KEYS[1], ARGV[1], encoded)
local cur = redis.call('GET', KEYS[2]) or '0'
redis.call('PUBLISH', KEYS[3], '{"type":"delete","id":' .. cur .. ',"data":' .. encoded .. '}')
return {'ok', encoded}
""")


def room_exists(room_id):
    return r.hexists(ROOMS_KEY, room_id)


def current_seq(room_id):
    return int(r.get(seq_key(room_id)) or 0)


def get_history(room_id, after_seq=0, limit=None):
    cur = current_seq(room_id)
    start = max(after_seq + 1, cur - HISTORY_SIZE + 1, 1)
    end = cur
    if limit is not None:
        end = min(end, start + limit - 1)
    if start > end:
        return []
    fields = list(range(start, end + 1))
    raw = r.hmget(messages_key(room_id), fields)
    return [json.loads(m) for m in raw if m is not None]


def online_users(room_id):
    return r.zrangebyscore(presence_key(room_id), time.time() - PRESENCE_TIMEOUT, "+inf")


def publish_presence(room_id, user, status):
    event = {
        "type": "presence",
        "id": current_seq(room_id),
        "data": {"user": user, "status": status, "users": online_users(room_id)},
    }
    r.publish(channel(room_id), json.dumps(event))


def format_sse(event_type, event_id, data):
    return f"id: {event_id}\nevent: {event_type}\ndata: {json.dumps(data)}\n\n"


@app.get("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


@app.get("/healthz")
def healthz():
    return jsonify({"status": "ok"})


@app.get("/readyz")
def readyz():
    try:
        r.ping()
    except redis.RedisError:
        return jsonify({"status": "redis unavailable"}), 503
    return jsonify({"status": "ready"})


@app.post("/rooms")
def create_room():
    body = request.get_json(silent=True) or {}
    name = str(body.get("name", "")).strip()
    if not name:
        return jsonify({"error": "name is required"}), 400
    while True:
        room_id = secrets.token_hex(4)
        room = {"id": room_id, "name": name, "created_at": time.time()}
        if r.hsetnx(ROOMS_KEY, room_id, json.dumps(room)):
            return jsonify(room), 201


@app.get("/rooms")
def list_rooms():
    rooms = [json.loads(v) for v in r.hvals(ROOMS_KEY)]
    rooms.sort(key=lambda room: room["created_at"])
    return jsonify(rooms)


@app.post("/rooms/<room_id>/messages")
def send_message(room_id):
    body = request.get_json(silent=True) or {}
    user = str(body.get("user", "")).strip()
    text = str(body.get("text", "")).strip()
    if not user or not text:
        return jsonify({"error": "user and text are required"}), 400

    key = request.headers.get("Idempotency-Key", "")
    body_hash = ""
    if key:
        body_hash = hashlib.sha256(json.dumps({"user": user, "text": text}, sort_keys=True).encode()).hexdigest()

    result = SEND_SCRIPT(
        keys=[ROOMS_KEY, seq_key(room_id), messages_key(room_id), channel(room_id), idem_key(room_id, key)],
        args=[room_id, user, text, time.time(), HISTORY_SIZE, body_hash, IDEMPOTENCY_TTL],
    )
    status = result[0]
    if status == "not_found":
        return jsonify({"error": "room not found"}), 404
    if status == "conflict":
        return jsonify({"error": "Idempotency-Key reused with a different body"}), 422
    if status == "replay":
        return jsonify(json.loads(result[1])), 200
    return jsonify(json.loads(result[1])), 201


@app.get("/rooms/<room_id>/messages")
def list_messages(room_id):
    if not room_exists(room_id):
        return jsonify({"error": "room not found"}), 404
    try:
        after_seq = int(request.args.get("after_seq", 0))
        limit = request.args.get("limit")
        limit = int(limit) if limit is not None else None
    except ValueError:
        return jsonify({"error": "after_seq and limit must be integers"}), 400
    return jsonify(get_history(room_id, after_seq, limit))


@app.delete("/rooms/<room_id>/messages/<int:msg_id>")
def delete_message(room_id, msg_id):
    if not room_exists(room_id):
        return jsonify({"error": "room not found"}), 404
    body = request.get_json(silent=True) or {}
    user = str(body.get("user", "")).strip()
    if not user:
        return jsonify({"error": "user is required"}), 400
    result = DELETE_SCRIPT(
        keys=[messages_key(room_id), seq_key(room_id), channel(room_id)],
        args=[msg_id, user],
    )
    if result[0] == "not_found":
        return jsonify({"error": "message not found"}), 404
    if result[0] == "forbidden":
        return jsonify({"error": "only the author can delete this message"}), 403
    return jsonify(json.loads(result[1])), 200


@app.post("/rooms/<room_id>/heartbeat")
def heartbeat(room_id):
    if not room_exists(room_id):
        return jsonify({"error": "room not found"}), 404
    body = request.get_json(silent=True) or {}
    user = str(body.get("user", "")).strip()
    if not user:
        return jsonify({"error": "user is required"}), 400
    added = r.zadd(presence_key(room_id), {user: time.time()})
    if added:
        publish_presence(room_id, user, "online")
    return jsonify({"users": online_users(room_id)})


@app.get("/rooms/<room_id>/presence")
def presence(room_id):
    if not room_exists(room_id):
        return jsonify({"error": "room not found"}), 404
    return jsonify({"users": online_users(room_id)})


@app.get("/rooms/<room_id>/events")
def events(room_id):
    if not room_exists(room_id):
        return jsonify({"error": "room not found"}), 404
    try:
        last_seq = int(request.headers.get("Last-Event-ID") or request.args.get("after_seq") or 0)
    except ValueError:
        last_seq = 0

    def stream():
        pubsub = r.pubsub(ignore_subscribe_messages=True)
        # Inscreve antes de ler o histórico para não perder eventos entre o replay e o ao vivo.
        pubsub.subscribe(channel(room_id))
        try:
            max_seq = last_seq
            for msg in get_history(room_id):
                if msg["seq"] > last_seq:
                    yield format_sse("message", msg["seq"], msg)
                    max_seq = msg["seq"]
                elif msg["deleted"]:
                    yield format_sse("delete", last_seq, msg)
            yield format_sse("presence", max_seq, {"user": None, "status": "snapshot", "users": online_users(room_id)})
            while True:
                item = pubsub.get_message(timeout=15)
                if item is None:
                    yield ": keepalive\n\n"
                    continue
                event = json.loads(item["data"])
                if event["type"] == "message":
                    if event["id"] <= max_seq:
                        continue
                    max_seq = event["id"]
                yield format_sse(event["type"], event["id"], event["data"])
        finally:
            pubsub.close()

    headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    return Response(stream(), mimetype="text/event-stream", headers=headers)


def presence_checker():
    # Roda em todas as réplicas. ZREM é atômico: só a réplica que de fato
    # removeu o usuário publica o evento "offline".
    while True:
        try:
            limit = time.time() - PRESENCE_TIMEOUT
            for room_id in r.hkeys(ROOMS_KEY):
                for user in r.zrangebyscore(presence_key(room_id), "-inf", f"({limit}"):
                    if r.zrem(presence_key(room_id), user):
                        publish_presence(room_id, user, "offline")
        except redis.RedisError:
            pass
        time.sleep(PRESENCE_CHECK_INTERVAL)


threading.Thread(target=presence_checker, daemon=True).start()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5000")), threaded=True)
