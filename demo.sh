#!/bin/bash
set -e

BASE1="${BASE1:-http://127.0.0.1:5001}"
BASE2="${BASE2:-http://127.0.0.1:5002}"

# Arquivos temporários
SSE1=$(mktemp)
SSE2=$(mktemp)

# Cleanup ao sair
cleanup() {
    echo "🧹 Limpando processos em background..."
    kill $(jobs -p) 2>/dev/null || true
    rm -f "$SSE1" "$SSE2"
}
trap cleanup EXIT

echo "================================"
echo "🧪 Iniciando teste de chat distribuído"
echo "BASE1: $BASE1"
echo "BASE2: $BASE2"
echo "================================"

# Passo 1: Criar sala
echo ""
echo "📝 Passo 1: Criando sala de teste..."
ROOM_JSON=$(curl -sX POST "$BASE1/rooms" \
    -H "Content-Type: application/json" \
    -d '{"name":"teste-demo"}')
ROOM_ID=$(echo "$ROOM_JSON" | python3 -c "import sys, json; print(json.load(sys.stdin)['id'])")
echo "✅ Sala criada: $ROOM_ID"

# Passo 2: Abrir conexões SSE em background
echo ""
echo "🔌 Passo 2: Abrindo conexões SSE..."
curl -sN "$BASE1/rooms/$ROOM_ID/events" > "$SSE1" &
SSE1_PID=$!
curl -sN "$BASE2/rooms/$ROOM_ID/events" > "$SSE2" &
SSE2_PID=$!
echo "✅ SSE1 (BASE1) PID: $SSE1_PID"
echo "✅ SSE2 (BASE2) PID: $SSE2_PID"
sleep 2

# Passo 3: Enviar mensagens via BASE1 como alice
echo ""
echo "💬 Passo 3: Enviando mensagens via BASE1 (alice)..."
MSG1_JSON=$(curl -sX POST "$BASE1/rooms/$ROOM_ID/messages" \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: $(uuidgen)" \
    -d '{"user":"alice","text":"Primeira mensagem"}')
MSG1_SEQ=$(echo "$MSG1_JSON" | python3 -c "import sys, json; print(json.load(sys.stdin)['seq'])")
echo "✅ Mensagem 1 enviada (seq: $MSG1_SEQ)"

curl -sX POST "$BASE1/rooms/$ROOM_ID/messages" \
    -H "Content-Type: application/json" \
    -H "Idempotency-Key: $(uuidgen)" \
    -d '{"user":"alice","text":"Segunda mensagem"}' > /dev/null
echo "✅ Mensagem 2 enviada"

sleep 2

# Passo 4: Verificar que BASE2 recebeu as mensagens
echo ""
echo "🔍 Passo 4: Verificando recebimento no BASE2..."
if grep -q "event: message" "$SSE2"; then
    COUNT=$(grep -c "event: message" "$SSE2" || true)
    echo "✅ BASE2 recebeu eventos de mensagem (total: $COUNT)"
else
    echo "❌ FALHA: BASE2 não recebeu eventos de mensagem"
    exit 1
fi

if grep -q "Primeira mensagem" "$SSE2"; then
    echo "✅ Conteúdo da mensagem 1 confirmado no BASE2"
else
    echo "❌ FALHA: Conteúdo da mensagem não encontrado no BASE2"
    exit 1
fi

# Passo 5: Deletar mensagem e verificar evento delete
echo ""
echo "🗑️  Passo 5: Deletando mensagem 1 (alice)..."
curl -sX DELETE "$BASE1/rooms/$ROOM_ID/messages/$MSG1_SEQ" \
    -H "Content-Type: application/json" \
    -d '{"user":"alice"}' > /dev/null
echo "✅ Mensagem deletada"

sleep 2

echo "🔍 Verificando evento delete no BASE2..."
if grep -q "event: delete" "$SSE2"; then
    echo "✅ BASE2 recebeu evento delete"
else
    echo "❌ FALHA: BASE2 não recebeu evento delete"
    exit 1
fi

# Passo 6: Testar presença - bob envia heartbeats
echo ""
echo "👤 Passo 6: Testando presença (bob)..."
curl -sX POST "$BASE1/rooms/$ROOM_ID/heartbeat" \
    -H "Content-Type: application/json" \
    -d '{"user":"bob"}' > /dev/null
echo "✅ Heartbeat 1 enviado (bob)"

sleep 2

curl -sX POST "$BASE1/rooms/$ROOM_ID/heartbeat" \
    -H "Content-Type: application/json" \
    -d '{"user":"bob"}' > /dev/null
echo "✅ Heartbeat 2 enviado (bob)"

# Verificar presença via GET
PRESENCE=$(curl -s "$BASE1/rooms/$ROOM_ID/presence")
if echo "$PRESENCE" | python3 -c "import sys, json; users = json.load(sys.stdin)['users']; sys.exit(0 if 'bob' in users else 1)"; then
    echo "✅ Bob está online"
else
    echo "⚠️  Bob não aparece na lista de presença ainda"
fi

# Passo 7: Parar heartbeats e aguardar offline
echo ""
echo "⏳ Passo 7: Aguardando bob ficar offline (timeout: 30s + margem)..."
echo "   (Sem enviar mais heartbeats...)"

# Aguardar até 60 segundos por evento presence com offline
MAX_WAIT=60
WAITED=0
BOB_OFFLINE=false

while [ $WAITED -lt $MAX_WAIT ]; do
    sleep 5
    WAITED=$((WAITED + 5))

    # Procurar por evento presence com offline no stream do BASE2
    if grep -q '"status": "offline"' "$SSE2"; then
        BOB_OFFLINE=true
        echo "✅ Evento presence 'offline' detectado após ${WAITED}s"
        break
    fi

    echo "   Aguardando... (${WAITED}s/${MAX_WAIT}s)"
done

if [ "$BOB_OFFLINE" = false ]; then
    echo "❌ FALHA: Evento presence 'offline' não foi detectado"
    exit 1
fi

# Sucesso!
echo ""
echo "================================"
echo "🎉 SUCESSO! Todos os testes passaram"
echo "================================"
echo ""
echo "📊 Resumo:"
echo "  - Sala criada e conexões SSE estabelecidas"
echo "  - Mensagens propagadas entre réplicas (BASE1 → BASE2)"
echo "  - Evento delete propagado corretamente"
echo "  - Sistema de presença funcionando (online → offline)"
echo ""
