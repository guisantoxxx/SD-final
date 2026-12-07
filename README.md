# Plataforma de Chat em Tempo Real Distribuída

Projeto Final da disciplina de **Sistemas Distribuídos**: uma plataforma de chat em tempo real
construída com **Flask**, **Redis**, **Docker** e **Kubernetes**, projetada para rodar em
**várias réplicas simultâneas** que compartilham um único Redis.

---

## Sumário

1. [Visão geral e objetivo](#1-visão-geral-e-objetivo)
2. [Mapa requisito → implementação](#2-mapa-requisito--implementação)
3. [Estrutura de diretórios](#3-estrutura-de-diretórios)
4. [Arquitetura](#4-arquitetura)
5. [Modelo de dados no Redis](#5-modelo-de-dados-no-redis)
6. [Explicação detalhada do `app.py`](#6-explicação-detalhada-do-apppy)
7. [Explicação da interface web (`static/index.html`)](#7-explicação-da-interface-web-staticindexhtml)
8. [Explicação do `demo.sh` e dos testes](#8-explicação-do-demosh-e-dos-testes)
9. [Docker e manifestos Kubernetes](#9-docker-e-manifestos-kubernetes)
10. [Fluxos de funcionamento](#10-fluxos-de-funcionamento)
11. [Decisões de projeto e limitações](#11-decisões-de-projeto-e-limitações)
12. [Como executar](#12-como-executar)
13. [Exemplos com curl](#13-exemplos-com-curl)
14. [Versões](#14-versões)

---

## 1. Visão geral e objetivo

Os usuários podem:

- criar salas de chat (informando um nome) e listar as salas existentes;
- entrar em uma sala, enviar mensagens e recebê-las em tempo real;
- excluir as próprias mensagens, com a exclusão propagada imediatamente a todos;
- ver quem está online em cada sala.

### O problema distribuído central

A aplicação Flask roda em **várias réplicas independentes** (vários processos locais ou vários
Pods no Kubernetes). Cada cliente fica conectado a **uma** réplica, mas todos os participantes
de uma sala precisam ver o mesmo estado. Por exemplo:

```
Alice ── conectada à réplica A (porta 5001 / Pod flask-1)
Bob   ── conectado à réplica B (porta 5002 / Pod flask-2)
```

Quando Alice envia uma mensagem para a réplica A, Bob, conectado à réplica B, precisa
recebê-la em tempo real. O mesmo vale para exclusões e para a presença (online/offline).

### Como o projeto resolve

1. **Nenhuma réplica guarda estado em memória.** Salas, mensagens, sequências, presença e chaves
   de idempotência ficam todas no **Redis**, compartilhado por todas as réplicas.
2. **Redis Pub/Sub** funciona como barramento de eventos. Toda alteração relevante (mensagem
   nova, exclusão, mudança de presença) é publicada no canal da sala, e **todas** as réplicas
   inscritas recebem o evento.
3. Cada réplica repassa os eventos recebidos aos **seus** clientes conectados por
   **Server-Sent Events (SSE)**.

Com isso, não importa qual réplica atende cada cliente: o estado sempre reflete a sala inteira.

---

## 2. Mapa requisito → implementação

| Requisito do PDF | Onde / como foi implementado |
|---|---|
| Criar sala com nome; o sistema gera um id curto | `create_room()` em `app.py`: `secrets.token_hex(4)` gera 8 caracteres hexadecimais; `HSETNX` garante que o id não colida |
| Listar salas | `list_rooms()`: `HVALS rooms`, com ordenação por `created_at` |
| Enviar mensagem com nome e texto | `send_message()` + script Lua `SEND_SCRIPT` |
| Número de sequência por sala, com ordem garantida mesmo com envios simultâneos | `INCR room:{id}:seq` dentro do `SEND_SCRIPT` (o Redis executa um comando/script por vez) |
| Histórico de tamanho fixo; as mais antigas são descartadas | `SEND_SCRIPT` apaga a mensagem `seq - HISTORY_SIZE` (`HDEL`); `get_history()` só lê a janela das últimas `HISTORY_SIZE` |
| Consulta com `after_seq=N` | `list_messages()` → `get_history(room_id, after_seq, limit)` |
| Redis guarda metadados, contador, histórico, presença e chaves de idempotência | Veja a [seção 5](#5-modelo-de-dados-no-redis) |
| Pub/Sub notifica todas as réplicas | `PUBLISH` nos scripts Lua e em `publish_presence()`; `SUBSCRIBE` em `events()` |
| Atomicidade (sequência + gravação + publicação) | Scripts Lua `SEND_SCRIPT` e `DELETE_SCRIPT` (atômicos no Redis, como MULTI/EXEC) |
| Tempo real com SSE, sem polling | `events()` devolve `text/event-stream`; o cliente usa `EventSource` |
| Formato SSE (`id:`, `event:`, `data:`), `after_seq`, `Last-Event-ID`, replay | `format_sse()` e o gerador `stream()` dentro de `events()` |
| Exclusão lógica (tombstone), mantendo a posição | `DELETE_SCRIPT`: marca `deleted=true`, limpa `text` e mantém `seq` |
| Exclusão em tempo real e no replay | `DELETE_SCRIPT` publica `delete`; o replay em `stream()` reenvia os tombstones |
| Apenas o autor exclui | `DELETE_SCRIPT` compara `msg.user` com o usuário informado → 403 |
| Heartbeat a cada 10 s | `static/index.html`: `setInterval(sendHeartbeat, 10000)`; rota `heartbeat()` |
| Offline após mais de 30 s sem heartbeat, notificando os demais | `presence_checker()` (thread em segundo plano) + `publish_presence(..., "offline")` |
| Evitar "offline" duplicado entre réplicas | `ZREM` atômico: só a réplica cujo `ZREM` devolve 1 publica o evento |
| `Idempotency-Key` sem duplicatas | `SEND_SCRIPT`: chave `room:{id}:idem:{key}` com hash do corpo e a mensagem |
| Mesma chave com corpo diferente → 422 | `SEND_SCRIPT` retorna `conflict` → `send_message()` responde 422 |
| TTL nas chaves de idempotência | `EXPIRE` com `IDEMPOTENCY_TTL` (padrão 86400 s = 24 h) |
| Requisições concorrentes com a mesma chave | Verificação e gravação dentro do mesmo script Lua atômico (substitui o `SET NX` sugerido) |
| Interface web simples servida pela aplicação | `static/index.html`, servido em `GET /` |
| Deployment Flask com ≥ 2 réplicas | `k8s/chat.yaml` (`replicas: 2`) |
| Deployment Redis separado + Service | `k8s/redis.yaml` |
| Services e ConfigMap | `k8s/chat.yaml`, `k8s/redis.yaml`, `k8s/configmap.yaml` |
| Probes de readiness e liveness | `k8s/chat.yaml` → rotas `/readyz` e `/healthz` |
| HPA por CPU | `k8s/hpa.yaml` |
| Comunicação pelo nome do Service | `REDIS_HOST: redis` no ConfigMap |
| Testes da API REST, da idempotência e de carga | `tests/test_api.py`, `tests/test_idempotency.py`, `tests/test_load.py` |
| `demo.sh` com o fluxo completo | `demo.sh` |
| Justificativa do cluster e versões no README | Seções [11](#11-decisões-de-projeto-e-limitações) e [14](#14-versões) |

---

## 3. Estrutura de diretórios

```
final-activity/
├── app.py                 # Aplicação Flask completa (API, SSE, presença, scripts Lua)
├── static/
│   └── index.html         # Interface web (HTML + JavaScript puro)
├── tests/
│   ├── conftest.py        # Fixtures do pytest (app, client, criação de sala)
│   ├── test_api.py        # Testes da API REST e do SSE
│   ├── test_idempotency.py# Testes de Idempotency-Key
│   └── test_load.py       # Testes de carga (envios em paralelo)
├── k8s/
│   ├── configmap.yaml     # ConfigMap chat-config (endereço do Redis, tamanho do histórico)
│   ├── redis.yaml         # Deployment + Service do Redis
│   ├── chat.yaml          # Deployment + Service da aplicação Flask
│   └── hpa.yaml           # Horizontal Pod Autoscaler (CPU)
├── demo.sh                # Demonstração de ponta a ponta pela linha de comando
├── Dockerfile             # Imagem da aplicação
├── .dockerignore          # Arquivos excluídos do contexto de build
├── requirements.txt       # Dependências de execução
├── requirements-dev.txt   # Dependências de desenvolvimento (inclui pytest)
├── pdfs/
│   └── Projeto_Final_SD.pdf  # Enunciado do projeto
└── README.md              # Este documento
```

---

## 4. Arquitetura

### 4.1 Execução local (validação antes do Kubernetes)

Conforme o enunciado sugere, duas cópias do Flask rodam em portas distintas, apontando para o
mesmo Redis:

```
   Navegador / curl                Navegador / curl
          │                               │
          ▼                               ▼
 ┌──────────────────┐            ┌──────────────────┐
 │ Flask (réplica A)│            │ Flask (réplica B)│
 │ 127.0.0.1:5001   │            │ 127.0.0.1:5002   │
 └────────┬─────────┘            └────────┬─────────┘
          │      comandos + Pub/Sub       │
          └──────────────┬────────────────┘
                         ▼
               ┌──────────────────┐
               │  Redis :6379     │
               │ (container local)│
               └──────────────────┘
```

### 4.2 Kubernetes

```
            Clientes (navegador / curl)
                        │
                Service "chat" (NodePort, porta 80 → 5000)
                 /                  \
        Pod chat (réplica 1)   Pod chat (réplica 2) ...   ← Deployment "chat" + HPA (2 a 5)
                 \                  /
                Service "redis" (ClusterIP, porta 6379)
                        │
                    Pod redis                              ← Deployment "redis" (1 réplica)
```

| Recurso | Quantidade | Função |
|---|---|---|
| Deployment `chat` | ≥ 2 Pods | Aplicação Flask (API, SSE e presença) |
| Service `chat` | 1 | Ponto de entrada dos clientes (NodePort) |
| HPA `chat-hpa` | 1 | Ajusta o número de réplicas Flask pela CPU (2 a 5) |
| Deployment `redis` | 1 Pod | Estado compartilhado e Pub/Sub |
| Service `redis` | 1 | Nome pelo qual o Flask acessa o Redis |
| ConfigMap `chat-config` | 1 | Endereço do Redis e tamanho do histórico |

### 4.3 Por que o Redis NÃO é sidecar

Se o Redis fosse um container a mais **dentro do Pod do Flask** (modelo sidecar), cada réplica
teria o seu próprio Redis. A réplica 1 gravaria mensagens no Redis 1 e publicaria eventos só nele,
e os clientes da réplica 2 nunca as veriam. Por isso o Redis roda em um **Pod próprio**,
gerenciado por um **Deployment separado** e exposto pelo **Service `redis`**. Todas as réplicas
do Flask se conectam a esse mesmo Service.

---

## 5. Modelo de dados no Redis

Todas as chaves são criadas em `app.py`. `{id}` é o id da sala, `{key}` é o valor do cabeçalho
`Idempotency-Key`.

| Chave | Tipo | Conteúdo | Quem escreve | Quem lê | TTL |
|---|---|---|---|---|---|
| `rooms` | Hash | campo = id da sala; valor = JSON `{"id","name","created_at"}` | `create_room()` (`HSETNX`) | `list_rooms()`, `room_exists()`, `SEND_SCRIPT` (`HEXISTS`), `presence_checker()` (`HKEYS`) | — |
| `room:{id}:seq` | String (inteiro) | último número de sequência atribuído na sala | `SEND_SCRIPT` (`INCR`) | `current_seq()`, `DELETE_SCRIPT` | — |
| `room:{id}:messages` | Hash | campo = seq; valor = JSON da mensagem | `SEND_SCRIPT` (`HSET`/`HDEL`), `DELETE_SCRIPT` (`HSET`) | `get_history()` (`HMGET`), `DELETE_SCRIPT` (`HGET`) | — |
| `room:{id}:presence` | Sorted Set (ZSET) | membro = nome do usuário; score = timestamp do último heartbeat | `heartbeat()` (`ZADD`), `presence_checker()` (`ZREM`) | `online_users()`, `presence_checker()` (`ZRANGEBYSCORE`) | — |
| `room:{id}:idem:{key}` | Hash | campos `hash` (SHA-256 do corpo) e `message` (JSON da mensagem criada) | `SEND_SCRIPT` | `SEND_SCRIPT` (`HMGET`) | `IDEMPOTENCY_TTL` (24 h) |
| `room:{id}:events` | Canal Pub/Sub | eventos JSON `{"type","id","data"}` | `SEND_SCRIPT`, `DELETE_SCRIPT`, `publish_presence()` | `events()` (`SUBSCRIBE`) | — |

Exemplo de mensagem armazenada em `room:{id}:messages`:

```json
{"id": 3, "seq": 3, "room_id": "4bc57ce9", "user": "alice", "text": "olá", "ts": 1796406476.2556, "deleted": false}
```

O `id` da mensagem é o próprio `seq`, ou seja, o `msg_id` usado em
`DELETE /rooms/{id}/messages/{msg_id}` é o número de sequência.

Exemplo de evento publicado no canal `room:{id}:events`:

```json
{"type": "message", "id": 3, "data": { ...mensagem... }}
{"type": "delete",  "id": 7, "data": { ...mensagem com deleted=true... }}
{"type": "presence","id": 7, "data": {"user": "bob", "status": "offline", "users": ["alice"]}}
```

---

## 6. Explicação detalhada do `app.py`

### 6.1 Configuração

| Variável | Origem | Padrão | Uso |
|---|---|---|---|
| `REDIS_HOST` | variável de ambiente | `localhost` | Host do Redis (`redis` no Kubernetes, via ConfigMap) |
| `REDIS_PORT` | variável de ambiente | `6379` | Porta do Redis |
| `HISTORY_SIZE` | variável de ambiente | `100` | Quantidade máxima de mensagens guardadas por sala |
| `IDEMPOTENCY_TTL` | variável de ambiente | `86400` | Tempo de vida (s) das chaves de idempotência |
| `PORT` | variável de ambiente | `5000` | Porta usada só quando executado com `python app.py` |
| `PRESENCE_TIMEOUT` | constante | `30` | Segundos sem heartbeat para o usuário ficar offline |
| `PRESENCE_CHECK_INTERVAL` | constante | `5` | Intervalo (s) entre verificações de usuários expirados |

Objetos globais:

- `r = redis.Redis(..., decode_responses=True)`: cliente Redis compartilhado. O redis-py mantém
  um *pool* de conexões thread-safe, então as várias threads de requisição podem usá-lo ao mesmo
  tempo. `decode_responses=True` faz o Redis devolver `str` em vez de `bytes`.
- `app = Flask(__name__, static_folder="static")`: aplicação Flask.
- `ROOMS_KEY = "rooms"`: nome do Hash com todas as salas.

### 6.2 Funções auxiliares de nomes de chave

Elas só montam os nomes das chaves, para que o formato fique em um único lugar:

| Função | Retorna |
|---|---|
| `seq_key(room_id)` | `room:{id}:seq` |
| `messages_key(room_id)` | `room:{id}:messages` |
| `presence_key(room_id)` | `room:{id}:presence` |
| `channel(room_id)` | `room:{id}:events` (canal Pub/Sub) |
| `idem_key(room_id, key)` | `room:{id}:idem:{key}` |

### 6.3 Script Lua de envio: `SEND_SCRIPT`

Registrado com `r.register_script(...)`. O redis-py envia o script com `EVALSHA` (e cai para
`EVAL` se o Redis ainda não o conhecer). **O Redis executa o script inteiro de forma atômica**:
nenhum outro comando de nenhum outro cliente roda no meio dele.

**Parâmetros**

| Parâmetro | Valor passado por `send_message()` |
|---|---|
| `KEYS[1]` | `rooms` |
| `KEYS[2]` | `room:{id}:seq` |
| `KEYS[3]` | `room:{id}:messages` |
| `KEYS[4]` | `room:{id}:events` (canal) |
| `KEYS[5]` | `room:{id}:idem:{key}` (com `key` vazia quando não há cabeçalho) |
| `ARGV[1]` | id da sala |
| `ARGV[2]` | usuário |
| `ARGV[3]` | texto |
| `ARGV[4]` | timestamp (`time.time()`) |
| `ARGV[5]` | `HISTORY_SIZE` |
| `ARGV[6]` | SHA-256 do corpo, ou `''` quando não há `Idempotency-Key` |
| `ARGV[7]` | `IDEMPOTENCY_TTL` |

**Passo a passo**

```lua
if redis.call('HEXISTS', KEYS[1], ARGV[1]) == 0 then return {'not_found'} end
```
1. Se a sala não existe, retorna `not_found` (vira HTTP 404).

```lua
if ARGV[6] ~= '' then
  local stored = redis.call('HMGET', KEYS[5], 'hash', 'message')
  if stored[1] then
    if stored[1] ~= ARGV[6] then return {'conflict'} end
    return {'replay', stored[2]}
  end
end
```
2. Se veio `Idempotency-Key`, procura a chave de idempotência:
   - se ela existe com **hash diferente**, retorna `conflict` (HTTP 422);
   - se existe com o **mesmo hash**, retorna `replay` com a mensagem original (HTTP 200), sem
     criar nada.

```lua
local seq = redis.call('INCR', KEYS[2])
local msg = cjson.encode({id = seq, seq = seq, room_id = ARGV[1], user = ARGV[2],
                          text = ARGV[3], ts = tonumber(ARGV[4]), deleted = false})
redis.call('HSET', KEYS[3], seq, msg)
```
3. Atribui o próximo número de sequência (`INCR` é atômico), monta o JSON da mensagem com
   `cjson` (biblioteca embutida no Lua do Redis) e grava no histórico.

```lua
local limit = tonumber(ARGV[5])
if seq > limit then redis.call('HDEL', KEYS[3], seq - limit) end
```
4. Mantém o histórico com tamanho fixo: quando a sequência passa do limite, apaga a mensagem
   que saiu da janela (`seq - limit`). Como a sequência só cresce, o histórico tem sempre as
   mensagens de `seq - limit + 1` até `seq`.

```lua
redis.call('PUBLISH', KEYS[4], '{"type":"message","id":' .. seq .. ',"data":' .. msg .. '}')
```
5. Publica o evento `message` no canal da sala. **Todas as réplicas** inscritas o recebem.

```lua
if ARGV[6] ~= '' then
  redis.call('HSET', KEYS[5], 'hash', ARGV[6], 'message', msg)
  redis.call('EXPIRE', KEYS[5], tonumber(ARGV[7]))
end
return {'created', msg}
```
6. Se há `Idempotency-Key`, guarda o hash do corpo e a mensagem criada, com TTL.
7. Retorna `created` com a mensagem (HTTP 201).

Como tudo acontece em um único script, é impossível existir uma mensagem gravada sem o evento
publicado (ou o contrário), uma sequência atribuída sem mensagem, ou duas mensagens criadas para
a mesma chave de idempotência.

### 6.4 Script Lua de exclusão: `DELETE_SCRIPT`

| Parâmetro | Valor |
|---|---|
| `KEYS[1]` | `room:{id}:messages` |
| `KEYS[2]` | `room:{id}:seq` |
| `KEYS[3]` | `room:{id}:events` |
| `ARGV[1]` | `msg_id` (seq da mensagem) |
| `ARGV[2]` | usuário que pede a exclusão |

Passo a passo:

1. `HGET` da mensagem. Se não existir (nunca existiu ou já saiu do histórico), retorna
   `not_found` (HTTP 404).
2. Decodifica o JSON. Se `msg.user` for diferente do usuário informado, retorna `forbidden`
   (HTTP 403). Só o autor pode excluir.
3. Se já estiver apagada, retorna `ok` com a mensagem atual, sem publicar de novo (a exclusão é
   idempotente).
4. Marca `deleted = true`, limpa `text` e regrava no **mesmo campo** (mesmo `seq`). A mensagem
   continua no histórico, na mesma posição (tombstone).
5. Lê a sequência atual da sala (`GET room:{id}:seq`) e publica o evento `delete` com esse valor
   como `id` (o motivo está na [seção 11](#11-decisões-de-projeto-e-limitações)).
6. Retorna `ok` com a mensagem apagada (HTTP 200).

### 6.5 Funções de leitura e utilitárias

**`room_exists(room_id)`**: `HEXISTS rooms room_id`. Usada pelas rotas para responder 404.

**`current_seq(room_id)`**: lê `room:{id}:seq` e devolve `0` se a sala ainda não tiver
mensagens.

**`get_history(room_id, after_seq=0, limit=None)`**: lê a janela do histórico:

```python
cur   = current_seq(room_id)
start = max(after_seq + 1, cur - HISTORY_SIZE + 1, 1)
end   = cur
if limit is not None:
    end = min(end, start + limit - 1)
```

- `after_seq + 1`: só mensagens com sequência **maior** que `after_seq`.
- `cur - HISTORY_SIZE + 1`: não pede mensagens que já saíram do histórico.
- `1`: a sequência começa em 1.
- `limit`: pagina, devolvendo no máximo `limit` mensagens a partir de `start`.

Em seguida faz um único `HMGET` com todos os campos de `start` a `end`, ignora os ausentes e
devolve a lista já **em ordem de sequência**. Exemplo: com `HISTORY_SIZE=100`, `cur=250` e
`after_seq=0`, a janela é `151..250`. Com `after_seq=200` e `limit=10`, a janela é `201..210`.

**`online_users(room_id)`**: `ZRANGEBYSCORE room:{id}:presence (agora-30) +inf`, ou seja, os
usuários com heartbeat nos últimos 30 segundos.

**`publish_presence(room_id, user, status)`**: publica no canal da sala um evento `presence`
com `{"user", "status" ("online"/"offline"), "users": <lista atual de online>}` e
`id = current_seq(room_id)`.

**`format_sse(event_type, event_id, data)`**: formata um evento no protocolo SSE:

```
id: <event_id>
event: <event_type>
data: <JSON>
<linha em branco>
```

### 6.6 Rotas

#### `GET /`: `index()`
Serve `static/index.html` (a interface web).

#### `GET /healthz`: `healthz()`
Liveness probe. Responde `200 {"status": "ok"}` enquanto o processo estiver vivo. Não depende do
Redis, para que o Kubernetes não reinicie Pods só porque o Redis caiu.

#### `GET /readyz`: `readyz()`
Readiness probe. Faz `PING` no Redis: `200 {"status": "ready"}` se ele responder, e
`503 {"status": "redis unavailable"}` se não. Com Redis fora, o Pod sai do Service até ele
voltar.

#### `POST /rooms`: `create_room()`
- Corpo: `{"name": "geral"}`
- Gera ids com `secrets.token_hex(4)` e tenta `HSETNX rooms <id> <json>` até conseguir (evita
  colisão).
- `201` → `{"id": "4bc57ce9", "name": "geral", "created_at": 1796406475.207}`
- `400` → `{"error": "name is required"}`

#### `GET /rooms`: `list_rooms()`
- `200` → lista de salas ordenada por `created_at`:
  `[{"id": "4bc57ce9", "name": "geral", "created_at": 1796406475.207}]`

#### `POST /rooms/{id}/messages`: `send_message()`
- Corpo: `{"user": "alice", "text": "olá"}`
- Cabeçalho opcional: `Idempotency-Key: <valor>`
- Se houver chave, calcula o SHA-256 de `{"text","user"}` (JSON com chaves ordenadas) e chama o
  `SEND_SCRIPT`.
- Respostas:
  - `201`: mensagem criada → `{"id": 1, "seq": 1, "room_id": "...", "user": "alice", "text": "olá", "ts": ..., "deleted": false}`
  - `200`: repetição com a mesma chave e o mesmo corpo (mesma mensagem, sem duplicata)
  - `400` → `{"error": "user and text are required"}`
  - `404` → `{"error": "room not found"}`
  - `422` → `{"error": "Idempotency-Key reused with a different body"}`

A repetição responde 200, e não 201, para que o número de respostas 201 corresponda exatamente ao
número de mensagens criadas (é o que o teste de carga verifica).

#### `GET /rooms/{id}/messages?after_seq=N&limit=L`: `list_messages()`
- `after_seq` (opcional, padrão 0): devolve só as mensagens com `seq > N`.
- `limit` (opcional): pagina.
- `200` → lista de mensagens (tombstones incluídos, com `deleted: true`).
- `400` se os parâmetros não forem inteiros; `404` se a sala não existir.

#### `DELETE /rooms/{id}/messages/{msg_id}`: `delete_message()`
- Corpo: `{"user": "alice"}` (identidade de quem pede a exclusão)
- `200` → mensagem com `deleted: true` e `text: ""`
- `400` sem `user`; `403` → `{"error": "only the author can delete this message"}`;
  `404` → sala ou mensagem inexistente.

#### `POST /rooms/{id}/heartbeat`: `heartbeat()`
- Corpo: `{"user": "bob"}`
- `ZADD room:{id}:presence {bob: agora}`. O `ZADD` retorna 1 quando o membro é **novo**: nesse
  caso o usuário acabou de ficar online e a réplica publica o evento `presence` com
  `status: "online"`. Nos heartbeats seguintes só o score (timestamp) é atualizado, sem evento.
- `200` → `{"users": ["alice", "bob"]}`; `400` sem `user`; `404` sala inexistente.

#### `GET /rooms/{id}/presence`: `presence()`
- `200` → `{"users": [...]}` com os usuários que mandaram heartbeat nos últimos 30 s.

#### `GET /rooms/{id}/events`: `events()`: stream SSE

- Resposta com `Content-Type: text/event-stream`, `Cache-Control: no-cache` e
  `X-Accel-Buffering: no` (evita buffer em proxies).
- Ponto de partida (`last_seq`): o cabeçalho `Last-Event-ID` (enviado pelo navegador nas
  reconexões) ou, se ausente, o parâmetro `after_seq` (primeira conexão), ou `0`.

O gerador interno `stream()` funciona assim:

1. **Inscreve-se no canal** `room:{id}:events` **antes** de ler o histórico. Assim, nenhum evento
   publicado entre a leitura do histórico e o início da escuta se perde: ele fica na fila do
   Pub/Sub.
2. **Replay** a partir do histórico (`get_history(room_id)`):
   - mensagens com `seq > last_seq` → evento `message` (tombstones vão com `deleted: true`);
   - mensagens com `seq <= last_seq` que estão **apagadas** → evento `delete`, para que um
     cliente que reconectou fique sabendo de exclusões feitas enquanto estava desconectado.
   - `max_seq` guarda a maior sequência já enviada.
3. Envia um evento `presence` de **snapshot** (`status: "snapshot"`) com a lista de online.
4. **Ao vivo**: laço com `pubsub.get_message(timeout=15)`:
   - se nada chegar em 15 s, envia o comentário SSE `: keepalive` (mantém a conexão aberta e
     detecta clientes que foram embora);
   - eventos `message` com `id <= max_seq` são descartados, pois já foram enviados no replay
     (deduplicação no servidor);
   - os demais são repassados ao cliente com `format_sse`.
5. No `finally`, fecha a assinatura Pub/Sub quando o cliente desconecta.

Exemplo de saída:

```
id: 1
event: message
data: {"id": 1, "seq": 1, "user": "ana", "text": "oi", "deleted": false, ...}

id: 1
event: delete
data: {"id": 1, "seq": 1, "user": "ana", "text": "", "deleted": true, ...}

id: 1
event: presence
data: {"user": "ana", "status": "online", "users": ["ana"]}
```

### 6.7 `presence_checker()`: verificação de usuários expirados

Thread *daemon* iniciada quando o módulo é importado, ou seja, **uma em cada réplica**. A cada 5
segundos:

1. percorre todas as salas (`HKEYS rooms`);
2. busca os usuários com score anterior a `agora - 30` (`ZRANGEBYSCORE ... -inf (limite`);
3. para cada um, executa `ZREM`. **Só a réplica cujo `ZREM` retorna 1** (a que efetivamente
   removeu o usuário) publica o evento `offline`. As demais recebem 0 e não fazem nada.

Assim, mesmo com várias réplicas fazendo a verificação ao mesmo tempo, o evento "offline" sai
**uma única vez** por usuário, sem lock distribuído. Erros do Redis são ignorados e a verificação
tenta de novo no ciclo seguinte.

### 6.8 Bloco `__main__`

```python
app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "5000")), threaded=True)
```

Usado na execução local (`PORT=5001 python app.py`). `threaded=True` é necessário porque cada
conexão SSE ocupa uma thread enquanto estiver aberta. No container, quem roda a aplicação é o
gunicorn (veja a [seção 9](#9-docker-e-manifestos-kubernetes)).

---

## 7. Explicação da interface web (`static/index.html`)

Arquivo único com HTML, CSS mínimo e JavaScript puro, servido pela própria aplicação em `/`.
São três telas: **nome** → **salas** → **chat**.

### Estado (variáveis globais)

| Variável | Significado |
|---|---|
| `userName` | Nome informado pelo usuário (sua identidade, sem autenticação) |
| `currentRoom` | Sala atual (`{id, name, ...}`) ou `null` |
| `eventSource` | Objeto `EventSource` da conexão SSE atual |
| `heartbeatTimer` | Id do `setInterval` dos heartbeats |
| `receivedSeqs` | `Set` com as sequências já recebidas (deduplicação) |

### Funções

| Função | O que faz |
|---|---|
| `setName()` | Valida o nome, guarda em `userName`, mostra a tela de salas e chama `loadRooms()` |
| `loadRooms()` | `GET /rooms` e renderiza a lista; clicar em uma sala chama `joinRoom(room)` |
| `createRoom()` | `POST /rooms` com o nome digitado e recarrega a lista |
| `joinRoom(room)` | Limpa o estado, mostra a tela de chat, envia um heartbeat imediato, abre `new EventSource('/rooms/{id}/events')`, registra os handlers dos eventos e inicia `setInterval(sendHeartbeat, 10000)` |
| handler `message` | Ignora a mensagem se o `seq` já estiver em `receivedSeqs`; senão registra e chama `renderMessage()` |
| handler `delete` | Chama `markAsDeleted(seq)` (idempotente: apagar duas vezes não muda nada) |
| handler `presence` | Chama `updatePresence(data.users)`: a lista completa de online vem em todo evento |
| `leaveRoom()` | Fecha o `EventSource`, para o timer de heartbeat e volta à lista de salas |
| `sendHeartbeat()` | `POST /rooms/{id}/heartbeat` com `{user}` |
| `sendMessage()` | Gera `crypto.randomUUID()` como `Idempotency-Key` e faz `POST /rooms/{id}/messages` |
| `renderMessage(msg)` | Cria ou atualiza o elemento `msg-{seq}`. Mensagens apagadas aparecem como "(mensagem apagada)". O botão "Apagar" só aparece nas mensagens do próprio usuário |
| `markAsDeleted(seq)` | Re-renderiza o elemento da mensagem como apagado |
| `deleteMessage(seq)` | `DELETE /rooms/{id}/messages/{seq}` com `{user}` no corpo |
| `updatePresence(users)` | Mostra a lista de usuários online |
| `escapeHtml(text)` | Escapa HTML do nome e do texto, para evitar injeção de HTML |

A mensagem enviada **não** é desenhada localmente. Ela só aparece quando chega pelo SSE, o que
garante a mesma ordem (por sequência) para todos. A reconexão é automática: se a conexão cair, o
próprio `EventSource` reconecta e envia o cabeçalho `Last-Event-ID`, e o servidor faz o replay do
que foi perdido. **Não existe polling**: as mensagens chegam apenas pelo SSE.

---

## 8. Explicação do `demo.sh` e dos testes

### 8.1 `demo.sh`

Executa o fluxo completo pedido no enunciado. Variáveis: `BASE1` (padrão
`http://127.0.0.1:5001`) e `BASE2` (padrão `http://127.0.0.1:5002`). Usa `curl`, `python3` (para
ler JSON) e `uuidgen`. Roda com `set -e` e, ao sair, um `trap` encerra os `curl` em segundo plano
e apaga os arquivos temporários.

| Passo | O que faz | Verificação |
|---|---|---|
| 1 | Cria a sala `teste-demo` via `BASE1` | Extrai o `id` |
| 2 | Abre **duas conexões SSE simultâneas** (`curl -sN`) em segundo plano: uma em `BASE1`, outra em `BASE2`, gravando em arquivos temporários | — |
| 3 | Envia duas mensagens como `alice` via `BASE1`, com `Idempotency-Key` | Guarda o `seq` da primeira |
| 4 | Confere o stream de `BASE2` | Precisa conter `event: message` e o texto "Primeira mensagem"; senão sai com erro |
| 5 | Exclui a primeira mensagem (como `alice`) via `BASE1` | O stream de `BASE2` precisa conter `event: delete` |
| 6 | Envia dois heartbeats de `bob` e consulta `GET /presence` | `bob` deve aparecer como online |
| 7 | Para de enviar heartbeats e espera até 60 s | O stream de `BASE2` precisa conter `"status": "offline"` (por volta de 35 s) |

Se todos os passos passarem, mostra "SUCESSO". Qualquer falha encerra com código diferente de
zero.

### 8.2 Testes (`tests/`)

Os testes usam o `test_client()` do Flask contra um **Redis real** em `localhost:6379`. Cada teste
cria uma sala nova, então não é preciso limpar o Redis.

**`conftest.py`**: adiciona a raiz do projeto ao `sys.path` e define as fixtures `app`, `client` e
`create_room` (cria uma sala e confere o status 201).

**`test_api.py`**: API REST:

| Teste | Verifica |
|---|---|
| `test_create_room_success` | 201, id curto e nome correto |
| `test_create_room_no_name` | 400 sem nome |
| `test_list_rooms_includes_created` | A sala criada aparece em `GET /rooms` |
| `test_send_message_success` | 201 e sequências 1, 2, ... |
| `test_send_message_room_not_found` | 404 para sala inexistente |
| `test_send_message_missing_user` / `_missing_text` | 400 |
| `test_get_messages_ordered` | Histórico em ordem de sequência |
| `test_get_messages_after_seq` | `after_seq=N` devolve só `seq > N` |
| `test_get_messages_limit` | `limit` pagina o resultado |
| `test_delete_message_by_author` | 200, `deleted: true`, mesma `seq`, continua no histórico |
| `test_delete_message_by_other_user` | 403 |
| `test_delete_message_not_found` | 404 |
| `test_heartbeat_and_presence` | Depois do heartbeat, o usuário aparece em `/presence` |
| `test_history_fixed_size` | Com `HISTORY_SIZE=5` e 8 mensagens, ficam só as seqs 4..8 |
| `test_sse_basic` | `text/event-stream`; com `after_seq=1` o replay traz a seq 2 e não a seq 1 |

**`test_idempotency.py`**:

| Teste | Verifica |
|---|---|
| `test_idempotency_same_key_same_body` | 1ª requisição 201, 2ª 200 com a mesma mensagem; só 1 armazenada |
| `test_idempotency_same_key_different_body` | 422 |
| `test_idempotency_different_keys` | Chaves diferentes criam duas mensagens |
| `test_idempotency_concurrent_requests` | 20 threads com a mesma chave → exatamente um 201, todas com a mesma seq, 1 mensagem armazenada |

**`test_load.py`**: comportamento sob carga (envios paralelos com `ThreadPoolExecutor`):

| Teste | Cenário | Verifica |
|---|---|---|
| `test_parallel_sends_many_messages` | 200 envios, 50 threads, `HISTORY_SIZE=100` | 200 respostas 201; o histórico tem exatamente as seqs 101..200, sem lacunas nem duplicatas |
| `test_parallel_sends_small_history_size` | 50 envios, `HISTORY_SIZE=5` | Ficam só as seqs 46..50, contíguas |
| `test_parallel_sends_within_history_size` | 50 envios (abaixo do limite) | Nº de 201 = nº armazenado = 50, seqs = 1..50 |
| `test_parallel_sends_separate_clients` | 30 envios, um client por thread, `HISTORY_SIZE=10` | Seqs 21..30, contíguas |

---

## 9. Docker e manifestos Kubernetes

### 9.1 `Dockerfile`

```dockerfile
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py .
COPY static/ static/
EXPOSE 5000
CMD ["gunicorn", "-b", "0.0.0.0:5000", "--worker-class", "gthread", "--workers", "1", "--threads", "100", "--timeout", "0", "app:app"]
```

- As dependências são copiadas e instaladas antes do código, para aproveitar o cache de camadas
  do Docker.
- **gunicorn com `gthread` e 100 threads**: cada conexão SSE ocupa uma thread enquanto estiver
  aberta, então um pool grande de threads permite muitas conexões simultâneas por Pod.
- **`--workers 1`**: cada Pod é uma réplica; para escalar, aumenta-se o número de Pods.
- **`--timeout 0`**: impede que o gunicorn mate as requisições SSE, que são longas por natureza.

### 9.2 `.dockerignore`

Exclui `.venv`, `__pycache__`, `tests`, `pdfs` e `k8s` do contexto de build, deixando a imagem
menor e o build mais rápido.

### 9.3 `k8s/configmap.yaml`

ConfigMap `chat-config` com `REDIS_HOST: redis` (o **nome do Service** do Redis),
`REDIS_PORT: "6379"` e `HISTORY_SIZE: "100"`. É injetado como variáveis de ambiente nos Pods da
aplicação.

### 9.4 `k8s/redis.yaml`

- **Deployment `redis`**: 1 réplica, imagem oficial `redis:7.2`, porta 6379, em um **Pod
  próprio**.
- **Service `redis`** (ClusterIP, porta 6379): nome DNS interno `redis`, pelo qual todas as
  réplicas do Flask chegam ao mesmo Redis.

### 9.5 `k8s/chat.yaml`

- **Deployment `chat`**:
  - `replicas: 2`: pelo menos duas réplicas;
  - `image: chat-app:1.0` com `imagePullPolicy: IfNotPresent` (usa a imagem construída
    localmente no Minikube, sem registry);
  - `envFrom: configMapRef: chat-config`: recebe `REDIS_HOST`, `REDIS_PORT` e `HISTORY_SIZE`;
  - `resources`: `requests.cpu: 100m` e `limits.cpu: 500m` (o HPA calcula o uso **relativo ao
    request**, então ele é obrigatório);
  - `readinessProbe`: `GET /readyz` (porta 5000; atraso inicial de 5 s, a cada 10 s);
  - `livenessProbe`: `GET /healthz` (porta 5000; atraso inicial de 10 s, a cada 15 s).
- **Service `chat`** (NodePort, porta 80 → 5000): ponto de entrada dos clientes. Distribui as
  conexões entre os Pods.

### 9.6 `k8s/hpa.yaml`

HPA `chat-hpa` (`autoscaling/v2`) sobre o Deployment `chat`: mínimo de 2, máximo de 5 réplicas,
com meta de **70% de uso médio de CPU**. Precisa do `metrics-server` (no Minikube:
`minikube addons enable metrics-server`).

---

## 10. Fluxos de funcionamento

### 10.1 Criar sala

```
Cliente                 Réplica A                          Redis
  │ POST /rooms {name}     │                                  │
  │───────────────────────▶│ id = token_hex(4)                │
  │                        │ HSETNX rooms id {json} ─────────▶│ (repete se o id já existir)
  │   201 {id,name,...}    │◀─────────────────────────────── 1│
  │◀───────────────────────│                                  │
```

### 10.2 Caminho de uma mensagem (entre réplicas)

```
Alice              Réplica A                 Redis                  Réplica B             Bob
  │                    │                        │                       │  (SSE aberto)    │
  │                    │                        │◀── SUBSCRIBE room:X ──│◀─GET /events─────│
  │ POST /messages     │                        │                       │                  │
  │───────────────────▶│ EVALSHA SEND_SCRIPT ──▶│ HEXISTS rooms         │                  │
  │                    │                        │ INCR seq      → 5     │                  │
  │                    │                        │ HSET messages 5       │                  │
  │                    │                        │ HDEL messages 5-N     │                  │
  │                    │                        │ PUBLISH room:X:events─┼──────▶ evento    │
  │   201 {seq:5,...}  │◀──── created, msg ─────│                       │ id:5 event:msg   │
  │◀───────────────────│                        │                       │─────────────────▶│
  │ (o SSE da Alice na réplica A também recebe o evento, pois ela também está inscrita)    │
```

1. O cliente envia a mensagem a uma das réplicas.
2. A réplica executa o script atômico: atribui a sequência, grava no histórico e publica no
   canal da sala.
3. Todas as réplicas inscritas recebem o evento e o repassam por SSE aos seus clientes.
4. O cliente descarta sequências já recebidas. Em uma reconexão, o servidor reenvia o que faltou
   a partir do `Last-Event-ID`.

### 10.3 Envio com `Idempotency-Key`

```
1ª requisição (key=K, corpo C)  → chave K não existe → cria seq 7, grava K={hash(C), msg7} → 201 msg7
2ª requisição (key=K, corpo C)  → K existe, hash igual        → nada é criado            → 200 msg7
3ª requisição (key=K, corpo C') → K existe, hash diferente    → nada é criado            → 422
Concorrência: 20 requisições simultâneas com K
                                → o Redis executa os scripts um por vez: o primeiro cria (201),
                                  os outros 19 encontram K e devolvem msg7 (200)
Após 24 h (TTL)                 → K expira; a mesma chave voltaria a criar uma mensagem
```

### 10.4 Exclusão

```
Alice ──DELETE /messages/5 {user:alice}──▶ Réplica B ──EVALSHA DELETE_SCRIPT──▶ Redis
                                                       HGET messages 5
                                                       user confere? (senão 403)
                                                       HSET messages 5 {deleted:true, text:""}
                                                       PUBLISH evento delete (id = seq atual)
                                ◀── 200 ──              ──▶ todas as réplicas ──SSE──▶ todos os clientes
```

### 10.5 Presença (heartbeat, online, offline)

```
t=0s    Bob → POST /heartbeat → ZADD presence {bob: t} → retorna 1 (novo) → PUBLISH presence "online"
t=10s   Bob → POST /heartbeat → ZADD atualiza o score  → retorna 0        → nenhum evento
t=20s   Bob fecha a aba (os heartbeats param; último score = 10s)
...
t≈45s   Réplica A (presence_checker): ZRANGEBYSCORE encontra bob → ZREM → 1 → PUBLISH "offline"
        Réplica B (presence_checker): ZRANGEBYSCORE encontra bob → ZREM → 0 → não publica
        → todos os clientes recebem UM único evento "offline"
```

### 10.6 Conexão SSE, reconexão e replay

```
Primeira conexão:  GET /events?after_seq=0   (ou sem parâmetro)
   servidor: SUBSCRIBE → replay das mensagens do histórico → snapshot de presença → ao vivo

Cliente recebeu até id: 12 e a conexão caiu.

Reconexão automática do navegador:  GET /events   com o cabeçalho  Last-Event-ID: 12
   servidor: SUBSCRIBE
             replay: mensagens com seq > 12 (13, 14, ...) como "message"
                     tombstones com seq <= 12 como "delete" (exclusões ocorridas durante a queda)
             snapshot de presença
             ao vivo, descartando eventos "message" com id <= último enviado
   cliente: ignora mensagens cujo seq já recebeu; aplicar um "delete" de novo é inofensivo
```

---

## 11. Decisões de projeto e limitações

### Scripts Lua em vez de MULTI/EXEC
O enunciado deixa a forma de garantir atomicidade a critério da dupla e cita MULTI/EXEC como uma
opção. Escolhemos **scripts Lua**, que o Redis também executa atomicamente, porque o número de
sequência precisa estar **dentro** do JSON da mensagem e do evento publicado. Em um MULTI/EXEC
não dá para usar o resultado do `INCR` em um comando seguinte da mesma transação. No script, a
sequência é obtida e usada no mesmo bloco atômico. Pelo mesmo motivo, a verificação de
idempotência ficou dentro do script.

### Idempotência dentro do script em vez de `SET NX`
O enunciado sugere `SET NX` para requisições concorrentes com a mesma chave. Como o script inteiro
é atômico, a consulta e a gravação da chave já acontecem sem interferência de outras requisições,
o que produz o mesmo efeito do `SET NX`. Isso também evita uma chave "pendente" ficar presa caso a
réplica caia entre reservar a chave e gravar a mensagem.

### `seq` como `msg_id`
A sequência é única dentro da sala e estável (o tombstone mantém a posição), então serve
diretamente como identificador da mensagem na rota `DELETE`.

### `id` dos eventos `delete` e `presence`
Eventos `message` usam como `id` a sequência da mensagem. Eventos `delete` e `presence` usam a
**sequência atual da sala** no momento em que acontecem. Assim, o `Last-Event-ID` guardado pelo
navegador nunca volta para trás. Se usássemos a sequência da mensagem apagada (mais antiga), uma
reconexão pediria um replay maior que o necessário. A deduplicação por sequência vale só para
eventos `message`. Aplicar um `delete` duas vezes não tem efeito, e `presence` sempre traz a lista
completa.

### Heartbeats e "online"
O evento `online` sai apenas quando o `ZADD` insere um usuário novo no ZSET. Os heartbeats
seguintes só atualizam o timestamp, sem gerar tráfego no Pub/Sub.

### gunicorn com threads
O SSE mantém uma requisição aberta por cliente. Com o modelo `gthread` e 100 threads, cada Pod
atende dezenas de conexões simultâneas. `--timeout 0` impede que o gunicorn derrube essas conexões
longas.

### Redis como ponto único de falha
Aceitamos o Redis como ponto único de falha (sem réplica nem Sentinel). Comportamento esperado
durante uma queda:

- as requisições da API que dependem do Redis falham com erro 500;
- o `readinessProbe` (`/readyz`) passa a falhar e os Pods saem do Service. O `livenessProbe`
  (`/healthz`) continua OK, então os Pods **não** são reiniciados à toa;
- as conexões SSE caem. Quando o Redis volta, o navegador reconecta sozinho enviando o
  `Last-Event-ID`;
- o Deployment recria o Pod do Redis se ele morrer. Como **não há volume persistente**, os dados
  (salas, mensagens) se perdem quando o Pod do Redis é recriado.

### Por que Minikube
Escolhemos o **Minikube** porque já está instalado localmente, sobe um cluster com um único
comando, roda múltiplas réplicas do Flask sem problema, tem o addon `metrics-server` (necessário
para o HPA) e permite construir a imagem direto no Docker do cluster (`minikube docker-env`), sem
precisar de registry.

### Limitações conhecidas
- **Relógio:** os timestamps de presença usam o `time.time()` de cada réplica. As réplicas
  precisam ter relógios razoavelmente sincronizados (no mesmo nó, como no Minikube, o relógio é o
  mesmo).
- **Corrida rara na presença:** se um heartbeat chegar exatamente entre o `ZRANGEBYSCORE` e o
  `ZREM` do verificador, o usuário pode ser removido, mas volta a ficar online no heartbeat
  seguinte (no máximo 10 s depois).
- **Mensagens fora do histórico:** depois de saírem da janela de `HISTORY_SIZE`, as mensagens
  não podem mais ser consultadas nem excluídas (404).
- **Conexões SSE por Pod:** cada conexão SSE ocupa uma das 100 threads do gunicorn; acima disso,
  novas requisições (incluindo as probes) esperam por uma thread livre. Para mais clientes,
  escala-se o número de Pods.
- **Sem autenticação:** a identidade é só o nome informado, como o enunciado define.

---

## 12. Como executar

### 12.1 Pré-requisitos

- Python 3.10+ (a imagem Docker usa 3.12)
- Docker
- `curl`, `python3` e `uuidgen` (usados pelo `demo.sh`)
- Para o Kubernetes: `minikube` e `kubectl`

### 12.2 Localmente, com duas réplicas (validação do enunciado)

```bash
# 1. Subir o Redis
docker run -d --name chat-redis -p 6379:6379 redis:7.2

# 2. Criar o ambiente virtual e instalar as dependências
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt

# 3. Subir duas réplicas da aplicação (em dois terminais, ou em segundo plano)
PORT=5001 python app.py
PORT=5002 python app.py
```

Abra **http://127.0.0.1:5001** em uma aba e **http://127.0.0.1:5002** em outra. Entre na mesma
sala com nomes diferentes: as mensagens, exclusões e a presença de uma aba aparecem na outra, mesmo
estando em réplicas diferentes.

### 12.3 Testes automatizados

Com o Redis rodando em `localhost:6379` e o ambiente virtual ativo:

```bash
pytest -q
```

Saída esperada: `24 passed`.

### 12.4 Demonstração pela linha de comando

Com as duas réplicas rodando:

```bash
./demo.sh
```

Leva cerca de 40 segundos, por causa da espera dos 30 s até o evento "offline".

### 12.5 Kubernetes com Minikube

```bash
# 1. Iniciar o cluster (versão do Kubernetes fixada)
minikube start --kubernetes-version=v1.32.0

# 2. Habilitar o metrics-server (necessário para o HPA)
minikube addons enable metrics-server

# 3. Construir a imagem dentro do Docker do Minikube
eval $(minikube docker-env)
docker build -t chat-app:1.0 .

# 4. Aplicar todos os manifestos (ConfigMap, Redis, chat, HPA)
kubectl apply -f k8s/

# 5. Acompanhar até todos os Pods ficarem Running/Ready
kubectl get pods -w
#   chat-xxxxx-aaaa   1/1   Running
#   chat-xxxxx-bbbb   1/1   Running
#   redis-xxxxx-cccc  1/1   Running

# 6. Conferir os Services, o HPA e o ConfigMap
kubectl get svc
kubectl get hpa
kubectl get configmap chat-config -o yaml

# 7. Obter a URL de acesso
minikube service chat --url
#   ex.: http://192.168.49.2:3xxxx
```

Abra a URL no navegador para usar a interface.

**Rodar o `demo.sh` contra o cluster** (o Service `chat` distribui as conexões entre os Pods,
então as duas conexões SSE e os envios podem cair em réplicas diferentes):

```bash
URL=$(minikube service chat --url)
BASE1=$URL BASE2=$URL ./demo.sh
```

Para garantir que cada conexão vá para um **Pod específico**, use `port-forward` para cada Pod:

```bash
kubectl get pods -l app=chat -o name
kubectl port-forward pod/<pod-chat-1> 5001:5000 &
kubectl port-forward pod/<pod-chat-2> 5002:5000 &
./demo.sh        # usa os padrões 127.0.0.1:5001 e 127.0.0.1:5002
```

**Verificar que a aplicação fala com o Redis pelo nome do Service:**

```bash
kubectl exec deploy/chat -- env | grep REDIS     # REDIS_HOST=redis
kubectl exec deploy/chat -- python -c "import socket; print(socket.gethostbyname('redis'))"
kubectl exec deploy/redis -- redis-cli KEYS 'room:*'
```

**Ver qual Pod atendeu cada requisição:**

```bash
kubectl logs -l app=chat --prefix -f
```

**Escalar manualmente e observar o HPA:**

```bash
kubectl scale deployment chat --replicas=3
kubectl get pods -l app=chat
kubectl get hpa chat-hpa -w           # mostra o uso de CPU e o nº de réplicas
kubectl top pods                      # uso de CPU (via metrics-server)
```

(O HPA continua com mínimo de 2 e pode ajustar o número de réplicas conforme a CPU.)

**Limpar:**

```bash
kubectl delete -f k8s/
minikube stop
```

---

## 13. Exemplos com curl

```bash
BASE=http://127.0.0.1:5001

# Criar sala
curl -s -X POST $BASE/rooms -H 'Content-Type: application/json' -d '{"name":"geral"}'
# {"created_at":1796406475.2,"id":"4bc57ce9","name":"geral"}
ROOM=4bc57ce9

# Listar salas
curl -s $BASE/rooms

# Enviar mensagem (com Idempotency-Key)
curl -s -X POST $BASE/rooms/$ROOM/messages \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: abc-123' \
  -d '{"user":"alice","text":"olá"}' -w ' %{http_code}\n'          # 201
# Repetir a mesma requisição → mesma mensagem, 200
# Mesma chave com outro texto → 422

# Histórico (todas / depois da seq 10 / paginado)
curl -s "$BASE/rooms/$ROOM/messages"
curl -s "$BASE/rooms/$ROOM/messages?after_seq=10"
curl -s "$BASE/rooms/$ROOM/messages?after_seq=10&limit=5"

# Excluir mensagem (somente o autor)
curl -s -X DELETE $BASE/rooms/$ROOM/messages/1 \
  -H 'Content-Type: application/json' -d '{"user":"alice"}'

# Heartbeat e presença
curl -s -X POST $BASE/rooms/$ROOM/heartbeat -H 'Content-Type: application/json' -d '{"user":"bob"}'
curl -s $BASE/rooms/$ROOM/presence

# Stream SSE (primeira conexão / a partir da seq 5 / simulando reconexão)
curl -N $BASE/rooms/$ROOM/events
curl -N "$BASE/rooms/$ROOM/events?after_seq=5"
curl -N -H 'Last-Event-ID: 5' $BASE/rooms/$ROOM/events

# Probes
curl -s $BASE/healthz
curl -s $BASE/readyz
```

---

## 14. Versões

| Componente | Versão |
|---|---|
| Python | 3.12 (imagem `python:3.12-slim`) |
| Flask | 3.0.3 |
| redis-py | 5.0.8 |
| gunicorn | 22.0.0 |
| pytest | 8.3.3 |
| Redis | 7.2 (imagem oficial `redis:7.2`) |
| Docker | 28.1.1 |
| Kubernetes (cluster) | v1.32.0 (`minikube start --kubernetes-version=v1.32.0`) |
| kubectl | 1.33.0 |
| minikube | 1.35.0 |
