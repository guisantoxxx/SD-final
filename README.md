# Plataforma de Chat Distribuído

Projeto final da disciplina de Sistemas Distribuídos. Esta aplicação é um chat em tempo real desenvolvido com Flask, Redis, Docker e Kubernetes.

O sistema permite criar salas, enviar e excluir mensagens e acompanhar quais usuários estão online. Pode ser executado com várias instâncias da aplicação ao mesmo tempo, mantendo o estado compartilhado no Redis.

## Funcionalidades

- Criação e listagem de salas
- Histórico das mensagens de cada sala
- Atualização em tempo real por Server-Sent Events (SSE)
- Exclusão de mensagens pelo autor
- Controle de presença por meio de heartbeat
- Proteção contra mensagens duplicadas com `Idempotency-Key`
- Execução em múltiplas réplicas

## Como funciona

Os clientes usam uma interface web ou a API REST. Toda réplica da aplicação se comunica com o mesmo Redis.

- O Redis guarda salas, mensagens, contadores e presença.
- Scripts Lua no Redis garantem envio de mensagens e exclusões de forma atômica.
- Redis Pub/Sub distribui eventos entre todas as réplicas.
- Cada réplica encaminha os eventos aos clientes conectados por SSE.

```text
Cliente -> Flask (replica 1) -\
                                > Redis compartilhado + Pub/Sub
Cliente -> Flask (replica 2) -/
```

## Tecnologias

- Python 3.12
- Flask
- Redis 7
- Gunicorn
- Docker
- Kubernetes
- HTML, CSS e JavaScript
- pytest

## Estrutura do projeto

```text
app.py                  Aplicacao Flask e API
static/index.html       Interface web
tests/                  Testes automatizados
k8s/                    Manifestos Kubernetes
Dockerfile              Imagem da aplicacao
demo.sh                 Demonstracao distribuida
requirements.txt        Dependencias de execucao
requirements-dev.txt    Dependencias de desenvolvimento
```

## Executando localmente

### 1. Iniciar o Redis

Com Docker:

```bash
docker run --name redis-chat -p 6379:6379 -d redis:7.2
```

### 2. Instalar as dependências

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

No Linux ou macOS, use:

```bash
source .venv/bin/activate
```

### 3. Iniciar uma ou mais réplicas

Inicie a primeira réplica:

```bash
python app.py
```

O servidor ficará disponível em `http://localhost:5000`.

Para validar a comunicação entre réplicas no Windows, abra dois PowerShell e execute:

```bash
$env:PORT=5001; python app.py
$env:PORT=5002; python app.py
```

Em Linux ou macOS:

```bash
PORT=5001 python app.py
PORT=5002 python app.py
```

## Executando com Docker

```bash
docker build -t chat-app:1.0 .
docker run --name chat-app -p 5000:5000 -e REDIS_HOST=host.docker.internal chat-app:1.0
```

O Redis deve estar acessível na porta `6379` da máquina.

## Executando no Kubernetes

Crie a imagem local da aplicação:

```bash
docker build -t chat-app:1.0 .
```

Aplique os manifestos:

```bash
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/redis.yaml
kubectl apply -f k8s/chat.yaml
kubectl apply -f k8s/hpa.yaml
```

Os arquivos Kubernetes configuram:

- duas réplicas iniciais da aplicação
- um deployment e um Service separados para o Redis
- acesso ao Redis pelo nome `redis`
- probes de saúde e prontidão
- escalonamento automático de duas a cinco réplicas pelo uso de CPU

## API

| Método | Rota | Descrição |
|---|---|---|
| `GET` | `/` | Interface web |
| `POST` | `/rooms` | Criar sala |
| `GET` | `/rooms` | Listar salas |
| `POST` | `/rooms/{id}/messages` | Enviar mensagem |
| `GET` | `/rooms/{id}/messages` | Consultar histórico |
| `DELETE` | `/rooms/{id}/messages/{seq}` | Excluir mensagem |
| `POST` | `/rooms/{id}/heartbeat` | Registrar presença |
| `GET` | `/rooms/{id}/presence` | Consultar usuários online |
| `GET` | `/rooms/{id}/events` | Receber eventos por SSE |
| `GET` | `/healthz` | Verificar saúde da aplicação |
| `GET` | `/readyz` | Verificar prontidão e conexão com o Redis |

Exemplo:

```bash
curl -X POST http://localhost:5000/rooms \
  -H "Content-Type: application/json" \
  -d '{"name":"geral"}'

curl -X POST http://localhost:5000/rooms/{room_id}/messages \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: mensagem-1" \
  -d '{"user":"alice","text":"Olá!"}'
```

## Testes

Instale as dependências de desenvolvimento:

```bash
pip install -r requirements-dev.txt
pytest
```

Os testes cobrem a API, idempotência, SSE e envio concorrente de mensagens.

## Demonstração distribuída

Após iniciar duas réplicas nas portas `5001` e `5002` e o Redis na porta `6379`, execute:

```bash
./demo.sh
```
