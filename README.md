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
- A reconexão SSE pode usar `Last-Event-ID`; o servidor repõe eventos posteriores e mantém a transmissão ao vivo.
- Somente o autor pode excluir uma mensagem.
- Uma `Idempotency-Key` repetida com o mesmo conteúdo retorna a mensagem original; com conteúdo diferente, retorna `422`.

```text
Cliente -> Flask (replica 1) -\
                                > Redis compartilhado + Pub/Sub
Cliente -> Flask (replica 2) -/
```

## Tecnologias

- Python 3.12
- Flask 3.0.3
- Redis 7.2
- redis-py 5.0.8
- Gunicorn 22.0.0
- Docker
- Kubernetes 1.x
- HTML, CSS e JavaScript
- pytest 8.3.3

As versões das bibliotecas Python ficam registradas em `requirements.txt` e `requirements-dev.txt`. A imagem da aplicação usa Python 3.12 e o Redis usa a imagem oficial `redis:7.2`.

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

## Versões

| Tecnologia | Versão utilizada |
|---|---|
| Python | 3.12 |
| Flask | 3.0.3 |
| Redis | 7.2 |
| redis-py | 5.0.8 |
| Gunicorn | 22.0.0 |
| pytest | 8.3.3 |
| Docker | Imagens baseizadas em Dockerfile Python 3.12 slim |
| Kubernetes | Manifestos compatíveis com `apps/v1`, `v1` e `autoscaling/v2` |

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

O Redis é executado em um Pod separado e permanece como o único armazenamento compartilhado do sistema. Nesse projeto, ele é considerado um ponto único de falha: uma indisponibilidade impede novos comandos e atualizações em todas as réplicas até o Redis voltar. Para ambientes de produção, o próximo passo seria configurar o Redis com réplica e Sentinel ou uma solução gerenciada.

O cluster pode ser executado localmente com kind, K3s ou Minikube. Esses ambientes comportam múltiplas réplicas da aplicação e permitem validar a comunicação entre Pods sem depender de infraestrutura em nuvem.

A arquitetura Kubernetes possui:

| Recurso | Quantidade | Função |
|---|---|---|
| Deployment `chat` | Pelo menos 2 Pods | Executa a aplicação Flask |
| Service `chat` | 1 | Expõe o acesso à aplicação |
| HPA `chat-hpa` | 1 | Escala o Deployment pelo uso de CPU |
| Deployment `redis` | 1 Pod | Guarda o estado compartilhado e executa Pub/Sub |
| Service `redis` | 1 | Nome pelo qual todas as réplicas acessam o Redis |
| ConfigMap `chat-config` | 1 | Configura endereço do Redis e tamanho do histórico |

O Redis não é um sidecar do Flask: ele usa um Deployment e Service próprios, permitindo que todas as réplicas compartilhem o mesmo estado.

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

## Testes e demonstração

Os testes e o `demo.sh` devem ser executados no **setup local** (veja [Executando localmente](#executando-localmente)). Isso evita a necessidade de `kubectl port-forward` para acessar os Pods no Kubernetes.

Para demonstrar o comportamento distribuído, o setup local é equivalente ao do Kubernetes: várias réplicas da mesma aplicação compartilham um único Redis, que mantém o estado e distribui os eventos via Pub/Sub. A diferença está na forma de executar e acessar as réplicas.

### Testes

Instale as dependências de desenvolvimento:

```bash
pip install -r requirements-dev.txt
pytest
```

Os testes cobrem a API, idempotência, SSE e envio concorrente de mensagens.

O teste de carga envia mensagens em paralelo e verifica:

- ausência de lacunas e duplicatas nas sequências armazenadas
- respeito ao limite configurado do histórico
- correspondência entre respostas `201` e mensagens efetivamente armazenadas

### Demonstração distribuída

Com o Redis na porta `6379` e duas réplicas locais nas portas `5001` e `5002`, execute:

```bash
./demo.sh
```
