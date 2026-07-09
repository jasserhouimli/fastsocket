# FastSocket

> SignalR-inspired real-time framework for FastAPI.

FastSocket removes WebSocket boilerplate and provides a familiar Hub-based programming model inspired by SignalR while integrating with FastAPI.

---

# Vision

Writing realtime applications should be as simple as writing HTTP endpoints.

Instead of:

- Managing connections
- Tracking users
- Managing groups
- Parsing JSON
- Dispatching events
- Handling reconnects
- Writing heartbeat logic

Developers should focus only on business logic.

---

# Example

```python
from fastapi import FastAPI
from fastsocket import Hub

app = FastAPI()

chat = Hub("/chat")

app.include_hub(chat)


@chat.method("SendMessage")
async def send_message(ctx, room: str, message: str):

    await chat.clients.group(room).send_async(
        "ReceiveMessage",
        {
            "user": ctx.user.username,
            "message": message
        }
    )
```

Frontend

```javascript
const connection = new HubConnection("/chat");

await connection.start();

connection.on(
    "ReceiveMessage",
    data => console.log(data)
);

await connection.invoke(
    "SendMessage",
    "general",
    "Hello"
);
```

No websocket management.

---

# Goals

- Extremely simple API
- High performance
- SignalR-like programming model
- Automatic reconnect
- Groups
- User mapping
- Typed messages
- Authentication
- FastAPI dependency injection
- Redis scaling
- Production ready

---

# Non Goals

FastSocket is NOT:

- Socket.IO clone
- Message queue
- MQTT broker

It is a realtime framework.

---

# Core Concepts

## Hub

Equivalent to SignalR Hub.

```python
chat = Hub("/chat")
```

---

## Hub Methods

```python
@chat.method("SendMessage")
async def send(ctx, room: str, text: str):
    ...
```

Client invokes methods.

---

## Context

Every invocation receives

```python
ctx
```

Properties

```
ctx.connection

ctx.user

ctx.items

ctx.services

ctx.abort()
```

Methods

```
ctx.join()

ctx.leave()

ctx.send()

ctx.invoke()
```

---

# Clients API

Exactly like SignalR.

```
chat.clients.all

chat.clients.user(id)

chat.clients.users(ids)

chat.clients.group(name)

chat.clients.groups(names)

chat.clients.connection(id)

chat.clients.connections(ids)

chat.clients.caller

chat.clients.others
```

Examples

```python
await chat.clients.all.send_async(...)
```

```python
await chat.clients.group("general").send_async(...)
```

```python
await chat.clients.user(15).send_async(...)
```

---

# Groups API

```python
await chat.groups.add_to_group_async(
    connection_id,
    "admins"
)

await chat.groups.remove_from_group_async(
    connection_id,
    "admins"
)
```

---

# JavaScript API

```javascript
const connection = new HubConnection("/chat");
```

Methods

```javascript
await connection.start();

await connection.stop();

await connection.invoke(...);

connection.on(...);

connection.off(...);
```

Automatic reconnect enabled by default.

---

# Transport Protocol

Client → Server

```json
{
    "type":"invoke",
    "method":"SendMessage",
    "arguments":[
        "general",
        "Hello"
    ]
}
```

Server → Client

```json
{
    "type":"event",
    "event":"ReceiveMessage",
    "arguments":[
        {
            "user":"Ahmed",
            "message":"Hello"
        }
    ]
}
```

Heartbeat

```json
{
    "type":"ping"
}
```

```json
{
    "type":"pong"
}
```

---

# Repository

fastsocket/

    fastsocket/

        hub.py

        manager.py

        dispatcher.py

        context.py

        clients.py

        groups.py

        users.py

        connection.py

        protocol.py

        middleware.py

        auth.py

        serializer.py

        routing.py

        heartbeat.py

        dependency.py

        scaling/

            redis.py

        js/

            fastsocket.js

    examples/

        chat/

        notifications/

        typing-race/

    tests/

    docs/

    benchmarks/

---

# Internal Architecture

Application

↓

Hub

↓

Dispatcher

↓

Connection Manager

↓

Transport

↓

WebSocket

---

# Connection Manager

Responsible for

- active connections

- users

- groups

- reconnect

- disconnect

No business logic.

---

# Dispatcher

Responsible for

method lookup

argument binding

dependency injection

validation

handler execution

---

# Connection

```
id

user_id

websocket

groups

connected_at

last_seen
```

---

# User

```
id

connections
```

Supports multiple browser tabs.

---

# Group

```
name

connections
```

---

# Performance

Goals

Connection lookup

O(1)

Group lookup

O(1)

User lookup

O(1)

Method lookup

O(1)

Broadcast

O(n)

No runtime reflection.

Everything cached during startup.

Serializer configurable.

Default

orjson

---

# Authentication

Supports

JWT

Cookies

Bearer tokens

Custom authentication

Example

```python
chat = Hub(
    "/chat",
    auth=get_current_user
)
```

Every invocation automatically has

```
ctx.user
```

---

# Dependency Injection

```python
@chat.method("CreateBook")
async def create(

    ctx,

    request: CreateBook,

    service: BookService = Depends()

):
```

Same experience as FastAPI.

---

# Middleware

```python
chat.use(logging)

chat.use(authentication)

chat.use(rate_limit)
```

Middleware pipeline

Connection

↓

Authentication

↓

Authorization

↓

Validation

↓

Hub Method

---

# Scaling

Single server

Users

↓

FastSocket

Multi server

Users

↓

Load Balancer

↓

FastSocket

↓

Redis Pub/Sub

---

# Automatic Features

- reconnect

- heartbeat

- ping/pong

- presence

- reconnect groups

- reconnect user

- reconnect subscriptions

---

# Future

Streaming

```python
async def stream(...):

    yield ...
```

Request / Response

```python
result = await connection.invoke(...)
```

Binary messages

Compression

OpenTelemetry

Metrics

Rate limiting

RPC

Distributed groups

Kafka

RabbitMQ

---

# Version Roadmap

## v0.1

- websocket endpoint
- Hub
- invoke
- events

---

## v0.2

- clients
- users
- groups

---

## v0.3

- JS client
- reconnect

---

## v0.4

- authentication

---

## v0.5

- dependency injection

---

## v0.6

- middleware

---

## v0.7

- Redis backplane

---

## v1.0

Stable release

Production ready

Documentation

Examples

Benchmarks