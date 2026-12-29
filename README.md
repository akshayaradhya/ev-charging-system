# EV Charging System

A Python backend application for managing charging stations and recording charging sessions. Simulated EV chargers connect over WebSocket using the OCPP 1.6 communication protocol to send connector status, meter readings, charging session starts and charging session stops. An HTTP API exposes charging station state, charging sessions and activity.

## Architecture

The application consists of a gateway, a session service and an activity service. The gateway communicates with EV chargers and exposes the HTTP API. The session service manages charging sessions, while the activity service provides a view of station events.

- **Gateway** — accepts charger connections, manages the charging station registry and exposes the HTTP API.
- **Session service** — records charging sessions, meter readings and charging permission decisions.
- **Activity service** — builds and serves an activity view from charging station and charging session events.

The services share a PostgreSQL database and use RabbitMQ to exchange events. Each service owns its tables. The session service stores the current state of each charging session. When the gateway records a connection change or connector status, or the session service records the start or completion of a charging session, it writes an event to its database outbox within the same transaction.

The charging station publisher and charging session publisher read their respective outboxes and send events through RabbitMQ. The activity consumer processes those events into the activity view, which is available through the activity API.

```mermaid
flowchart LR
    User -->|HTTP| Gateway[Gateway and station registry]
    Simulator[Charger simulator] -->|OCPP 1.6 over WebSocket| Gateway
    Gateway -->|HTTP| Session[Session service]
    subgraph DB[Shared PostgreSQL database]
        StationData[(Station data and outbox)]
        SessionData[(Session data and outbox)]
        ActivityData[(Activity projection)]
    end
    Gateway -->|writes| StationData
    Session -->|writes| SessionData
    StationData --> Publishers[Station and session publishers]
    SessionData --> Publishers
    Publishers -->|AMQP| Broker[RabbitMQ]
    Broker --> Consumer[Activity consumer]
    Consumer -->|writes| ActivityData
    Gateway -->|HTTP query| Activity[Activity API]
    Activity -->|reads| ActivityData
```

## Overview

### Register a charging station

```mermaid
sequenceDiagram
    participant U as User
    participant G as Gateway
    participant D as PostgreSQL
    U->>G: Register charging station and charging connectors
    G->>D: Store charging station registration
    G-->>U: Station ID
```

A user registers a charging station, providing an OCPP identity and one or more charging connectors. The gateway stores the charging station registration and returns the station ID.

### Connect and send status

```mermaid
sequenceDiagram
    participant C as Charger simulator
    participant G as Gateway
    participant D as PostgreSQL
    C->>G: Connect using the registered identity
    G->>D: Record connection observation and outbox event
    C->>G: Send boot notification
    G->>D: Record boot time
    G-->>C: Accept boot
    C->>G: Send charging connector status
    G->>D: Store charging connector status and outbox event
```

The charger simulator connects using its registered OCPP identity, sends a boot notification and sends the connector status. The gateway records the connection, boot time and the connector status.

### Record a charging session

```mermaid
sequenceDiagram
    participant U as User
    participant C as Charger simulator
    participant G as Gateway
    participant S as Session service
    U->>G: Enable the charging identifier
    G->>S: Create or update charging identifier
    C->>G: Authorize charging identifier
    G->>S: Get charging identifier status
    S-->>G: Charging identifier is active
    G-->>C: Accepted
    C->>G: Start charging transaction
    G->>S: Send charging session start and charging identifier
    S-->>G: Transaction ID and charging permission decision
    G-->>C: Transaction ID and charging permission status
    C->>G: Report meter readings
    G->>S: Record meter readings
    C->>G: Report stop and final meter value
    G->>S: Complete session
```

A user enables a charging identifier for the simulator. Before starting, the simulator checks whether the identifier is allowed. When it sends the start message, the session service checks the identifier again and records the session. The simulator then sends meter readings and a stop message containing the final meter value. The session service uses the start and final values to calculate energy consumption.

If the first check returns an invalid status, the simulator does not start. If the identifier becomes inactive before the start message, the service records the session with an invalid permission status. The simulator then sends a stop message without an intermediate meter reading.

### Query station state, sessions and activity

```mermaid
flowchart LR
    User -->|Request station state| StationQuery
    User -->|Request charging sessions| SessionQuery
    User -->|Request station activity| ActivityQuery

    subgraph Gateway
        StationQuery[Station query]
        SessionQuery[Session query]
        ActivityQuery[Activity query]
    end

    StationQuery -->|Read state| Registry[Station registry]
    SessionQuery -->|Query sessions| Sessions[Session service]
    ActivityQuery -->|Query activity| Activity[Activity API]
```

A user can query a station’s last-known state, its charging sessions and its activity through the gateway. Activity is updated asynchronously and may not immediately reflect recent changes.

## Getting started

Prerequisites: Docker with Compose, access to the Docker daemon, `curl`, and internet access to download images and packages. The gateway uses localhost port 8000 and the activity API uses port 8002. Credentials and unencrypted traffic are for local use only.

The commands below assume a new local database. Compose derives its project name from the directory name. If you rename the directory, existing volumes from the previous project are not migrated or deleted.

**1. Start the services:**

```sh
docker compose up --build -d
until curl -fsS http://localhost:8000/health/ready >/dev/null 2>&1; do sleep 2; done
```

**2. Register a station and connector:**

```sh
curl -fsS -X POST http://localhost:8000/stations \
  -H 'Content-Type: application/json' \
  -d '{"ocpp_identity":"demo-1","connectors":[1]}'
```

Save the returned station `id` for the queries below.

**3. Activate the simulator's charging identifier:**

```sh
curl -fsS -X PUT http://localhost:8000/charging-tags \
  -H 'Content-Type: application/json' \
  -d '{"id_tag":"DEMO","active":true,"expected_version":0}'
```

**4. Run a simulated charging session:**

```sh
docker compose run --rm app python -m app.simulator --ocpp-identity demo-1 --hold 0 --session
```

The simulator prints `Completed transaction: <id>`. Save the transaction ID.

**5. Query the results:**

Replace the placeholders with the station ID and transaction ID:

```sh
curl -sS http://localhost:8000/stations/REPLACE_WITH_STATION_ID
curl -sS http://localhost:8000/sessions/REPLACE_WITH_TRANSACTION_ID
curl -sS http://localhost:8000/stations/REPLACE_WITH_STATION_ID/activity
```

Interactive API schemas are at `http://localhost:8000/docs` and `http://localhost:8002/docs`.

**Repeat the demo:** Use a new station identity in the registration and charging session commands, or reuse a station with no active session. To reuse a station, skip registration and retrieve its ID with `curl -fsS http://localhost:8000/stations`.

The simulator uses connector `1` by default. When reusing a station, ensure that connector is registered, or pass another registered connector number with `--connector`.

If `DEMO` already exists, query it with `curl -fsS 'http://localhost:8000/charging-tags?id_tag=DEMO'`. If it is active, skip its creation. Otherwise, use its returned `version` as `expected_version` in the identifier command above to activate it.

### Diagnosis scenarios

With the services running and `DEMO` active, use a registered connector without an active session. Replace `demo-1` with your station identity.

**Disconnect**

```sh
docker compose run --rm app python -m app.simulator \
  --ocpp-identity demo-1 --session --disconnect-after-start
```

The simulator prints the transaction ID and disconnects without a stop, leaving the session active. The records do not establish the cause or whether physical charging continued.

**Slowdown**

```sh
docker compose run --rm app python -m app.simulator \
  --ocpp-identity demo-1 --session --slowdown --hold 0
```

The simulator sends 10,000, 10,006 and 10,007 Wh approximately three seconds apart. It prints `Diagnosis ready: transaction <id>` when acknowledged readings show the later average rate is at most half the earlier rate, based on actual timestamps. Setup fails if the threshold is not met. The readings do not establish the cause.

The charger stays connected and the session active for two minutes, then sends a stop. Change the window with `--diagnosis-seconds`. An interruption or setup failure can leave the session active without a stop.

**Inspect and repeat**

Use the station ID and printed transaction ID with the queries above. Station data includes the last observed connection and reported connector status; readings include observation and receipt timestamps. Find active sessions with:

```sh
curl -fsS 'http://localhost:8000/stations/REPLACE_WITH_STATION_ID/sessions?state=active'
```

Activity is asynchronous and limited to 100 events; an absent event may be delayed or outside the limit. To repeat after a session remains active, use a new station or another registered connector. Existing records remain in place.

**Staged profiles**

Run a staged profile with a local control API to inspect its state and request a stop. Use a registered station and connector `1` without an active session. Replace the station ID and OCPP identity with your station's values:

```sh
docker compose run --rm -p 127.0.0.1:8003:8003 app \
  python -m app.staged_simulator --station-id REPLACE_WITH_STATION_ID \
  --ocpp-identity demo-1 --profile slowdown
```

Replace `slowdown` with a profile name to choose a different scenario:

- `slowdown` sends 10,000, 10,006 and 10,007 Wh. The second interval's rate must be at most half the first. This is the default and supports a later recovery stage.
- `stable` sends 10,000, 10,006 and 10,012 Wh. The second interval's rate must be 75%–125% of the first.
- `sparse` sends one 10,000 Wh reading, which is insufficient for a comparison of two reading-to-reading intervals. The session's start value and timestamp are also available.

Rates use the readings' actual timestamps. `stable` and `sparse` have no advance stage. The readings do not establish a cause or a universal normal charging rate.

In another terminal, replace `RUN_ID` with the ID printed by the simulator:

```sh
curl -fsS http://localhost:8003/runs/RUN_ID
```

When the state is `initial_ready`, the readings are available through the session API. For `slowdown`, request recovery with a UUID as the request ID:

```sh
curl -fsS -X POST http://localhost:8003/runs/RUN_ID/advance \
  -H 'Content-Type: application/json' \
  -d '{"request_id":"00000000-0000-4000-8000-000000000001"}'
```

Recovery sends 10,007 and 10,019 Wh. The state becomes `recovery_ready` when those readings are queryable and their rate is at least 75% of the initial rate. This does not guarantee that recovery will last.

The simulator stops after two minutes at either ready stage by default; change this with `--diagnosis-seconds` or request an earlier stop with a different UUID:

```sh
curl -fsS -X POST http://localhost:8003/runs/RUN_ID/finish \
  -H 'Content-Type: application/json' \
  -d '{"request_id":"00000000-0000-4000-8000-000000000002"}'
```

Use a new request ID for each run and reuse it when retrying the same request. The state becomes `finished` when the simulator verifies the completed session, or `outcome_unknown` if it cannot verify the stop. An unverified recovery reading leaves the run in `advance_outcome_unknown`; it is not sent again. A deauthorized start remains a failed scenario even if stopped.

The unauthenticated control API is for local use and remains available for 10 seconds after the run ends. After that, the endpoint closes. A restart creates a new run; the previous run and its request IDs cannot be recovered through the control API. An interruption, setup failure or uncertain advance can leave a session active, which remains queryable through the session API.

## Scope and limitations

The system runs locally with simulated chargers and supports a subset of OCPP 1.6. Interoperability with independent chargers has not been verified. The APIs and charger connections lack production authentication and transport encryption, and the gateway supports a single process.

## Tests

```sh
docker compose run --build --rm test
```

Stop the services with `docker compose down`.

For an optional local Kubernetes deployment, see the [Kubernetes guide](docs/kubernetes-local.md).
