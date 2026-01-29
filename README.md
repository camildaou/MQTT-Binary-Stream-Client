# MQTT Binary Protocol Implementation - Course Report

## Author: Camil
## Course: Network Programming / Distributed Systems

---

## Introduction

This document presents our implementation and analysis of the MQTT binary protocol exercises (Ex 6.0 - 6.3). The objective was to understand the MQTT protocol at the binary level by working directly with raw TCP sockets and manually constructing MQTT packets, without relying on high-level libraries such as Eclipse Paho.

Through these exercises, we gained deep insight into how MQTT clients communicate with brokers, the structure of control packets, and how to handle both synchronous and asynchronous message flows.

---

## Exercise 6.0: Configuring JoramMQ Server Logging

### Objective
Configure the JoramMQ Broker to produce detailed log information for debugging and understanding MQTT message exchanges.

### Implementation
To enable verbose logging on the JoramMQ Broker:

1. **Stop the broker** to safely modify configuration files
2. **Edit** `conf/log.properties`
3. **Set the logging level**:
   ```properties
   com.scalagent.jorammq.mqtt.adapter.MqttConnection.dump.level = DEBUG
   ```
   - `INFO` level tracks connect/disconnect events
   - `DEBUG` level tracks all MQTT messages
4. **Restart the broker**
5. **View logs** in `log/server-0.0.log`

### Value of Broker Logs
The broker logs proved invaluable for our implementation. Each log entry provides:
- **Timestamp**: When the message was processed
- **Message type**: CONNECT, PUBLISH, SUBSCRIBE, etc.
- **Control flags**: QoS level, DUP flag, RETAIN flag
- **Client message ID**: For tracking acknowledgments
- **Binary packet data**: The raw bytes (e.g., `Frame.buffers[0]....=[10, 14,...]`)

We used these logs as reference examples to verify that our manually constructed binary packets matched the expected format.

---

## Exercise 6.1: CONNECT and CONNACK Implementation

### Objective
Send a CONNECT binary message to the JoramMQ Broker and receive/display the CONNACK response, using only raw TCP sockets and byte arrays.

### Implementation Approach

We developed `Ex6_1_ConnectClient.java` which:

1. **Establishes a TCP connection** to the broker:
   ```java
   Socket socket = new Socket("localhost", 1883);
   ```

2. **Obtains I/O streams** for binary communication:
   ```java
   OutputStream out = socket.getOutputStream();
   InputStream in = socket.getInputStream();
   ```

3. **Constructs the CONNECT packet** as a byte array following the MQTT 3.1.1 specification

4. **Sends the packet** and reads the response

### CONNECT Packet Construction

Our CONNECT packet follows this structure:

| Byte(s) | Value | Description |
|---------|-------|-------------|
| 1 | `0x10` | Fixed header: CONNECT type (0001) + flags (0000) |
| 2 | `0x1D` | Remaining length (29 bytes for our client ID) |
| 3-4 | `0x00 0x04` | Protocol name length (4) |
| 5-8 | `M Q T T` | Protocol name |
| 9 | `0x04` | Protocol level (MQTT 3.1.1) |
| 10 | `0x02` | Connect flags (Clean Session = true) |
| 11-12 | `0x00 0x3C` | Keep-alive timer (60 seconds) |
| 13-14 | `0x00 0x11` | Client ID length (17) |
| 15-31 | ASCII | Client ID: "Camil_ConnectTest" |

**Why Clean Session?** As recommended in the exercise, we set the Clean Session flag to `true` (byte 10 = `0x02`). This ensures the broker doesn't retain any previous session state, providing a fresh start for each connection.

### Question: How many bytes did the CONNACK message contain? What were their values?

**Answer:** The CONNACK message contained **4 bytes** with values:

```
20 02 00 00
```

### Question: What is your interpretation of the byte values? Do they make sense?

**Answer:** Yes, the values make complete sense:

| Byte | Value | Interpretation |
|------|-------|----------------|
| 1 | `0x20` | Fixed header: CONNACK type (0010 = 2) + flags (0000) |
| 2 | `0x02` | Remaining length: 2 bytes follow |
| 3 | `0x00` | Session Present flag = 0 (no previous session, as expected with Clean Session) |
| 4 | `0x00` | Return code = 0 (Connection Accepted) |

The CONNACK confirms:
- The broker recognized our CONNECT packet format
- No previous session existed (Session Present = 0)
- Connection was accepted (Return code = 0)

Had there been an error, byte 4 would contain:
- `0x01`: Unacceptable protocol version
- `0x02`: Client ID rejected
- `0x03`: Server unavailable
- `0x04`: Bad username/password
- `0x05`: Not authorized

---

## Exercise 6.2: PUBLISH Message Implementation

### Objective
Extend our binary client to send a PUBLISH message and receive the PUBACK acknowledgment.

### Implementation

We developed `Ex6_2_PublishClient.java` which builds upon Exercise 6.1 by adding PUBLISH functionality with QoS 1.

### PUBLISH Packet Structure (QoS 1)

| Byte(s) | Value | Description |
|---------|-------|-------------|
| 1 | `0x32` | Fixed header: PUBLISH (0011) + QoS 1 flags (0010) |
| 2 | Variable | Remaining length |
| 3-4 | Length MSB/LSB | Topic name length |
| 5+ | ASCII | Topic name ("test/binary") |
| +2 | MSB/LSB | Message ID (required for QoS > 0) |
| +N | ASCII | Payload (message content) |

**Understanding the first byte (0x32):**
```
0x32 = 0011 0010 in binary
       ││││ ││││
       ││││ ││└┴── RETAIN = 0
       ││││ └┴──── QoS = 01 (QoS 1)
       │││└─────── DUP = 0
       └┴┴┴─────── Type = 0011 (PUBLISH = 3)
```

### PUBACK Response

The broker responds with a PUBACK (4 bytes):
```
40 02 00 01
│  │  └──┴── Message ID (matching our PUBLISH)
│  └──────── Remaining length: 2
└─────────── PUBACK type (0100 0000)
```

This confirms the broker received and processed our QoS 1 message.

### Verification
We verified successful message delivery by:
1. Observing the PUBACK response from the broker
2. Checking JoramMQ broker logs
3. Using MQTT-Spy as a subscriber on topic "test/binary"

---

## Exercise 6.3 (Part 1): SUBSCRIBE and SUBACK Implementation

### Objective
Send a SUBSCRIBE message and receive the SUBACK acknowledgment, then listen for incoming PUBLISH messages.

### Implementation

We developed `Ex6_3_SubscribeClient.java` which:

1. Connects to the broker (CONNECT → CONNACK)
2. Subscribes to a topic (SUBSCRIBE → SUBACK)
3. Waits for incoming messages with a 30-second timeout

### SUBSCRIBE Packet Structure

| Byte(s) | Value | Description |
|---------|-------|-------------|
| 1 | `0x82` | Fixed header: SUBSCRIBE (1000) + required flags (0010) |
| 2 | Variable | Remaining length |
| 3-4 | MSB/LSB | Message ID |
| 5-6 | MSB/LSB | Topic filter length |
| 7+ | ASCII | Topic filter ("test/binary") |
| +1 | `0x01` | Requested QoS (1) |

**Note:** The SUBSCRIBE packet type requires the flags to be `0010` (hence `0x82` not `0x80`). This is mandated by the MQTT specification.

### SUBACK Response Analysis

Example SUBACK received:
```
90 03 00 64 01
│  │  │  │  └── Return code: QoS 1 granted
│  │  └──┴───── Message ID (100 = 0x0064)
│  └─────────── Remaining length: 3
└──────────────  SUBACK type
```

Return codes per topic:
- `0x00`: Success - QoS 0
- `0x01`: Success - QoS 1
- `0x02`: Success - QoS 2
- `0x80`: Failure - subscription rejected

### Verification
We verified subscription by:
1. Observing SUBACK with return code 0x01 (QoS 1 granted)
2. Publishing from MQTT-Spy and seeing messages arrive
3. Publishing from our Ex6_2 client (separate connection)

---

## Exercise 6.3 (Part 2 - Advanced): Asynchronous Message Handling

### Objective
Create a program that handles **asynchronous message flows** through a single MQTT connection:
- Connect, Subscribe, and Publish to the same topic
- Use QoS 1 for both publish and subscribe
- Execute the specified message sequence
- Handle two concurrent response flows: PUBACKs and incoming PUBLISH messages

### Implementation

We developed `Ex6_4_AsyncClient.java` which demonstrates the complete asynchronous MQTT workflow.

### Message Sequence Executed

```
┌─────────────┐                              ┌─────────────┐
│   Client    │                              │   Broker    │
└──────┬──────┘                              └──────┬──────┘
       │                                            │
       │──────────── 1. CONNECT ───────────────────>│
       │<─────────── 2. CONNACK ────────────────────│
       │                                            │
       │──────────── 3. SUBSCRIBE ─────────────────>│
       │<─────────── 4. SUBACK ─────────────────────│
       │                                            │
       │──────────── 5. PUBLISH #1 ────────────────>│
       │──────────── 6. PUBLISH #2 ────────────────>│
       │──────────── 7. PUBLISH #3 ────────────────>│
       │──────────── 8. PUBLISH #4 ────────────────>│
       │──────────── 9. PUBLISH #5 ────────────────>│
       │                                            │
       │   ┌────── Asynchronous Response Phase ──────┐
       │   │                                         │
       │<──│───── PUBACK #1 ─────────────────────────│
       │<──│───── PUBLISH #1 (from subscription) ───│
       │───│───── PUBACK (acknowledging received) ──>│
       │<──│───── PUBACK #2 ─────────────────────────│
       │<──│───── PUBLISH #2 (from subscription) ───│
       │   │           ... (continues) ...          │
       │   └─────────────────────────────────────────┘
       │                                            │
```

### State-Dependent Message Handling

The key challenge in this exercise was handling **two interleaved message flows**:

1. **PUBACK messages** - Broker acknowledging our published messages
2. **PUBLISH messages** - Our own messages echoed back via subscription

Our solution differentiates packets by examining the packet type byte:

```java
byte packetType = (byte) (response[0] & 0xF0);

if (response[0] == 0x40) {
    // PUBACK: Extract message ID, log acknowledgment
    int ackMessageId = ((response[2] & 0xFF) << 8) | (response[3] & 0xFF);
    System.out.println("PUBACK received for Message ID: " + ackMessageId);
}
else if (packetType == 0x30) {
    // Incoming PUBLISH: Parse message, send PUBACK if QoS > 0
    parsePublish(response);
    if (qos == 1) {
        byte[] pubackPacket = buildPubackPacket(incomingMessageId);
        out.write(pubackPacket);
    }
}
```

### Expected vs Actual Results

| Metric | Expected | Actual | Status |
|--------|----------|--------|--------|
| CONNECT → CONNACK | 1 | 1 | ✓ |
| SUBSCRIBE → SUBACK | 1 | 1 | ✓ |
| PUBLISH sent | 5 | 5 | ✓ |
| PUBACK received | 5 | 5 | ✓ |
| PUBLISH received (echo) | 5 | 5 | ✓ |
| PUBACK sent (for received) | 5 | 5 | ✓ |
| **Total async messages** | **10** | **10** | ✓ |

### Actual Output Excerpt

```
=== Step 7: Handling asynchronous responses ===
Waiting for PUBACK messages and incoming PUBLISH messages...

PUBACK received for Message ID: 1
PUBACK [4 bytes]: 40 02 00 01

 Incoming PUBLISH message:
PUBLISH [45 bytes]: 32 2B 00 0A 74 65 73 74 2F 61 73 79 6E 63 00 01 ...
Topic: test/async
Message: Message #1 from Binary Client
QoS: 1, DUP: false, RETAIN: false
  Message ID: 1
  Sending PUBACK for Message ID: 1

[... similar for messages 2-5 ...]

=== Summary ===
Total messages received: 10
PUBACKs received: 5
Other messages: 5
```

### Why We Receive Our Own Messages

Since we subscribe to `test/async` and publish to the same topic, the broker correctly delivers our own published messages back to us. This is standard MQTT behavior - the broker doesn't filter out messages from the publishing client unless specifically configured.

### QoS 1 Complete Flow Verification

For each of our 5 published messages, the QoS 1 contract was fulfilled:

**Outgoing (Client → Broker):**
- We send PUBLISH with QoS 1 (packet type `0x32`)
- Broker responds with PUBACK
- Guaranteed: message delivered at least once

**Incoming (Broker → Client):**
- Broker sends PUBLISH with QoS 1
- We respond with PUBACK
- Guaranteed: we acknowledged receipt

---

## Key Learnings

### 1. MQTT Packet Structure
Every MQTT packet follows a consistent structure:
- **Fixed header** (1 byte): Packet type + flags
- **Remaining length** (1-4 bytes): Variable-length encoding
- **Variable header**: Packet-specific fields
- **Payload**: Message content (if applicable)

### 2. Byte-Level Debugging
Working at the binary level taught us to:
- Read hex dumps meaningfully
- Identify packet types by first byte
- Parse variable-length fields correctly
- Understand bit-level flag encoding

### 3. QoS Trade-offs
- **QoS 0**: Simple but no delivery guarantee
- **QoS 1**: Reliable with acknowledgment overhead
- **QoS 2**: Guaranteed exactly-once but complex handshake

### 4. Asynchronous Protocol Handling
Real-world MQTT implementations must handle:
- Out-of-order responses
- Interleaved message types
- Timeout management
- State tracking for pending acknowledgments

---

## Compilation and Execution

```bash
# Compile all exercises
javac Ex6_1_ConnectClient.java
javac Ex6_2_PublishClient.java
javac Ex6_3_SubscribeClient.java
javac Ex6_4_AsyncClient.java

# Run individual exercises
java Ex6_1_ConnectClient    # CONNECT/CONNACK only
java Ex6_2_PublishClient    # CONNECT + PUBLISH
java Ex6_3_SubscribeClient  # CONNECT + SUBSCRIBE + listen
java Ex6_4_AsyncClient      # Full async workflow
```

**Prerequisites:**
- JDK 8 or higher
- JoramMQ Broker running on localhost:1883

---

