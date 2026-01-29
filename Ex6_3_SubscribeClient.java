import java.io.*;
import java.net.*;

/**
 * Ex 6.3: MQTT Binary Stream Client - SUBSCRIBE and SUBACK
 * 
 * This client connects to an MQTT Broker, sends a SUBSCRIBE message with QoS 1,
 * and receives the SUBACK acknowledgment.
 * You can test by publishing to the subscribed topic using MQTT-Spy or another client.
 * 
 * Compile: javac Ex6_3_SubscribeClient.java
 * Run: java Ex6_3_SubscribeClient
 */
public class Ex6_3_SubscribeClient {
    
    private static final String BROKER_HOST = "localhost";
    private static final int BROKER_PORT = 1883;
    private static final String CLIENT_ID = "Camil_SubscribeClient";
    private static final String TOPIC = "test/binary";
    
    public static void main(String[] args) {
        Socket socket = null;
        
        try {
            // 1. Connect to the MQTT Broker via Socket
            System.out.println("Connecting to MQTT Broker at " + BROKER_HOST + ":" + BROKER_PORT);
            socket = new Socket(BROKER_HOST, BROKER_PORT);
            System.out.println("TCP connection established!");
            
            OutputStream out = socket.getOutputStream();
            InputStream in = socket.getInputStream();
            
            // 2. Send CONNECT packet
            byte[] connectPacket = buildConnectPacket(CLIENT_ID);
            System.out.println("\n--- Sending CONNECT packet ---");
            printPacket(connectPacket);
            out.write(connectPacket);
            out.flush();
            
            // 3. Read CONNACK
            byte[] connackPacket = new byte[256];
            int bytesRead = in.read(connackPacket);
            System.out.println("\n--- Received CONNACK ---");
            printPacket(connackPacket, bytesRead);
            
            if (bytesRead >= 4 && connackPacket[3] == 0) {
                System.out.println("Connected successfully!\n");
                
                // 4. Send SUBSCRIBE packet with QoS 1
                int messageId = 1;
                byte[] subscribePacket = buildSubscribePacket(TOPIC, messageId, 1);
                
                System.out.println("--- Sending SUBSCRIBE packet ---");
                System.out.println("Topic: " + TOPIC);
                System.out.println("QoS: 1");
                System.out.println("Message ID: " + messageId);
                printPacket(subscribePacket);
                
                out.write(subscribePacket);
                out.flush();
                System.out.println("SUBSCRIBE packet sent!");
                
                // 5. Read SUBACK
                System.out.println("\n--- Waiting for SUBACK ---");
                byte[] subackPacket = new byte[256];
                bytesRead = in.read(subackPacket);
                
                if (bytesRead > 0) {
                    System.out.println("Received " + bytesRead + " bytes:");
                    printPacket(subackPacket, bytesRead);
                    parseSuback(subackPacket, bytesRead);
                }
                
                // 6. Keep connection open to listen for incoming messages
                System.out.println("\n--- Listening for incoming PUBLISH messages ---");
                System.out.println("(Press Ctrl+C to stop, or publish a message from another client)");
                System.out.println("Waiting for 30 seconds...\n");
                
                socket.setSoTimeout(30000);  // 30 second timeout
                
                while (true) {
                    try {
                        byte[] incomingPacket = new byte[1024];
                        bytesRead = in.read(incomingPacket);
                        
                        if (bytesRead > 0) {
                            System.out.println("\n--- Received message ---");
                            printPacket(incomingPacket, bytesRead);
                            
                            // Check if it's a PUBLISH message (packet type 0x3x)
                            if ((incomingPacket[0] & 0xF0) == 0x30) {
                                parsePublish(incomingPacket, bytesRead);
                            }
                        }
                    } catch (SocketTimeoutException e) {
                        System.out.println("Timeout reached. No messages received.");
                        break;
                    }
                }
                
            } else {
                System.out.println("Connection failed!");
            }
            
        } catch (IOException e) {
            System.err.println("Error: " + e.getMessage());
            e.printStackTrace();
        } finally {
            if (socket != null) {
                try {
                    socket.close();
                    System.out.println("\nConnection closed.");
                } catch (IOException e) {
                    e.printStackTrace();
                }
            }
        }
    }
    
    /**
     * Build MQTT CONNECT packet
     */
    private static byte[] buildConnectPacket(String clientId) {
        int remainingLength = 10 + 2 + clientId.length();
        byte[] packet = new byte[2 + remainingLength];
        int index = 0;
        
        // Fixed Header
        packet[index++] = (byte) 0x10;  // CONNECT
        packet[index++] = (byte) remainingLength;
        
        // Variable Header - Protocol Name "MQTT"
        packet[index++] = 0x00;
        packet[index++] = 0x04;
        packet[index++] = 'M';
        packet[index++] = 'Q';
        packet[index++] = 'T';
        packet[index++] = 'T';
        
        // Protocol Level: 4 (MQTT 3.1.1)
        packet[index++] = 0x04;
        
        // Connect Flags: 0x02 (Clean Session)
        packet[index++] = 0x02;
        
        // Keep Alive: 60 seconds
        packet[index++] = 0x00;
        packet[index++] = 0x3C;
        
        // Payload - Client ID
        byte[] clientIdBytes = clientId.getBytes();
        packet[index++] = (byte) (clientIdBytes.length >> 8);
        packet[index++] = (byte) (clientIdBytes.length & 0xFF);
        System.arraycopy(clientIdBytes, 0, packet, index, clientIdBytes.length);
        
        return packet;
    }
    
    /**
     * Build MQTT SUBSCRIBE packet
     * 
     * SUBSCRIBE packet structure:
     * - Fixed Header:
     *   - Byte 1: Control Packet Type + Flags (0x82 for SUBSCRIBE)
     *   - Byte 2+: Remaining Length
     * - Variable Header:
     *   - Packet Identifier (2 bytes)
     * - Payload:
     *   - Topic Filter (2 bytes length + string)
     *   - QoS byte
     */
    private static byte[] buildSubscribePacket(String topic, int messageId, int qos) {
        byte[] topicBytes = topic.getBytes();
        
        // Calculate remaining length
        int remainingLength = 2 + 2 + topicBytes.length + 1;  // Message ID + topic length + topic + QoS
        
        byte[] packet = new byte[2 + remainingLength];
        int index = 0;
        
        // Fixed Header
        // Control Packet Type: 8 (SUBSCRIBE) = 1000
        // Flags: Reserved bits must be 0010 => 1000 0010 = 0x82
        packet[index++] = (byte) 0x82;  // SUBSCRIBE with required flags
        packet[index++] = (byte) remainingLength;
        
        // Variable Header - Packet Identifier
        packet[index++] = (byte) (messageId >> 8);    // Message ID MSB
        packet[index++] = (byte) (messageId & 0xFF);  // Message ID LSB
        
        // Payload - Topic Filter
        packet[index++] = (byte) (topicBytes.length >> 8);    // Length MSB
        packet[index++] = (byte) (topicBytes.length & 0xFF);  // Length LSB
        System.arraycopy(topicBytes, 0, packet, index, topicBytes.length);
        index += topicBytes.length;
        
        // QoS byte
        packet[index++] = (byte) qos;
        
        return packet;
    }
    
    /**
     * Parse SUBACK packet
     * 
     * SUBACK structure:
     * - Byte 1: Control Packet Type (0x90 = SUBACK)
     * - Byte 2: Remaining Length
     * - Byte 3-4: Packet Identifier (Message ID)
     * - Byte 5+: Return Codes (one per subscribed topic)
     */
    private static void parseSuback(byte[] packet, int length) {
        System.out.println("\n--- SUBACK Interpretation ---");
        
        if (length < 5) {
            System.out.println("Invalid SUBACK packet (too short)");
            return;
        }
        
        byte packetType = packet[0];
        System.out.println("Packet Type: 0x" + String.format("%02X", packetType) + 
                         " (expected 0x90 for SUBACK)");
        
        byte remainingLength = packet[1];
        System.out.println("Remaining Length: " + remainingLength + " bytes");
        
        int messageId = ((packet[2] & 0xFF) << 8) | (packet[3] & 0xFF);
        System.out.println("Message ID: " + messageId);
        
        // Return codes (one per topic)
        System.out.println("Return Codes:");
        for (int i = 4; i < length; i++) {
            byte returnCode = packet[i];
            System.out.println("  Topic " + (i - 3) + ": " + returnCode + " (" + 
                             getSubscribeReturnCodeDescription(returnCode) + ")");
        }
        
        if (packetType == (byte) 0x90 && length >= 5 && packet[4] != (byte) 0x80) {
            System.out.println("\nSubscription acknowledged!");
        } else {
            System.out.println("\nSubscription failed!");
        }
    }
    
    /**
     * Parse PUBLISH packet
     * 
     * PUBLISH structure:
     * - Fixed Header: Type (0x3x) + Remaining Length
     * - Variable Header: Topic Name + Packet ID (if QoS > 0)
     * - Payload: Application message
     */
    private static void parsePublish(byte[] packet, int length) {
        System.out.println("\n--- PUBLISH Message Interpretation ---");
        
        int index = 0;
        byte header = packet[index++];
        
        boolean dup = (header & 0x08) != 0;
        int qos = (header >> 1) & 0x03;
        boolean retain = (header & 0x01) != 0;
        
        System.out.println("DUP: " + dup + ", QoS: " + qos + ", RETAIN: " + retain);
        
        // Skip remaining length byte (simplified - assumes < 128)
        index++;
        
        // Topic name
        int topicLength = ((packet[index++] & 0xFF) << 8) | (packet[index++] & 0xFF);
        String topic = new String(packet, index, topicLength);
        index += topicLength;
        System.out.println("Topic: " + topic);
        
        // Packet ID (only if QoS > 0)
        if (qos > 0) {
            int packetId = ((packet[index++] & 0xFF) << 8) | (packet[index++] & 0xFF);
            System.out.println("Packet ID: " + packetId);
        }
        
        // Payload
        int payloadLength = length - index;
        if (payloadLength > 0) {
            String message = new String(packet, index, payloadLength);
            System.out.println("Message: " + message);
        }
    }
    
    /**
     * Get description for SUBACK return codes
     */
    private static String getSubscribeReturnCodeDescription(byte code) {
        switch (code) {
            case 0: return "Maximum QoS 0";
            case 1: return "Maximum QoS 1";
            case 2: return "Maximum QoS 2";
            case (byte) 0x80: return "Failure";
            default: return "Unknown return code";
        }
    }
    
    /**
     * Print packet bytes in hex format
     */
    private static void printPacket(byte[] packet) {
        printPacket(packet, packet.length);
    }
    
    private static void printPacket(byte[] packet, int length) {
        System.out.print("Bytes [" + length + "]: ");
        for (int i = 0; i < length; i++) {
            System.out.print(String.format("%02X ", packet[i]));
            if ((i + 1) % 16 == 0 && i < length - 1) {
                System.out.print("\n           ");
            }
        }
        System.out.println();
    }
}
