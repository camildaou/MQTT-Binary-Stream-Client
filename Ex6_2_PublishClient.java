import java.io.*;
import java.net.*;

/**
 * Ex 6.2: MQTT Binary Stream Client - PUBLISH message
 * 
 * This client connects to an MQTT Broker, sends a PUBLISH message with QoS 1,
 * and receives the PUBACK acknowledgment.
 * 
 * Compile: javac Ex6_2_PublishClient.java
 * Run: java Ex6_2_PublishClient
 */
public class Ex6_2_PublishClient {
    
    private static final String BROKER_HOST = "localhost";
    private static final int BROKER_PORT = 1883;
    private static final String CLIENT_ID = "Camil_PublishClient";
    private static final String TOPIC = "test/binary";
    private static final String MESSAGE = "Hello from Binary MQTT Client!";
    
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
                
                // 4. Send PUBLISH packet with QoS 1
                int messageId = 1;
                byte[] publishPacket = buildPublishPacket(TOPIC, MESSAGE, messageId, 1);
                
                System.out.println("--- Sending PUBLISH packet ---");
                System.out.println("Topic: " + TOPIC);
                System.out.println("Message: " + MESSAGE);
                System.out.println("QoS: 1");
                System.out.println("Message ID: " + messageId);
                printPacket(publishPacket);
                
                out.write(publishPacket);
                out.flush();
                System.out.println("PUBLISH packet sent!");
                
                // 5. Read PUBACK (for QoS 1)
                System.out.println("\n--- Waiting for PUBACK ---");
                byte[] pubackPacket = new byte[256];
                bytesRead = in.read(pubackPacket);
                
                if (bytesRead > 0) {
                    System.out.println("Received " + bytesRead + " bytes:");
                    printPacket(pubackPacket, bytesRead);
                    parsePuback(pubackPacket, bytesRead);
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
     * Build MQTT CONNECT packet (same as Ex 6.1)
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
     * Build MQTT PUBLISH packet
     * 
     * PUBLISH packet structure:
     * - Fixed Header:
     *   - Byte 1: Control Packet Type + Flags (0x30 for QoS 0, 0x32 for QoS 1)
     *   - Byte 2+: Remaining Length (variable length encoding)
     * - Variable Header:
     *   - Topic Name (2 bytes length + string)
     *   - Packet Identifier (2 bytes, only if QoS > 0)
     * - Payload:
     *   - Application message
     */
    private static byte[] buildPublishPacket(String topic, String message, int messageId, int qos) {
        byte[] topicBytes = topic.getBytes();
        byte[] messageBytes = message.getBytes();
        
        // Calculate remaining length
        int remainingLength = 2 + topicBytes.length;  // Topic length + topic
        if (qos > 0) {
            remainingLength += 2;  // Message ID (only for QoS > 0)
        }
        remainingLength += messageBytes.length;  // Message payload
        
        byte[] packet = new byte[2 + remainingLength];
        int index = 0;
        
        // Fixed Header
        // Control Packet Type: 3 (PUBLISH) = 0011
        // Flags: DUP=0, QoS=01 (for QoS 1), RETAIN=0 => 0011 0010 = 0x32
        byte flags = (byte) ((qos & 0x03) << 1);
        packet[index++] = (byte) (0x30 | flags);  // PUBLISH with specified QoS
        packet[index++] = (byte) remainingLength;
        
        // Variable Header - Topic Name
        packet[index++] = (byte) (topicBytes.length >> 8);    // Length MSB
        packet[index++] = (byte) (topicBytes.length & 0xFF);  // Length LSB
        System.arraycopy(topicBytes, 0, packet, index, topicBytes.length);
        index += topicBytes.length;
        
        // Packet Identifier (only for QoS > 0)
        if (qos > 0) {
            packet[index++] = (byte) (messageId >> 8);    // Message ID MSB
            packet[index++] = (byte) (messageId & 0xFF);  // Message ID LSB
        }
        
        // Payload - Message
        System.arraycopy(messageBytes, 0, packet, index, messageBytes.length);
        
        return packet;
    }
    
    /**
     * Parse PUBACK packet
     * 
     * PUBACK structure:
     * - Byte 1: Control Packet Type (0x40 = PUBACK)
     * - Byte 2: Remaining Length (always 2)
     * - Byte 3-4: Packet Identifier (Message ID)
     */
    private static void parsePuback(byte[] packet, int length) {
        System.out.println("\n--- PUBACK Interpretation ---");
        
        if (length < 4) {
            System.out.println("Invalid PUBACK packet (too short)");
            return;
        }
        
        byte packetType = packet[0];
        System.out.println("Packet Type: 0x" + String.format("%02X", packetType) + 
                         " (expected 0x40 for PUBACK)");
        
        byte remainingLength = packet[1];
        System.out.println("Remaining Length: " + remainingLength + " bytes");
        
        int messageId = ((packet[2] & 0xFF) << 8) | (packet[3] & 0xFF);
        System.out.println("Message ID: " + messageId);
        
        if (packetType == 0x40) {
            System.out.println("\n PUBLISH acknowledged!");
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
