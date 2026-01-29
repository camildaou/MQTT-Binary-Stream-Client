import java.io.*;
import java.net.*;

/**
 * Ex 6.4 (Advanced): MQTT Binary Stream Client - Asynchronous message handling
 * 
 * This client demonstrates handling asynchronous messages via the same MQTT connection.
 * It executes the following sequence:
 * 1. Connect
 * 2. Receive Connack
 * 3. Subscribe
 * 4. Receive Suback
 * 5. Publish #1, #2, #3, #4, #5
 * 6. Receive messages asynchronously
 * 
 * Uses QoS 1 for both publish and subscribe.
 * 
 * Compile: javac Ex6_4_AsyncClient.java
 * Run: java Ex6_4_AsyncClient
 */
public class Ex6_4_AsyncClient {
    
    private static final String BROKER_HOST = "localhost";
    private static final int BROKER_PORT = 1883;
    private static final String CLIENT_ID = "Camil_AsyncClient";
    private static final String TOPIC = "test/async";
    
    public static void main(String[] args) {
        Socket socket = null;
        
        try {
            // 1. Connect to the MQTT Broker via Socket
            System.out.println("=== Step 1: Connecting to MQTT Broker ===");
            System.out.println("Broker: " + BROKER_HOST + ":" + BROKER_PORT);
            socket = new Socket(BROKER_HOST, BROKER_PORT);
            System.out.println("TCP connection established!\n");
            
            OutputStream out = socket.getOutputStream();
            InputStream in = socket.getInputStream();
            
            // 2. Send CONNECT packet
            System.out.println("=== Step 2: Sending CONNECT ===");
            byte[] connectPacket = buildConnectPacket(CLIENT_ID);
            printPacket("CONNECT", connectPacket);
            out.write(connectPacket);
            out.flush();
            
            // 3. Receive CONNACK
            System.out.println("=== Step 3: Receiving CONNACK ===");
            byte[] response = readPacket(in);
            printPacket("CONNACK", response);
            
            if (response.length < 4 || response[3] != 0) {
                System.out.println("Connection failed!");
                return;
            }
            System.out.println("Connected successfully!\n");
            
            // 4. Send SUBSCRIBE
            System.out.println("=== Step 4: Sending SUBSCRIBE ===");
            System.out.println("Topic: " + TOPIC + " (QoS 1)");
            int subscribeMessageId = 100;
            byte[] subscribePacket = buildSubscribePacket(TOPIC, subscribeMessageId, 1);
            printPacket("SUBSCRIBE", subscribePacket);
            out.write(subscribePacket);
            out.flush();
            
            // 5. Receive SUBACK
            System.out.println("=== Step 5: Receiving SUBACK ===");
            response = readPacket(in);
            printPacket("SUBACK", response);
            
            if (response.length < 5 || response[4] == (byte) 0x80) {
                System.out.println("Subscription failed!");
                return;
            }
            System.out.println("Subscription acknowledged!\n");
            
            // 6. Send 5 PUBLISH messages
            System.out.println("=== Step 6: Sending 5 PUBLISH messages ===");
            for (int i = 1; i <= 5; i++) {
                String message = "Message #" + i + " from Binary Client";
                int messageId = i;
                
                byte[] publishPacket = buildPublishPacket(TOPIC, message, messageId, 1);
                System.out.println("\n--- Publishing message #" + i + " ---");
                System.out.println("Topic: " + TOPIC);
                System.out.println("Message: " + message);
                System.out.println("Message ID: " + messageId);
                printPacket("PUBLISH", publishPacket);
                
                out.write(publishPacket);
                out.flush();
                
                // Small delay to avoid overwhelming the broker
                Thread.sleep(100);
            }
            
            System.out.println("\n=== Step 7: Handling asynchronous responses ===");
            System.out.println("Waiting for PUBACK messages and incoming PUBLISH messages...\n");
            
            // Set a timeout to prevent infinite waiting
            socket.setSoTimeout(5000);  // 5 second timeout
            
            int messagesReceived = 0;
            int pubacksReceived = 0;
            int expectedResponses = 10;  // 5 PUBACKs + 5 incoming PUBLISHes
            
            while (messagesReceived < expectedResponses) {
                try {
                    response = readPacket(in);
                    
                    if (response.length > 0) {
                        byte packetType = (byte) (response[0] & 0xF0);
                        
                        // Check for PUBACK (0x40)
                        if (response[0] == 0x40) {
                            int ackMessageId = ((response[2] & 0xFF) << 8) | (response[3] & 0xFF);
                            System.out.println("PUBACK received for Message ID: " + ackMessageId);
                            printPacket("PUBACK", response);
                            pubacksReceived++;
                            messagesReceived++;
                        }
                        // Check for PUBLISH (0x3x)
                        else if (packetType == 0x30) {
                            System.out.println("\n Incoming PUBLISH message:");
                            printPacket("PUBLISH", response);
                            parsePublish(response);
                            messagesReceived++;
                            
                            // Extract QoS and message ID to send PUBACK if needed
                            byte header = response[0];
                            int qos = (header >> 1) & 0x03;
                            
                            if (qos == 1) {
                                // Need to send PUBACK
                                // Extract message ID from the incoming PUBLISH
                                int index = 2;  // Skip header and remaining length
                                int topicLength = ((response[index] & 0xFF) << 8) | (response[index + 1] & 0xFF);
                                index += 2 + topicLength;
                                int incomingMessageId = ((response[index] & 0xFF) << 8) | (response[index + 1] & 0xFF);
                                
                                byte[] pubackPacket = buildPubackPacket(incomingMessageId);
                                System.out.println("  Sending PUBACK for Message ID: " + incomingMessageId);
                                out.write(pubackPacket);
                                out.flush();
                            }
                        }
                        else {
                            System.out.println(" Unknown packet type: 0x" + String.format("%02X", response[0]));
                            printPacket("UNKNOWN", response);
                            messagesReceived++;
                        }
                    }
                } catch (SocketTimeoutException e) {
                    System.out.println("\n Timeout reached.");
                    System.out.println("Received " + pubacksReceived + " PUBACKs and " + 
                                     (messagesReceived - pubacksReceived) + " other messages.");
                    break;
                }
            }
            
            System.out.println("\n=== Summary ===");
            System.out.println("Total messages received: " + messagesReceived);
            System.out.println("PUBACKs received: " + pubacksReceived);
            System.out.println("Other messages: " + (messagesReceived - pubacksReceived));
            
        } catch (Exception e) {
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
     * Read a complete MQTT packet from the input stream
     */
    private static byte[] readPacket(InputStream in) throws IOException {
        // Read first byte (packet type)
        int firstByte = in.read();
        if (firstByte == -1) {
            return new byte[0];
        }
        
        // Read remaining length (simplified - assumes < 128 bytes)
        int remainingLength = in.read();
        if (remainingLength == -1) {
            return new byte[0];
        }
        
        // Read the rest of the packet
        byte[] packet = new byte[2 + remainingLength];
        packet[0] = (byte) firstByte;
        packet[1] = (byte) remainingLength;
        
        int totalRead = 0;
        while (totalRead < remainingLength) {
            int bytesRead = in.read(packet, 2 + totalRead, remainingLength - totalRead);
            if (bytesRead == -1) {
                break;
            }
            totalRead += bytesRead;
        }
        
        return packet;
    }
    
    /**
     * Build MQTT CONNECT packet
     */
    private static byte[] buildConnectPacket(String clientId) {
        int remainingLength = 10 + 2 + clientId.length();
        byte[] packet = new byte[2 + remainingLength];
        int index = 0;
        
        packet[index++] = (byte) 0x10;  // CONNECT
        packet[index++] = (byte) remainingLength;
        
        // Protocol Name "MQTT"
        packet[index++] = 0x00;
        packet[index++] = 0x04;
        packet[index++] = 'M';
        packet[index++] = 'Q';
        packet[index++] = 'T';
        packet[index++] = 'T';
        
        packet[index++] = 0x04;  // Protocol Level
        packet[index++] = 0x02;  // Connect Flags (Clean Session)
        packet[index++] = 0x00;  // Keep Alive MSB
        packet[index++] = 0x3C;  // Keep Alive LSB (60 seconds)
        
        // Client ID
        byte[] clientIdBytes = clientId.getBytes();
        packet[index++] = (byte) (clientIdBytes.length >> 8);
        packet[index++] = (byte) (clientIdBytes.length & 0xFF);
        System.arraycopy(clientIdBytes, 0, packet, index, clientIdBytes.length);
        
        return packet;
    }
    
    /**
     * Build MQTT SUBSCRIBE packet
     */
    private static byte[] buildSubscribePacket(String topic, int messageId, int qos) {
        byte[] topicBytes = topic.getBytes();
        int remainingLength = 2 + 2 + topicBytes.length + 1;
        
        byte[] packet = new byte[2 + remainingLength];
        int index = 0;
        
        packet[index++] = (byte) 0x82;  // SUBSCRIBE
        packet[index++] = (byte) remainingLength;
        
        // Message ID
        packet[index++] = (byte) (messageId >> 8);
        packet[index++] = (byte) (messageId & 0xFF);
        
        // Topic
        packet[index++] = (byte) (topicBytes.length >> 8);
        packet[index++] = (byte) (topicBytes.length & 0xFF);
        System.arraycopy(topicBytes, 0, packet, index, topicBytes.length);
        index += topicBytes.length;
        
        // QoS
        packet[index++] = (byte) qos;
        
        return packet;
    }
    
    /**
     * Build MQTT PUBLISH packet
     */
    private static byte[] buildPublishPacket(String topic, String message, int messageId, int qos) {
        byte[] topicBytes = topic.getBytes();
        byte[] messageBytes = message.getBytes();
        
        int remainingLength = 2 + topicBytes.length + 2 + messageBytes.length;
        
        byte[] packet = new byte[2 + remainingLength];
        int index = 0;
        
        // Fixed Header (QoS 1: 0x32)
        byte flags = (byte) ((qos & 0x03) << 1);
        packet[index++] = (byte) (0x30 | flags);
        packet[index++] = (byte) remainingLength;
        
        // Topic
        packet[index++] = (byte) (topicBytes.length >> 8);
        packet[index++] = (byte) (topicBytes.length & 0xFF);
        System.arraycopy(topicBytes, 0, packet, index, topicBytes.length);
        index += topicBytes.length;
        
        // Message ID
        packet[index++] = (byte) (messageId >> 8);
        packet[index++] = (byte) (messageId & 0xFF);
        
        // Payload
        System.arraycopy(messageBytes, 0, packet, index, messageBytes.length);
        
        return packet;
    }
    
    /**
     * Build MQTT PUBACK packet
     */
    private static byte[] buildPubackPacket(int messageId) {
        byte[] packet = new byte[4];
        packet[0] = 0x40;  // PUBACK
        packet[1] = 0x02;  // Remaining Length
        packet[2] = (byte) (messageId >> 8);
        packet[3] = (byte) (messageId & 0xFF);
        return packet;
    }
    
    /**
     * Parse PUBLISH packet
     */
    private static void parsePublish(byte[] packet) {
        try {
            int index = 0;
            byte header = packet[index++];
            
            int qos = (header >> 1) & 0x03;
            boolean dup = (header & 0x08) != 0;
            boolean retain = (header & 0x01) != 0;
            
            // Skip remaining length
            index++;
            
            // Topic
            int topicLength = ((packet[index++] & 0xFF) << 8) | (packet[index++] & 0xFF);
            String topic = new String(packet, index, topicLength);
            index += topicLength;
            
            // Message ID (if QoS > 0)
            int messageId = -1;
            if (qos > 0) {
                messageId = ((packet[index++] & 0xFF) << 8) | (packet[index++] & 0xFF);
            }
            
            // Payload
            int payloadLength = packet.length - index;
            String message = new String(packet, index, payloadLength);
            
            System.out.println("Topic: " + topic);
            System.out.println("Message: " + message);
            System.out.println("QoS: " + qos + ", DUP: " + dup + ", RETAIN: " + retain);
            if (messageId != -1) {
                System.out.println("  Message ID: " + messageId);
            }
        } catch (Exception e) {
            System.out.println("Error parsing PUBLISH: " + e.getMessage());
        }
    }
    
    /**
     * Print packet bytes
     */
    private static void printPacket(String label, byte[] packet) {
        System.out.print(label + " [" + packet.length + " bytes]: ");
        for (int i = 0; i < packet.length; i++) {
            System.out.print(String.format("%02X ", packet[i]));
        }
        System.out.println();
    }
}
