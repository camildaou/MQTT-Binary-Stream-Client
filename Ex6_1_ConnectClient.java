import java.io.*;
import java.net.*;

/**
 * Ex 6.1: MQTT Binary Stream Client - CONNECT and CONNACK
 * 
 * This client connects to an MQTT Broker using raw TCP sockets
 * and sends a CONNECT packet, then receives and displays the CONNACK response.
 * 
 * Compile: javac Ex6_1_ConnectClient.java
 * Run: java Ex6_1_ConnectClient
 */
public class Ex6_1_ConnectClient {
    
    private static final String BROKER_HOST = "localhost";
    private static final int BROKER_PORT = 1883;
    private static final String CLIENT_ID = "Camil_BinaryClient";
    
    public static void main(String[] args) {
        Socket socket = null;
        
        try {
            // 1. Connect to the MQTT Broker via Socket
            System.out.println("Connecting to MQTT Broker at " + BROKER_HOST + ":" + BROKER_PORT);
            socket = new Socket(BROKER_HOST, BROKER_PORT);
            System.out.println("TCP connection established!");
            
            // 2. Get input and output streams
            OutputStream out = socket.getOutputStream();
            InputStream in = socket.getInputStream();
            
            // 3. Build CONNECT packet
            byte[] connectPacket = buildConnectPacket(CLIENT_ID);
            
            System.out.println("\n--- Sending CONNECT packet ---");
            printPacket(connectPacket);
            
            // 4. Send CONNECT packet
            out.write(connectPacket);
            out.flush();
            System.out.println("CONNECT packet sent!");
            
            // 5. Read CONNACK response
            System.out.println("\n--- Waiting for CONNACK response ---");
            byte[] connackPacket = new byte[256];
            int bytesRead = in.read(connackPacket);
            
            if (bytesRead > 0) {
                System.out.println("Received " + bytesRead + " bytes:");
                printPacket(connackPacket, bytesRead);
                
                // Parse CONNACK
                parseConnack(connackPacket, bytesRead);
            } else {
                System.out.println("No response received!");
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
     * 
     * CONNECT packet structure (MQTT 3.1.1):
     * - Fixed Header: 
     *   - Byte 1: Control Packet Type (0x10 = CONNECT)
     *   - Byte 2: Remaining Length
     * - Variable Header:
     *   - Protocol Name: "MQTT" (6 bytes: length MSB, LSB, M, Q, T, T)
     *   - Protocol Level: 4 (for MQTT 3.1.1)
     *   - Connect Flags: 0x02 (Clean Session = true)
     *   - Keep Alive: 60 seconds (MSB, LSB)
     * - Payload:
     *   - Client ID (length + string)
     */
    private static byte[] buildConnectPacket(String clientId) {
        // Calculate packet size
        int remainingLength = 10 + 2 + clientId.length();
        
        byte[] packet = new byte[2 + remainingLength];
        int index = 0;
        
        // Fixed Header
        packet[index++] = (byte) 0x10;  // CONNECT packet type
        packet[index++] = (byte) remainingLength;  // Remaining length
        
        // Variable Header
        // Protocol Name: "MQTT"
        packet[index++] = 0x00;  // Length MSB
        packet[index++] = 0x04;  // Length LSB (4 bytes)
        packet[index++] = 'M';
        packet[index++] = 'Q';
        packet[index++] = 'T';
        packet[index++] = 'T';
        
        // Protocol Level: 4 (MQTT 3.1.1)
        packet[index++] = 0x04;
        
        // Connect Flags: 0x02 (Clean Session = true, all other flags = 0)
        packet[index++] = 0x02;
        
        // Keep Alive: 60 seconds
        packet[index++] = 0x00;  // MSB
        packet[index++] = 0x3C;  // LSB (60)
        
        // Payload - Client ID
        byte[] clientIdBytes = clientId.getBytes();
        packet[index++] = (byte) (clientIdBytes.length >> 8);    // Length MSB
        packet[index++] = (byte) (clientIdBytes.length & 0xFF);  // Length LSB
        System.arraycopy(clientIdBytes, 0, packet, index, clientIdBytes.length);
        
        return packet;
    }
    
    /**
     * Parse CONNACK packet
     * 
     * CONNACK structure:
     * - Byte 1: Control Packet Type (0x20 = CONNACK)
     * - Byte 2: Remaining Length (always 2)
     * - Byte 3: Connect Acknowledge Flags (bit 0 = Session Present)
     * - Byte 4: Connect Return Code
     */
    private static void parseConnack(byte[] packet, int length) {
        System.out.println("\n--- CONNACK Interpretation ---");
        
        if (length < 4) {
            System.out.println("Invalid CONNACK packet (too short)");
            return;
        }
        
        byte packetType = packet[0];
        System.out.println("Packet Type: 0x" + String.format("%02X", packetType) + 
                         " (expected 0x20 for CONNACK)");
        
        byte remainingLength = packet[1];
        System.out.println("Remaining Length: " + remainingLength + " bytes");
        
        byte acknowledgeFlags = packet[2];
        boolean sessionPresent = (acknowledgeFlags & 0x01) != 0;
        System.out.println("Session Present: " + sessionPresent);
        
        byte returnCode = packet[3];
        System.out.println("Return Code: " + returnCode + " (" + getReturnCodeDescription(returnCode) + ")");
        
        if (returnCode == 0) {
            System.out.println("\n Connection accepted!");
        } else {
            System.out.println("\n Connection refused!");
        }
    }
    
    /**
     * Get description for CONNACK return codes
     */
    private static String getReturnCodeDescription(byte code) {
        switch (code) {
            case 0: return "Connection Accepted";
            case 1: return "Connection Refused: unacceptable protocol version";
            case 2: return "Connection Refused: identifier rejected";
            case 3: return "Connection Refused: server unavailable";
            case 4: return "Connection Refused: bad username or password";
            case 5: return "Connection Refused: not authorized";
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
        
        // Also print as decimal
        System.out.print("Decimal:   ");
        for (int i = 0; i < length; i++) {
            System.out.print(String.format("%3d ", packet[i] & 0xFF));
            if ((i + 1) % 16 == 0 && i < length - 1) {
                System.out.print("\n           ");
            }
        }
        System.out.println();
    }
}
