package client;
import messages.Message;
import java.net.*;
import java.io.*;
import java.nio.*;
import java.nio.channels.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;


public class Peer {
    private static final byte[] HANDSHAKE_HEADER = "P2PFILESHARINGPROJ".getBytes(StandardCharsets.US_ASCII);

    private final int myId;
    private String host;
    private int port;
    private int hasFile;
    private final Path peerDir;
    private byte[] bitfield;
    

    // Common.cfg data
    private int numPreferredNeighbors;
    private int unchokingInterval;
    private int optimisticUnchokingInterval;
    private String fileName;
    private long fileSize;
    private int pieceSize;
    private int numPieces;

    // List of all peers that this peer will attempt to connect with (In project example, 1003 will connect with 1002 and 1001)
    private ArrayList<PeerEntry> peersToConnect;
    // List containing all Connection objects for this peer
    private final PeerLogger logger;
    private List<Connection> connections;
    
    public Peer(int myId) throws IOException {
        this.myId = myId;
        this.peerDir = Paths.get("peer_" + myId);
        this.peersToConnect = new ArrayList<>();
        this.connections = Collections.synchronizedList(new ArrayList<>());
        this.logger = new PeerLogger(myId);
    }

    private static class PeerEntry {
        final int id;
        final String host;
        final int port;

        PeerEntry(int id, String host, int port) {
            this.id = id;
            this.host = host;
            this.port = port;
        }

        @Override
        public String toString() { return String.valueOf(id); }
    }

    private int doHandshake(Socket s) throws IOException {
        DataOutputStream dout = new DataOutputStream(s.getOutputStream());
        DataInputStream din = new DataInputStream(s.getInputStream());

        // send handshake to connected peer
        dout.write(HANDSHAKE_HEADER);
        dout.write(new byte[10]);
        dout.writeInt(myId);

        // receive handshake from connected peer
        byte[] peer_header = new byte[18];
        din.readFully(peer_header);
        din.readFully(new byte[10]);
        int peerId = din.readInt();

        // check if the header received matches
        if (!Arrays.equals(peer_header, HANDSHAKE_HEADER)) {
            throw new IOException("Invalid handshake header from connected peer");
        }
        return peerId;
    }

    private void readPeerInfo() {
        /*
         * Helper function for reading in the required information from the PeerInfo.cfg file:
         *   - Peers connected before this peer to populate peersToConnect
         *   - The host name
         *   - The port number
         *   - Whether this peer has the complete file
         */
        try {
            List<String> lines = Files.readAllLines(Paths.get("PeerInfo.cfg"));

            for (String line : lines) {
                line = line.trim();
                // skip empty lines
                if (line.isEmpty()) {
                    continue;
                }

                String[] content = line.split(" ");
                if (Integer.parseInt(content[0]) == this.myId) {
                    // We've reached this peer in the config file, get the host name, port number, and file status
                    this.host = content[1];
                    this.port = Integer.parseInt(content[2]);
                    this.hasFile = Integer.parseInt(content[3]);

                    // We don't need to track peers after this one, break the loop
                    break;
                } else {
                    // The current line contains a peer we will need to connect to. Add to peersToConnect
                    this.peersToConnect.add(new PeerEntry(Integer.parseInt(content[0]), content[1], Integer.parseInt(content[2])));
                }
            }
        } catch(IOException e){
            System.err.println("Error reading the PeerInfo config file: " + e.getMessage());
        }
    }

    private void readCommonConfig() {
        /*
         * Helper function for reading in the required information from the Common.cfg file:
         *   - Number of preferred neighbors
         *   - Unchoking interval
         *   - Optimistic unchoking interval
         *   - File name in which all peers are interested
         *   - File size in bytes
         *   - Piece size in bytes
         */
        try {
            List<String> lines = Files.readAllLines(Paths.get("Common.cfg"));

            for (String line : lines) {
                line = line.trim();
                // skip empty lines
                if (line.isEmpty()) {
                    continue;
                }

                String[] content  = line.split("\\s+", 2);
                // check each property needed, break after each is written
                switch (content[0]) {
                    case "NumberOfPreferredNeighbors":
                        this.numPreferredNeighbors = Integer.parseInt(content[1]);
                        break;
                    case "UnchokingInterval":
                        this.unchokingInterval = Integer.parseInt(content[1]);
                        break;
                    case "OptimisticUnchokingInterval":
                        this.optimisticUnchokingInterval = Integer.parseInt(content[1]);
                        break;
                    case "FileName":
                        this.fileName = content[1];
                        break;
                    case "FileSize":
                        this.fileSize = Long.parseLong(content[1]);
                        break;
                    case "PieceSize":
                        this.pieceSize = Integer.parseInt(content[1]);
                        break;
                }
            }
            // number of pieces, rounding up one to avoid lost data
            numPieces = (int) ((fileSize + pieceSize - 1) / pieceSize);
        } catch (IOException e) {
            System.err.println("Error reading the Common config file: " + e.getMessage());
        }
    }

    private void startListening() {
        // We need a thread to constantly listen for new connections
        Thread t = new Thread(() -> {
            try (ServerSocket listener = new ServerSocket(port)) {
                System.out.println("Listening on port " + port);
                while (true) {
                    Socket s = listener.accept();
                    try {
                        connectPeer(s);
                    } catch (IOException e){
                        System.err.println("Peer connection rejected: " + e.getMessage());
                        s.close();
                    }
                }
            } catch (IOException e) {
                System.err.println("Listener stopped: " + e.getMessage());
            }
        });
        t.start();
    }

    private void connectPeer(Socket s) throws IOException {
        // Send handshake to accept remote peer connection
        int peerId = doHandshake(s);
        logger.connectionReceived(peerId);
        Connection c = new Connection(s, peerId);
        connections.add(c);
        sendBitfield(c);
        c.start();
        System.out.println("Connected peer " + peerId + " on socket " + s.getRemoteSocketAddress());
    }

    private void connectTo(String host, int port, int expectedId) {
        Socket s = null;
        try {
            s = new Socket(host, port);
            int remoteId = doHandshake(s);
            if (remoteId != expectedId) {
                throw new IOException("Expected peer " + expectedId + " but got " + remoteId);
            }
            logger.connectionMade(remoteId);
            Connection c = new Connection(s, remoteId);
            connections.add(c);
            sendBitfield(c);
            c.start();
            System.out.println("Connected to peer " + remoteId + " on socket " + s.getRemoteSocketAddress());
        } catch (IOException e) {
            System.err.println("Could not connect to " + host + " on port " + port + ": " + e.getMessage());
            try { if (s != null) s.close(); } catch (IOException ignored) {}
        }
    }

    private void initBitfield() {
        bitfield = new byte[(numPieces + 7) / 8];
        if (hasFile == 1) {
            for (int i = 0; i < numPieces; i++) {
                bitfield[i / 8] |= (byte) (1 << (7 - (i % 8)));
            }
        }
    }

    private void sendBitfield(Connection c) {
        // lets a peer with no pieces skip the bitfield message
        if (hasFile == 1) {
            c.send(Message.bitfield(bitfield));
        }
    }

    /*
     * A connection thread class.  Connections are spawned from the listening
     * loop and are responsible for dealing with a single P2P connection.
     * Adapted from project Sample Server.java file, will need to change
     * for file transfer instead of message exchange.
     */
    private class Connection extends Thread {
        private Socket connection;
        private DataInputStream in;    //stream read from the socket
        private DataOutputStream out;    //stream write to the socket
        private int peerID;        //The ID of the connected peer
        private byte[] peerBitfield = new byte[bitfield.length]; // all zeros until they tell us
        private boolean isInterested = false;
        private volatile boolean peerInterested = false;

        public Connection(Socket connection, int peerID) throws IOException {
            this.connection = connection;
            this.peerID = peerID;

            //initialize Input and Output streams
            out = new DataOutputStream(connection.getOutputStream());
            out.flush();
            in = new DataInputStream(connection.getInputStream());
        }

        public void run() {
            try {
                while (true) {
                    Message m = Message.readFrom(in);
                    switch (m.getType()) {
                        case Message.bitfield: {
                            peerBitfield = m.getPayload();
                            updateInterest(true);
                            break;
                        }
                        case Message.have: {
                            int idx = m.getPieceIndex();
                            peerBitfield[idx / 8] |= (byte) (1 << (7 - (idx % 8)));
                            logger.receivedHave(peerID, idx);
                            updateInterest(false);
                            break;
                        }
                        case Message.interested:
                            peerInterested = true;
                            logger.receivedInterested(peerID);
                            break;
                        case Message.not_interested:
                            peerInterested = false;
                            logger.receivedNotInterested(peerID);
                            break;
                        default:
                            System.out.println("Unhandled " + m + " from peer " + peerID); // TODO: choke/unchoke/request/piece next
                    }
                }
            } catch (EOFException e) {
                System.out.println("Peer " + peerID + " disconnected");
            } catch (IOException e) {
                System.err.println("Error reading from peer " + peerID + ": " + e.getMessage());
            } finally {
                //Close connections
                try {
                    in.close();
                    out.close();
                    connection.close();
                } catch (IOException ioException) {
                    System.out.println("Disconnect with Peer " + peerID);
                }
            }
        }

        public void send(Message m) {
            try {
                m.writeTo(out);
            } catch (IOException e) {
                System.err.println("Send to peer " + peerID + " failed: " + e.getMessage());
            }
        }

        private void updateInterest(boolean force) {
            boolean want = hasInterestingPieces(peerBitfield);
            if (force || want != isInterested) {
                isInterested = want;
                send(want ? Message.interested() : Message.notInterested());
            }
        }
    }

    private synchronized boolean hasInterestingPieces(byte[] theirs) {
        for (int i = 0; i < bitfield.length && i < theirs.length; i++) {
            if ((theirs[i] & ~bitfield[i]) != 0) return true;
        }
        return false;
    }

    public static void main(String[] args) throws IOException {
        int id = Integer.parseInt(args[0]);
        Peer p = new Peer(id);
        p.readPeerInfo();
        p.readCommonConfig();
        p.initBitfield();
        p.startListening();
        for (PeerEntry e : p.peersToConnect) {
            p.connectTo(e.host, e.port, e.id);
        }
    }
}