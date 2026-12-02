package client;
import messages.Message;
import java.net.*;
import java.io.*;
import java.nio.*;
import java.nio.channels.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;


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

    // Choke/unchoke state handling
    private final Object chokeLock = new Object();
    private final Set<Connection> preferredNeighbors = new HashSet<>();
    private Connection optimisticNeighbor = null;
    private final Random random = new Random();
    private ScheduledExecutorService scheduleService;

    // Piece state
    private final Object pieceLock = new Object();
    private final Set<Integer> requested = new HashSet<>();
    private int piecesOwned = 0;
    private boolean completionLogged = false;
    private FileManager fm;

    // Termination state
    private int totalPeers = 0;
    private final Set<Integer> completePeers = new HashSet<>();   // have the whole file using peerID
    private volatile boolean shuttingDown;
    private ServerSocket listenSocket;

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
                if (!line.trim().isEmpty()) {
                    totalPeers++;
                }
            }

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
                listenSocket = listener;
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

    private void initFileManager() throws IOException {
        fm = new FileManager(peerDir, fileName, fileSize, pieceSize, hasFile == 1);
    }

    private static boolean getBit(byte[] bits, int i) {
        return (bits[i / 8] & (0x80 >>> (i % 8))) != 0;
    }

    private static void setBit(byte[] bits, int i) {
        bits[i / 8] |= (byte) (0x80 >>> (i % 8));
    }

    private void initBitfield() {
        bitfield = new byte[(numPieces + 7) / 8];
        if (hasFile == 1) {
            for (int i = 0; i < numPieces; i++) {
                setBit(bitfield, i);
            }
        }
    }

    private void sendBitfield(Connection c) {
        // lets a peer with no pieces skip the bitfield message
        if (hasFile == 1) {
            c.send(Message.bitfield(bitfield));
        }
    }

    private void checkPieceIndex(int idx) throws IOException {
        if (idx < 0 || idx >= numPieces) {
            throw new IOException("Piece index out of range: " + idx);
        }
    }

    private void pieceReceived(int idx, int fromID) {
        int owned;
        boolean justCompleted = false;
        synchronized (pieceLock) {
            if (getBit(bitfield, idx)) {
                // someone else got to them first
                return;
            }
            setBit(bitfield, idx);
            piecesOwned++;
            requested.remove(idx);
            owned = piecesOwned;
            if (owned == numPieces && !completionLogged) {
                completionLogged = true;
                justCompleted = true;
                hasFile = 1;
            }
        }

        logger.pieceDownloaded(fromID, idx, owned);

        // tell every neighbor and recheck interest
        List<Connection> all = new ArrayList<>(connections);
        for (Connection c : all) {
            c.send(Message.have(idx));
        }
        for (Connection c : all) {
            c.updateInterest(false);
        }

        if (justCompleted) {
            logger.downloadComplete();
            checkShutdown();
        }

    }

    // may need to move this into thread-safe bitfield class for reads
    private boolean hasCompleteFile() {
        for (int i = 0; i < numPieces; i++) {
            if ((bitfield[i / 8] & (1 << (7 - (i % 8)))) == 0)
                return false;
        }
        return true;
    }

    private void checkComplete(Connection c) {
        boolean complete;
        synchronized (c.interestLock) {
            complete = hasAllPieces(c.peerBitfield);
        }
        if (complete) {
            synchronized (completePeers) {
                completePeers.add(c.peerID);
            }
            checkShutdown();
        }
    }

    private boolean hasAllPieces(byte[] bits) {
        for (int i = 0; i < numPieces; i++) {
            if (!getBit(bits, i)) return false;
        }
        return true;
    }


    private synchronized void checkShutdown() {
        synchronized (completePeers) {
            if (shuttingDown || hasFile != 1 || completePeers.size() < totalPeers - 1) return;
            shuttingDown = true;
        }
        new Thread(this::shutdown).start();
    }

    private void shutdown() {
        if (scheduleService != null) scheduleService.shutdownNow();
        if (listenSocket != null) {
            try {
                listenSocket.close();
            } catch (IOException e) {
                System.err.println("Could not close listener: " + e.getMessage());
            }
        }

        // give every neighbor up to 3 seconds in total to read our last messages
        long end = System.currentTimeMillis() + 3000;

        List<Connection> all;
        synchronized (connections) { all = new ArrayList<>(connections); }
        for (Connection c : all) c.closeGracefully();
        for (Connection c : all) {
            try { c.join(Math.max(1, end - System.currentTimeMillis())); } catch (InterruptedException ignored) {}
        }
         try {
            fm.close();
        } catch (IOException e) {
            System.err.println("Could not close file: " + e.getMessage());
        }
        System.exit(0);
    }

    private void setUnchoked(Connection c, boolean unchoke) {
        if (unchoke && !c.unchokedByMe) {
            c.unchokedByMe = true;
            c.send(Message.unchoke());
        } else if (!unchoke && c.unchokedByMe) {
            c.unchokedByMe = false;
            c.send(Message.choke());
        }
    }

    /*
     * unchoke chosen interested neighbors + optimistic neighbor
     * choke everyone else
     * ideally ran every (UnchokingInterval) seconds
     */
    private void selectPreferredNeighbors() {
        synchronized (chokeLock) {
            // snapshot for sorting
            List<Connection> all = new ArrayList<>(connections);

            // bytes each neighbor sent during last interval, reset after read
            Map<Connection, Long> rate = new HashMap<>();
            for (Connection c : all) {
                rate.put(c, c.bytesDownloaded.getAndSet(0));
            }
            // only consider neighbors that are interested
            List<Connection> candidates = new ArrayList<>();
            for (Connection c : all) {
                if (c.peerInterested) candidates.add(c);
            }

            // shuffling candidates, skipped by peer with complete file
            Collections.shuffle(candidates, random);
            if (!hasCompleteFile()) {
                // highest rate first
                candidates.sort((a,b) -> Long.compare(rate.get(b), rate.get(a)));
            }

            List<Connection> chosen = candidates.subList(0, Math.min(numPreferredNeighbors, candidates.size()));
            preferredNeighbors.clear();
            preferredNeighbors.addAll(chosen);

            // unchoke preferred neighbors (plus optimistic) and choke everyone else
            for (Connection c : all) {
                setUnchoked(c, preferredNeighbors.contains(c) || c == optimisticNeighbor);
            }

            List<Integer> ids = new ArrayList<>();
            for (Connection c : chosen) {
                ids.add(c.peerID);
            }
            logger.preferredNeighborsChanged(ids);

        }
    }

    /*
     * pick randomly neighbors choked and interested, unchoke
     * choke previous optimistic neighbor (unless preferred neighbor)
     * ideally ran every (OptimisticUnchokingInterval) seconds
     */
    private void selectOptimisticNeighbor() {
        synchronized (chokeLock) {
            List<Connection> candidates = new ArrayList<>();
            for (Connection c : new ArrayList<>(connections)) {
                if (c.peerInterested && !c.unchokedByMe) {
                    candidates.add(c);
                }
            }
            if (candidates.isEmpty()) {
                return;
            }

            Connection prev = optimisticNeighbor;
            optimisticNeighbor = candidates.get(random.nextInt(candidates.size()));
            setUnchoked(optimisticNeighbor, true);
            logger.optimisticNeighborChanged(optimisticNeighbor.peerID);

            if (prev != null && !preferredNeighbors.contains(prev)) {
                setUnchoked(prev, false);
            }
        }
    }

    // if a scheduled job throws an exception, scheduler cancels all future runs of that job
    // helper function to print exception and let next run continue
    private void safeRun(Runnable r) {
        try {
            r.run();
        } catch (Throwable t) {
            // just print whatever
            t.printStackTrace();
        }
    }

    private void startChokeTimers() {

        // need two worker threads, one for preferred neighbors and one for optimistic neighbors
        scheduleService = Executors.newScheduledThreadPool(2, r-> {
           Thread t = new Thread(r);
           // daemon threads don't keep program running if it tries to exit
           t.setDaemon(true);
           return t;
        });

        scheduleService.scheduleAtFixedRate(
                () -> safeRun(this::selectPreferredNeighbors),
                unchokingInterval,
                unchokingInterval,
                TimeUnit.SECONDS
        );

        scheduleService.scheduleAtFixedRate(
                () -> safeRun(this::selectOptimisticNeighbor),
                optimisticUnchokingInterval,
                optimisticUnchokingInterval,
                TimeUnit.SECONDS
        );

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
        private final Object interestLock = new Object();
        private volatile boolean isInterested = false;
        private volatile boolean peerInterested = false;

        // states for per-neighbor
        private volatile boolean unchokedByMe = false;
        private volatile boolean unchokedByThem = false;
        // only used for selecting preferred neighbors right now
        private final AtomicLong bytesDownloaded = new AtomicLong(); //atomic var for thread safety

        // piece asked neighbor for (-1 means none)
        private int pendingPiece = -1;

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
                    int len = m.getPayload().length;
                    switch (m.getType()) {
                        case Message.bitfield: {
                            byte[] bits = m.getPayload();
                            if (bits.length != bitfield.length) {
                                throw new IOException("Bad bitfield length " + bits.length + " from peer " + peerID);
                            }
                            synchronized (interestLock) {
                                peerBitfield = bits;
                            }
                            checkComplete(this);
                            updateInterest(true);
                            break;
                        }
                        case Message.have: {
                            if (len != 4) {
                                throw new IOException("Bad have payload from peer " + peerID);
                            }
                            int idx = m.getPieceIndex();
                            checkPieceIndex(idx);
                            synchronized (interestLock) {
                                if (!getBit(peerBitfield, idx)) {
                                    setBit(peerBitfield, idx);
                                }
                            }
                            checkComplete(this);
                            logger.receivedHave(peerID, idx);
                            updateInterest(false);
                            sendRequestIfPossible();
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
                        case Message.choke:
                            unchokedByThem = false;
                            logger.unchokedBy(peerID);
                            releasePending();
                            break;
                        case Message.unchoke:
                            unchokedByThem = true;
                            logger.unchokedBy(peerID);
                            sendRequestIfPossible();
                            break;
                        case Message.request:
                            if (len != 4) {
                                throw new IOException("Bad request payload from peer " + peerID);
                            }
                            handleRequest(m);
                            break;
                        case Message.piece:
                            if (len < 4) {
                                throw new IOException("Bad piece payload from peer " + peerID);
                            }
                            handlePiece(m);
                            break;
                        default:
                            throw new IOException("Unknown message type " + m.getType() + " from peer " + peerID);
                    }
                }
            } catch (EOFException e) {
                System.out.println("Peer " + peerID + " disconnected");
            } catch (IOException e) {
                System.err.println("Error reading from peer " + peerID + ": " + e.getMessage());
            } catch (RuntimeException e) {
                System.err.println("Bug while handling peer " + peerID + ":");
                e.printStackTrace();
            }
            finally {
                releasePending();
                connections.remove(this);
                synchronized (chokeLock) {
                    preferredNeighbors.remove(this);
                    if (optimisticNeighbor == this) {
                        optimisticNeighbor = null;
                    }
                }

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

        private final Object sendLock = new Object();
        private volatile boolean closed;

        public void send(Message m) {
            synchronized (sendLock) {
                if (closed) return;
                try {
                    m.writeTo(out);
                } catch (IOException e) {
                    System.err.println("Send to peer " + peerID + " failed: " + e.getMessage());
                }
            }
        }

        public void closeGracefully() {
            synchronized (sendLock) {
                if (closed) return;
                closed = true;
                try {
                    out.flush();
                    connection.close();
                } catch (IOException e) {
                    System.err.println("Could not close connection to peer " + peerID + ": " + e.getMessage());
                }
            }
        }

        private void updateInterest(boolean force) {
            boolean want = hasInterestingPieces(peerBitfield);
            if (force || want != isInterested) {
                isInterested = want;
                send(want ? Message.interested() : Message.notInterested());
            }
        }

        // pick random unclaimed piece they have and I don't
        private int choosePieceToRequest() {
            byte[] theirs = peerBitfield;
            synchronized (pieceLock) {
                List<Integer> options = new ArrayList<>();
                for (int i = 0; i < numPieces; i++) {
                    if (getBit(theirs, i) && !getBit(bitfield, i) && !requested.contains(i)) {
                        options.add(i);
                    }
                }
                if (options.isEmpty()) {
                    // return -1 if no piece available
                    return -1;
                }
                int pick = options.get(random.nextInt(options.size()));
                requested.add(pick);
                return pick;
            }
        }

        // one request outstanding at a time, next request only after piece fully arrived
        private void sendRequestIfPossible() {
            // unchoked by neighbor?
            if (!unchokedByThem || pendingPiece != -1) {
                return;
            }
            int idx = choosePieceToRequest();
            if (idx == -1) {
                return;
            }
            pendingPiece = idx;
            send(Message.request(idx));
        }

        // disregard my request and mark piece as request-able
        private void releasePending() {
            if (pendingPiece != -1) {
                synchronized (pieceLock) {
                    requested.remove(pendingPiece);
                }
                pendingPiece = -1;
            }
        }

        private void handleRequest(Message m) throws IOException {
            int idx = m.getPieceIndex();
            checkPieceIndex(idx);
            if (!unchokedByMe) {
                // request was already in flight when choked
                return;
            }
            boolean doIHave;
            synchronized (pieceLock) {
                doIHave = getBit(bitfield, idx);
            }
            if (!doIHave) {
                return;
            }
            send(Message.piece(idx, fm.readPiece(idx)));
        }

        private void handlePiece(Message m) throws IOException  {
            int idx = m.getPieceIndex();
            checkPieceIndex(idx);
            byte[] data = m.getPieceData();
            if (data.length != fm.pieceLength(idx)) {
                throw new IOException("Piece " + idx + " from peer " + peerID + " has incorrect length " + data.length);
            }
            // adds to preferred neighbor ranking
            bytesDownloaded.addAndGet(data.length);
            if (pendingPiece == idx) {
                pendingPiece = -1;
            }

            boolean dupeCheck;
            synchronized (pieceLock) {
                dupeCheck = getBit(bitfield, idx);
            }
            if (!dupeCheck) {
                fm.writePiece(idx, data);
                pieceReceived(idx, peerID);
            }
            sendRequestIfPossible();
        }
    }

    private synchronized boolean hasInterestingPieces(byte[] theirs) {
        synchronized (pieceLock) {
            for (int i = 0; i < bitfield.length && i < theirs.length; i++) {
                if ((theirs[i] & ~bitfield[i]) != 0) return true;
            }
        }

        return false;
    }

    public static void main(String[] args) throws IOException {
        int id = Integer.parseInt(args[0]);
        Peer p = new Peer(id);
        p.readPeerInfo();
        p.readCommonConfig();
        p.initBitfield();
        p.initFileManager();
        p.startListening();
        for (PeerEntry e : p.peersToConnect) {
            p.connectTo(e.host, e.port, e.id);
        }
        p.startChokeTimers();
    }
}