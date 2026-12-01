package client;
import java.io.*;
import java.nio.*;
import java.nio.channels.*;
import java.nio.file.*;

public class FileManager implements Closeable {
    private final FileChannel channel;
    private final long fileSize;
    private final int pieceSize;

    public FileManager(Path peerDir, String fileName, long fileSize, int pieceSize, boolean hasFile) throws IOException {
        this.fileSize = fileSize;
        this.pieceSize = pieceSize;
        Files.createDirectories(peerDir);
        Path path = peerDir.resolve(fileName);

        if (hasFile) {
            // file is already there
            if (!Files.isRegularFile(path) || Files.size(path) != fileSize) {
                throw new IOException(path + " is missing or is not " + fileSize + " bytes");
            }
            channel = FileChannel.open(path, StandardOpenOption.READ);
        } else {
            try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "rw")) {
                raf.setLength(fileSize);
            }
            channel = FileChannel.open(path, StandardOpenOption.READ, StandardOpenOption.WRITE);
        }
    }

    // if pieceSize doesn't evenly divide fileSize, last piece will be smaller
    public int pieceLength(int index) {
        return (int) Math.min(pieceSize, fileSize - (int) index * pieceSize);
    }

    public byte[] readPiece(int index) throws IOException {
        ByteBuffer buf = ByteBuffer.allocate(pieceLength(index));   // allocate only space needed for piece
        int offset = index * pieceSize;
        while (buf.hasRemaining()) {
            channel.read(buf, offset + buf.position());
        }
        return buf.array();
    }

    public void writePiece(int index, byte[] data) throws IOException {
        ByteBuffer buf = ByteBuffer.wrap(data);
        int offset = index * pieceSize;
        while (buf.hasRemaining()) { // same for writes
            channel.write(buf, offset + buf.position());
        }
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}