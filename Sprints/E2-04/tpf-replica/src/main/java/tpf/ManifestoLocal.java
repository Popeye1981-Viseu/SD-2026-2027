package tpf;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Base64;
import java.util.UUID;

/**
 * Manifesto guardado pela réplica (E2-04).
 *
 *   manifesto.bin   o texto cifrado (dados do MANIFESTO)
 *   manifesto.hdr   versao;chunkId;versaoChave;salt;nonce
 *
 * Só aceita versões superiores. A escrita é atómica (temporário + ATOMIC_MOVE),
 * primeiro o .bin e só depois o .hdr — um .bin novo com um .hdr velho nunca é
 * servido, porque o .hdr é o que declara a versão.
 * A réplica nunca decifra o manifesto: guarda bytes e metadados públicos.
 */
public final class ManifestoLocal {

    public static final String FICHEIRO_BIN = "manifesto.bin";
    public static final String FICHEIRO_HDR = "manifesto.hdr";

    private final Path pasta;
    private final Path bin;
    private final Path hdr;
    private long versao;

    private ManifestoLocal(Path pasta) {
        this.pasta = pasta;
        this.bin = pasta.resolve(FICHEIRO_BIN);
        this.hdr = pasta.resolve(FICHEIRO_HDR);
    }

    public static ManifestoLocal carregar(Path pasta) throws IOException {
        ManifestoLocal m = new ManifestoLocal(pasta);
        Files.createDirectories(pasta);
        if (!Files.exists(m.hdr)) return m;

        String[] p = Files.readString(m.hdr, StandardCharsets.UTF_8).trim().split(";", -1);
        if (p.length != 5) throw new IOException(FICHEIRO_HDR + ": esperava versao;chunkId;versaoChave;salt;nonce");
        try {
            m.versao = Long.parseLong(p[0]);
        } catch (NumberFormatException e) {
            throw new IOException(FICHEIRO_HDR + ": versão ilegível: " + p[0], e);
        }
        return m;
    }

    public synchronized long versao() { return versao; }

    /** Guarda o manifesto se a versão for superior à guardada. Devolve true se guardou. */
    public synchronized boolean guardar(Wire.Manifesto m) throws IOException {
        if (m == null || m.versao() <= versao) return false;

        escreverAtomico(bin, Base64.getDecoder().decode(m.dadosB64()));
        String linha = m.versao() + ";" + m.chunkId() + ";" + m.versaoChave() + ";"
                + m.saltB64() + ";" + m.nonceB64() + "\n";
        escreverAtomico(hdr, linha.getBytes(StandardCharsets.UTF_8));
        Fs.sincronizarPasta(pasta);

        versao = m.versao();
        return true;
    }

    /** Manifesto guardado, reconstruído para responder a MANIFESTO?. Null se não existir. */
    public synchronized Wire.Manifesto mensagem() throws IOException {
        if (versao == 0 || !Files.exists(bin) || !Files.exists(hdr)) return null;

        String[] p = Files.readString(hdr, StandardCharsets.UTF_8).trim().split(";", -1);
        if (p.length != 5) throw new IOException(FICHEIRO_HDR + ": cabeçalho inválido");

        byte[] dados = Files.readAllBytes(bin);
        if (!ChunkCrypto.sha256Hex(dados).equalsIgnoreCase(p[1])) {
            throw new IOException(FICHEIRO_BIN + ": SHA-256 não corresponde ao chunkId guardado");
        }
        return new Wire.Manifesto((int) versao, p[1], Integer.parseInt(p[2]), p[3], p[4],
                Base64.getEncoder().encodeToString(dados));
    }

    private void escreverAtomico(Path destino, byte[] dados) throws IOException {
        Path temporario = pasta.resolve("." + destino.getFileName() + "." + UUID.randomUUID() + ".tmp");
        try {
            try (FileChannel ch = FileChannel.open(temporario, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE)) {
                ByteBuffer buf = ByteBuffer.wrap(dados);
                while (buf.hasRemaining()) ch.write(buf);
                ch.force(true);
            }
            try {
                Files.move(temporario, destino, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporario, destino, StandardCopyOption.REPLACE_EXISTING);
            }
        } finally {
            Files.deleteIfExists(temporario);
        }
    }
}
