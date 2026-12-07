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
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

/**
 * Desafios de posse pré-calculados (E2-04).
 *
 *   desafios.txt:   chunkId;inicio;comprimento;nonceB64;esperado
 *
 * O ficheiro guarda apenas desafios AINDA NÃO USADOS. Sortear remove a linha e
 * reescreve o ficheiro, o que torna a não-reutilização uma propriedade
 * estrutural e não um campo extra.
 */
public final class Desafios {

    public static final String FICHEIRO = "desafios.txt";
    private static final int NONCE_BYTES = 16;

    public record Desafio(String chunkId, int inicio, int comprimento,
                          String nonceB64, String esperado) {

        public byte[] nonce() { return Base64.getDecoder().decode(nonceB64); }
    }

    private final Path pasta;
    private final Path ficheiro;
    private final List<Desafio> pendentes = new ArrayList<>();
    private final SecureRandom rng = new SecureRandom();

    private Desafios(Path pasta) {
        this.pasta = pasta;
        this.ficheiro = pasta.resolve(FICHEIRO);
    }

    public static Desafios carregar(Path pasta) throws IOException {
        Desafios d = new Desafios(pasta);
        if (!Files.exists(d.ficheiro)) return d;
        List<String> linhas = Files.readAllLines(d.ficheiro, StandardCharsets.UTF_8);
        int numero = 0;
        for (String linha : linhas) {
            numero++;
            if (linha.isEmpty()) {
                if (numero == linhas.size()) continue;
                throw new IOException(FICHEIRO + ", linha " + numero + ": linha vazia");
            }
            String[] p = linha.split(";", -1);
            if (p.length != 5) {
                throw new IOException(FICHEIRO + ", linha " + numero
                        + ": esperava chunkId;inicio;comprimento;nonce;esperado");
            }
            try {
                d.pendentes.add(new Desafio(p[0], Integer.parseInt(p[1]), Integer.parseInt(p[2]),
                        p[3], p[4]));
            } catch (NumberFormatException e) {
                throw new IOException(FICHEIRO + ", linha " + numero + ": " + e.getMessage(), e);
            }
        }
        return d;
    }

    /** Pré-calcula DESAFIOS_POR_CHUNK janelas aleatórias sobre o texto cifrado. */
    public synchronized void gerarPara(byte[] cifrado, String chunkId) throws IOException {
        if (cifrado == null || cifrado.length == 0) return;
        int comprimento = Math.min(Wire.DESAFIO_BYTES, cifrado.length);
        int maximo = cifrado.length - comprimento;

        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            int inicio = maximo == 0 ? 0 : rng.nextInt(maximo + 1);
            byte[] nonce = new byte[NONCE_BYTES];
            rng.nextBytes(nonce);
            String esperado = esperado(nonce, cifrado, inicio, comprimento);
            pendentes.add(new Desafio(chunkId, inicio, comprimento,
                    Base64.getEncoder().encodeToString(nonce), esperado));
        }
        gravar();
    }

    /** Retira um desafio não usado do chunk indicado (null se não houver). */
    public synchronized Desafio sortear(String chunkId) throws IOException {
        List<Desafio> candidatos = new ArrayList<>();
        for (Desafio d : pendentes) if (d.chunkId().equals(chunkId)) candidatos.add(d);
        if (candidatos.isEmpty()) return null;

        Desafio escolhido = candidatos.get(rng.nextInt(candidatos.size()));
        pendentes.remove(escolhido);
        gravar();
        return escolhido;
    }

    public synchronized int total() { return pendentes.size(); }

    public synchronized int porChunk(String chunkId) {
        int n = 0;
        for (Desafio d : pendentes) if (d.chunkId().equals(chunkId)) n++;
        return n;
    }

    /** SHA-256(nonce || bytes[inicio, inicio+comprimento)) em hexadecimal. */
    public static String esperado(byte[] nonce, byte[] bytes, int inicio, int comprimento) {
        byte[] alvo = new byte[nonce.length + comprimento];
        System.arraycopy(nonce, 0, alvo, 0, nonce.length);
        System.arraycopy(bytes, inicio, alvo, nonce.length, comprimento);
        return ChunkCrypto.sha256Hex(alvo);
    }

    private void gravar() throws IOException {
        Files.createDirectories(pasta);
        StringBuilder sb = new StringBuilder();
        for (Desafio d : pendentes) {
            sb.append(d.chunkId()).append(';').append(d.inicio()).append(';')
                    .append(d.comprimento()).append(';').append(d.nonceB64()).append(';')
                    .append(d.esperado()).append('\n');
        }

        Path temporario = pasta.resolve("." + FICHEIRO + "." + UUID.randomUUID() + ".tmp");
        try {
            try (FileChannel ch = FileChannel.open(temporario, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE)) {
                ByteBuffer buf = ByteBuffer.wrap(sb.toString().getBytes(StandardCharsets.UTF_8));
                while (buf.hasRemaining()) ch.write(buf);
                ch.force(true);
            }
            try {
                Files.move(temporario, ficheiro, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporario, ficheiro, StandardCopyOption.REPLACE_EXISTING);
            }
            Fs.sincronizarPasta(pasta);
        } finally {
            Files.deleteIfExists(temporario);
        }
    }
}