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
 * Versão persistida do manifesto e cifra/decifra do mesmo (E2-04).
 *
 * A versão é um inteiro crescente em {@code manifesto.versao}. Depois de uma
 * recuperação total é fixada no mínimo à versão mais alta recuperada, para que
 * a versão seguinte seja superior e as réplicas a aceitem.
 */
public final class Manifestos {

    public static final String FICHEIRO_VERSAO = "manifesto.versao";

    private final Path pasta;
    private final Path ficheiro;
    private long versao;

    private Manifestos(Path pasta, long versao) {
        this.pasta = pasta;
        this.ficheiro = pasta.resolve(FICHEIRO_VERSAO);
        this.versao = versao;
    }

    public static Manifestos carregar(Path pasta) throws IOException {
        Path f = pasta.resolve(FICHEIRO_VERSAO);
        long v = 0;
        if (Files.exists(f)) {
            String texto = Files.readString(f, StandardCharsets.UTF_8).trim();
            if (!texto.isEmpty()) {
                try {
                    v = Long.parseLong(texto);
                } catch (NumberFormatException e) {
                    throw new IOException(FICHEIRO_VERSAO + " ilegível: " + texto, e);
                }
                if (v < 0) throw new IOException(FICHEIRO_VERSAO + " negativo: " + v);
            }
        }
        return new Manifestos(pasta, v);
    }

    public synchronized long versao() { return versao; }

    /** Incrementa e persiste; devolve a versão a usar no próximo MANIFESTO. */
    public synchronized long proximaVersao() throws IOException {
        return gravar(versao + 1);
    }

    /** Garante que a versão seguinte será superior a {@code v} (recuperação total). */
    public synchronized void fixarMinimo(long v) throws IOException {
        if (v > versao) gravar(v);
    }

    private long gravar(long v) throws IOException {
        Files.createDirectories(pasta);
        Path temporario = pasta.resolve("." + FICHEIRO_VERSAO + "." + UUID.randomUUID() + ".tmp");
        try {
            try (FileChannel ch = FileChannel.open(temporario, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE)) {
                ByteBuffer buf = ByteBuffer.wrap((v + "\n").getBytes(StandardCharsets.UTF_8));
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
        versao = v;
        return v;
    }

    // ------------------------------------------------------------------
    // Cifra do manifesto
    // ------------------------------------------------------------------

    public static ChunkCrypto.Cifrado cifrar(byte[] chaveMestra, byte[] claro)
            throws ChunkCrypto.CifraException {
        return ChunkCrypto.cifrar(chaveMestra, claro);
    }

    /**
     * Texto em claro de um manifesto recebido. Verifica o hash do texto cifrado
     * ANTES de decifrar (ChunkCrypto.abrir) e valida a tag GCM.
     */
    public static byte[] abrir(byte[] chaveMestra, Wire.Manifesto m)
            throws ChunkCrypto.CifraException {
        if (m == null) throw new ChunkCrypto.CifraException("manifesto nulo");
        byte[] dados;
        byte[] salt;
        byte[] nonce;
        try {
            dados = Base64.getDecoder().decode(m.dadosB64());
            salt = Base64.getDecoder().decode(m.saltB64());
            nonce = Base64.getDecoder().decode(m.nonceB64());
        } catch (IllegalArgumentException e) {
            throw new ChunkCrypto.CifraException("manifesto com Base64 inválido: " + e.getMessage(), e);
        }
        ChunkCrypto.Metadados meta;
        try {
            meta = new ChunkCrypto.Metadados(m.versaoChave(), salt, nonce);
        } catch (IllegalArgumentException e) {
            throw new ChunkCrypto.CifraException("metadados do manifesto inválidos: " + e.getMessage(), e);
        }
        return ChunkCrypto.abrir(chaveMestra, m.chunkId(), meta, dados);
    }
}