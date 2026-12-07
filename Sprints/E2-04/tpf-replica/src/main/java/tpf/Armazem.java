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
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * Armazenamento cego de uma réplica.
 *
 *   <chunkId>.bin   texto cifrado + tag GCM
 *   <chunkId>.hdr   cabeçalho público (keyVersion;salt;nonce)
 *
 * E2-04: leitura para FETCH/POSSE, remoção para DELETE e — fundamental — o
 * manifesto (manifesto.bin, gerido por ManifestoLocal) NÃO conta para usados
 * nem aparece no inventário.
 */
public final class Armazem {

    public enum Resultado { OK, QUOTA, HASH, ERRO }

    public record Rececao(Resultado resultado, String sha256, String detalhe) {}

    /** Par bin+hdr de um chunk, como está em disco. */
    public record Par(byte[] bin, byte[] hdr) {}

    public static final String EXT_BIN = ".bin";
    public static final String EXT_HDR = ".hdr";

    /** Nome reservado do manifesto; nunca é tratado como chunk. */
    public static final String NOME_MANIFESTO = "manifesto.bin";

    /** Um chunkId é 64 dígitos hex (SHA-256). */
    private static final Pattern CHUNK_ID = Pattern.compile("[0-9a-f]{64}");

    private final Path pasta;
    private final long quota;
    private final EventosReplica eventos;

    private long usados;
    private int escritas;

    public Armazem(Path pasta, long quota, EventosReplica eventos) throws IOException {
        if (pasta == null) throw new IllegalArgumentException("pasta nula");
        if (quota < 0) throw new IllegalArgumentException("quota negativa");
        if (eventos == null) throw new IllegalArgumentException("eventos nulos");
        this.pasta = pasta;
        this.quota = quota;
        this.eventos = eventos;
        Files.createDirectories(pasta);
        this.usados = calcularUsados(pasta);
    }

    /** Soma dos tamanhos dos chunks (.bin com nome de hash), excluindo o manifesto. */
    public static long calcularUsados(Path pasta) throws IOException {
        if (!Files.isDirectory(pasta)) return 0;
        long total = 0;
        try (Stream<Path> ficheiros = Files.list(pasta)) {
            for (Path p : (Iterable<Path>) ficheiros::iterator) {
                if (eChunk(p)) total += Files.size(p);
            }
        }
        return total;
    }

    private static boolean eChunk(Path p) {
        if (!Files.isRegularFile(p)) return false;
        String nome = p.getFileName().toString();
        if (!nome.endsWith(EXT_BIN) || nome.equals(NOME_MANIFESTO)) return false;
        return CHUNK_ID.matcher(nome.substring(0, nome.length() - EXT_BIN.length())).matches();
    }

    public synchronized long usados() { return usados; }

    public long quota() { return quota; }

    synchronized int escritas() { return escritas; }

    /** Chunks presentes na pasta, por ordem (para o INVENTARIO). */
    public synchronized List<String> inventario() throws IOException {
        List<String> ids = new ArrayList<>();
        try (Stream<Path> ficheiros = Files.list(pasta)) {
            for (Path p : (Iterable<Path>) ficheiros::iterator) {
                if (eChunk(p)) {
                    String nome = p.getFileName().toString();
                    ids.add(nome.substring(0, nome.length() - EXT_BIN.length()));
                }
            }
        }
        ids.sort(Comparator.naturalOrder());
        return ids;
    }

    public synchronized boolean existe(String chunkId) {
        return Files.exists(pasta.resolve(chunkId + EXT_BIN));
    }

    /** Lê o par bin+hdr de um chunk (para FETCH). */
    public synchronized Par ler(String chunkId) throws IOException {
        Path bin = pasta.resolve(chunkId + EXT_BIN);
        Path hdr = pasta.resolve(chunkId + EXT_HDR);
        if (!Files.exists(bin) || !Files.exists(hdr)) {
            throw new IOException("chunk " + chunkId + " não existe em " + pasta);
        }
        return new Par(Files.readAllBytes(bin), Files.readAllBytes(hdr));
    }

    /** Lê {@code comprimento} bytes a partir de {@code inicio} do .bin (para POSSE?). */
    public synchronized byte[] lerIntervalo(String chunkId, long inicio, int comprimento)
            throws IOException {
        Path bin = pasta.resolve(chunkId + EXT_BIN);
        long tamanho = Files.size(bin);
        if (inicio < 0 || comprimento < 1 || inicio + comprimento > tamanho) {
            throw new IOException("intervalo inválido em " + chunkId + ": inicio=" + inicio
                    + " comprimento=" + comprimento + " tamanho=" + tamanho);
        }
        byte[] out = new byte[comprimento];
        try (FileChannel ch = FileChannel.open(bin, StandardOpenOption.READ)) {
            ch.position(inicio);
            ByteBuffer buf = ByteBuffer.wrap(out);
            while (buf.hasRemaining()) {
                if (ch.read(buf) <= 0) throw new IOException("leitura curta em " + chunkId);
            }
        }
        return out;
    }

    /** Apaga o chunk (DELETE): os dois ficheiros, os usados e um evento REMOVIDO. */
    public synchronized boolean apagar(String chunkId) throws IOException {
        Path bin = pasta.resolve(chunkId + EXT_BIN);
        Path hdr = pasta.resolve(chunkId + EXT_HDR);
        if (!Files.exists(bin)) return false;

        long tamanho = Files.size(bin);
        Files.deleteIfExists(bin);
        Files.deleteIfExists(hdr);
        Fs.sincronizarPasta(pasta);

        usados = Math.max(0, usados - tamanho);
        eventos.registarEImprimir("REMOVIDO", "chunkId=" + chunkId + " bytes=" + tamanho
                + " usados=" + usados);
        return true;
    }

    /** Recebe um STORE (ordem: hash -> duplicado -> quota -> gravação). */
    public synchronized Rececao receber(String chunkId, byte[] hdr, byte[] bin) {
        if (chunkId == null || chunkId.isEmpty() || hdr == null || bin == null) {
            return new Rececao(Resultado.ERRO, null, "STORE com campos em falta");
        }

        String sha = sha256Hex(bin);
        if (!sha.equalsIgnoreCase(chunkId)) {
            String detalhe = "INTEGRIDADE: SHA-256 do bin (" + sha
                    + ") diferente do chunkId (" + chunkId + ")";
            eventos.registarEImprimir("ERRO", detalhe);
            return new Rececao(Resultado.HASH, sha, detalhe);
        }

        Path ficheiroBin = pasta.resolve(chunkId + EXT_BIN);
        Path ficheiroHdr = pasta.resolve(chunkId + EXT_HDR);

        try {
            if (Files.exists(ficheiroBin)) {
                String existente = sha256Hex(Files.readAllBytes(ficheiroBin));
                if (!existente.equalsIgnoreCase(chunkId)) {
                    String detalhe = "INTEGRIDADE: o .bin existente de " + chunkId
                            + " tem SHA-256 " + existente;
                    eventos.registarEImprimir("ERRO", detalhe);
                    return new Rececao(Resultado.HASH, existente, detalhe);
                }
                if (Files.exists(ficheiroHdr)) {
                    eventos.registarEImprimir("STORE",
                            "chunkId=" + chunkId + " bytes=" + bin.length + " (já existia)");
                    return new Rececao(Resultado.OK, sha, "já existia");
                }
                escreverAtomico(ficheiroHdr, hdr);
                Fs.sincronizarPasta(pasta);
                eventos.registarEImprimir("STORE",
                        "chunkId=" + chunkId + " bytes=" + bin.length + " (faltava .hdr)");
                return new Rececao(Resultado.OK, sha, "completado .hdr");
            }

            if (bin.length > quota - usados) {
                String detalhe = "chunkId=" + chunkId + " bytes=" + bin.length
                        + " usados=" + usados + " quota=" + quota;
                eventos.registarEImprimir("QUOTA", detalhe);
                return new Rececao(Resultado.QUOTA, null, detalhe);
            }

            escreverAtomico(ficheiroHdr, hdr);
            escreverAtomico(ficheiroBin, bin);
            Fs.sincronizarPasta(pasta);

            usados += bin.length;
            escritas++;
            eventos.registarEImprimir("STORE",
                    "chunkId=" + chunkId + " bytes=" + bin.length + " usados=" + usados);
            return new Rececao(Resultado.OK, sha, "gravado");

        } catch (IOException e) {
            eventos.registarEImprimir("ERRO",
                    "falha ao gravar o chunk " + chunkId + ": " + e.getMessage());
            return new Rececao(Resultado.ERRO, sha, e.getMessage());
        }
    }

    // ------------------------------------------------------------------
    // Auxiliares
    // ------------------------------------------------------------------

    public static String sha256Hex(byte[] dados) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 indisponível nesta JVM", e);
        }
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

    static String lerTexto(Path ficheiro) throws IOException {
        return Files.readString(ficheiro, StandardCharsets.UTF_8);
    }
}
