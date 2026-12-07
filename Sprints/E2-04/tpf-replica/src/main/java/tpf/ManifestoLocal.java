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
 * Só aceita versões superiores. A escrita é atómica por ficheiro e o par é
 * validado no arranque: se o SHA-256 do `.bin` não corresponder ao `chunkId`
 * do `.hdr` (crash entre as duas escritas, ou adulteração), a versão volta a 0
 * e a réplica aceita de novo o próximo manifesto — em vez de ficar presa a
 * anunciar uma versão que não consegue servir.
 *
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
        if (!Files.exists(m.hdr) || !Files.exists(m.bin)) return m;   // sem par: versão 0

        String[] p = Files.readString(m.hdr, StandardCharsets.UTF_8).trim().split(";", -1);
        if (p.length != 5) {
            throw new IOException(FICHEIRO_HDR + ": esperava versao;chunkId;versaoChave;salt;nonce");
        }

        long versao;
        try {
            versao = Long.parseLong(p[0]);
        } catch (NumberFormatException e) {
            throw new IOException(FICHEIRO_HDR + ": versão ilegível: " + p[0], e);
        }

        // O par tem de descrever o mesmo manifesto. Se não descrever, não é
        // servível: fica a versão 0 para que o próximo MANIFESTO seja aceite.
        if (!Armazem.sha256Hex(Files.readAllBytes(m.bin)).equalsIgnoreCase(p[1])) {
            return m;
        }

        m.versao = versao;
        return m;
    }

    public synchronized long versao() { return versao; }

    /** Guarda o manifesto se a versão for superior à guardada. Devolve true se guardou. */
    /** Guarda o manifesto se a versão for superior à guardada. Devolve true se guardou. */
    public synchronized boolean guardar(Wire.Manifesto m) throws IOException {
        if (m == null || m.versao() <= versao) return false;

        // O par anterior é guardado para poder ser reposto se a segunda escrita falhar:
        // sem isto, um erro no .hdr deixaria a réplica sem manifesto nenhum.
        byte[] binAnterior = Files.exists(bin) ? Files.readAllBytes(bin) : null;
        String hdrAnterior = Files.exists(hdr)
                ? Files.readString(hdr, StandardCharsets.UTF_8) : null;

        escreverAtomico(bin, Base64.getDecoder().decode(m.dadosB64()));

        String linha = m.versao() + ";" + m.chunkId() + ";" + m.versaoChave() + ";"
                + m.saltB64() + ";" + m.nonceB64() + "\n";
        try {
            escreverAtomico(hdr, linha.getBytes(StandardCharsets.UTF_8));
        } catch (IOException e) {
            reporParAnterior(binAnterior, hdrAnterior, e);
            throw e;                     // a falha do rollback vai em getSuppressed()
        }

        Fs.sincronizarPasta(pasta);
        versao = m.versao();
        return true;
    }

    /**
     * Repõe o par anterior ao manifesto. As duas reposições são tentadas
     * independentemente — uma falha no .bin não impede a do .hdr, para não deixar
     * o par meio reposto.
     *
     * Se alguma falhar, o estado em disco é desconhecido: a versão passa a 0 (a
     * réplica deixa de anunciar uma versão que pode não ter) e a falha é anexada
     * como suprimida à exceção original, para não ficar escondida do chamador.
     */
    private void reporParAnterior(byte[] binAnterior, String hdrAnterior, IOException causa) {
        IOException falha = null;

        try {
            if (binAnterior != null) {
                escreverAtomico(bin, binAnterior);
            } else {
                Files.deleteIfExists(bin);
            }
        } catch (IOException e) {
            falha = e;
        }

        try {
            if (hdrAnterior != null) {
                escreverAtomico(hdr, hdrAnterior.getBytes(StandardCharsets.UTF_8));
            } else {
                Files.deleteIfExists(hdr);
            }
        } catch (IOException e) {
            if (falha == null) falha = e;
            else falha.addSuppressed(e);
        }

        if (falha != null) {
            versao = 0;                              // disco inconsistente: não anunciar versão
            causa.addSuppressed(falha);              // deixa de ser silencioso
            System.err.println("ERRO: reposição do manifesto anterior falhou em "
                    + pasta.toAbsolutePath() + ": " + falha.getMessage()
                    + "; versão reposta a 0 (o próximo arranque revalida o par)");
        }
    }

    /** Manifesto guardado, reconstruído para responder a MANIFESTO?. Null se não existir. */
    public synchronized Wire.Manifesto mensagem() throws IOException {
        if (versao == 0 || !Files.exists(bin) || !Files.exists(hdr)) return null;

        String[] p = Files.readString(hdr, StandardCharsets.UTF_8).trim().split(";", -1);
        if (p.length != 5) throw new IOException(FICHEIRO_HDR + ": cabeçalho inválido");

        byte[] dados = Files.readAllBytes(bin);
        if (!Armazem.sha256Hex(dados).equalsIgnoreCase(p[1])) {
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