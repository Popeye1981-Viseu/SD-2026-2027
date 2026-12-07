package tpf;

import java.io.File;
import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Configuração do sistema, gestão da master.key e protocolo textual.
 * Tudo configurável por {@code -Dtpf.*}.
 */
public final class Wire {

    // E2-02 -----------------------------------------------------------------
    public static final long CHUNK_MAX_BYTES = Long.parseLong(System.getProperty("tpf.chunkMax", "65536"));
    public static final long PAD_BYTES = Long.parseLong(System.getProperty("tpf.pad", "4096"));
    public static final long SELAGEM_MS = Long.parseLong(System.getProperty("tpf.selagem", "5000"));

    // E2-03 -----------------------------------------------------------------
    public static final int PORTO = Integer.parseInt(System.getProperty("tpf.porto", "8765"));
    public static final long PERIODO_HB_MS = Long.parseLong(System.getProperty("tpf.periodo", "2000"));
    public static final long SUSPEITA_MS = Long.parseLong(System.getProperty("tpf.suspeita", "6000"));
    public static final long MORTA_MS = Long.parseLong(System.getProperty("tpf.morta", "10000"));
    public static final long TOKEN_VALIDADE_MS = Long.parseLong(System.getProperty("tpf.tokenValidade", "600000"));
    public static final int R = Integer.parseInt(System.getProperty("tpf.r", "3"));
    public static final int W_MIN = Integer.parseInt(System.getProperty("tpf.w", "2"));
    public static final long ACK_TIMEOUT_MS = Long.parseLong(System.getProperty("tpf.ackTimeout", "4000"));
    public static final int MAX_RONDAS = Integer.parseInt(System.getProperty("tpf.maxRondas", "3"));
    public static final long MARGEM_BYTES = Long.parseLong(System.getProperty("tpf.margem", "65536"));
    public static final double ALFA = Double.parseDouble(System.getProperty("tpf.alfa", "1.0"));
    public static final long BACKOFF_MIN_MS = Long.parseLong(System.getProperty("tpf.backoffMin", "1000"));
    public static final long BACKOFF_MAX_MS = Long.parseLong(System.getProperty("tpf.backoffMax", "30000"));
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";

    // E2-04 -----------------------------------------------------------------
    /** Período do reconciliador. */
    public static final long RECONCILIACAO_MS = Long.parseLong(System.getProperty("tpf.reconciliacao", "5000"));
    /** Período de publicação do manifesto; definido pelo grupo (ver README). */
    public static final long MANIFESTO_MS = Long.parseLong(System.getProperty("tpf.manifesto", "30000"));
    /** Janela de recolha das respostas a MANIFESTO? na recuperação total. */
    public static final long ESPERA_MANIFESTO_MS = Long.parseLong(System.getProperty("tpf.esperaManifesto", "10000"));
    /** Máximo de chunks reparados por ronda do reconciliador. */
    public static final int REPARACOES_POR_RONDA = Integer.parseInt(System.getProperty("tpf.reparacoes", "20"));
    /** Desafios de posse pré-calculados por chunk. */
    public static final int DESAFIOS_POR_CHUNK = 8;
    /** Janela (bytes) de cada desafio de posse. */
    public static final int DESAFIO_BYTES = 1024;

    private Wire() {}

    public static String topicReplica(String id) { return "tpf-r-" + id; }

    public static int quorumDurabilidade() { return quorumDurabilidade(R, W_MIN); }

    public static int quorumDurabilidade(int r, int wMin) {
        if (r < 1) throw new IllegalArgumentException("R tem de ser >= 1");
        if (wMin < 1) throw new IllegalArgumentException("W_MIN tem de ser >= 1");
        return Math.max(wMin, r / 2 + 1);
    }

    // ----------------------------------------------------------------------
    // Descodificação
    // ----------------------------------------------------------------------

    public static final class FormatoInvalido extends Exception {
        public FormatoInvalido(String mensagem) { super(mensagem); }
    }

    public static String tipo(String mensagem) {
        if (mensagem == null) return "";
        int i = mensagem.indexOf(';');
        return i < 0 ? mensagem : mensagem.substring(0, i);
    }

    private static String[] partes(String linha, String tipo, int min, int max)
            throws FormatoInvalido {
        if (linha == null) throw new FormatoInvalido("mensagem nula");
        String[] p = linha.split(";", -1);
        if (p.length == 0 || !tipo.equals(p[0])) {
            throw new FormatoInvalido("esperava " + tipo + ", recebi "
                    + (p.length == 0 ? "" : p[0]));
        }
        if (p.length < min || (max >= 0 && p.length > max)) {
            throw new FormatoInvalido("mensagem " + tipo + " com " + p.length
                    + " campos (esperava " + min + (max == min ? "" : ".." + (max < 0 ? "n" : max)) + ")");
        }
        return p;
    }

    private static long inteiroNaoNegativo(String valor, String campo) throws FormatoInvalido {
        try {
            long v = Long.parseLong(valor);
            if (v < 0) throw new FormatoInvalido("campo " + campo + " negativo: " + v);
            return v;
        } catch (NumberFormatException e) {
            throw new FormatoInvalido("campo " + campo + " não é inteiro: " + valor);
        }
    }

    private static int inteiroPositivo(String valor, String campo) throws FormatoInvalido {
        long v = inteiroNaoNegativo(valor, campo);
        if (v < 1) throw new FormatoInvalido("campo " + campo + " tem de ser >= 1: " + v);
        if (v > Integer.MAX_VALUE) throw new FormatoInvalido("campo " + campo + " excede int: " + v);
        return (int) v;
    }

    private static String obrigatorio(String valor, String campo) throws FormatoInvalido {
        if (valor == null || valor.isEmpty()) throw new FormatoInvalido("campo " + campo + " vazio");
        return valor;
    }

    // ----------------------------------------------------------------------
    // E2-03
    // ----------------------------------------------------------------------

    public record Ola(String id, String chavePublicaB64, String token) {
        public boolean primeiroRegisto() { return chavePublicaB64 != null; }

        public String encode() {
            StringBuilder sb = new StringBuilder("OLA;").append(id);
            if (chavePublicaB64 != null) {
                sb.append(';').append(chavePublicaB64);
                if (token != null) sb.append(';').append(token);
            }
            return sb.toString();
        }

        public static Ola decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "OLA", 2, 4);
            String id = obrigatorio(p[1], "id");
            String chave = p.length >= 3 && !p[2].isEmpty() ? p[2] : null;
            String token = p.length >= 4 && !p[3].isEmpty() ? p[3] : null;
            if (chave == null && token != null)
                throw new FormatoInvalido("OLA com token mas sem chave pública");
            return new Ola(id, chave, token);
        }
    }

    public record Desafio(String nonceB64) {
        public String encode() { return "DESAFIO;" + nonceB64; }

        public static Desafio decode(String linha) throws FormatoInvalido {
            return new Desafio(obrigatorio(partes(linha, "DESAFIO", 2, 2)[1], "nonce"));
        }
    }

    public record Prova(String id, String assinaturaB64) {
        public String encode() { return "PROVA;" + id + ";" + assinaturaB64; }

        public static Prova decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "PROVA", 3, 3);
            return new Prova(obrigatorio(p[1], "id"), obrigatorio(p[2], "assinatura"));
        }
    }

    public record Sub(String topico) {
        public String encode() { return "SUB;" + topico; }

        public static Sub decode(String linha) throws FormatoInvalido {
            return new Sub(obrigatorio(partes(linha, "SUB", 2, 2)[1], "tópico"));
        }
    }

    public record Pub(String topico, String mensagem) {
        public String encode() { return "PUB;" + topico + ";" + mensagem; }

        public static Pub decode(String linha) throws FormatoInvalido {
            if (linha == null) throw new FormatoInvalido("mensagem nula");
            String[] p = linha.split(";", 3);
            if (p.length != 3 || !"PUB".equals(p[0]))
                throw new FormatoInvalido("esperava PUB;<topico>;<mensagem>");
            return new Pub(obrigatorio(p[1], "tópico"), p[2]);
        }
    }

    /** {@code HB;<id>;<usados>;<quota>;<versaoManifesto>} (E2-04 acrescenta a versão). */
    public record Hb(String id, long usados, long quota, int versaoManifesto) {
        public String encode() {
            return "HB;" + id + ";" + usados + ";" + quota + ";" + versaoManifesto;
        }

        public static Hb decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "HB", 5, 5);
            return new Hb(obrigatorio(p[1], "id"),
                    inteiroNaoNegativo(p[2], "usados"),
                    inteiroNaoNegativo(p[3], "quota"),
                    inteiroPositivo(p[4], "versaoManifesto"));
        }
    }

    public record Ack(String id, String chunkId, String sha256) {
        public String encode() { return "ACK;" + id + ";" + chunkId + ";" + sha256; }

        public static Ack decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "ACK", 4, 4);
            return new Ack(obrigatorio(p[1], "id"),
                    obrigatorio(p[2], "chunkId"), obrigatorio(p[3], "sha256"));
        }
    }

    public record Store(String chunkId, String hdrB64, String binB64) {
        public String encode() { return "STORE;" + chunkId + ";" + hdrB64 + ";" + binB64; }

        public static Store decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "STORE", 4, 4);
            return new Store(obrigatorio(p[1], "chunkId"),
                    obrigatorio(p[2], "hdr"), obrigatorio(p[3], "bin"));
        }
    }

    // ----------------------------------------------------------------------
    // E2-04
    // ----------------------------------------------------------------------

    /** {@code FETCH;<pedido>;<chunkId>} — líder -> tpf-r-<id>. */
    public record Fetch(String pedido, String chunkId) {
        public String encode() { return "FETCH;" + pedido + ";" + chunkId; }

        public static Fetch decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "FETCH", 3, 3);
            return new Fetch(obrigatorio(p[1], "pedido"), obrigatorio(p[2], "chunkId"));
        }
    }

    /** {@code DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>}. */
    public record Data(String replica, String pedido, String chunkId, int versaoChave,
                       String saltB64, String nonceB64, String dadosB64) {

        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";"
                    + saltB64 + ";" + nonceB64 + ";" + dadosB64;
        }

        public static Data decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "DATA", 8, 8);
            return new Data(obrigatorio(p[1], "replica"), obrigatorio(p[2], "pedido"),
                    obrigatorio(p[3], "chunkId"), inteiroPositivo(p[4], "versaoChave"),
                    obrigatorio(p[5], "salt"), obrigatorio(p[6], "nonce"),
                    obrigatorio(p[7], "dados"));
        }
    }

    /** {@code DELETE;<chunkId>} — líder -> tpf-r-<id>. */
    public record Delete(String chunkId) {
        public String encode() { return "DELETE;" + chunkId; }

        public static Delete decode(String linha) throws FormatoInvalido {
            return new Delete(obrigatorio(partes(linha, "DELETE", 2, 2)[1], "chunkId"));
        }
    }

    /**
     * {@code MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>}.
     * O chunkId é o SHA-256 do texto cifrado em {@code dados}.
     */
    public record Manifesto(int versao, String chunkId, int versaoChave,
                            String saltB64, String nonceB64, String dadosB64) {

        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";"
                    + saltB64 + ";" + nonceB64 + ";" + dadosB64;
        }

        public static Manifesto decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "MANIFESTO", 7, 7);
            return new Manifesto(inteiroPositivo(p[1], "versao"), obrigatorio(p[2], "chunkId"),
                    inteiroPositivo(p[3], "versaoChave"), obrigatorio(p[4], "salt"),
                    obrigatorio(p[5], "nonce"), obrigatorio(p[6], "dados"));
        }
    }

    /** {@code MANIFESTO?;<pedido>} — difusão em tpf-ctl. */
    public record ManifestoPedido(String pedido) {
        public String encode() { return "MANIFESTO?;" + pedido; }

        public static ManifestoPedido decode(String linha) throws FormatoInvalido {
            return new ManifestoPedido(obrigatorio(partes(linha, "MANIFESTO?", 2, 2)[1], "pedido"));
        }
    }

    /** {@code INVENTARIO?;<pedido>} — dirigido a tpf-r-<id> ou difundido em tpf-ctl. */
    public record InventarioPedido(String pedido) {
        public String encode() { return "INVENTARIO?;" + pedido; }

        public static InventarioPedido decode(String linha) throws FormatoInvalido {
            return new InventarioPedido(obrigatorio(partes(linha, "INVENTARIO?", 2, 2)[1], "pedido"));
        }
    }

    /** {@code INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...}. */
    public record Inventario(String replica, String pedido, List<String> chunkIds) {

        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";"
                    + String.join(",", chunkIds);
        }

        public static Inventario decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "INVENTARIO", 4, 5);
            String replica = obrigatorio(p[1], "replica");
            String pedido = obrigatorio(p[2], "pedido");
            int n = (int) inteiroNaoNegativo(p[3], "n");
            String lista = p.length == 5 ? p[4] : "";

            List<String> ids = new ArrayList<>();
            if (!lista.isEmpty()) {
                for (String id : lista.split(",", -1)) {
                    if (id.isEmpty()) throw new FormatoInvalido("chunkId vazio na lista");
                    ids.add(id);
                }
            }
            if (ids.size() != n)
                throw new FormatoInvalido("INVENTARIO declara n=" + n + " mas traz " + ids.size());
            return new Inventario(replica, pedido, List.copyOf(ids));
        }
    }

    /** {@code POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>} — líder -> tpf-r-<id>. */
    public record PossePedido(String pedido, String chunkId, long inicio, int comprimento,
                              String nonceB64) {

        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";"
                    + nonceB64;
        }

        public static PossePedido decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "POSSE?", 6, 6);
            return new PossePedido(obrigatorio(p[1], "pedido"), obrigatorio(p[2], "chunkId"),
                    inteiroNaoNegativo(p[3], "inicio"), inteiroPositivo(p[4], "comprimento"),
                    obrigatorio(p[5], "nonce"));
        }
    }

    /** {@code POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>}. */
    public record Posse(String replica, String pedido, String sha256) {
        public String encode() { return "POSSE;" + replica + ";" + pedido + ";" + sha256; }

        public static Posse decode(String linha) throws FormatoInvalido {
            String[] p = partes(linha, "POSSE", 4, 4);
            return new Posse(obrigatorio(p[1], "replica"), obrigatorio(p[2], "pedido"),
                    obrigatorio(p[3], "sha256"));
        }
    }

    // ----------------------------------------------------------------------
    // master.key (inalterado)
    // ----------------------------------------------------------------------

    public static class MasterKeyException extends Exception {
        public MasterKeyException(String message) { super(message); }
        public MasterKeyException(String message, Throwable cause) { super(message, cause); }
    }

    public static byte[] carregarOuCriarMasterKey(Path caminho) throws MasterKeyException {
        boolean criadaNesteArranque = false;
        if (Files.exists(caminho)) return lerChaveValida(caminho);

        try {
            Set<java.nio.file.attribute.PosixFilePermission> perms =
                    PosixFilePermissions.fromString("rw-------");
            Files.createFile(caminho, PosixFilePermissions.asFileAttribute(perms));
            criadaNesteArranque = true;
        } catch (FileAlreadyExistsException e) {
            return lerChaveValida(caminho);
        } catch (UnsupportedOperationException e) {
            try {
                Files.createFile(caminho);
                criadaNesteArranque = true;
                aplicarPermissoesWindows(caminho.toFile());
            } catch (FileAlreadyExistsException ex) {
                return lerChaveValida(caminho);
            } catch (IOException ex) {
                if (criadaNesteArranque) apagarFicheiroSeguro(caminho);
                throw new MasterKeyException("Falha ao criar ou proteger master.key no Windows.", ex);
            }
        } catch (IOException e) {
            throw new MasterKeyException("Falha ao criar a master.key.", e);
        }

        try {
            byte[] novaChave = new byte[32];
            new SecureRandom().nextBytes(novaChave);
            Files.write(caminho, novaChave);
            return novaChave;
        } catch (IOException e) {
            if (criadaNesteArranque) apagarFicheiroSeguro(caminho);
            throw new MasterKeyException("Falha ao escrever na master.key.", e);
        }
    }

    private static byte[] lerChaveValida(Path caminho) throws MasterKeyException {
        for (int i = 0; i < 5; i++) {
            try {
                byte[] chave = Files.readAllBytes(caminho);
                if (chave.length == 32) return chave;
                Thread.sleep(50);
            } catch (IOException e) {
                throw new MasterKeyException("Falha de I/O ao ler a master.key.", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new MasterKeyException("Leitura da master.key interrompida.", e);
            }
        }
        throw new MasterKeyException("A master.key existente não tem 32 bytes após 5 tentativas.");
    }

    private static void aplicarPermissoesWindows(File ficheiro) throws IOException {
        boolean outrosNaoLeem = ficheiro.setReadable(false, false);
        boolean outrosNaoEscrevem = ficheiro.setWritable(false, false);
        boolean donoLe = ficheiro.setReadable(true, true);
        boolean donoEscreve = ficheiro.setWritable(true, true);
        if (!outrosNaoLeem || !outrosNaoEscrevem || !donoLe || !donoEscreve)
            throw new IOException("O sistema operativo recusou a aplicação de permissões restritas.");
    }

    private static void apagarFicheiroSeguro(Path caminho) {
        try {
            Files.deleteIfExists(caminho);
        } catch (IOException e) {
            System.err.println("==================================================");
            System.err.println("ERRO CRÍTICO: NÃO FOI POSSÍVEL APAGAR A MASTER.KEY COMPROMETIDA!");
            System.err.println("Caminho: " + caminho.toAbsolutePath());
            System.err.println("Causa: " + e.getMessage());
            System.err.println("AÇÃO OBRIGATÓRIA: Apague este ficheiro manualmente antes de reiniciar.");
            System.err.println("==================================================");
        }
    }
}