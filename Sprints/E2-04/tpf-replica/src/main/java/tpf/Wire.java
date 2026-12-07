package tpf;

import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Cópia mínima da Wire do líder para o processo da réplica.
 *
 * E2-04: a réplica passa a construir DATA, MANIFESTO, INVENTARIO e POSSE,
 * e a descodificar FETCH, DELETE, MANIFESTO, MANIFESTO?, INVENTARIO? e POSSE?.
 */
public final class Wire {

    public static final long PERIODO_HB_MS = Long.parseLong(System.getProperty("tpf.periodo", "2000"));
    public static final long BACKOFF_MIN_MS = Long.parseLong(System.getProperty("tpf.backoffMin", "1000"));
    public static final long BACKOFF_MAX_MS = Long.parseLong(System.getProperty("tpf.backoffMax", "30000"));

    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";

    private Wire() {}

    public static String topicReplica(String id) { return "tpf-r-" + id; }

    public static String conteudoAssinatura(String id, String nonceB64) {
        return "tpf-registo|" + id + "|" + nonceB64;
    }

    // ------------------------------------------------------------------
    // Construção
    // ------------------------------------------------------------------

    public static String ola(String id, String chavePublicaB64, String token) {
        if (chavePublicaB64 == null) return "OLA;" + id;
        StringBuilder sb = new StringBuilder("OLA;").append(id).append(';').append(chavePublicaB64);
        if (token != null) sb.append(';').append(token);
        return sb.toString();
    }

    public static String prova(String id, String assinaturaB64) { return "PROVA;" + id + ";" + assinaturaB64; }

    public static String sub(String topico) { return "SUB;" + topico; }

    public static String pub(String topico, String mensagem) { return "PUB;" + topico + ";" + mensagem; }

    /** {@code HB;<id>;<usados>;<quota>;<versaoManifesto>}. */
    public static String hb(String id, long usados, long quota, int versaoManifesto) {
        return "HB;" + id + ";" + usados + ";" + quota + ";" + versaoManifesto;
    }

    /** {@code INVENTARIO;<id>;<pedido>;<n>;<lista>}. */
    public static String inventario(String id, String pedido, Collection<String> chunkIds) {
        return "INVENTARIO;" + id + ";" + pedido + ";" + chunkIds.size() + ";"
                + String.join(",", chunkIds);
    }

    public static String ack(String id, String chunkId, String sha256) {
        return "ACK;" + id + ";" + chunkId + ";" + sha256;
    }

    /** {@code DATA;<id>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>}. */
    public static String data(String id, String pedido, String chunkId, int versaoChave,
                              String saltB64, String nonceB64, String dadosB64) {
        return "DATA;" + id + ";" + pedido + ";" + chunkId + ";" + versaoChave + ";"
                + saltB64 + ";" + nonceB64 + ";" + dadosB64;
    }

    /** {@code MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>}. */
    public static String manifesto(int versao, String chunkId, int versaoChave,
                                   String saltB64, String nonceB64, String dadosB64) {
        return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";"
                + saltB64 + ";" + nonceB64 + ";" + dadosB64;
    }

    /** {@code POSSE;<id>;<pedido>;<sha256>}. */
    public static String posse(String id, String pedido, String sha256) {
        return "POSSE;" + id + ";" + pedido + ";" + sha256;
    }

    public static String tipo(String mensagem) {
        if (mensagem == null) return "";
        int i = mensagem.indexOf(';');
        return i < 0 ? mensagem : mensagem.substring(0, i);
    }

    // ------------------------------------------------------------------
    // Descodificação
    // ------------------------------------------------------------------

    public static final class FormatoInvalido extends Exception {
        public FormatoInvalido(String mensagem) { super(mensagem); }
    }

    private static String[] campos(String linha, int esperados) throws FormatoInvalido {
        String[] p = linha == null ? new String[0] : linha.split(";", -1);
        if (p.length != esperados) {
            throw new FormatoInvalido("esperava " + esperados + " campos, recebi " + p.length);
        }
        return p;
    }

    private static long inteiro(String valor, String campo) throws FormatoInvalido {
        try {
            return Long.parseLong(valor);
        } catch (NumberFormatException e) {
            throw new FormatoInvalido("campo " + campo + " não é inteiro: " + valor);
        }
    }

    public record Desafio(String nonceB64) {
        public String encode() { return "DESAFIO;" + nonceB64; }

        public static Desafio decode(String linha) throws FormatoInvalido {
            String[] p = campos(linha, 2);
            if (!"DESAFIO".equals(p[0]) || p[1].isEmpty()) throw new FormatoInvalido("esperava DESAFIO;<nonce>");
            return new Desafio(p[1]);
        }
    }

    public record Pub(String topico, String mensagem) {
        public String encode() { return "PUB;" + topico + ";" + mensagem; }

        public static Pub decode(String linha) throws FormatoInvalido {
            String[] p = linha == null ? new String[0] : linha.split(";", 3);
            if (p.length != 3 || !"PUB".equals(p[0]) || p[1].isEmpty())
                throw new FormatoInvalido("esperava PUB;<topico>;<mensagem>");
            return new Pub(p[1], p[2]);
        }
    }

    public record Store(String chunkId, String hdrB64, String binB64) {
        public String encode() { return "STORE;" + chunkId + ";" + hdrB64 + ";" + binB64; }

        public static Store decode(String linha) throws FormatoInvalido {
            String[] p = campos(linha, 4);
            if (!"STORE".equals(p[0]) || p[1].isEmpty() || p[2].isEmpty() || p[3].isEmpty())
                throw new FormatoInvalido("esperava STORE;<chunkId>;<hdrB64>;<binB64>");
            return new Store(p[1], p[2], p[3]);
        }
    }

    public record Fetch(String pedido, String chunkId) {
        public String encode() { return "FETCH;" + pedido + ";" + chunkId; }

        public static Fetch decode(String linha) throws FormatoInvalido {
            String[] p = campos(linha, 3);
            if (!"FETCH".equals(p[0]) || p[1].isEmpty() || p[2].isEmpty())
                throw new FormatoInvalido("esperava FETCH;<pedido>;<chunkId>");
            return new Fetch(p[1], p[2]);
        }
    }

    public record Delete(String chunkId) {
        public String encode() { return "DELETE;" + chunkId; }

        public static Delete decode(String linha) throws FormatoInvalido {
            String[] p = campos(linha, 2);
            if (!"DELETE".equals(p[0]) || p[1].isEmpty()) throw new FormatoInvalido("esperava DELETE;<chunkId>");
            return new Delete(p[1]);
        }
    }

    public record Manifesto(int versao, String chunkId, int versaoChave,
                            String saltB64, String nonceB64, String dadosB64) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";"
                    + saltB64 + ";" + nonceB64 + ";" + dadosB64;
        }

        public static Manifesto decode(String linha) throws FormatoInvalido {
            String[] p = campos(linha, 7);
            if (!"MANIFESTO".equals(p[0]))
                throw new FormatoInvalido("esperava MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>");
            long versao = inteiro(p[1], "versao");
            long kv = inteiro(p[3], "versaoChave");
            if (versao < 1 || versao > Integer.MAX_VALUE) throw new FormatoInvalido("versao inválida: " + versao);
            if (kv < 1 || kv > Integer.MAX_VALUE) throw new FormatoInvalido("versaoChave inválida: " + kv);
            if (p[2].isEmpty() || p[4].isEmpty() || p[5].isEmpty() || p[6].isEmpty())
                throw new FormatoInvalido("MANIFESTO com campos vazios");
            return new Manifesto((int) versao, p[2], (int) kv, p[4], p[5], p[6]);
        }
    }

    public record ManifestoPedido(String pedido) {
        public String encode() { return "MANIFESTO?;" + pedido; }

        public static ManifestoPedido decode(String linha) throws FormatoInvalido {
            String[] p = campos(linha, 2);
            if (!"MANIFESTO?".equals(p[0]) || p[1].isEmpty())
                throw new FormatoInvalido("esperava MANIFESTO?;<pedido>");
            return new ManifestoPedido(p[1]);
        }
    }

    public record InventarioPedido(String pedido) {
        public String encode() { return "INVENTARIO?;" + pedido; }

        public static InventarioPedido decode(String linha) throws FormatoInvalido {
            String[] p = campos(linha, 2);
            if (!"INVENTARIO?".equals(p[0]) || p[1].isEmpty())
                throw new FormatoInvalido("esperava INVENTARIO?;<pedido>");
            return new InventarioPedido(p[1]);
        }
    }

    public record PossePedido(String pedido, String chunkId, long inicio, int comprimento,
                              String nonceB64) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";" + comprimento + ";" + nonceB64;
        }

        public static PossePedido decode(String linha) throws FormatoInvalido {
            String[] p = campos(linha, 6);
            if (!"POSSE?".equals(p[0]))
                throw new FormatoInvalido("esperava POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>");
            long inicio = inteiro(p[3], "inicio");
            long comprimento = inteiro(p[4], "comprimento");
            if (inicio < 0) throw new FormatoInvalido("inicio negativo: " + inicio);
            if (comprimento < 1 || comprimento > Integer.MAX_VALUE)
                throw new FormatoInvalido("comprimento inválido: " + comprimento);
            if (p[1].isEmpty() || p[2].isEmpty() || p[5].isEmpty())
                throw new FormatoInvalido("POSSE? com campos vazios");
            return new PossePedido(p[1], p[2], inicio, (int) comprimento, p[5]);
        }
    }

    public static Set<String> semRepeticoes(Collection<String> ids) {
        return new LinkedHashSet<>(ids);
    }
}
