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
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

/**
 * Catálogo do líder: onde está cada chunk.
 *
 *   chunkId;lsnDe;lsnAte;tamanho;replicas;estado
 *
 * E2-04: R passa a ser mutável (/config r), o catálogo sabe serializar-se para
 * manifesto (paraManifesto/deManifesto), aceita cópias vindas de INVENTARIO
 * (adicionarReplica), remove cópias (removerReplica e DELETE), responde a
 * intervalos de LSN (chunksEntre) e sabe quais as cópias em réplicas não mortas.
 *
 * Todas as alterações reescrevem catalogo.txt atomicamente.
 */
public final class Catalog {

    public static final String FICHEIRO = "catalogo.txt";

    public enum Estado { SELADO, DURAVEL }

    /** Contagens pedidas por /estado. */
    public record Contagens(int menosR, int exatamenteR, int maisR) {}

    public static final class EntradaCatalogo {
        private final String chunkId;
        private final long lsnDe;
        private final long lsnAte;
        private final long tamanho;
        private final Set<String> replicas = new LinkedHashSet<>();
        private Estado estado;

        EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho, Estado estado) {
            if (chunkId == null || chunkId.isEmpty()) throw new IllegalArgumentException("chunkId vazio");
            if (lsnDe < 1 || lsnAte < lsnDe)
                throw new IllegalArgumentException("intervalo de LSN inválido: " + lsnDe + "-" + lsnAte);
            if (tamanho < 0) throw new IllegalArgumentException("tamanho negativo");
            this.chunkId = chunkId;
            this.lsnDe = lsnDe;
            this.lsnAte = lsnAte;
            this.tamanho = tamanho;
            this.estado = estado;
        }

        public String chunkId() { return chunkId; }
        public long lsnDe() { return lsnDe; }
        public long lsnAte() { return lsnAte; }
        public long tamanho() { return tamanho; }
        public Estado estado() { return estado; }
        public Set<String> replicas() { return Set.copyOf(replicas); }
        public int numeroCopias() { return replicas.size(); }

        EntradaCatalogo copia() {
            EntradaCatalogo c = new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, estado);
            c.replicas.addAll(replicas);
            return c;
        }
    }

    private final Path pasta;
    private final Path ficheiro;
    private final int wMin;
    private volatile int r;
    private final Map<String, EntradaCatalogo> chunks = new LinkedHashMap<>();
    private long mutacoes;      // contador de alterações, para o reconciliador

    private Catalog(Path pasta, int r, int wMin) {
        if (pasta == null) throw new IllegalArgumentException("pasta nula");
        this.pasta = pasta;
        this.ficheiro = pasta.resolve(FICHEIRO);
        this.r = r;
        this.wMin = wMin;
    }

    public static Catalog vazio(Path pasta) { return vazio(pasta, Wire.R, Wire.W_MIN); }

    static Catalog vazio(Path pasta, int r, int wMin) { return new Catalog(pasta, r, wMin); }

    public static Catalog carregar(Path pasta) throws IOException {
        return carregar(pasta, Wire.R, Wire.W_MIN);
    }

    static Catalog carregar(Path pasta, int r, int wMin) throws IOException {
        Catalog c = new Catalog(pasta, r, wMin);
        if (!Files.exists(c.ficheiro)) return c;
        for (EntradaCatalogo e : c.analisar(Files.readString(c.ficheiro, StandardCharsets.UTF_8))) {
            if (c.chunks.putIfAbsent(e.chunkId, e) != null)
                throw new IOException(FICHEIRO + ": chunkId repetido (" + e.chunkId + ")");
        }
        return c;
    }

    /** Reconstrói o catálogo a partir do texto em claro de um manifesto. */
    public static Catalog deManifesto(byte[] claro, Path pasta) throws IOException {
        return deManifesto(claro, pasta, Wire.R, Wire.W_MIN);
    }

    static Catalog deManifesto(byte[] claro, Path pasta, int r, int wMin) throws IOException {
        if (claro == null) throw new IOException("manifesto vazio");
        Catalog c = new Catalog(pasta, r, wMin);
        for (EntradaCatalogo e : c.analisar(new String(claro, StandardCharsets.UTF_8))) {
            if (c.chunks.putIfAbsent(e.chunkId, e) != null)
                throw new IOException("manifesto: chunkId repetido (" + e.chunkId + ")");
        }
        return c;
    }

    private List<EntradaCatalogo> analisar(String texto) throws IOException {
        List<EntradaCatalogo> out = new ArrayList<>();
        String[] linhas = texto.split("\n", -1);
        int numero = 0;
        for (String linha : linhas) {
            numero++;
            if (linha.isEmpty()) {
                if (numero >= linhas.length) continue;      // '\n' final
                throw new IOException(FICHEIRO + ", linha " + numero + ": linha vazia");
            }
            out.add(analisarLinha(linha, numero));
        }
        return out;
    }

    private EntradaCatalogo analisarLinha(String linha, int numero) throws IOException {
        String[] p = linha.split(";", -1);
        if (p.length != 6) {
            throw new IOException(FICHEIRO + ", linha " + numero
                    + ": esperava 6 campos (chunkId;lsnDe;lsnAte;tamanho;replicas;estado), encontrei " + p.length);
        }
        try {
            if (p[0].isEmpty()) throw new IllegalArgumentException("chunkId vazio");
            EntradaCatalogo e = new EntradaCatalogo(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]),
                    Long.parseLong(p[3]), Estado.valueOf(p[5]));
            if (!p[4].isEmpty()) {
                for (String id : p[4].split(",", -1)) {
                    if (id.isEmpty()) throw new IllegalArgumentException("réplica vazia na lista");
                    e.replicas.add(id);
                }
            }
            return e;
        } catch (IllegalArgumentException ex) {
            throw new IOException(FICHEIRO + ", linha " + numero + ": " + ex.getMessage(), ex);
        }
    }

    // ------------------------------------------------------------------
    // Parâmetros
    // ------------------------------------------------------------------

    public int r() { return r; }

    public int wMin() { return wMin; }

    /** /config r: o catálogo e o reconciliador passam a convergir para o novo R. */
    public synchronized void setR(int novo) {
        if (novo < 1) throw new IllegalArgumentException("R tem de ser >= 1");
        this.r = novo;
        mutacoes++;
    }

    public synchronized long mutacoes() { return mutacoes; }

    // ------------------------------------------------------------------
    // Alterações
    // ------------------------------------------------------------------

    /** Insere o chunk como SELADO e sem cópias (idempotente pelo chunkId). */
    public synchronized EntradaCatalogo adicionar(Sealed selado, long lsnDe, long lsnAte)
            throws IOException {
        if (selado == null) throw new IllegalArgumentException("chunk nulo");
        return adicionar(selado.chunkId(), lsnDe, lsnAte, selado.tamanhoCifrado(), Set.of(), Estado.SELADO);
    }

    /** Insere/hidrata um chunk (usado pela recuperação total, onde não há Sealed). */
    public synchronized EntradaCatalogo adicionar(String chunkId, long lsnDe, long lsnAte,
                                                  long tamanho, Set<String> replicas, Estado estado)
            throws IOException {
        EntradaCatalogo existente = chunks.get(chunkId);
        if (existente != null) return existente.copia();

        EntradaCatalogo e = new EntradaCatalogo(chunkId, lsnDe, lsnAte, tamanho, estado);
        if (replicas != null) e.replicas.addAll(replicas);
        chunks.put(e.chunkId, e);
        mutacoes++;
        gravarAtomico();
        return e.copia();
    }

    public synchronized boolean confirmar(String chunkId, String replica) throws IOException {
        if (chunkId == null || replica == null || replica.isEmpty()) return false;
        EntradaCatalogo e = chunks.get(chunkId);
        if (e == null) return false;

        Estado anterior = e.estado;
        boolean adicionada = e.replicas.add(replica);
        boolean mudou = adicionada;
        if (e.estado == Estado.SELADO && e.replicas.size() >= Wire.quorumDurabilidade(r, wMin)) {
            e.estado = Estado.DURAVEL;
            mudou = true;
        }
        if (mudou) {
            mutacoes++;
            try {
                gravarAtomico();
            } catch (IOException ex) {
                if (adicionada) e.replicas.remove(replica);
                e.estado = anterior;
                throw ex;
            }
        }
        return true;
    }

    /** Regista uma cópia descoberta por INVENTARIO. */
    public synchronized boolean adicionarReplica(String chunkId, String replica) throws IOException {
        return confirmar(chunkId, replica);
    }

    /** Remove uma cópia (DELETE do excesso ou POSSE_FALHOU). */
    public synchronized boolean removerReplica(String chunkId, String replica) throws IOException {
        if (chunkId == null || replica == null || replica.isEmpty()) return false;
        EntradaCatalogo e = chunks.get(chunkId);
        if (e == null || !e.replicas.remove(replica)) return false;

        mutacoes++;
        try {
            gravarAtomico();
        } catch (IOException ex) {
            // O ficheiro não mudou: a memória também não pode mudar.
            e.replicas.add(replica);
            mutacoes--;
            throw ex;
        }
        return true;
    }

    /** Substitui todo o conteúdo (recuperação total). */
    public synchronized void substituirPor(Catalog outro) throws IOException {
        if (outro == null) throw new IllegalArgumentException("catálogo nulo");
        chunks.clear();
        for (EntradaCatalogo e : outro.entradas()) {
            chunks.put(e.chunkId(), e.copia());
        }
        mutacoes++;
        gravarAtomico();
    }

    // ------------------------------------------------------------------
    // Leitura
    // ------------------------------------------------------------------

    public synchronized boolean conhece(String chunkId) { return chunks.containsKey(chunkId); }

    public synchronized Set<String> copias(String chunkId) {
        EntradaCatalogo e = chunks.get(chunkId);
        return e == null ? Set.of() : Set.copyOf(e.replicas);
    }

    /** Cópias do chunk em réplicas que não estão na lista de mortas. */
    public synchronized Set<String> copiasNaoMortas(String chunkId, Set<String> mortas) {
        EntradaCatalogo e = chunks.get(chunkId);
        if (e == null) return Set.of();
        Set<String> out = new LinkedHashSet<>(e.replicas);
        if (mortas != null) out.removeAll(mortas);
        return out;
    }

    public synchronized Estado estado(String chunkId) {
        EntradaCatalogo e = chunks.get(chunkId);
        return e == null ? null : e.estado;
    }

    public synchronized EntradaCatalogo entrada(String chunkId) {
        EntradaCatalogo e = chunks.get(chunkId);
        return e == null ? null : e.copia();
    }

    public synchronized List<EntradaCatalogo> entradas() {
        List<EntradaCatalogo> out = new ArrayList<>(chunks.size());
        for (EntradaCatalogo e : chunks.values()) out.add(e.copia());
        out.sort(Comparator.comparing(EntradaCatalogo::chunkId));
        return out;
    }

    /** Entradas que cobrem (total ou parcialmente) o intervalo pedido, por LSN. */
    public synchronized List<EntradaCatalogo> chunksEntre(long lsnDe, long lsnAte) {
        List<EntradaCatalogo> out = new ArrayList<>();
        for (EntradaCatalogo e : chunks.values()) {
            if (e.lsnAte >= lsnDe && e.lsnDe <= lsnAte) out.add(e.copia());
        }
        out.sort(Comparator.comparingLong(EntradaCatalogo::lsnDe));
        return out;
    }

    public synchronized int total() { return chunks.size(); }

    public synchronized int contar(Estado estado) {
        int n = 0;
        for (EntradaCatalogo e : chunks.values()) if (e.estado == estado) n++;
        return n;
    }

    public synchronized int subreplicados() { return contagens().menosR(); }

    public synchronized Contagens contagens() {
        int menos = 0, exatos = 0, mais = 0;
        for (EntradaCatalogo e : chunks.values()) {
            int n = e.replicas.size();
            if (n < r) menos++;
            else if (n == r) exatos++;
            else mais++;
        }
        return new Contagens(menos, exatos, mais);
    }

    public synchronized int chunksPorReplica(String replica) {
        int n = 0;
        for (EntradaCatalogo e : chunks.values()) if (e.replicas.contains(replica)) n++;
        return n;
    }

    // ------------------------------------------------------------------
    // Manifesto
    // ------------------------------------------------------------------

    /** Texto em claro do manifesto (o formato do ficheiro, ordenado por chunkId). */
    public synchronized byte[] paraManifesto() {
        return serializar().getBytes(StandardCharsets.UTF_8);
    }

    private String serializar() {
        List<EntradaCatalogo> ordenadas = new ArrayList<>(chunks.values());
        ordenadas.sort(Comparator.comparing(EntradaCatalogo::chunkId));

        StringBuilder sb = new StringBuilder();
        for (EntradaCatalogo e : ordenadas) {
            List<String> reps = new ArrayList<>(e.replicas);
            reps.sort(String::compareTo);
            sb.append(e.chunkId).append(';').append(e.lsnDe).append(';').append(e.lsnAte).append(';')
                    .append(e.tamanho).append(';').append(String.join(",", reps)).append(';')
                    .append(e.estado.name()).append('\n');
        }
        return sb.toString();
    }

    // ------------------------------------------------------------------
    // Persistência
    // ------------------------------------------------------------------

    public synchronized void gravarAtomico() throws IOException {
        Files.createDirectories(pasta);
        String texto = serializar();

        Path temporario = pasta.resolve("." + FICHEIRO + "." + UUID.randomUUID() + ".tmp");
        try {
            try (FileChannel ch = FileChannel.open(temporario, StandardOpenOption.CREATE_NEW,
                    StandardOpenOption.WRITE)) {
                ByteBuffer buf = ByteBuffer.wrap(texto.getBytes(StandardCharsets.UTF_8));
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
