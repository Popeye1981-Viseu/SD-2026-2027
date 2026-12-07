package tpf;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import java.nio.file.Path;

/**
 * Recuperação parcial e total (E2-04, partes 2 e 3).
 *
 * A recuperação lê SEMPRE das réplicas: nunca de selados/ nem de registos.log.
 * O hash é verificado antes de decifrar, tanto nos chunks (ChunkCrypto.abrir)
 * como nos manifestos (Manifestos.abrir).
 */
public final class Recovery {

    @FunctionalInterface
    public interface Publicador { int publicar(String topico, String mensagem); }

    public record Falha(String chunkId, String replica, String motivo) {}

    public record Resultado(List<Registo> registos, List<String> replicasUsadas,
                            List<Falha> falhas, List<String> intervalosEmFalta) {}

    public record Resumo(long lsnDe, long lsnAte, int nRegistos, long versaoManifesto,
                         int chunks, List<Falha> falhas) {}

    private final Catalog catalogo;
    private final ReplicaRegistry replicas;
    private final Pedidos pedidos;
    private final Publicador publicador;
    private final byte[] chaveMestra;
    private final Eventos eventos;
    private final LogRegistos log;
    private final long ackTimeoutMs;
    private final Path pastaDados;

    private volatile BiConsumer<String, List<String>> aplicarInventario;

    // Recolha de manifestos (não têm campo <pedido>: correlação por janela).
    private final List<Wire.Manifesto> manifestosRecebidos = new ArrayList<>();
    private volatile boolean aRecolher;

    public Recovery(Catalog catalogo, ReplicaRegistry replicas, Pedidos pedidos,
                    Publicador publicador, byte[] chaveMestra, Eventos eventos,
                    LogRegistos log, long ackTimeoutMs, Path pastaDados) {
        this.catalogo = catalogo;
        this.replicas = replicas;
        this.pedidos = pedidos;
        this.publicador = publicador;
        this.chaveMestra = chaveMestra.clone();
        this.eventos = eventos;
        this.log = log;
        this.ackTimeoutMs = ackTimeoutMs;
        this.pastaDados = pastaDados;
    }

    public void setAplicarInventario(BiConsumer<String, List<String>> f) {
        this.aplicarInventario = f;
    }

    /** Chamado pelo LeaderBot quando chega um MANIFESTO de uma réplica. */
    public void onManifesto(Wire.Manifesto m) {
        if (m == null || !aRecolher) return;
        synchronized (manifestosRecebidos) { manifestosRecebidos.add(m); }
    }

    // ------------------------------------------------------------------
    // Recuperação parcial
    // ------------------------------------------------------------------

    public Resultado recuperar(long lsnDe, long lsnAte) {
        List<Registo> out = new ArrayList<>();
        List<String> usadas = new ArrayList<>();
        List<Falha> falhas = new ArrayList<>();
        List<String> emFalta = new ArrayList<>();

        for (Catalog.EntradaCatalogo e : catalogo.chunksEntre(lsnDe, lsnAte)) {
            byte[] claro = pedirChunk(e.chunkId(), usadas, falhas);
            if (claro == null) {
                emFalta.add(e.lsnDe() + "-" + e.lsnAte());
                continue;
            }
            try {
                for (Registo r : Chunk.lerInverso(claro)) {
                    if (r.lsn() >= lsnDe && r.lsn() <= lsnAte) out.add(r);
                }
            } catch (Chunk.CorrupcaoException ex) {
                eventos.registar("ERRO", "chunk " + e.chunkId() + " ilegível: " + ex.getMessage());
                emFalta.add(e.lsnDe() + "-" + e.lsnAte());
            }
        }

        out.sort(Comparator.comparingLong(Registo::lsn));
        if (!emFalta.isEmpty()) {
            eventos.registar("ERRO", "recuperação " + lsnDe + "-" + lsnAte
                    + ": LSN em falta " + String.join(", ", emFalta));
        }
        return new Resultado(List.copyOf(out), List.copyOf(usadas), List.copyOf(falhas),
                List.copyOf(emFalta));
    }

    // ------------------------------------------------------------------
    // Recuperação total
    // ------------------------------------------------------------------

    public Resumo recuperarTudo() throws IOException {
        String pedido = pedidos.novo(Pedidos.Tipo.INVENTARIO);

        // 1. Recolher manifestos
        synchronized (manifestosRecebidos) { manifestosRecebidos.clear(); }
        aRecolher = true;
        publicar(Wire.TOPICO_CTL, new Wire.ManifestoPedido(pedido).encode());
        try {
            Thread.sleep(Wire.ESPERA_MANIFESTO_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        aRecolher = false;

        List<Wire.Manifesto> recebidos;
        synchronized (manifestosRecebidos) { recebidos = List.copyOf(manifestosRecebidos); }

        // 2. Escolher a versão mais alta que AUTENTICA (as antigas autenticam: são só velhas)
        recebidos.sort(Comparator.comparingInt(Wire.Manifesto::versao).reversed());
        Catalog recuperado = null;
        long versao = 0;
        for (Wire.Manifesto m : recebidos) {
            try {
                byte[] claro = Manifestos.abrir(chaveMestra, m);
                recuperado = Catalog.deManifesto(claro, pastaDados);
                versao = m.versao();
                eventos.registar("MANIFESTO-ACEITE", "v" + m.versao() + " (" + recebidos.size()
                        + " recebidos)");
                break;
            } catch (ChunkCrypto.CifraException | IOException e) {
                eventos.registar("ERRO", "manifesto v" + m.versao() + " rejeitado: " + e.getMessage());
            }
        }
        if (recuperado == null) {
            throw new IOException("nenhum manifesto autenticou; a recuperação total é impossível");
        }

        catalogo.substituirPor(recuperado);

        // 3. Inventários para incorporar alterações posteriores ao manifesto
        String pedidoInv = pedidos.novo(Pedidos.Tipo.INVENTARIO);
        publicar(Wire.TOPICO_CTL, new Wire.InventarioPedido(pedidoInv).encode());
        try {
            Thread.sleep(ackTimeoutMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // 4. Obter todos os chunks e reconstruir o log
        List<Registo> registos = new ArrayList<>();
        List<Falha> falhas = new ArrayList<>();
        for (Catalog.EntradaCatalogo e : catalogo.entradas()) {
            byte[] claro = pedirChunk(e.chunkId(), null, falhas);
            if (claro == null) {
                falhas.add(new Falha(e.chunkId(), "-", "chunk irrecuperável"));
                continue;
            }
            try {
                registos.addAll(Chunk.lerInverso(claro));
            } catch (Chunk.CorrupcaoException ex) {
                falhas.add(new Falha(e.chunkId(), "-", "chunk ilegível: " + ex.getMessage()));
            }
        }
        registos.sort(Comparator.comparingLong(Registo::lsn));

        long lsnDe = registos.isEmpty() ? 0 : registos.get(0).lsn();
        long lsnAte = registos.isEmpty() ? 0 : registos.get(registos.size() - 1).lsn();

        if (log != null) {
            log.reescrever(registos);       // atómico; retoma no LSN seguinte
        }
        catalogo.gravarAtomico();

        eventos.registar("RECUPERADO", lsnDe + ";" + lsnAte + ";" + registos.size());
        return new Resumo(lsnDe, lsnAte, registos.size(), versao, catalogo.total(), List.copyOf(falhas));
    }

    // ------------------------------------------------------------------
    // Pedido de um chunk a partir das réplicas
    // ------------------------------------------------------------------

    /** Texto em claro do chunk (hash e GCM já verificados), ou null. */
    public byte[] pedirChunk(String chunkId) {
        return pedirChunk(chunkId, null, new ArrayList<>());
    }

    /** Texto CIFRADO do chunk, para a reparação poder reenviá-lo sem decifrar. */
    public byte[] pedirChunkCifrado(String chunkId) {
        Wire.Data d = pedirData(chunkId, null, new ArrayList<>());
        return d == null ? null : Base64.getDecoder().decode(d.dadosB64());
    }

    /** Cabeçalho público (.hdr) do chunk tal como a réplica o devolveu. */
    public byte[] hdrDoChunk(String chunkId) {
        Wire.Data d = pedirData(chunkId, null, new ArrayList<>());
        if (d == null) return null;
        String linha = d.versaoChave() + ";" + d.saltB64() + ";" + d.nonceB64() + "\n";
        return linha.getBytes(java.nio.charset.StandardCharsets.UTF_8);
    }

    private byte[] pedirChunk(String chunkId, List<String> usadas, List<Falha> falhas) {
        Wire.Data d = pedirData(chunkId, usadas, falhas);
        if (d == null) return null;
        try {
            byte[] cifrado = Base64.getDecoder().decode(d.dadosB64());
            ChunkCrypto.Metadados meta = new ChunkCrypto.Metadados(d.versaoChave(),
                    Base64.getDecoder().decode(d.saltB64()),
                    Base64.getDecoder().decode(d.nonceB64()));
            byte[] claro = ChunkCrypto.abrir(chaveMestra, chunkId, meta, cifrado);
            if (usadas != null) usadas.add(d.replica());
            return claro;
        } catch (ChunkCrypto.CifraException | IllegalArgumentException e) {
            eventos.registar("INTEGRIDADE", chunkId + ";" + d.replica());
            falhas.add(new Falha(chunkId, d.replica(), e.getMessage()));
            return null;
        }
    }

    private Wire.Data pedirData(String chunkId, List<String> usadas, List<Falha> falhas) {
        Set<String> mortas = new LinkedHashSet<>();
        for (ReplicaRegistry.ReplicaInfo info : replicas.listar()) {
            if (info.estado() == Estado.MORTA) mortas.add(info.id());
        }

        List<String> copias = new ArrayList<>(catalogo.copiasNaoMortas(chunkId, mortas));
        // Ordenadas pela recência do último heartbeat: o melhor indicador de resposta.
        copias.sort(Comparator.comparingLong(id -> {
            ReplicaRegistry.ReplicaInfo info = replicas.info(id);
            return info == null ? Long.MIN_VALUE : -info.ultimoHb();
        }));

        for (String id : copias) {
            String pedido = pedidos.novo(Pedidos.Tipo.DATA);
            CompletableFuture<Wire.Data> espera = pedidos.esperarData(pedido);
            if (publicar(Wire.topicReplica(id), new Wire.Fetch(pedido, chunkId).encode()) <= 0) {
                pedidos.cancelar(pedido);
                continue;
            }
            Wire.Data d = Pedidos.aguardar(espera, ackTimeoutMs);
            pedidos.cancelar(pedido);

            if (d == null) {
                falhas.add(new Falha(chunkId, id, "sem resposta"));
                continue;
            }
            if (!d.chunkId().equals(chunkId)) {
                falhas.add(new Falha(chunkId, id, "DATA de outro chunk"));
                continue;
            }
            return d;
        }
        return null;
    }

    private int publicar(String topico, String mensagem) {
        try {
            return publicador.publicar(topico, mensagem);
        } catch (RuntimeException e) {
            eventos.registar("ERRO", "publicação em " + topico + ": " + e.getMessage());
            return 0;
        }
    }
}