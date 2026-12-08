package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;

/**
 * Recuperação parcial e total (E2-04, partes 2 e 3).
 *
 * A recuperação lê SEMPRE das réplicas: nunca de selados/ nem de registos.log.
 * O hash é verificado antes de decifrar, tanto nos chunks (ChunkCrypto.abrir)
 * como nos manifestos (Manifestos.abrir).
 *
 * A verificação é feita POR CÓPIA: uma réplica que devolva bytes adulterados gera
 * INTEGRIDADE e passa-se à seguinte; uma que não responda gera Falha e passa-se à
 * seguinte SEM INTEGRIDADE.
 *
 * Os pedidos difundidos em tpf-ctl (MANIFESTO? e INVENTARIO?) são REPUBLICADOS
 * durante a janela de espera: no arranque do líder nenhuma réplica está ainda
 * subscrita, porque a subscrição acontece depois da autenticação.
 *
 * Chunks POSTERIORES ao manifesto: um chunk anunciado por inventário e ausente do
 * manifesto é mais recente do que ele (a publicação é periódica), não é lixo.
 * Durante a recuperação é obtido, decifrado para se lhe conhecer o intervalo de
 * LSN e ACRESCENTADO ao catálogo. Nunca é apagado: apagar aqui destruiria
 * exatamente o que se pretende recuperar.
 */
public final class Recovery {

    @FunctionalInterface
    public interface Publicador { int publicar(String topico, String mensagem); }

    public record Falha(String chunkId, String replica, String motivo) {}

    public record Resultado(List<Registo> registos, List<String> replicasUsadas,
                            List<Falha> falhas, List<String> intervalosEmFalta) {}

    public record Resumo(long lsnDe, long lsnAte, int nRegistos, long versaoManifesto,
                         int chunks, List<Falha> falhas) {}

    /** Par cifrado+hdr de uma cópia já verificada, para a reparação poder reenviar. */
    public record Cifrado(byte[] bin, byte[] hdr, String replica) {}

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

    // Inventários correlacionados com o pedido que a recuperação emitiu.
    private volatile String pedidoInventario;
    private volatile boolean aRecolherInventario;
    private final List<Wire.Inventario> inventariosRecebidos = new ArrayList<>();

    public Recovery(Catalog catalogo, ReplicaRegistry replicas, Pedidos pedidos,
                    Publicador publicador, byte[] chaveMestra, Eventos eventos,
                    LogRegistos log, long ackTimeoutMs, Path pastaDados) {
        if (catalogo == null) throw new IllegalArgumentException("catálogo nulo");
        if (replicas == null) throw new IllegalArgumentException("registo de réplicas nulo");
        if (pedidos == null) throw new IllegalArgumentException("pedidos nulos");
        if (publicador == null) throw new IllegalArgumentException("publicador nulo");
        if (chaveMestra == null || chaveMestra.length != 32)
            throw new IllegalArgumentException("a chave mestra tem de ter 32 bytes");
        if (eventos == null) throw new IllegalArgumentException("eventos nulos");
        if (pastaDados == null) throw new IllegalArgumentException("pasta nula");
        if (ackTimeoutMs <= 0) throw new IllegalArgumentException("ackTimeoutMs tem de ser > 0");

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

    /**
     * Chamado pelo LeaderBot quando chega um INVENTARIO durante a recuperação total.
     * Só retém os que ecoam o pedido emitido; os espontâneos (esp-…) são registados
     * e descartados, para não interferirem com o catálogo em reconstrução.
     */
    public void onInventario(Wire.Inventario inv) {
        if (inv == null) return;

        String esperado = pedidoInventario;

        if (!aRecolherInventario || esperado == null) {
            eventos.registar("INVENTARIO", inv.replica() + " ignorado: fora da janela de "
                    + "correlacao (pedido " + inv.pedido() + ")");
            return;
        }

        if (!inv.pedido().equals(esperado)) {
            eventos.registar("INVENTARIO", inv.replica() + " descartado: pedido "
                    + inv.pedido() + " != " + esperado);
            return;
        }

        eventos.registar("INVENTARIO", inv.replica() + " retido: pedido " + inv.pedido());
        synchronized (inventariosRecebidos) { inventariosRecebidos.add(inv); }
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
        // 1. Recolher manifestos, republicando o pedido durante toda a janela.
        synchronized (manifestosRecebidos) { manifestosRecebidos.clear(); }
        aRecolher = true;

        String pedidoManifesto = "m-" + System.nanoTime();
        long fimManifesto = System.currentTimeMillis() + Wire.ESPERA_MANIFESTO_MS;
        int difusoesManifesto = 0;
        int alcancadas = 0;

        while (System.currentTimeMillis() < fimManifesto) {
            alcancadas += publicar(Wire.TOPICO_CTL,
                    new Wire.ManifestoPedido(pedidoManifesto).encode());
            difusoesManifesto++;
            try {
                Thread.sleep(1_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        aRecolher = false;

        if (alcancadas == 0) {
            eventos.registar("ERRO", "recuperacao total: nenhuma replica subscrita em "
                    + Wire.TOPICO_CTL + " apos " + difusoesManifesto + " difusoes");
        }

        List<Wire.Manifesto> recebidos;
        synchronized (manifestosRecebidos) { recebidos = new ArrayList<>(manifestosRecebidos); }

        // 2. Escolher a versão mais alta que AUTENTICA. A Falha 5 desliga a ordenação.
        if (!Falhas.ativa(5)) {
            recebidos.sort(Comparator.comparingInt(Wire.Manifesto::versao).reversed());
        }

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

        // 3. Inventários: correlacionados pelo <pedido>, republicados durante a janela.
        pedidoInventario = "i-" + System.nanoTime();
        synchronized (inventariosRecebidos) { inventariosRecebidos.clear(); }
        aRecolherInventario = true;

        long fimInventario = System.currentTimeMillis() + ackTimeoutMs;
        int difusoesInventario = 0;
        while (System.currentTimeMillis() < fimInventario) {
            difusoesInventario += publicar(Wire.TOPICO_CTL,
                    new Wire.InventarioPedido(pedidoInventario).encode());
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        aRecolherInventario = false;

        List<Wire.Inventario> recebidosInventario;
        synchronized (inventariosRecebidos) {
            recebidosInventario = List.copyOf(inventariosRecebidos);
        }

        List<Falha> falhas = new ArrayList<>();

        // 3a. Chunks que o manifesto não conhece: são POSTERIORES a ele. Obtêm-se,
        //     decifram-se para se lhes conhecer o intervalo de LSN e acrescentam-se
        //     ao catálogo — nunca se apagam durante a recuperação.
        Map<String, Set<String>> anunciantes = new LinkedHashMap<>();
        for (Wire.Inventario inv : recebidosInventario) {
            for (String id : inv.chunkIds()) {
                anunciantes.computeIfAbsent(id, k -> new LinkedHashSet<>()).add(inv.replica());
            }
        }
        for (Map.Entry<String, Set<String>> e : anunciantes.entrySet()) {
            if (catalogo.conhece(e.getKey())) continue;
            incorporarDesconhecido(e.getKey(), e.getValue(), falhas);
        }

        // 3b. Aplicar os inventários (agora só há cópias de chunks conhecidos).
        for (Wire.Inventario inv : recebidosInventario) {
            // Regra: ao callback só se entregam os chunkId que JÁ estão no catálogo.
            // O onInventario do reconciliador apaga os desconhecidos; um chunk que
            // não foi possível incorporar (FETCH falhou, hash/GCM inválido) não pode
            // ser transformado em lixo. Fica na réplica e é registado como falha.
            List<String> conhecidos = new ArrayList<>();
            for (String id : inv.chunkIds()) {
                if (catalogo.conhece(id)) {
                    conhecidos.add(id);
                } else {
                    falhas.add(new Falha(id, inv.replica(),
                            "não incorporado; mantido na réplica (sem DELETE)"));
                    eventos.registar("ERRO", "chunk " + id + " anunciado por "
                            + inv.replica() + " não foi incorporado; mantido na réplica");
                }
            }

            if (aplicarInventario != null && !conhecidos.isEmpty()) {
                aplicarInventario.accept(inv.replica(), conhecidos);
            }

            int confirmadas = 0;
            for (String id : inv.chunkIds()) {
                if (catalogo.copias(id).contains(inv.replica())) confirmadas++;
            }
            eventos.registar("INVENTARIO", inv.replica() + " aplicado: " + confirmadas
                    + "/" + inv.chunkIds().size() + " cópias confirmadas no catálogo");
        }
        eventos.registar("INVENTARIO", recebidosInventario.size() + " inventários aplicados ("
                + difusoesInventario + " difusões, " + anunciantes.size() + " chunks anunciados)");

        // 4. Obter todos os chunks do catálogo e reconstruir o log
        List<Registo> registos = new ArrayList<>();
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

    /**
     * Um chunk anunciado por inventário e ausente do manifesto é POSTERIOR ao
     * manifesto (a publicação é periódica), não lixo. Obtém-no de uma das réplicas
     * que o anunciam, decifra-o para conhecer o intervalo de LSN e acrescenta-o ao
     * catálogo como DURAVEL.
     *
     * Nunca apaga: durante a recuperação, apagar um desconhecido destrói
     * precisamente os dados que se pretendem recuperar.
     *
     * Sobreposição de intervalos com entradas já conhecidas é recusada: indicaria
     * dois arquivos diferentes misturados, e não um chunk posterior.
     */
    private void incorporarDesconhecido(String chunkId, Set<String> replicas, List<Falha> falhas) {
        Cifrado par = null;
        for (String r : replicas) {
            par = pedirCifradoDe(r, chunkId, falhas);
            if (par != null) break;
        }
        if (par == null) {
            falhas.add(new Falha(chunkId, String.join(",", replicas), "anunciado mas não obtido"));
            return;
        }

        try {
            String[] h = new String(par.hdr(), StandardCharsets.UTF_8).trim().split(";", -1);
            if (h.length != 3) {
                falhas.add(new Falha(chunkId, par.replica(), "cabeçalho inválido"));
                return;
            }

            ChunkCrypto.Metadados meta = new ChunkCrypto.Metadados(
                    Integer.parseInt(h[0].trim()),
                    Base64.getDecoder().decode(h[1].trim()),
                    Base64.getDecoder().decode(h[2].trim()));

            byte[] claro = ChunkCrypto.abrir(chaveMestra, chunkId, meta, par.bin());
            List<Registo> registos = Chunk.lerInverso(claro);
            if (registos.isEmpty()) {
                falhas.add(new Falha(chunkId, par.replica(), "chunk sem registos"));
                return;
            }

            long de = registos.get(0).lsn();
            long ate = registos.get(registos.size() - 1).lsn();

            for (Catalog.EntradaCatalogo e : catalogo.entradas()) {
                if (de <= e.lsnAte() && ate >= e.lsnDe()) {
                    eventos.registar("ERRO", "chunk posterior " + chunkId + " (lsn " + de + "-"
                            + ate + ") sobrepõe-se a " + e.chunkId() + " (lsn " + e.lsnDe()
                            + "-" + e.lsnAte() + "); ignorado");
                    return;
                }
            }

            catalogo.adicionar(chunkId, de, ate, par.bin().length, replicas,
                    Catalog.Estado.DURAVEL);
            eventos.registar("RECUPERADO-POSTERIOR", chunkId + " lsn=" + de + "-" + ate
                    + " replicas=" + String.join(",", replicas));

        } catch (ChunkCrypto.CifraException | Chunk.CorrupcaoException
                 | IOException | IllegalArgumentException e) {
            falhas.add(new Falha(chunkId, par.replica(), "ilegível: " + e.getMessage()));
        }
    }

    // ------------------------------------------------------------------
    // Pedido de um chunk a partir das réplicas
    // ------------------------------------------------------------------

    /** Texto em claro do chunk (hash e GCM já verificados), ou null. */
    public byte[] pedirChunk(String chunkId) {
        return pedirChunk(chunkId, null, new ArrayList<>());
    }

    /** Par cifrado+hdr de uma cópia VERIFICADA, para a reparação reenviar sem decifrar. */
    public Cifrado pedirCifrado(String chunkId) {
        List<Falha> falhas = new ArrayList<>();
        for (String id : candidatos(chunkId)) {
            Cifrado c = pedirCifradoDe(id, chunkId, falhas);
            if (c != null) return c;
        }
        return null;
    }

    /** Como acima, mas dirigido a UMA réplica específica (usado para chunks posteriores). */
    private Cifrado pedirCifradoDe(String replica, String chunkId, List<Falha> falhas) {
        Wire.Data d = pedirDataDe(replica, chunkId, falhas);
        if (d == null) return null;

        byte[] cifrado;
        try {
            cifrado = Base64.getDecoder().decode(d.dadosB64());
        } catch (IllegalArgumentException e) {
            eventos.registar("INTEGRIDADE", chunkId + ";" + replica);
            return null;
        }

        if (!ChunkCrypto.sha256Hex(cifrado).equalsIgnoreCase(chunkId)) {
            eventos.registar("INTEGRIDADE", chunkId + ";" + replica);
            return null;
        }

        byte[] hdr = (d.versaoChave() + ";" + d.saltB64() + ";" + d.nonceB64() + "\n")
                .getBytes(StandardCharsets.UTF_8);
        return new Cifrado(cifrado, hdr, replica);
    }

    /** Cópias do chunk em réplicas não mortas, por recência de heartbeat. */
    private List<String> candidatos(String chunkId) {
        Set<String> mortas = new LinkedHashSet<>();
        for (ReplicaRegistry.ReplicaInfo info : replicas.listar()) {
            if (info.estado() == Estado.MORTA) mortas.add(info.id());
        }
        List<String> copias = new ArrayList<>(catalogo.copiasNaoMortas(chunkId, mortas));
        copias.sort(Comparator.comparingLong(id -> {
            ReplicaRegistry.ReplicaInfo info = replicas.info(id);
            return info == null ? Long.MAX_VALUE : -info.ultimoHb();
        }));
        return copias;
    }

    /** Um único FETCH a uma réplica: só trata transporte, não valida conteúdo. */
    private Wire.Data pedirDataDe(String replica, String chunkId, List<Falha> falhas) {
        String pedido = pedidos.novo(Pedidos.Tipo.DATA);
        CompletableFuture<Wire.Data> espera = pedidos.esperarData(pedido);

        if (publicar(Wire.topicReplica(replica), new Wire.Fetch(pedido, chunkId).encode()) <= 0) {
            pedidos.cancelar(pedido);
            falhas.add(new Falha(chunkId, replica, "sem ligação subscrita"));
            return null;
        }

        Wire.Data d = Pedidos.aguardar(espera, ackTimeoutMs);
        pedidos.cancelar(pedido);

        if (d == null) {                                  // timeout: NÃO é falha de integridade
            falhas.add(new Falha(chunkId, replica, "sem resposta"));
            return null;
        }
        if (!d.chunkId().equals(chunkId)) {
            falhas.add(new Falha(chunkId, replica, "DATA de outro chunk"));
            return null;
        }
        return d;
    }

    /**
     * Texto em claro do chunk, tentando as cópias por ordem.
     * Hash verificado ANTES de decifrar (ChunkCrypto.abrir); uma cópia inválida
     * regista INTEGRIDADE e passa à seguinte.
     */
    private byte[] pedirChunk(String chunkId, List<String> usadas, List<Falha> falhas) {
        for (String id : candidatos(chunkId)) {
            Wire.Data d = pedirDataDe(id, chunkId, falhas);
            if (d == null) continue;

            try {
                byte[] cifrado = Base64.getDecoder().decode(d.dadosB64());
                ChunkCrypto.Metadados meta = new ChunkCrypto.Metadados(d.versaoChave(),
                        Base64.getDecoder().decode(d.saltB64()),
                        Base64.getDecoder().decode(d.nonceB64()));

                byte[] claro = ChunkCrypto.abrir(chaveMestra, chunkId, meta, cifrado);
                if (usadas != null) usadas.add(id);
                return claro;

            } catch (ChunkCrypto.CifraException | IllegalArgumentException e) {
                eventos.registar("INTEGRIDADE", chunkId + ";" + id);
                falhas.add(new Falha(chunkId, id, e.getMessage()));
                // e continua para a cópia seguinte
            }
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