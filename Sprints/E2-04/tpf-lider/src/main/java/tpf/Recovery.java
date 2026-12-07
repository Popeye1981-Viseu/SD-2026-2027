package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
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
 * A verificação é feita POR CÓPIA, dentro do ciclo de candidatas: uma réplica que
 * devolva bytes adulterados gera INTEGRIDADE e passa-se à seguinte; uma que não
 * responda gera Falha e passa-se à seguinte SEM INTEGRIDADE.
 *
 * Os pedidos difundidos em tpf-ctl (MANIFESTO? e INVENTARIO?) são REPUBLICADOS
 * durante a janela de espera: no arranque do líder nenhuma réplica está ainda
 * subscrita, porque a subscrição acontece depois da autenticação.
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
     *
     * Só retém os que ecoam o pedido emitido pela recuperação: os espontâneos
     * (pedido esp-…) das réplicas que se vão ligando são descartados, para não
     * apagarem o que ainda não está no catálogo reconstruído.
     */
    public void onInventario(Wire.Inventario inv) {
        if (inv == null) return;
        String esperado = pedidoInventario;
        if (!aRecolherInventario || esperado == null) return;   // fora da janela: ignora em silêncio

        if (!inv.pedido().equals(esperado)) {
            // Espontâneo (esp-…) ou de outro pedido: NÃO entra no catálogo.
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
        // 1. Recolher manifestos.
        //    O MANIFESTO? é republicado durante a janela: quando o líder abre o hub
        //    nenhuma réplica está ainda subscrita em tpf-ctl (a subscrição acontece
        //    depois da autenticação), pelo que uma única difusão não alcançaria ninguém.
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

        // 2. Escolher a versão mais alta que AUTENTICA (as antigas autenticam: são só velhas).
        //    A Falha 5 desliga a ordenação: aceita o primeiro manifesto que autentique.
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

        // 3. Inventários: incorporar alterações posteriores à versão do manifesto.
        //    Republicado durante a janela, como o MANIFESTO?; a correlação é feita
        //    pelo campo <pedido>, para não confundir com os inventários espontâneos.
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

        for (Wire.Inventario inv : recebidosInventario) {
            if (aplicarInventario != null) {
                aplicarInventario.accept(inv.replica(), inv.chunkIds());
            }

            // Verificação do EFEITO, não da chamada: quantas das cópias anunciadas
            // ficaram de facto registadas no catálogo. Se o callback tiver falhado
            // numa escrita, o Catalog reverteu a alteração e o ERRO correspondente
            // está no diário — logo o rácio abaixo vem mais baixo.
            int confirmadas = 0;
            for (String id : inv.chunkIds()) {
                if (catalogo.copias(id).contains(inv.replica())) confirmadas++;
            }
            eventos.registar("INVENTARIO", inv.replica() + " aplicado: " + confirmadas
                    + "/" + inv.chunkIds().size() + " cópias confirmadas no catálogo");
        }
        eventos.registar("INVENTARIO", recebidosInventario.size() + " inventários aplicados ("
                + difusoesInventario + " difusões)");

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

    /**
     * Par cifrado+hdr de uma cópia VERIFICADA, para a reparação reenviar sem
     * decifrar. Percorre as cópias por ordem de resposta e valida o hash do texto
     * cifrado antes de a aceitar; uma cópia inválida regista INTEGRIDADE e
     * passa-se à seguinte. Devolve null se nenhuma servir.
     */
    public Cifrado pedirCifrado(String chunkId) {
        List<Falha> falhas = new ArrayList<>();

        for (String id : candidatos(chunkId)) {
            Wire.Data d = pedirDataDe(id, chunkId, falhas);
            if (d == null) continue;

            byte[] cifrado;
            try {
                cifrado = Base64.getDecoder().decode(d.dadosB64());
            } catch (IllegalArgumentException e) {
                eventos.registar("INTEGRIDADE", chunkId + ";" + id);
                continue;
            }

            if (!ChunkCrypto.sha256Hex(cifrado).equalsIgnoreCase(chunkId)) {
                eventos.registar("INTEGRIDADE", chunkId + ";" + id);
                continue;                                  // hash não confere: próxima cópia
            }

            byte[] hdr = (d.versaoChave() + ";" + d.saltB64() + ";" + d.nonceB64() + "\n")
                    .getBytes(StandardCharsets.UTF_8);
            return new Cifrado(cifrado, hdr, id);
        }
        return null;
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