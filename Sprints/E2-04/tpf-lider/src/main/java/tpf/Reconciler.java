package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.IntSupplier;

/**
 * Reconciliador periódico (E2-04, objetivo 5).
 *
 * Cada ronda, por esta ordem:
 *   1. repõe as cópias em falta (repararSubreplicados);
 *   2. remove as cópias em excesso (removerExcesso);
 *   3. desafia a posse de um chunk, um por ronda (desafiarPosse);
 *   4. publica o manifesto, por tempo ou por alteração ao catálogo (publicarManifesto).
 *
 * As cópias de uma réplica SUSPEITA CONTAM: uma máquina que reinicia ou perde
 * rede por pouco tempo não deve provocar reparações. Só MORTA faz disparar
 * SUBREPLICADO.
 *
 * A reparação usa `selados/` quando os bytes lá estão e, quando não estão,
 * pede-os por FETCH a uma réplica viva — sempre com o hash verificado antes de
 * serem reenviados (Recovery.pedirCifrado). O STORE da reparação entra pelo
 * caminho da E2-03 (LeaderBot.enviarReparacao), para que o ACK seja validado e a
 * cópia passe a constar do catálogo.
 *
 * Concorrência: o reconciliador corre numa thread própria e só toca em
 * estruturas sincronizadas (Catalog, ReplicaRegistry) e em Pedidos, cuja espera
 * acontece FORA dos locks do LeaderBot.
 */
public final class Reconciler {

    /** Publicação de uma mensagem num tópico (o hub real ou um fake de teste). */
    @FunctionalInterface
    public interface Publicador {
        int publicar(String topico, String mensagem);
    }

    /** Pedido de reparação ao líder; reutiliza colocação, reservas e validação de ACK. */
    @FunctionalInterface
    public interface Reparador {
        boolean enviarReparacao(String chunkId, long tamanho, String destino,
                                String binB64, String hdrB64);
    }

    /** Bytes de um chunk prontos a reenviar, com a proveniência registada. */
    private record Bytes(String origem, String binB64, String hdrB64) {}

    private final Catalog catalogo;
    private final ReplicaRegistry replicas;
    private final Recovery recovery;
    private final Pedidos pedidos;
    private final Manifestos manifestos;
    private final Desafios desafios;
    private final Path pastaDados;
    private final byte[] chaveMestra;
    private final Eventos eventos;
    private final Publicador publicador;
    private final Reparador reparador;
    private final IntSupplier fatorR;
    private final long ackTimeoutMs;
    private final SecureRandom rng = new SecureRandom();

    private final ScheduledExecutorService agendador;

    private volatile boolean fechado;
    private long ultimaPublicacao;
    private long mutacoesPublicadas = -1;

    public Reconciler(Catalog catalogo, ReplicaRegistry replicas, Recovery recovery, Pedidos pedidos,
                      Manifestos manifestos, Desafios desafios, Path pastaDados,
                      byte[] chaveMestra, Eventos eventos, Publicador publicador,
                      Reparador reparador, IntSupplier fatorR, long ackTimeoutMs) {
        if (catalogo == null) throw new IllegalArgumentException("catálogo nulo");
        if (replicas == null) throw new IllegalArgumentException("registo de réplicas nulo");
        if (manifestos == null) throw new IllegalArgumentException("manifestos nulos");
        if (desafios == null) throw new IllegalArgumentException("desafios nulos");
        if (pastaDados == null) throw new IllegalArgumentException("pasta nula");
        if (chaveMestra == null || chaveMestra.length != 32) {
            throw new IllegalArgumentException("a chave mestra tem de ter 32 bytes");
        }
        if (eventos == null) throw new IllegalArgumentException("eventos nulos");
        if (publicador == null) throw new IllegalArgumentException("publicador nulo");
        if (reparador == null) throw new IllegalArgumentException("reparador nulo");
        if (fatorR == null) throw new IllegalArgumentException("fatorR nulo");
        if (ackTimeoutMs <= 0) throw new IllegalArgumentException("ackTimeoutMs tem de ser > 0");

        this.catalogo = catalogo;
        this.replicas = replicas;
        this.recovery = recovery;
        this.pedidos = pedidos;
        this.manifestos = manifestos;
        this.desafios = desafios;
        this.pastaDados = pastaDados;
        this.chaveMestra = chaveMestra.clone();
        this.eventos = eventos;
        this.publicador = publicador;
        this.reparador = reparador;
        this.fatorR = fatorR;
        this.ackTimeoutMs = ackTimeoutMs;
        this.agendador = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "tpf-reconciler");
            t.setDaemon(true);
            return t;
        });
    }

    // ------------------------------------------------------------------
    // Ciclo de vida
    // ------------------------------------------------------------------

    public void arrancar() {
        agendador.scheduleAtFixedRate(this::ronda, Wire.RECONCILIACAO_MS, Wire.RECONCILIACAO_MS,
                TimeUnit.MILLISECONDS);
    }

    public void fechar() {
        fechado = true;
        agendador.shutdownNow();
    }

    /**
     * Uma ronda completa. Uma exceção é registada e a ronda seguinte acontece:
     * um erro de I/O pontual não pode desligar a manutenção do arquivo.
     */
    public void ronda() {
        if (fechado) return;
        long inicio = System.currentTimeMillis();
        try {
            repararSubreplicados();
            removerExcesso();
            desafiarPosse();
            publicarManifesto();
        } catch (IOException | RuntimeException e) {
            registar("ERRO", "ronda do reconciliador: " + e.getMessage());
        } finally {
            registar("RONDA-RECONCILIACAO", (System.currentTimeMillis() - inicio) + " ms");
        }
    }

    // ------------------------------------------------------------------
    // 1. Reposição das cópias em falta
    // ------------------------------------------------------------------

    private void repararSubreplicados() throws IOException {
        final int r = fatorR.getAsInt();
        final Set<String> mortas = mortas();

        List<Catalog.EntradaCatalogo> fila = new ArrayList<>();
        for (Catalog.EntradaCatalogo e : catalogo.entradas()) {
            if (fechado) return;
            int vivas = catalogo.copiasNaoMortas(e.chunkId(), mortas).size();
            if (vivas < r) {
                registar("SUBREPLICADO", e.chunkId() + " " + vivas + "/" + r);
                fila.add(e);
            }
        }
        if (fila.isEmpty()) return;

        // Menos cópias primeiro: o chunk mais degradado é o mais urgente.
        fila.sort(Comparator.comparingInt(e -> catalogo.copiasNaoMortas(e.chunkId(), mortas).size()));

        int feitas = 0;
        for (Catalog.EntradaCatalogo e : fila) {
            if (fechado || feitas >= Wire.REPARACOES_POR_RONDA) break;

            int vivas = catalogo.copiasNaoMortas(e.chunkId(), mortas).size();
            if (vivas >= r) continue;                    // já foi reparado nesta ronda

            List<String> escolhidas = replicas.reserveAndChoose(e.chunkId(), e.tamanho(), 1,
                    catalogo.copias(e.chunkId()));
            if (escolhidas.isEmpty()) continue;          // sem destino com espaço
            String destino = escolhidas.get(0);

            Bytes bytes = bytesDoChunk(e.chunkId());
            if (bytes == null) {
                replicas.libertar(destino, e.tamanho());
                registar("ERRO", "reparação de " + e.chunkId()
                        + ": não foi possível obter os bytes (selados/ e réplicas)");
                continue;
            }

            if (!reparador.enviarReparacao(e.chunkId(), e.tamanho(), destino,
                    bytes.binB64(), bytes.hdrB64())) {
                replicas.libertar(destino, e.tamanho());
                continue;
            }

            registar("REPARACAO", e.chunkId() + ";" + bytes.origem() + ";" + destino);
            feitas++;
        }
    }

    /**
     * Bytes do chunk: `selados/` se lá estiverem e o hash conferir; caso
     * contrário FETCH a uma réplica viva.
     *
     * O `Recovery.pedirCifrado` devolve o par bin+hdr de uma cópia já verificada
     * (hash do texto cifrado conferido antes de a aceitar), numa única ida à rede
     * — o `.hdr` vem na mesma resposta `DATA`, pelo que não há duas chamadas nem
     * risco de o par vir de réplicas diferentes.
     */
    private Bytes bytesDoChunk(String chunkId) {
        Path pasta = pastaDados.resolve(Sealed.PASTA);
        Path bin = pasta.resolve(chunkId + Sealed.EXT_BIN);
        Path hdr = pasta.resolve(chunkId + Sealed.EXT_HDR);

        try {
            if (Files.exists(bin) && Files.exists(hdr)) {
                byte[] cifrado = Files.readAllBytes(bin);
                if (ChunkCrypto.sha256Hex(cifrado).equalsIgnoreCase(chunkId)) {
                    return new Bytes("selados",
                            Base64.getEncoder().encodeToString(cifrado),
                            Base64.getEncoder().encodeToString(Files.readAllBytes(hdr)));
                }
                registar("INTEGRIDADE", chunkId + ";selados");
            }
        } catch (IOException e) {
            registar("ERRO", "leitura de selados/" + chunkId + ": " + e.getMessage());
        }

        if (recovery == null) return null;

        Recovery.Cifrado par = recovery.pedirCifrado(chunkId);
        if (par == null) return null;

        return new Bytes("fetch", Base64.getEncoder().encodeToString(par.bin()),
                Base64.getEncoder().encodeToString(par.hdr()));
    }

    // ------------------------------------------------------------------
    // 2. Remoção do excesso
    // ------------------------------------------------------------------

    private void removerExcesso() throws IOException {
        final int r = fatorR.getAsInt();
        final Set<String> mortas = mortas();

        for (Catalog.EntradaCatalogo e : catalogo.entradas()) {
            if (fechado) return;

            List<String> copias = new ArrayList<>(e.replicas());
            copias.removeAll(mortas);                    // uma MORTA não se apaga
            if (copias.size() <= r) continue;

            int excesso = copias.size() - r;
            registar("EXCESSO", e.chunkId() + " " + copias.size() + "/" + r
                    + " (remover " + excesso + ")");

            // Menos espaço livre primeiro; réplicas sem informação vão para o fim.
            copias.sort(Comparator.comparingLong(id -> {
                Long livre = replicas.livre(id);
                return livre == null ? Long.MAX_VALUE : livre;
            }));

            for (int i = 0; i < excesso; i++) {
                String alvo = copias.get(i);
                if (publicar(Wire.topicReplica(alvo), new Wire.Delete(e.chunkId()).encode()) <= 0) {
                    registar("ERRO", "DELETE " + e.chunkId() + " -> " + alvo
                            + ": nenhuma ligação subscrita");
                    continue;
                }
                catalogo.removerReplica(e.chunkId(), alvo);
                registar("REMOVIDO", e.chunkId() + " " + alvo);
            }
        }
    }

    // ------------------------------------------------------------------
    // 3. Desafios de posse
    // ------------------------------------------------------------------

    private void desafiarPosse() throws IOException {
        if (fechado || pedidos == null || desafios.total() == 0) return;

        final Set<String> mortas = mortas();
        List<String[]> pares = new ArrayList<>();
        for (Catalog.EntradaCatalogo e : catalogo.entradas()) {
            for (String id : e.replicas()) {
                if (!mortas.contains(id)) pares.add(new String[]{e.chunkId(), id});
            }
        }
        if (pares.isEmpty()) return;

        String[] par = pares.get(rng.nextInt(pares.size()));
        Desafios.Desafio d = desafios.sortear(par[0]);
        if (d == null) return;                           // este chunk já não tem desafios

        String pedido = pedidos.novo(Pedidos.Tipo.POSSE);
        CompletableFuture<Wire.Posse> espera = pedidos.esperarPosse(pedido);

        Wire.PossePedido msg = new Wire.PossePedido(pedido, d.chunkId(), d.inicio(),
                d.comprimento(), d.nonceB64());

        if (publicar(Wire.topicReplica(par[1]), msg.encode()) <= 0) {
            pedidos.cancelar(pedido);
            return;
        }

        Wire.Posse resposta = Pedidos.aguardar(espera, ackTimeoutMs);
        pedidos.cancelar(pedido);

        if (resposta == null) {
            registar("POSSE_FALHOU", d.chunkId() + " " + par[1] + " (sem resposta)");
            catalogo.removerReplica(d.chunkId(), par[1]);
            return;
        }
        if (!resposta.sha256().equalsIgnoreCase(d.esperado())) {
            registar("POSSE_FALHOU", d.chunkId() + " " + par[1] + " (hash divergente)");
            catalogo.removerReplica(d.chunkId(), par[1]);
        }
    }

    // ------------------------------------------------------------------
    // 4. Publicação do manifesto
    // ------------------------------------------------------------------

    private void publicarManifesto() throws IOException {
        long agora = System.currentTimeMillis();
        boolean mudou = catalogo.mutacoes() != mutacoesPublicadas;

        if (!mudou && agora - ultimaPublicacao < Wire.MANIFESTO_MS) return;

        byte[] claro = catalogo.paraManifesto();

        ChunkCrypto.Cifrado cif;
        try {
            cif = Manifestos.cifrar(chaveMestra, claro);
        } catch (ChunkCrypto.CifraException e) {
            registar("ERRO", "manifesto: falha ao cifrar: " + e.getMessage());
            return;
        }

        long versao = manifestos.proximaVersao();
        Wire.Manifesto msg = new Wire.Manifesto((int) versao, cif.chunkId(),
                cif.meta().keyVersion(),
                Base64.getEncoder().encodeToString(cif.meta().salt()),
                Base64.getEncoder().encodeToString(cif.meta().nonce()),
                Base64.getEncoder().encodeToString(cif.textoCifrado()));

        String linha = msg.encode();
        if (linha.length() > 3_500_000) {
            // O hub limita cada trama a 4 MiB; falhar aqui é melhor do que perder o manifesto.
            registar("ERRO", "manifesto v" + versao + " demasiado grande (" + linha.length()
                    + " bytes); aumente TAMANHO_MAX_TRAMA ou reduza o catálogo");
            return;
        }

        int enviados = 0;
        for (ReplicaRegistry.ReplicaInfo info : replicas.listar()) {
            if (info.estado() == Estado.MORTA) continue;
            enviados += publicar(Wire.topicReplica(info.id()), linha);
        }

        registar("MANIFESTO", String.valueOf(versao));
        ultimaPublicacao = agora;
        mutacoesPublicadas = catalogo.mutacoes();

        if (enviados == 0) registar("ERRO", "manifesto v" + versao + ": nenhuma réplica viva");
    }

    // ------------------------------------------------------------------
    // INVENTARIO (chamado pelo LeaderBot, também na recuperação total)
    // ------------------------------------------------------------------

    /**
     * Aplica um inventário: acrescenta cópias de chunks conhecidos que ainda não
     * estavam registadas e manda apagar os chunks que o catálogo não conhece.
     * Registar REGRESSO quando a réplica estava MORTA é o que documenta o ensaio
     * 11(a) (A regressa com o manifesto v1).
     */
    public synchronized void onInventario(String replica, List<String> chunkIds) {
        if (replica == null || chunkIds == null) return;

        Estado anterior = replicas.estado(replica);
        boolean estavaMorta = anterior == Estado.MORTA;

        for (String id : chunkIds) {
            try {
                if (catalogo.conhece(id)) {
                    if (!catalogo.copias(id).contains(replica)) {
                        catalogo.adicionarReplica(id, replica);
                        registar("ACK", id + " " + replica + " (inventário)");
                    }
                } else {
                    if (publicar(Wire.topicReplica(replica), new Wire.Delete(id).encode()) > 0) {
                        registar("REMOVIDO", id + " " + replica + " (desconhecido no catálogo)");
                    }
                }
            } catch (IOException e) {
                registar("ERRO", "inventário de " + replica + ": " + e.getMessage());
            }
        }

        if (estavaMorta) registar("REGRESSO", replica);
    }

    // ------------------------------------------------------------------
    // Auxiliares
    // ------------------------------------------------------------------

    /** Réplicas em MORTA segundo o registo (SUSPEITA e VIVA não contam aqui). */
    private Set<String> mortas() {
        Set<String> out = new HashSet<>();
        for (ReplicaRegistry.ReplicaInfo info : replicas.listar()) {
            boolean morta = Falhas.ativa(4)
                    ? info.estado() != Estado.VIVA          // Falha 4: SUSPEITA conta como perdida
                    : info.estado() == Estado.MORTA;
            if (morta) out.add(info.id());
        }
        return out;
    }

    private int publicar(String topico, String mensagem) {
        try {
            return publicador.publicar(topico, mensagem);
        } catch (RuntimeException e) {
            registar("ERRO", "publicação em " + topico + ": " + e.getMessage());
            return 0;
        }
    }

    private void registar(String evento, String detalhe) {
        eventos.registar(evento, detalhe);
    }
}