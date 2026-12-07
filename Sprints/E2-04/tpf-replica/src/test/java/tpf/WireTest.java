package tpf;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Protocolo textual da réplica (cópia mínima de Wire).
 *
 * E2-04: o HB passa a levar a versão do manifesto, o INVENTARIO passa a levar
 * <pedido> e <n>, e a réplica ganha DATA, MANIFESTO, POSSE e os descodificadores
 * de FETCH, DELETE, MANIFESTO?, INVENTARIO? e POSSE?.
 */
class WireTest {

    @Test
    void olaDePrimeiroRegistoEDeReconexao() {
        assertEquals("OLA;A", Wire.ola("A", null, null));
        assertEquals("OLA;A;Y2hhdmU=;dG9rZW4=", Wire.ola("A", "Y2hhdmU=", "dG9rZW4="));
        assertEquals("OLA;A;Y2hhdmU=", Wire.ola("A", "Y2hhdmU=", null));
    }

    @Test
    void provaSubPubHbInventarioEAck() {
        assertEquals("PROVA;A;c2ln", Wire.prova("A", "c2ln"));
        assertEquals("SUB;tpf-r-A", Wire.sub("tpf-r-A"));

        // HB: id;usados;quota;versaoManifesto (5 campos desde o E2-04).
        assertEquals("HB;A;10;20;1", Wire.hb("A", 10, 20, 1));
        assertEquals("HB;A;0;100;7", Wire.hb("A", 0, 100, 7));
        assertEquals("PUB;tpf-lider;HB;A;0;100;1",
                Wire.pub("tpf-lider", Wire.hb("A", 0, 100, 1)));

        // INVENTARIO: id;pedido;n;lista (o <n> tem de coincidir com a lista).
        assertEquals("INVENTARIO;A;p-1;2;a,b",
                Wire.inventario("A", "p-1", List.of("a", "b")));
        assertEquals("INVENTARIO;A;p-2;0;",
                Wire.inventario("A", "p-2", List.of()));

        assertEquals("ACK;A;abc;abc", Wire.ack("A", "abc", "abc"));
    }

    @Test
    void decodeDeDesafioPubEStore() throws Exception {
        assertEquals("nonce", Wire.Desafio.decode("DESAFIO;nonce").nonceB64());

        Wire.Pub pub = Wire.Pub.decode("PUB;tpf-r-A;STORE;abc;aGRy;Ymlu");
        assertEquals("tpf-r-A", pub.topico());
        assertEquals("STORE;abc;aGRy;Ymlu", pub.mensagem());

        Wire.Store store = Wire.Store.decode(pub.mensagem());
        assertEquals("abc", store.chunkId());
        assertEquals("aGRy", store.hdrB64());
        assertEquals("Ymlu", store.binB64());
    }

    @Test
    void mensagensInvalidasSaoRejeitadas() {
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Desafio.decode("DESAFIO"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Desafio.decode("OLA;x"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Pub.decode("PUB;topico"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Pub.decode("SUB;x;y"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Store.decode("STORE;a;b"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Store.decode("STORE;;b;c"));
    }

    @Test
    void tipoEConteudoAssinatura() {
        assertEquals("DESAFIO", Wire.tipo("DESAFIO;abc"));
        assertEquals("", Wire.tipo(null));
        assertEquals("tpf-registo|A|bm9uY2U=", Wire.conteudoAssinatura("A", "bm9uY2U="));
        assertEquals("tpf-r-A", Wire.topicReplica("A"));
    }

    @Test
    void semRepeticoesPreservaAOrdem() {
        assertEquals(List.of("a", "b"), List.copyOf(Wire.semRepeticoes(List.of("a", "b", "a"))));
    }

    // ------------------------------------------------------------------
    // E2-04
    // ------------------------------------------------------------------

    @Test
    void pedidosDoLiderSaoDescodificados() throws Exception {
        Wire.Fetch fetch = Wire.Fetch.decode("FETCH;d-7;abc");
        assertEquals("d-7", fetch.pedido());
        assertEquals("abc", fetch.chunkId());

        assertEquals("abc", Wire.Delete.decode("DELETE;abc").chunkId());

        Wire.PossePedido posse = Wire.PossePedido.decode("POSSE?;p-3;abc;0;1024;bm9uY2U=");
        assertEquals("p-3", posse.pedido());
        assertEquals("abc", posse.chunkId());
        assertEquals(0L, posse.inicio());
        assertEquals(1024, posse.comprimento());
        assertEquals("bm9uY2U=", posse.nonceB64());

        assertEquals("p-9", Wire.ManifestoPedido.decode("MANIFESTO?;p-9").pedido());
        assertEquals("i-9", Wire.InventarioPedido.decode("INVENTARIO?;i-9").pedido());
    }

    @Test
    void manifestoFazRoundTrip() throws Exception {
        String linha = Wire.manifesto(3, "abc", 1, "c2FsdA==", "bm9uY2U=", "ZGFkb3M=");
        assertEquals("MANIFESTO;3;abc;1;c2FsdA==;bm9uY2U=;ZGFkb3M=", linha);

        Wire.Manifesto m = Wire.Manifesto.decode(linha);
        assertEquals(3, m.versao());
        assertEquals("abc", m.chunkId());
        assertEquals(1, m.versaoChave());
        assertEquals("c2FsdA==", m.saltB64());
        assertEquals("bm9uY2U=", m.nonceB64());
        assertEquals("ZGFkb3M=", m.dadosB64());
        assertEquals(linha, m.encode());
    }

    @Test
    void respostasDaReplicaTemOFormatoExato() {
        // DATA: replica;pedido;chunkId;versaoChave;salt;nonce;dados.
        assertEquals("DATA;A;d-1;abc;1;c2FsdA==;bm9uY2U=;Ymlu",
                Wire.data("A", "d-1", "abc", 1, "c2FsdA==", "bm9uY2U=", "Ymlu"));

        // POSSE: replica;pedido;sha256(nonce || bytes).
        assertEquals("POSSE;A;p-1;abc", Wire.posse("A", "p-1", "abc"));
    }

    @Test
    void mensagensDoE204InvalidasSaoRejeitadas() {
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Fetch.decode("FETCH;d-1"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Delete.decode("DELETE"));

        // comprimento tem de ser >= 1 e inicio >= 0.
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.PossePedido.decode("POSSE?;p;abc;0;0;n"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.PossePedido.decode("POSSE?;p;abc;-1;10;n"));

        // versao e versaoChave têm de ser >= 1; faltam campos no segundo caso.
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Manifesto.decode("MANIFESTO;0;abc;1;s;n;d"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Manifesto.decode("MANIFESTO;1;abc;1;s;n"));

        assertThrows(Wire.FormatoInvalido.class, () -> Wire.ManifestoPedido.decode("MANIFESTO?"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.InventarioPedido.decode("INVENTARIO?;"));
    }
}
