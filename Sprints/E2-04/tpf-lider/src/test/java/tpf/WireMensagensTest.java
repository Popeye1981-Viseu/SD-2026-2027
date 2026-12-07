package tpf;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Protocolo textual: round-trip das mensagens e quórum de durabilidade.
 *
 * E2-04: o HB passou a ter cinco campos. O último, {@code versaoManifesto}, é 0
 * quando a réplica ainda não tem manifesto — estado inicial legítimo.
 */
class WireMensagensTest {

    @Test
    void olaDePrimeiroRegistoEDeLigacaoSeguinteFazemRoundTrip() throws Exception {
        Wire.Ola primeiro = new Wire.Ola("r1", "Y2hhdmVwdWJsaWNh", "dG9rZW4");
        String linha = primeiro.encode();
        assertEquals("OLA;r1;Y2hhdmVwdWJsaWNh;dG9rZW4", linha);
        Wire.Ola lido = Wire.Ola.decode(linha);
        assertEquals(primeiro, lido);
        assertTrue(lido.primeiroRegisto());

        Wire.Ola seguinte = Wire.Ola.decode("OLA;r1");
        assertEquals(new Wire.Ola("r1", null, null), seguinte);
        assertFalse(seguinte.primeiroRegisto());
        assertEquals("OLA;r1", seguinte.encode());

        assertEquals(new Wire.Ola("r1", "abc", null), Wire.Ola.decode("OLA;r1;abc"));
    }

    @Test
    void olaComTokenSemChaveEhRejeitado() {
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Ola.decode("OLA;r1;;token"));
    }

    @Test
    void desafioProvaSubEPubFazemRoundTrip() throws Exception {
        Wire.Desafio d = new Wire.Desafio("bm9uY2U=");
        assertEquals(d, Wire.Desafio.decode(d.encode()));

        Wire.Prova p = new Wire.Prova("r1", "c2ln");
        assertEquals("PROVA;r1;c2ln", p.encode());
        assertEquals(p, Wire.Prova.decode(p.encode()));

        Wire.Sub s = new Wire.Sub("tpf-r-r1");
        assertEquals(s, Wire.Sub.decode(s.encode()));

        // A mensagem interna de PUB pode conter ';' (HB tem 5 campos e ACK 4).
        Wire.Pub pub = new Wire.Pub("tpf-lider", "ACK;r1;abc;def");
        assertEquals("PUB;tpf-lider;ACK;r1;abc;def", pub.encode());
        assertEquals(pub, Wire.Pub.decode(pub.encode()));
    }

    @Test
    void hbAckEStoreFazemRoundTrip() throws Exception {
        Wire.Hb hb = new Wire.Hb("r1", 1234, 8_388_608, 1);
        assertEquals("HB;r1;1234;8388608;1", hb.encode());
        assertEquals(hb, Wire.Hb.decode(hb.encode()));

        Wire.Ack ack = new Wire.Ack("r1", "a".repeat(64), "a".repeat(64));
        assertEquals(ack, Wire.Ack.decode(ack.encode()));

        Wire.Store store = new Wire.Store("b".repeat(64), "aGRy", "Ymlu");
        assertEquals("STORE;" + "b".repeat(64) + ";aGRy;Ymlu", store.encode());
        assertEquals(store, Wire.Store.decode(store.encode()));
    }

    @Test
    void versaoZeroNoHeartbeatEhAceite() throws Exception {
        // Uma réplica sem manifesto anuncia 0: é informativo, não é erro.
        assertEquals(0, Wire.Hb.decode("HB;r1;0;1000;0").versaoManifesto());
        assertEquals(0, new Wire.Hb("r1", 0, 1000, 0).versaoManifesto());
        assertEquals("HB;r1;0;1000;0", new Wire.Hb("r1", 0, 1000, 0).encode());
    }

    @Test
    void mensagensComCamposEmFaltaOuTipoErradoSaoRejeitadas() {
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Ack.decode("ACK;r1;x"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Store.decode("STORE;x;y"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Sub.decode("PUB;topico"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Prova.decode("PROVA;r1"));

        // HB exige cinco campos.
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Hb.decode("HB;r1;1"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Hb.decode("HB;r1;1;2"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Hb.decode("HB;r1;-1;2;1"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Hb.decode("HB;r1;abc;2;1"));
        // Versão negativa é inválida (0 é válida).
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Hb.decode("HB;r1;1;2;-1"));
    }

    @Test
    void tipoDevolveOPrimeiroCampo() {
        assertEquals("HB", Wire.tipo("HB;r1;1;2;0"));
        assertEquals("OLA", Wire.tipo("OLA"));
        assertEquals("", Wire.tipo(""));
    }

    @Test
    void quorumDeDurabilidadeEhMaxDeWMinEMaioriaDeR() {
        assertEquals(2, Wire.quorumDurabilidade(3, 2));
        assertEquals(3, Wire.quorumDurabilidade(5, 2));
        assertEquals(3, Wire.quorumDurabilidade(5, 3));
        assertEquals(3, Wire.quorumDurabilidade(4, 2));
        assertEquals(2, Wire.quorumDurabilidade(2, 2));
        assertEquals(2, Wire.quorumDurabilidade(3, 1));
    }

    @Test
    void topicosSaoOsDoEnunciado() {
        assertEquals("tpf-lider", Wire.TOPICO_LIDER);
        assertEquals("tpf-ctl", Wire.TOPICO_CTL);
        assertEquals("tpf-r-abc", Wire.topicReplica("abc"));
    }

    @Test
    void versoesNegativasNaoNumericasEForaDoIntervaloSaoRejeitadas() {
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Hb.decode("HB;r1;1;2;-1"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Hb.decode("HB;r1;1;2;abc"));
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Hb.decode("HB;r1;1;2;"));
        // Acima de Integer.MAX_VALUE: é o limite que o inteiroNaoNegativoInt tem de travar.
        assertThrows(Wire.FormatoInvalido.class, () -> Wire.Hb.decode("HB;r1;1;2;99999999999"));
    }
}
