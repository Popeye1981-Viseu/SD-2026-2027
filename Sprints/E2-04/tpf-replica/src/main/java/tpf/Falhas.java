package tpf;

/**
 * Injeção de falhas para os ensaios do E2-04: {@code -Dtpf.falha=<n>}.
 *
 *   0 (omissão) — nenhuma falha
 *   1 — reserva de espaço desativada
 *   2 — chunkId calculado sobre o texto em claro
 *   3 — a réplica confirma (ACK) antes de gravar
 *   4 — o reconciliador conta só réplicas VIVA
 *   5 — a recuperação total aceita o primeiro manifesto recebido
 *   6 — nonce fixo a zero em todos os chunks
 *
 * A falha é lida uma única vez, no carregamento da classe: o comportamento de
 * uma execução não muda a meio, o que mantém os ensaios reproduzíveis.
 */
public final class Falhas {

    private static final int ATIVA = Integer.getInteger("tpf.falha", 0);

    private Falhas() {}

    /** Número da falha ativa (0 se nenhuma). */
    public static int ativa() { return ATIVA; }

    /** True se a falha {@code n} estiver ativa. */
    public static boolean ativa(int n) { return ATIVA == n; }

    /** True se alguma falha estiver ativa (para o evento de arranque). */
    public static boolean alguma() { return ATIVA != 0; }

    /** Descrição para o diário de eventos, ou null se nenhuma falha estiver ativa. */
    public static String descricao() {
        return switch (ATIVA) {
            case 1 -> "reserva de espaço desativada (quotas podem sobrepor-se)";
            case 2 -> "chunkId calculado sobre o texto em claro";
            case 3 -> "ACK antes de gravar (a réplica deve ser terminada a seguir)";
            case 4 -> "reconciliador conta só réplicas VIVA";
            case 5 -> "recuperação total aceita o primeiro manifesto recebido";
            case 6 -> "nonce fixo a zero em todos os chunks";
            default -> null;
        };
    }
}
