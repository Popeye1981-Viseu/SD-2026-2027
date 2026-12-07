package tpf;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Correlação pedido -> resposta (E2-04).
 *
 * O prefixo do id identifica o tipo, para que um único mapa de rotas no
 * LeaderBot chegue: d-... (DATA), i-... (INVENTARIO), p-... (POSSE).
 * MANIFESTO não tem pedido: é recolhido por janela de tempo na recuperação.
 *
 * A espera é feita FORA dos locks do LeaderBot, para não bloquear ACK nem HB.
 */
public final class Pedidos {

    public enum Tipo { DATA, INVENTARIO, POSSE }

    private final AtomicLong seq = new AtomicLong();
    private final Map<String, CompletableFuture<Wire.Data>> datas = new HashMap<>();
    private final Map<String, CompletableFuture<Wire.Inventario>> inventarios = new HashMap<>();
    private final Map<String, CompletableFuture<Wire.Posse>> posses = new HashMap<>();

    private static String prefixo(Tipo t) {
        return switch (t) {
            case DATA -> "d-";
            case INVENTARIO -> "i-";
            case POSSE -> "p-";
        };
    }

    /** Gera o id do próximo pedido do tipo indicado. */
    public String novo(Tipo tipo) {
        return prefixo(tipo) + seq.incrementAndGet();
    }

    // ------------------------------------------------------------------
    // Espera (registar antes de publicar)
    // ------------------------------------------------------------------

    public CompletableFuture<Wire.Data> esperarData(String pedido) {
        CompletableFuture<Wire.Data> f = new CompletableFuture<>();
        synchronized (datas) { datas.put(pedido, f); }
        return f;
    }

    public CompletableFuture<Wire.Inventario> esperarInventario(String pedido) {
        CompletableFuture<Wire.Inventario> f = new CompletableFuture<>();
        synchronized (inventarios) { inventarios.put(pedido, f); }
        return f;
    }

    public CompletableFuture<Wire.Posse> esperarPosse(String pedido) {
        CompletableFuture<Wire.Posse> f = new CompletableFuture<>();
        synchronized (posses) { posses.put(pedido, f); }
        return f;
    }

    /** Espera com prazo; devolve null em caso de timeout (sem lançar). */
    public static <T> T aguardar(CompletableFuture<T> futuro, long ms) {
        try {
            return futuro.get(ms, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        } catch (java.util.concurrent.ExecutionException e) {
            return null;
        }
    }

    public void cancelar(String pedido) {
        CompletableFuture<?> f;
        synchronized (datas) { f = datas.remove(pedido); }
        if (f != null) { f.cancel(false); return; }
        synchronized (inventarios) { f = inventarios.remove(pedido); }
        if (f != null) { f.cancel(false); return; }
        synchronized (posses) { f = posses.remove(pedido); }
        if (f != null) f.cancel(false);
    }

    // ------------------------------------------------------------------
    // Entrega (chamada do caminho do hub)
    // ------------------------------------------------------------------

    public boolean entregar(Wire.Data d) {
        return completar(datas, d.pedido(), d);
    }

    public boolean entregar(Wire.Inventario i) {
        return completar(inventarios, i.pedido(), i);
    }

    public boolean entregar(Wire.Posse p) {
        return completar(posses, p.pedido(), p);
    }

    private static <T> boolean completar(Map<String, CompletableFuture<T>> mapa,
                                         String pedido, T valor) {
        CompletableFuture<T> f;
        synchronized (mapa) { f = mapa.remove(pedido); }
        if (f == null) return false;
        f.complete(valor);
        return true;
    }
}
