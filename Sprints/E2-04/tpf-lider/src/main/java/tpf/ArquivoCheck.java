package tpf;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Ferramenta de análise do arquivo (E2-04, objetivo 9).
 *
 *   ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]
 *
 * Lê APENAS ficheiros (nunca a rede) e produz seis secções:
 *
 *   1. Durabilidade  — LSN da execução de referência que faltam no registos.log final,
 *                      separados em "nunca selados", "selados sem DURAVEL" e a anomalia
 *                      "selados e DURAVEL" (perda de registos duráveis).
 *   2. Replicação    — por chunk, as réplicas que o têm DE FACTO comparadas com o
 *                      catálogo; contagens de chunks com menos, igual e mais de R cópias.
 *   3. Ocupação      — por réplica, bytes usados, quota, percentagem e desvio-padrão.
 *   4. Reparações    — com falhas.txt: instante de MORTA, primeira REPARACAO, último
 *                      ACK correspondente e número de chunks reparados.
 *   5. Zero-knowledge— nenhum ficheiro das réplicas contém texto (9+ caracteres)
 *                      presente em registos.log.
 *   6. Integridade   — eventos INTEGRIDADE e POSSE_FALHOU, por réplica.
 *
 * Uma pasta de réplica pode conter VÁRIAS réplicas (`dados-A/`, `dados-B/`, …): é o que
 * acontece quando todas são arrancadas a partir da pasta do projeto. Cada `dados-<id>`
 * é tratado como uma réplica independente.
 *
 * Código de saída: 0 se não houver registos duráveis perdidos nem texto em claro;
 * 1 caso contrário.
 */
public final class ArquivoCheck {

    /** "texto com mais de 8 caracteres" => janelas de 9. */
    private static final int JANELA = 9;

    private static final int MAX_LISTAGEM = 20;

    private static final Pattern HEX64 = Pattern.compile("[0-9a-f]{64}");
    private static final Pattern P_CHUNK_ID = Pattern.compile("chunkId=([0-9a-f]{64})");
    private static final Pattern P_INTERVALO = Pattern.compile("lsn=(\\d+)-(\\d+)");
    private static final Pattern P_LSN_REGISTO = Pattern.compile("lsn=(\\d+)");
    private static final Pattern P_QUOTA = Pattern.compile("quota=(\\d+)");

    private ArquivoCheck() {}

    // ------------------------------------------------------------------
    // Modelo de leitura
    // ------------------------------------------------------------------

    private record Evento(Instant instante, String tipo, String detalhe) {}

    private record LinhaLog(long lsn, String texto) {}

    private record EntradaCatalogo(String chunkId, long lsnDe, long lsnAte, long tamanho,
                                   Set<String> replicas, String estado) {}

    private record Replica(String id, Path dados, Path eventos,
                           List<String> chunks, long usados, Long quota) {}

    private record Falha(String replica, Instant instante) {}

    private record Contexto(Path dadosLider, List<EntradaCatalogo> catalogo,
                            List<Evento> eventosLider, List<LinhaLog> log,
                            Map<String, Replica> replicas, int r) {}

    // ------------------------------------------------------------------
    // main
    // ------------------------------------------------------------------

    public static void main(String[] args) {
        PrintStream out = System.out;

        if (args.length < 2) {
            uso();
            System.exit(2);
            return;
        }

        Path pastaFalhas = null;
        int ate = args.length;
        if (args.length >= 3 && args[args.length - 1].toLowerCase(Locale.ROOT).endsWith(".txt")) {
            pastaFalhas = Path.of(args[args.length - 1]);
            ate = args.length - 1;
        }

        int r = Integer.parseInt(System.getProperty("tpf.r", "3"));

        try {
            Path dadosLider = resolverDadosLider(Path.of(args[0]));

            Map<String, Replica> replicas = new HashMap<>();
            for (int i = 1; i < ate; i++) {
                for (Replica rep : carregarReplicas(Path.of(args[i]))) {
                    if (replicas.put(rep.id(), rep) != null) {
                        throw new IOException("réplica duplicada na linha de comando: " + rep.id());
                    }
                }
            }

            Contexto c = new Contexto(
                    dadosLider,
                    lerCatalogo(dadosLider.resolve("catalogo.txt")),
                    lerEventos(dadosLider.resolve("eventos-lider.txt")),
                    lerLog(dadosLider.resolve("registos.log")),
                    replicas,
                    r);

            List<Falha> falhas = (pastaFalhas == null) ? List.of() : lerFalhas(pastaFalhas);

            imprimirCabecalho(out, dadosLider, replicas, pastaFalhas);

            long duraveisPerdidos = secao1Durabilidade(c, out);
            secao2Replicacao(c, out);
            secao3Ocupacao(c, out);
            secao4Reparacoes(c, falhas, out);
            long textoEmClaro = secao5ZeroKnowledge(c, out);
            secao6Integridade(c, out);

            boolean ok = duraveisPerdidos == 0 && textoEmClaro == 0;
            out.println();
            out.println("== VEREDICTO ==");
            out.printf(Locale.ROOT, "   registos duráveis perdidos: %d%n", duraveisPerdidos);
            out.printf(Locale.ROOT, "   ocorrências de texto em claro: %d%n", textoEmClaro);
            out.println(ok
                    ? "   RESULTADO: OK (0 registos duráveis perdidos, 0 ocorrências de texto em claro)"
                    : "   RESULTADO: FALHOU (ver as secções 1 e 5)");

            System.exit(ok ? 0 : 1);

        } catch (IOException e) {
            System.err.println("ERRO: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void uso() {
        System.err.println("Uso: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]");
        System.err.println("  <pastaLider>    pasta com catalogo.txt/registos.log (ou a que contém dados-lider)");
        System.err.println("  <pastaReplica>  pasta com dados-<id>/ e eventos-<id>.txt (pode conter várias réplicas)");
        System.err.println("  falhas.txt      linhas <replica>;<instante> para a secção 4");
        System.err.println("  -Dtpf.r=<n>     fator de replicação a considerar (por omissão 3)");
    }

    private static void imprimirCabecalho(PrintStream out, Path dadosLider,
                                          Map<String, Replica> replicas, Path falhas) {
        out.println("=== ArquivoCheck ===");
        out.println("   líder:   " + dadosLider.toAbsolutePath());
        out.println("   réplicas: " + (replicas.isEmpty() ? "nenhuma"
                : String.join(", ", new java.util.TreeSet<>(replicas.keySet()))));
        out.println("   falhas:  " + (falhas == null ? "(não indicado)" : falhas.toAbsolutePath()));
        out.println();
    }

    // ------------------------------------------------------------------
    // 1. Durabilidade
    // ------------------------------------------------------------------

    private record Selado(String chunkId, long de, long ate) {}

    private static long secao1Durabilidade(Contexto c, PrintStream out) {
        out.println("== 1. DURABILIDADE ==");

        Set<Long> noLog = new HashSet<>();
        long maxLog = 0;
        for (LinhaLog l : c.log()) {
            noLog.add(l.lsn());
            maxLog = Math.max(maxLog, l.lsn());
        }

        // A "execução de referência" é reconstruída a partir de todas as marcas de LSN.
        long maxEventos = 0;
        for (Evento e : c.eventosLider()) {
            if (!"REGISTO".equals(e.tipo())) continue;
            Matcher m = P_LSN_REGISTO.matcher(e.detalhe());
            if (m.find()) maxEventos = Math.max(maxEventos, Long.parseLong(m.group(1)));
        }
        long maxCatalogo = 0;
        for (EntradaCatalogo e : c.catalogo()) maxCatalogo = Math.max(maxCatalogo, e.lsnAte());

        long maxVisto = Math.max(maxLog, Math.max(maxEventos, maxCatalogo));
        if (maxVisto == 0) {
            out.println("   sem registos conhecidos (log, eventos e catálogo vazios)");
            return 0;
        }

        List<Selado> selados = new ArrayList<>();
        for (Evento e : c.eventosLider()) {
            if (!"SELADO".equals(e.tipo())) continue;
            Matcher mc = P_CHUNK_ID.matcher(e.detalhe());
            Matcher mr = P_INTERVALO.matcher(e.detalhe());
            if (mc.find() && mr.find()) {
                selados.add(new Selado(mc.group(1),
                        Long.parseLong(mr.group(1)), Long.parseLong(mr.group(2))));
            }
        }

        Set<String> duraveis = new HashSet<>();
        for (Evento e : c.eventosLider()) {
            if ("DURAVEL".equals(e.tipo())) duraveis.add(e.detalhe().trim().split("\\s+")[0]);
        }
        for (EntradaCatalogo e : c.catalogo()) {
            if ("DURAVEL".equals(e.estado())) duraveis.add(e.chunkId());
        }

        List<Long> nuncaSelados = new ArrayList<>();
        List<Long> semDuravel = new ArrayList<>();
        List<Long> anomalia = new ArrayList<>();

        for (long lsn = 1; lsn <= maxVisto; lsn++) {
            if (noLog.contains(lsn)) continue;

            Selado contem = null;
            for (Selado s : selados) {
                if (lsn >= s.de() && lsn <= s.ate()) {
                    contem = s;
                    break;
                }
            }
            if (contem == null) nuncaSelados.add(lsn);
            else if (!duraveis.contains(contem.chunkId())) semDuravel.add(lsn);
            else anomalia.add(lsn);
        }

        long emFalta = (long) nuncaSelados.size() + semDuravel.size() + anomalia.size();

        out.println("   execução de referência: LSN 1.." + maxVisto);
        out.println("   presentes no registos.log final: " + noLog.size());
        out.println("   em falta: " + emFalta);
        out.println("     · nunca selados: " + nuncaSelados.size() + faixa(nuncaSelados));
        out.println("     · selados sem DURAVEL: " + semDuravel.size() + faixa(semDuravel));
        out.println("     · selados e DURAVEL (ANOMALIA — perda de registos duráveis): "
                + anomalia.size() + faixa(anomalia));
        out.println("   janela de durabilidade esperada: SELAGEM_MS + ACK_TIMEOUT_MS");
        return anomalia.size();
    }

    private static String faixa(List<Long> lsns) {
        if (lsns.isEmpty()) return "";
        List<String> partes = compactar(lsns);
        StringBuilder sb = new StringBuilder("  [");
        int limite = Math.min(partes.size(), MAX_LISTAGEM);
        for (int i = 0; i < limite; i++) {
            if (i > 0) sb.append(", ");
            sb.append(partes.get(i));
        }
        if (partes.size() > limite) sb.append(", …");
        return sb.append(']').toString();
    }

    private static List<String> compactar(List<Long> lsns) {
        List<String> out = new ArrayList<>();
        if (lsns.isEmpty()) return out;
        List<Long> s = new ArrayList<>(lsns);
        Collections.sort(s);

        long de = s.get(0);
        long ate = de;
        for (int i = 1; i < s.size(); i++) {
            long v = s.get(i);
            if (v == ate + 1) { ate = v; continue; }
            out.add(de == ate ? String.valueOf(de) : de + "-" + ate);
            de = v;
            ate = v;
        }
        out.add(de == ate ? String.valueOf(de) : de + "-" + ate);
        return out;
    }

    // ------------------------------------------------------------------
    // 2. Replicação final
    // ------------------------------------------------------------------

    private static void secao2Replicacao(Contexto c, PrintStream out) {
        out.println();
        out.println("== 2. REPLICAÇÃO FINAL ==");

        if (c.catalogo().isEmpty()) {
            out.println("   catálogo vazio (ou ausente)");
        }

        Map<String, Set<String>> reais = new HashMap<>();
        for (Replica r : c.replicas().values()) reais.put(r.id(), new HashSet<>(r.chunks()));

        int menos = 0, exatos = 0, mais = 0;
        List<String> divergencias = new ArrayList<>();
        Set<String> noCatalogo = new HashSet<>();

        for (EntradaCatalogo e : c.catalogo()) {
            noCatalogo.add(e.chunkId());

            Set<String> real = new LinkedHashSet<>();
            for (Map.Entry<String, Set<String>> ent : reais.entrySet()) {
                if (ent.getValue().contains(e.chunkId())) real.add(ent.getKey());
            }

            int n = real.size();
            if (n < c.r()) menos++;
            else if (n == c.r()) exatos++;
            else mais++;

            Set<String> cat = new LinkedHashSet<>(e.replicas());
            Set<String> naoVerificavel = new LinkedHashSet<>(cat);
            naoVerificavel.removeAll(c.replicas().keySet());

            Set<String> faltam = new LinkedHashSet<>(cat);
            faltam.removeAll(real);

            Set<String> sobra = new LinkedHashSet<>(real);
            sobra.removeAll(cat);

            if (!faltam.isEmpty() || !sobra.isEmpty() || !naoVerificavel.isEmpty()) {
                divergencias.add("   " + e.chunkId() + " lsn=" + e.lsnDe() + "-" + e.lsnAte()
                        + " catálogo=" + cat.size() + " real=" + n
                        + (faltam.isEmpty() ? "" : " faltam=" + faltam)
                        + (sobra.isEmpty() ? "" : " sobra=" + sobra)
                        + (naoVerificavel.isEmpty() ? "" : " não-verificável=" + naoVerificavel));
            }
        }

        List<String> orfaos = new ArrayList<>();
        for (Replica r : c.replicas().values()) {
            for (String ch : r.chunks()) {
                if (!noCatalogo.contains(ch)) orfaos.add(ch + " @" + r.id());
            }
        }

        out.println("   R = " + c.r() + " · chunks no catálogo: " + c.catalogo().size());
        out.println("   cópias REAIS por chunk: <R: " + menos + " · =R: " + exatos + " · >R: " + mais);

        if (divergencias.isEmpty()) {
            out.println("   sem divergências entre o catálogo e o disco das réplicas");
        } else {
            out.println("   divergências (" + divergencias.size() + "), até " + MAX_LISTAGEM + ":");
            divergencias.stream().limit(MAX_LISTAGEM).forEach(out::println);
        }
        if (!orfaos.isEmpty()) {
            out.println("   chunks em réplicas que o catálogo NÃO conhece (" + orfaos.size() + "):");
            orfaos.stream().limit(MAX_LISTAGEM).forEach(o -> out.println("   · " + o));
        }
    }

    // ------------------------------------------------------------------
    // 3. Ocupação
    // ------------------------------------------------------------------

    private static void secao3Ocupacao(Contexto c, PrintStream out) {
        out.println();
        out.println("== 3. OCUPAÇÃO ==");

        if (c.replicas().isEmpty()) {
            out.println("   (nenhuma pasta de réplica indicada)");
            return;
        }

        out.printf(Locale.ROOT, "   %-6s %12s %12s %9s %7s%n",
                "id", "usados", "quota", "ocupação", "chunks");

        List<Double> percentagens = new ArrayList<>();
        for (Replica r : c.replicas().values().stream()
                .sorted(Comparator.comparing(Replica::id)).toList()) {

            String pct = "?";
            double valor = -1;
            if (r.quota() != null && r.quota() > 0) {
                valor = 100.0 * r.usados() / r.quota();
                pct = String.format(Locale.ROOT, "%.1f%%", valor);
                percentagens.add(valor);
            }

            out.printf(Locale.ROOT, "   %-6s %12s %12s %9s %7d%s%n",
                    r.id(), bytes(r.usados()),
                    r.quota() == null ? "?" : bytes(r.quota()),
                    pct, r.chunks().size(),
                    valor > 100.0 ? "  ESTOURO DE QUOTA" : "");
        }

        if (percentagens.size() > 1) {
            out.printf(Locale.ROOT, "   desvio-padrão das percentagens: %.2f p.p. (n=%d)%n",
                    desvioPadrao(percentagens), percentagens.size());
        } else if (percentagens.size() == 1) {
            out.println("   desvio-padrão das percentagens: 0.00 p.p. (n=1)");
        } else {
            out.println("   desvio-padrão das percentagens: indeterminado (quotas desconhecidas)");
        }
    }

    private static double desvioPadrao(List<Double> valores) {
        double soma = 0;
        for (double v : valores) soma += v;
        double media = soma / valores.size();

        double q = 0;
        for (double v : valores) q += (v - media) * (v - media);
        return Math.sqrt(q / valores.size());       // desvio-padrão populacional
    }

    // ------------------------------------------------------------------
    // 4. Reparações
    // ------------------------------------------------------------------

    private static void secao4Reparacoes(Contexto c, List<Falha> falhas, PrintStream out) {
        out.println();
        out.println("== 4. REPARAÇÕES ==");

        if (falhas.isEmpty()) {
            out.println("   (sem falhas.txt — secção não avaliada)");
            return;
        }

        for (Falha f : falhas) {
            out.println("   · réplica " + f.replica() + " declara falha em " + f.instante());

            Instant morta = null;
            for (Evento e : c.eventosLider()) {
                if (!"ESTADO".equals(e.tipo())) continue;
                if (!e.detalhe().startsWith(f.replica() + " ")) continue;
                if (!e.detalhe().replace(" ", "").endsWith("->MORTA")) continue;
                if (e.instante().isBefore(f.instante())) continue;
                morta = e.instante();
                break;
            }
            if (morta == null) {
                out.println("       MORTA: não registado em eventos-lider.txt");
                continue;
            }

            // A janela da falha termina quando a réplica regressa (MORTA -> VIVA).
            Instant regresso = null;
            for (Evento e : c.eventosLider()) {
                if (!"ESTADO".equals(e.tipo())) continue;
                if (!e.detalhe().startsWith(f.replica() + " ")) continue;
                if (!e.detalhe().replace(" ", "").endsWith("->VIVA")) continue;
                if (e.instante().isBefore(morta)) continue;
                regresso = e.instante();
                break;
            }

            Set<String> reparados = new LinkedHashSet<>();
            Instant primeiraReparacao = null;
            for (Evento e : c.eventosLider()) {
                if (!"REPARACAO".equals(e.tipo())) continue;
                if (e.instante().isBefore(morta)) continue;
                if (regresso != null && e.instante().isAfter(regresso)) continue;

                String[] campos = e.detalhe().split(";", -1);
                if (campos.length > 0 && !campos[0].isBlank()) reparados.add(campos[0].trim());
                if (primeiraReparacao == null) primeiraReparacao = e.instante();
            }

            Instant ultimoAck = null;
            for (Evento e : c.eventosLider()) {
                if (!"ACK".equals(e.tipo())) continue;
                if (e.instante().isBefore(morta)) continue;
                if (regresso != null && e.instante().isAfter(regresso)) continue;

                String[] campos = e.detalhe().split("\\s+");
                if (campos.length > 0 && reparados.contains(campos[0])) ultimoAck = e.instante();
            }

            out.println("       MORTA em: " + morta
                    + " (+" + (morta.toEpochMilli() - f.instante().toEpochMilli()) + " ms)");
            out.println("       regresso: " + (regresso == null ? "não regressou" : regresso.toString()));
            out.println("       primeira REPARACAO: " + (primeiraReparacao == null ? "nenhuma"
                    : primeiraReparacao + " (+"
                    + (primeiraReparacao.toEpochMilli() - morta.toEpochMilli()) + " ms após MORTA)"));
            out.println("       último ACK correspondente: "
                    + (ultimoAck == null ? "nenhum" : ultimoAck.toString()));
            out.println("       chunks reparados: " + reparados.size());
        }
    }

    // ------------------------------------------------------------------
    // 5. Zero-knowledge
    // ------------------------------------------------------------------

    private static long secao5ZeroKnowledge(Contexto c, PrintStream out) {
        out.println();
        out.println("== 5. ZERO-KNOWLEDGE ==");

        Set<String> gramas = new HashSet<>();
        for (LinhaLog l : c.log()) {
            String t = l.texto();
            for (int i = 0; i + JANELA <= t.length(); i++) gramas.add(t.substring(i, i + JANELA));
        }

        if (gramas.isEmpty()) {
            out.println("   registos.log sem texto utilizável: nada a comparar");
            return 0;
        }

        long ocorrencias = 0;
        int ficheiros = 0;

        for (Replica r : c.replicas().values().stream()
                .sorted(Comparator.comparing(Replica::id)).toList()) {
            for (Path f : ficheirosDaReplica(r)) {
                long encontradas = procurar(f, gramas, out);
                if (encontradas > 0) {
                    ocorrencias += encontradas;
                    ficheiros++;
                }
            }
        }

        out.println("   janelas de " + JANELA + " caracteres testadas: " + gramas.size());
        out.println("   ficheiros com texto em claro: " + ficheiros);
        out.println("   ocorrências totais: " + ocorrencias);

        // Informativo: os chunks do próprio líder também devem ser opacos.
        Path selados = c.dadosLider().resolve("selados");
        if (Files.isDirectory(selados)) {
            long noLider = 0;
            for (Path f : listarFicheiros(selados)) noLider += procurar(f, gramas, null);
            out.println("   (informativo) ocorrências em selados/ do líder: " + noLider);
        }
        return ocorrencias;
    }

    /** Ficheiros de UMA réplica: dados-<id>/ e o seu diário de eventos. */
    private static List<Path> ficheirosDaReplica(Replica r) {
        List<Path> out = new ArrayList<>(listarFicheiros(r.dados()));
        if (Files.isRegularFile(r.eventos())) out.add(r.eventos());
        return out;
    }

    /** Conta janelas de {@link #JANELA} caracteres do ficheiro que existem no log. */
    private static long procurar(Path ficheiro, Set<String> gramas, PrintStream out) {
        try {
            String s = new String(Files.readAllBytes(ficheiro), StandardCharsets.ISO_8859_1);
            long encontradas = 0;
            for (int i = 0; i + JANELA <= s.length(); i++) {
                if (!gramas.contains(s.substring(i, i + JANELA))) continue;
                encontradas++;
                if (out != null && encontradas <= 3) {
                    out.println("   TEXTO EM CLARO: " + ficheiro + " @" + i);
                }
            }
            return encontradas;
        } catch (IOException e) {
            if (out != null) out.println("   (não foi possível ler " + ficheiro + ": " + e.getMessage() + ")");
            return 0;
        }
    }

    private static List<Path> listarFicheiros(Path raiz) {
        List<Path> out = new ArrayList<>();
        if (!Files.isDirectory(raiz)) return out;
        try (var s = Files.walk(raiz)) {
            s.filter(Files::isRegularFile).sorted().forEach(out::add);
        } catch (IOException e) {
            // diretório ilegível: fica de fora, sem interromper o relatório
        }
        return out;
    }

    // ------------------------------------------------------------------
    // 6. Integridade
    // ------------------------------------------------------------------

    private static void secao6Integridade(Contexto c, PrintStream out) {
        out.println();
        out.println("== 6. INTEGRIDADE ==");

        Map<String, int[]> contagem = new TreeMap<>();   // réplica -> {INTEGRIDADE, POSSE_FALHOU}

        for (Evento e : c.eventosLider()) {
            String tipo = e.tipo();
            if (!"INTEGRIDADE".equals(tipo) && !"POSSE_FALHOU".equals(tipo)) continue;

            String replica = replicaDoDetalhe(tipo, e.detalhe());
            int[] v = contagem.computeIfAbsent(replica, k -> new int[2]);
            if ("INTEGRIDADE".equals(tipo)) v[0]++;
            else v[1]++;
        }

        // O que a própria réplica detetou (ERRO com "INTEGRIDADE" nos seus eventos).
        for (Replica r : c.replicas().values()) {
            try {
                for (Evento e : lerEventos(r.eventos())) {
                    if ("ERRO".equals(e.tipo()) && e.detalhe().contains("INTEGRIDADE")) {
                        contagem.computeIfAbsent(r.id(), k -> new int[2])[0]++;
                    }
                }
            } catch (IOException e) {
                out.println("   (não foi possível ler " + r.eventos() + ": " + e.getMessage() + ")");
            }
        }

        if (contagem.isEmpty()) {
            out.println("   sem eventos INTEGRIDADE nem POSSE_FALHOU");
            return;
        }

        out.printf(Locale.ROOT, "   %-8s %14s %14s%n", "réplica", "INTEGRIDADE", "POSSE_FALHOU");
        for (Map.Entry<String, int[]> e : contagem.entrySet()) {
            out.printf(Locale.ROOT, "   %-8s %14d %14d%n",
                    e.getKey(), e.getValue()[0], e.getValue()[1]);
        }
    }

    /** Extrai a réplica do detalhe de um evento de integridade. */
    private static String replicaDoDetalhe(String tipo, String detalhe) {
        if ("INTEGRIDADE".equals(tipo)) {
            String[] campos = detalhe.split(";", -1);
            if (campos.length >= 2 && !campos[1].isBlank()) return campos[1].trim();
            return "?";      // ex.: INTEGRIDADE de selados/ (origem local)
        }
        String[] campos = detalhe.trim().split("\\s+");
        if (campos.length >= 2) return campos[1];
        return "?";
    }

    // ------------------------------------------------------------------
    // Leitura de ficheiros
    // ------------------------------------------------------------------

    /** Aceita a pasta de dados do líder ou a pasta que a contém. */
    private static Path resolverDadosLider(Path pasta) throws IOException {
        if (Files.isRegularFile(pasta.resolve("catalogo.txt"))) return pasta;

        Path sub = pasta.resolve("dados-lider");
        if (Files.isRegularFile(sub.resolve("catalogo.txt"))) return sub;
        if (Files.isDirectory(sub)) return sub;

        throw new IOException("não encontrei catalogo.txt em " + pasta.toAbsolutePath()
                + " (nem em dados-lider/ lá dentro)");
    }

    /**
     * Uma pasta pode conter VÁRIAS réplicas (`dados-A/`, `dados-B/`, …) — é o que
     * acontece quando todas correm a partir da pasta do projeto.
     */
    private static List<Replica> carregarReplicas(Path pasta) throws IOException {
        if (!Files.isDirectory(pasta)) {
            throw new IOException("pasta de réplica inexistente: " + pasta.toAbsolutePath());
        }

        List<Path> pastasDados = new ArrayList<>();
        try (var s = Files.list(pasta)) {
            for (Path p : (Iterable<Path>) s::iterator) {
                if (Files.isDirectory(p) && p.getFileName().toString().startsWith("dados-")) {
                    pastasDados.add(p);
                }
            }
        }
        if (pastasDados.isEmpty()) {
            throw new IOException("nenhuma pasta dados-<id> em " + pasta.toAbsolutePath());
        }
        pastasDados.sort(Comparator.comparing(Path::toString));

        List<Replica> out = new ArrayList<>();
        for (Path dados : pastasDados) {
            String id = dados.getFileName().toString().substring("dados-".length());
            out.add(carregarReplica(pasta, id, dados));
        }
        return out;
    }

    private static Replica carregarReplica(Path pasta, String id, Path dados) throws IOException {
        Path eventos = pasta.resolve("eventos-" + id + ".txt");

        List<String> chunks = new ArrayList<>();
        long usados = 0;
        try (var s = Files.list(dados)) {
            for (Path p : (Iterable<Path>) s::iterator) {
                if (!Files.isRegularFile(p)) continue;
                String nome = p.getFileName().toString();
                if (!nome.endsWith(".bin") || nome.equals("manifesto.bin")) continue;
                String base = nome.substring(0, nome.length() - ".bin".length());
                if (!HEX64.matcher(base).matches()) continue;
                chunks.add(base);
                usados += Files.size(p);
            }
        }
        chunks.sort(String::compareTo);

        return new Replica(id, dados, eventos, List.copyOf(chunks), usados,
                quotaDoArranque(eventos));
    }

    /** A quota só existe nos eventos da réplica: `ARRANQUE … quota=<n>`. */
    private static Long quotaDoArranque(Path eventos) {
        if (!Files.isRegularFile(eventos)) return null;
        try {
            for (Evento e : lerEventos(eventos)) {
                if (!"ARRANQUE".equals(e.tipo())) continue;
                Matcher m = P_QUOTA.matcher(e.detalhe());
                if (m.find()) return Long.parseLong(m.group(1));
            }
        } catch (IOException | NumberFormatException e) {
            return null;
        }
        return null;
    }

    private static List<Evento> lerEventos(Path ficheiro) throws IOException {
        if (!Files.isRegularFile(ficheiro)) return List.of();

        List<Evento> out = new ArrayList<>();
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isEmpty()) continue;
            // Limite 3: o detalhe pode conter ';' (é o caso de REPARACAO).
            String[] p = linha.split(";", 3);
            if (p.length < 3) continue;
            Instant instante;
            try {
                instante = Instant.parse(p[0].trim());
            } catch (DateTimeParseException e) {
                continue;                     // cauda parcial ou linha estranha: ignorada
            }
            out.add(new Evento(instante, p[1].trim(), p[2]));
        }
        return out;
    }

    private static List<EntradaCatalogo> lerCatalogo(Path ficheiro) throws IOException {
        if (!Files.isRegularFile(ficheiro)) return List.of();

        List<EntradaCatalogo> out = new ArrayList<>();
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isEmpty()) continue;
            String[] p = linha.split(";", -1);
            if (p.length != 6) continue;
            try {
                Set<String> reps = new LinkedHashSet<>();
                if (!p[4].isEmpty()) {
                    for (String id : p[4].split(",", -1)) if (!id.isEmpty()) reps.add(id);
                }
                out.add(new EntradaCatalogo(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]),
                        Long.parseLong(p[3]), reps, p[5]));
            } catch (NumberFormatException e) {
                // linha ilegível: fica de fora, o relatório assinala as divergências
            }
        }
        out.sort(Comparator.comparingLong(EntradaCatalogo::lsnDe));
        return out;
    }

    private static List<LinhaLog> lerLog(Path ficheiro) throws IOException {
        if (!Files.isRegularFile(ficheiro)) return List.of();

        List<LinhaLog> out = new ArrayList<>();
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isEmpty()) continue;
            String[] p = linha.split(";", -1);
            if (p.length != 5) continue;      // cauda parcial: ignorada
            try {
                long lsn = Long.parseLong(p[0]);
                String texto = new String(Base64.getDecoder().decode(p[4]), StandardCharsets.UTF_8);
                out.add(new LinhaLog(lsn, texto));
            } catch (IllegalArgumentException e) {
                // LSN ou Base64 inválidos: ignorada
            }
        }
        return out;
    }

    private static List<Falha> lerFalhas(Path ficheiro) throws IOException {
        if (!Files.isRegularFile(ficheiro)) {
            throw new IOException("falhas.txt inexistente: " + ficheiro.toAbsolutePath());
        }
        List<Falha> out = new ArrayList<>();
        for (String linha : Files.readAllLines(ficheiro, StandardCharsets.UTF_8)) {
            if (linha.isBlank() || linha.startsWith("#")) continue;
            String[] p = linha.split(";", 2);
            if (p.length != 2) continue;
            Instant i = parseInstante(p[1].trim());
            if (i == null) continue;
            out.add(new Falha(p[0].trim(), i));
        }
        return out;
    }

    /** Aceita ISO-8601, segundos ou milissegundos desde a época. */
    private static Instant parseInstante(String valor) {
        try {
            return Instant.parse(valor);
        } catch (DateTimeParseException ignorada) {
            // cai para o formato numérico
        }
        try {
            long n = Long.parseLong(valor);
            return valor.length() >= 13 ? Instant.ofEpochMilli(n) : Instant.ofEpochSecond(n);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String bytes(long v) {
        if (v < 1024) return v + " B";
        if (v < 1024L * 1024L) return String.format(Locale.ROOT, "%.1f KB", v / 1024.0);
        return String.format(Locale.ROOT, "%.1f MB", v / (1024.0 * 1024.0));
    }
}